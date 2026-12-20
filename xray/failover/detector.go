package failover

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/session"
)

const symptomWindow = 10 * time.Second

// A native route change can earn a single cascade admission after a
// successful payload response on the newly selected path.
type nativeHandoff uint8

const (
	noHandoff nativeHandoff = iota
	awaitingReply
	confirmedHandoff
)

type pathState struct {
	cutoff   uint64
	clock    replyClock
	symptoms [3]*symptom
	sequence uint64
}

type symptom struct {
	sequence   uint64
	started    time.Time
	at         time.Time
	firstError time.Time
}

type waitingFlow struct {
	tag     string
	opened  time.Time
	sent    time.Time
	timer   *time.Timer
	symptom *symptom
}

// A detection is also a token for rejecting late results from canceled work.
type detection struct {
	publishBefore time.Time
	slowPin       bool
	queuedOnly    bool
	reserves      []Path
	requests      int
	source        string
	cancel        context.CancelFunc
	renewed       time.Time
	trigger       [3]*symptom
	errorUpdated  chan struct{}
	symptomAdded  chan struct{}
	pendingEnded  chan struct{}
}

// Monitor observes a single balancer. The zero value ignores all events.
type Monitor struct {
	control
	trace          monitorTrace
	mu             sync.Mutex
	policy         Policy
	probes         probeSet
	excludedLocked func(string) bool
	acquireLocked  func(*detection) func()
	// watermark is the router's FlowWatermark, read while changing generation.
	watermark func() uint64
	cutoff    uint64
	paths     map[string]*pathState
	pending   map[uint64]*waitingFlow
	selected  string
	handoff   nativeHandoff
	active    *detection

	// Only the current generation can use the slow reserve setup window.
	queueGraceUntil time.Time

	// startLocked must only admit and schedule work. The worker takes a
	// snapshot under mu, runs checks without mu and finishes with finishLocked.
	startLocked func(context.Context, string)
}

// resetLocked discards detector state on network, policy or pin changes.
// Flow IDs are reserved at selection, even when a dial fails before Sent.
func (m *Monitor) resetLocked(policy Policy, ready bool) {
	m.trace.reset()
	m.finishLocked(m.active)
	for _, f := range m.pending {
		f.timer.Stop()
	}
	m.pending = nil
	m.paths = nil
	m.policy = policy
	m.selected = ""
	m.queueGraceUntil = time.Time{}
	m.handoff = noHandoff
	m.cutoff = m.watermark()
	if !ready || !policy.Enabled || policy.V != 1 {
		return
	}
	m.pending = make(map[uint64]*waitingFlow)
	m.paths = make(map[string]*pathState, len(policy.Paths))
	for _, path := range policy.Paths {
		m.paths[path.Tag] = new(pathState)
	}
}

// Retire the departing tag's streams while retaining its latency history.
func (m *Monitor) selectLocked(tag string) {
	if tag != m.selected {
		m.handoff = noHandoff
		if m.active != nil {
			m.trace.decision("routeChanged")
		}
		m.finishLocked(m.active)
		if old := m.paths[m.selected]; old != nil {
			old.cutoff = m.watermark()
			old.symptoms = [3]*symptom{}
			for id, f := range m.pending {
				f.timer.Stop()
				delete(m.pending, id)
			}
		}
		m.selected = tag
	}
}

func (m *Monitor) finishLocked(d *detection) {
	if d != nil && m.active == d {
		m.active = nil
		d.cancel()
		m.cancelAttemptLocked(d)
	}
}

// OnFlow consumes serialized events per stream. Different streams may overlap.
// The core emits a single terminal event, so completed IDs need no tombstones.
func (m *Monitor) OnFlow(event session.FlowEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	state := m.paths[event.Tag]
	if state == nil || event.Tag != m.selected || event.ID <= m.cutoff || event.ID <= state.cutoff {
		return
	}
	opening := event.Kind == session.FlowQueued || event.Kind == session.FlowSent
	if opening || event.Kind == session.FlowFailed || event.Kind == session.FlowFirstReply {
		m.activity = time.Now()
		defer m.wakeLocked()
	}
	f := m.pending[event.ID]
	if opening {
		// Either signal can arrive first. Only a flush starts a latency sample.
		if f == nil {
			id := event.ID
			f = &waitingFlow{tag: event.Tag, opened: event.At}
			m.pending[id] = f
			wait := state.clock.threshold(time.Now())
			// Allow for setup on a newly pinned slow route. A subsequent
			// flush keeps this deadline and still starts a latency sample.
			if event.Kind == session.FlowQueued && state.clock.last.IsZero() && event.At.Before(m.queueGraceUntil) {
				wait = maxWait
			}
			delay := time.Until(event.At.Add(wait))
			f.timer = time.AfterFunc(delay, func() {
				m.mu.Lock()
				defer m.mu.Unlock()
				if m.pending[id] != f {
					return
				}
				f.symptom = &symptom{started: f.opened, at: time.Now()}
				m.symptomLocked(f.tag, state, f.symptom)
			})
		}
		if event.Kind == session.FlowSent && f.sent.IsZero() {
			f.sent = event.At
		}
		return
	}

	if f != nil {
		f.timer.Stop()
		delete(m.pending, event.ID)
		if f.symptom != nil && m.active != nil && m.active.source == f.tag {
			// A reserve extension can outlive the new-symptom window only
			// while at least one overdue transmission is still pending.
			select {
			case m.active.pendingEnded <- struct{}{}:
			default:
			}
		}
	}
	switch event.Kind {
	case session.FlowCanceled:
		if f != nil && f.symptom != nil {
			recent := &state.symptoms
			if i := slices.Index(recent[:], f.symptom); i >= 0 {
				copy(recent[1:i+1], recent[:i])
				recent[0] = nil
			}
			// End abandoned work before it can schedule an uncertainty delay.
			// A terminal failure, in contrast, may still supply dial evidence.
			if d := m.active; d != nil && d.source == f.tag && !m.continuingLocked(d) {
				m.finishLocked(d)
			}
		}
	case session.FlowFirstReply:
		if f == nil {
			return
		}
		delete(m.retry, event.Tag)
		if !f.sent.IsZero() {
			state.clock.record(time.Now(), event.At.Sub(f.sent))
			if m.handoff == awaitingReply {
				m.handoff = confirmedHandoff
			}
		}
		state.symptoms = [3]*symptom{}
		if m.active != nil && m.active.source == event.Tag {
			m.trace.decision("progress")
			m.finishLocked(m.active)
		}
	case session.FlowFailed:
		first := event.FirstDialFailure
		if first.IsZero() || first.Before(state.clock.last) {
			first = event.At
		}
		if f == nil || f.symptom == nil {
			started := first
			if f != nil {
				started = f.opened
			}
			m.symptomLocked(event.Tag, state, &symptom{started: started, at: time.Now(), firstError: first})
			return
		}
		// The timeout already counted. Annotate the same entry, even if
		// confirmation is underway and newer flows have shifted the window.
		f.symptom.firstError = first
		if d := m.active; d != nil && d.source == event.Tag {
			if f.symptom.sequence > d.trigger[2].sequence {
				if f.symptom.at.After(d.renewed) {
					d.renewed = f.symptom.at
				}
				return
			}
			select {
			case d.errorUpdated <- struct{}{}:
			default:
			}
		}
	}
}

func (m *Monitor) symptomLocked(tag string, state *pathState, s *symptom) {
	state.sequence++
	s.sequence = state.sequence
	now := s.at
	times := &state.symptoms
	times[0], times[1], times[2] = times[1], times[2], s
	if tag != m.selected {
		return
	}
	if m.active != nil {
		// A live timeout already counts via pending. Only a terminal failure
		// can extend the evidence window beyond the lifetime of its flow.
		if !s.firstError.IsZero() {
			m.active.renewed = now
		}
		select {
		case m.active.symptomAdded <- struct{}{}:
		default:
		}
		return
	}
	if times[0] == nil || now.Sub(times[0].at) > symptomWindow || m.startLocked == nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.active = &detection{
		source: tag, cancel: cancel, trigger: *times,
		pendingEnded: make(chan struct{}, 1), errorUpdated: make(chan struct{}, 1),
		symptomAdded: make(chan struct{}, 1),
	}
	m.startLocked(ctx, tag)
}

// The caller checks the active detection and holds mu. Queued data can
// time out before the transport has actually flushed any payload.
func (m *Monitor) overdueSentLocked(source string) bool {
	for _, f := range m.pending {
		if f.tag == source && f.symptom != nil && !f.sent.IsZero() {
			return true
		}
	}
	return false
}

// continuingLocked is required before extra rounds and publication. A new
// symptom must follow admission, even if its timestamp equals the third one's.
func (m *Monitor) continuingLocked(d *detection) bool {
	if d == nil || d != m.active || d.source != m.selected {
		return false
	}
	// A late flush between evaluation and publication invalidates a
	// queued-only result. It lacks the second pair and reserve evidence.
	if d.queuedOnly && m.overdueSentLocked(d.source) {
		return false
	}
	if !d.renewed.IsZero() && time.Since(d.renewed) <= symptomWindow {
		return true
	}
	for _, f := range m.pending {
		if f.tag == d.source && f.symptom != nil {
			return true
		}
	}
	return false
}
