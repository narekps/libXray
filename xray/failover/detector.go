package failover

import (
	"context"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/session"
)

const symptomWindow = 10 * time.Second

type pathState struct {
	clock    replyClock
	symptoms [3]symptom
}

type symptom struct {
	at     time.Time
	failed bool
}

type waitingFlow struct {
	tag     string
	sent    time.Time
	timer   *time.Timer
	counted bool
}

// A detection is also a token for rejecting late results from canceled work.
type detection struct {
	reserves     []Path
	requests     int
	source       string
	cancel       context.CancelFunc
	renewed      time.Time
	firstError   time.Time
	pendingEnded chan struct{}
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
	active    *detection

	// startLocked must only admit and schedule work. The worker takes a
	// snapshot under mu, runs checks without mu and finishes with finishLocked.
	startLocked func(context.Context, string)
}

// resetLocked discards detector state on network, policy or pin changes.
// Flow IDs are reserved before routing, even when a dial fails before Sent.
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

// selectLocked follows the last effective choice without losing the
// independent latency and symptom histories of other paths.
func (m *Monitor) selectLocked(tag string) {
	if tag != m.selected {
		if m.active != nil {
			m.trace.decision("routeChanged")
		}
		m.finishLocked(m.active)
		m.selected = tag
	}
}

func (m *Monitor) finishLocked(d *detection) {
	if d != nil && m.active == d {
		m.active = nil
		d.cancel()
	}
}

// OnFlow consumes serialized events per stream. Different streams may overlap.
// The core emits a single terminal event, so completed IDs need no tombstones.
func (m *Monitor) OnFlow(event session.FlowEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	state := m.paths[event.Tag]
	if state == nil || event.ID <= m.cutoff {
		return
	}
	if m.pin != "" && event.Tag != m.pin {
		return
	}
	if event.Kind == session.FlowSent || event.Kind == session.FlowFailed || event.Kind == session.FlowFirstReply {
		m.activity = time.Now()
		defer m.wakeLocked()
	}
	f := m.pending[event.ID]
	if event.Kind == session.FlowSent {
		if f != nil {
			return
		}
		f = &waitingFlow{tag: event.Tag, sent: event.At}
		m.pending[event.ID] = f
		delay := time.Until(event.At.Add(state.clock.threshold(time.Now())))
		f.timer = time.AfterFunc(delay, func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			if m.pending[event.ID] != f {
				return
			}
			f.counted = true
			m.symptomLocked(f.tag, state, false)
		})
		return
	}

	if f != nil {
		f.timer.Stop()
		delete(m.pending, event.ID)
		if f.counted && m.active != nil && m.active.source == f.tag {
			// A reserve extension can outlive the new-symptom window only
			// while at least one overdue transmission is still pending.
			select {
			case m.active.pendingEnded <- struct{}{}:
			default:
			}
		}
	}
	switch event.Kind {
	case session.FlowFirstReply:
		if f == nil {
			return
		}
		if event.Tag == m.retryTag {
			m.resetRetryLocked()
		}
		state.clock.record(time.Now(), event.At.Sub(f.sent))
		state.symptoms = [3]symptom{}
		if m.active != nil && m.active.source == event.Tag {
			m.trace.decision("progress")
			m.finishLocked(m.active)
		}
	case session.FlowFailed:
		if f == nil || !f.counted {
			m.symptomLocked(event.Tag, state, true)
		}
	}
}

func (m *Monitor) symptomLocked(tag string, state *pathState, failed bool) {
	now := time.Now()
	times := &state.symptoms
	times[0], times[1], times[2] = times[1], times[2], symptom{now, failed}
	if tag != m.selected {
		return
	}
	if m.active != nil {
		m.active.renewed = now
		return
	}
	if times[0].at.IsZero() || now.Sub(times[0].at) > symptomWindow || m.startLocked == nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.active = &detection{source: tag, cancel: cancel, pendingEnded: make(chan struct{}, 1)}
	for _, s := range times {
		if s.failed {
			m.active.firstError = s.at
			break
		}
	}
	m.startLocked(ctx, tag)
}

// continuingLocked is required before extra rounds and publication. A new
// symptom must follow admission, even if its timestamp equals the third one's.
func (m *Monitor) continuingLocked(d *detection) bool {
	if d == nil || d != m.active || d.source != m.selected {
		return false
	}
	if !d.renewed.IsZero() && time.Since(d.renewed) <= symptomWindow {
		return true
	}
	for _, f := range m.pending {
		if f.tag == d.source && f.counted {
			return true
		}
	}
	return false
}
