package failover

import (
	"context"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/xtls/xray-core/app/observatory/burst"
	"github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
)

type measurements interface {
	RecordMeasurement(string, time.Duration, time.Time)
	LastSuccess(string) time.Time
}

type control struct {
	allowed  func(string) []string
	observer measurements
	budget   budget
	epoch    uint64
	closed   bool

	workers        sync.WaitGroup
	working        chan struct{}
	cancelRecovery context.CancelFunc
	wake           *time.Timer
	activity       time.Time

	pin, source         string
	verified, recovered string
	switched            time.Time
	quarantine          map[string]*recovery
	cascade             bool

	retry map[string]retryState
}

type retryState struct {
	at      time.Time
	attempt int
}

// NewMonitor creates a disabled monitor for one balancer. The caller installs
// OnFlow and PickFlow before starting the instance and closes it before shutdown.
func NewMonitor(instance *core.Instance, r *router.Router, balancer string, observer *burst.Observer) *Monitor {
	return newMonitor(newProbes(instance, r, balancer, observer), r.FlowWatermark, r.AllowedTags, observer)
}

func newMonitor(probes probeSet, watermark func() uint64, allowed func(string) []string, observer measurements) *Monitor {
	m := &Monitor{probes: probes, watermark: watermark}
	m.allowed, m.observer = allowed, observer
	m.startLocked = m.beginLocked
	m.excludedLocked = func(tag string) bool { return m.quarantine[tag] != nil }
	m.acquireLocked = m.requestLocked
	return m
}

// Update accepts an immutable, validated policy. Change the epoch on a
// network handover, including transitions with no intermediate offline event.
func (m *Monitor) Update(policy Policy, ready bool, networkEpoch uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	m.stopRecoveryLocked()
	m.activity = time.Time{}
	old := m.policy
	m.resetLocked(policy, ready)
	m.trace.decision("updated")
	if m.paths == nil || m.epoch != networkEpoch {
		m.clearLocked()
	} else {
		for tag := range m.retry {
			if m.paths[tag] == nil {
				delete(m.retry, tag)
			}
		}
		for tag, q := range m.quarantine {
			if m.paths[tag] == nil {
				delete(m.quarantine, tag)
				continue
			}
			if q.partial && !slices.Equal(old.Targets, policy.Targets) {
				q.successes = 0
				if tag == m.source {
					m.trace.recovery(0, time.Time{})
				}
				q.pair = m.recoveryPairLocked(tag, q.reserves)
			}
		}
		if m.pin != "" {
			if m.paths[m.pin] == nil || m.quarantine[m.source] == nil {
				m.unpinLocked()
			} else {
				m.selectLocked(m.pin)
			}
		}
	}
	m.epoch = networkEpoch
}

func (m *Monitor) clearLocked() {
	m.quarantine = nil
	m.unpinLocked()
	m.switched = time.Time{}
	m.verified, m.recovered = "", ""
	m.retry = nil
}

// A missing source ends the hold, but the winner and freshness boundary
// remain valid on this network. choiceLocked checks live membership again.
func (m *Monitor) unpinLocked() {
	m.pin, m.source, m.cascade = "", "", false
}

// Close cancels both kinds of work and joins their network operations without
// holding the selection lock. A closed monitor cannot be reactivated.
func (m *Monitor) Close() {
	m.mu.Lock()
	if !m.closed {
		m.closed = true
		m.stopRecoveryLocked()
		if m.watermark != nil {
			m.resetLocked(Policy{}, false)
		}
		m.clearLocked()
	}
	m.mu.Unlock()
	m.workers.Wait()
}

// Pick receives the strategy result before fallback. A stale observation
// cannot dislodge a verified pin or by itself lift quarantine.
func (m *Monitor) Pick(native string) string {
	tag, _ := m.PickFlow(native, nil)
	return tag
}

// PickFlow orders TCP reservations with route and generation changes. A
// concurrent selection cannot retire an ID whose decision is still pending.
func (m *Monitor) PickFlow(native string, flows *session.FlowObserver) (string, session.FlowReservation) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tag := m.pickLocked(native)
	return tag, flows.Reserve()
}

func (m *Monitor) pickLocked(native string) string {
	if m.paths == nil {
		return native
	}
	if m.pin != "" {
		live := m.allowed(m.probes.balancer)
		if slices.Contains(live, m.pin) && slices.Contains(live, m.source) {
			return m.pin
		}
		m.stopRecoveryLocked()
		if !slices.Contains(live, m.source) {
			delete(m.quarantine, m.source)
		}
		m.unpinLocked()
		m.resetLocked(m.policy, true)
	}
	tag := m.choiceLocked(native)
	// Only a native choice interrupting the first admitted episode can
	// qualify. Never carry an interrupted second slot into a later window.
	changed := tag != m.selected && tag == native && m.active != nil && len(m.budget.episodes) == 1 &&
		m.paths[tag] != nil && m.quarantine[tag] == nil
	m.selectLocked(tag)
	if changed {
		m.handoff = awaitingReply
	}
	return tag
}

func (m *Monitor) choiceLocked(native string) string {
	if m.quarantine[native] == nil && (m.switched.IsZero() || m.observer.LastSuccess(native).After(m.switched)) {
		return native
	}
	live := m.allowed(m.probes.balancer)
	usable := func(tag string) bool {
		return tag != "" && m.paths[tag] != nil && m.quarantine[tag] == nil && slices.Contains(live, tag)
	}
	for _, candidate := range m.probes.router.RankedTags(m.probes.balancer) {
		if usable(candidate) && (m.switched.IsZero() || m.observer.LastSuccess(candidate).After(m.switched)) {
			return candidate
		}
	}
	// Returning an empty tag delegates to the native result (or the core's
	// default route). Keep an explicitly verified path until ranking catches up.
	if usable(m.verified) {
		return m.verified
	}
	if usable(m.recovered) {
		return m.recovered
	}
	// No verified outbound remains in the selector. The core owns fallback.
	return native
}

// Serialize network workers, including cancellation across generations. An
// emergency worker can preempt recovery, but waits for its probes to drain.
func (m *Monitor) launchLocked(run func()) {
	previous := m.working
	done := make(chan struct{})
	m.working = done
	m.workers.Go(func() {
		if previous != nil {
			<-previous
		}
		run()
		m.mu.Lock()
		defer m.mu.Unlock()
		close(done)
		if m.working == done {
			m.working = nil
			m.cancelRecovery = nil
			m.wakeLocked()
		}
	})
}

func (m *Monitor) beginLocked(ctx context.Context, source string) {
	d := m.active
	now := time.Now()
	retry := m.retry[source]
	if now.Before(retry.at) || !m.budget.admit(now, m.cascade || m.handoff == confirmedHandoff) {
		m.trace.decision("backoff")
		m.finishLocked(d)
		return
	}
	m.trace.admit(now)
	m.beginAttemptLocked(now)
	m.cascade = false
	m.handoff = noHandoff
	m.stopRecoveryLocked()
	m.launchLocked(func() {
		decision := m.Evaluate(ctx, source)
		m.mu.Lock()
		defer m.mu.Unlock()
		if ctx.Err() != nil || m.active != d {
			m.finishAttemptLocked(d, "", "canceled")
			return
		}
		defer m.finishLocked(d)
		live := m.allowed(m.probes.balancer)
		if decision.Tag != "" && m.continuingLocked(d) && m.paths[decision.Tag] != nil &&
			m.quarantine[decision.Tag] == nil && slices.Contains(live, source) && slices.Contains(live, decision.Tag) {
			// The live selector may have blocked past the deadline.
			now := time.Now()
			if d.publishBefore.IsZero() || now.Before(d.publishBefore) {
				m.finishAttemptLocked(d, decision.Tag, decision.Reason)
				m.pinLocked(source, decision, now)
				return
			}
		}
		m.finishAttemptLocked(d, "", "unconfirmed")
		m.trace.decision("unconfirmed")
		delay := backoff(retry.attempt)
		start := time.Now()
		delay += rand.N(delay / 10)
		if m.retry == nil {
			m.retry = make(map[string]retryState)
		}
		m.retry[source] = retryState{at: start.Add(delay), attempt: retry.attempt + 1}
		m.trace.backoff(start, delay)
	})
}

func backoff(attempt int) time.Duration {
	delays := [...]time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute}
	return delays[min(attempt, len(delays)-1)]
}

func (m *Monitor) pinLocked(source string, decision Decision, now time.Time) {
	if m.quarantine == nil {
		m.quarantine = make(map[string]*recovery)
	}
	m.pin, m.source, m.switched = decision.Tag, source, now
	m.trace.pin(source, decision, now)
	m.verified, m.recovered = decision.Tag, ""
	q := &recovery{due: m.switched.Add(30 * time.Second), partial: decision.Reason == partialFailure}
	if q.partial {
		q.reserves = m.active.reserves
		q.pair = m.recoveryPairLocked(source, q.reserves)
	}
	m.quarantine[source] = q
	m.cascade = true
	delete(m.retry, source)
	m.activity = time.Time{}
	slow := m.active.slowPin
	m.resetLocked(m.policy, true)
	m.selectLocked(m.pin)
	if slow {
		m.queueGraceUntil = m.switched.Add(maxWait)
	}
}
