package failover

import (
	"context"
	"slices"
	"sync"
	"time"
)

// Each failed source keeps its own proof and retry schedule across cascades.
type recovery struct {
	due                 time.Time
	partial             bool
	reserves            []Path
	pair                []Target
	attempts, successes int
}

func (m *Monitor) recoveryPairLocked(tag string, reserves []Path) []Target {
	for _, p := range m.policy.Paths {
		if p.Tag == tag {
			return targetPair(m.policy.Targets, p, reserves)
		}
	}
	return nil
}

func (m *Monitor) stopRecoveryLocked() {
	if m.wake != nil {
		m.wake.Stop()
		m.wake = nil
	}
	if m.cancelRecovery != nil {
		m.cancelRecovery()
	}
}

// Arm one timer only while there is demand. An overdue round stays dormant
// until a new stream event if all user traffic has gone quiet.
func (m *Monitor) wakeLocked() {
	if m.closed || m.paths == nil || m.working != nil || m.wake != nil || len(m.quarantine) == 0 {
		return
	}
	now := time.Now()
	if len(m.pending) == 0 && now.Sub(m.activity) > symptomWindow {
		return
	}
	var tag string
	var due time.Time
	for candidate, q := range m.quarantine {
		if q.partial && len(q.pair) != 2 {
			continue
		}
		at := q.due
		if available := m.recoveryDueLocked(now, 1+len(q.pair)); available.After(at) {
			at = available
		}
		if tag == "" || at.Before(due) || at.Equal(due) && candidate < tag {
			tag, due = candidate, at
		}
	}
	if tag == "" {
		return
	}
	if due.After(now) {
		var timer *time.Timer
		timer = time.AfterFunc(due.Sub(now), func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			if timer == m.wake {
				m.wake = nil
				m.wakeLocked()
			}
		})
		m.wake = timer
		return
	}
	q := m.quarantine[tag]
	pair := q.pair
	// Reserve all slots atomically. No episode or other recovery is running.
	for range 1 + len(pair) {
		m.budget.acquire(now, nil)
	}
	m.trace.probes(1+len(pair), m.budget.running)
	ctx, cancel := context.WithCancel(context.Background())
	m.cancelRecovery = cancel
	m.launchLocked(func() {
		defer cancel()
		elapsed, at, ok := m.checkRecovery(ctx, tag, pair)
		m.mu.Lock()
		defer m.mu.Unlock()
		m.budget.running -= 1 + len(pair)
		if ctx.Err() != nil || m.quarantine[tag] != q {
			return
		}
		if !slices.Contains(m.allowed(m.probes.balancer), tag) {
			delete(m.quarantine, tag)
			if m.source == tag {
				m.unpinLocked()
				m.resetLocked(m.policy, true)
			}
			return
		}
		if ok {
			m.observer.RecordMeasurement(tag, elapsed, at)
			q.successes++
		} else {
			q.successes = 0
		}
		now := time.Now()
		if m.source == tag {
			m.trace.recovery(q.successes, now)
		}
		if q.successes >= 2 {
			delete(m.quarantine, tag)
			if m.source == tag {
				m.trace.decision("recovered")
				m.recovered = tag
				m.unpinLocked()
				m.activity = time.Time{}
				m.resetLocked(m.policy, true)
			}
			return
		}
		q.due = now.Add(backoff(q.attempts))
		q.attempts++
	})
}

func (m *Monitor) checkRecovery(ctx context.Context, tag string, pair []Target) (time.Duration, time.Time, bool) {
	var wg sync.WaitGroup
	var verified [2]bool
	for i, target := range pair {
		wg.Go(func() {
			probe, cancel := context.WithTimeout(ctx, sourceLimit)
			defer cancel()
			verified[i] = m.probes.verify(probe, tag, target) == nil && probe.Err() == nil
		})
	}
	probe, cancel := context.WithTimeout(ctx, sourceLimit)
	defer cancel()
	elapsed, err := m.probes.measure(probe, tag)
	at := time.Now()
	ok := err == nil && probe.Err() == nil && elapsed > 0
	wg.Wait()
	return elapsed, at, ok && (len(pair) == 0 || verified[0] && verified[1])
}
