//go:build failover_testtrace

package failover

import "time"

// All trace fields are updated under the monitor lock. No request or
// configuration objects are retained by the diagnostic build.
type monitorTrace struct {
	AttemptHistory *attemptHistory `json:"attemptHistory,omitempty"`
	episodes       uint64
	current        *partialAttempt
	PartialProof   *partialProof `json:"partialProof,omitempty"`

	Generation           uint64 `json:"generation"`
	Reason               string `json:"reason"`
	DecisionUnixMs       int64  `json:"decisionUnixMs"`
	Probes               uint64 `json:"probes"`
	Switches             uint64 `json:"switches"`
	RecoverySuccesses    int    `json:"recoverySuccesses"`
	RecoveryFirstUnixMs  int64  `json:"recoveryFirstUnixMs"`
	RecoverySecondUnixMs int64  `json:"recoverySecondUnixMs"`
	BackoffStartUnixMs   int64  `json:"backoffStartUnixMs"`
	BackoffMs            int64  `json:"backoffMs"`
	PeakRunning          int    `json:"peakRunning"`
}

func (t *monitorTrace) reset() {
	t.Generation++
	t.current = nil
	if t.PartialProof != nil && t.PartialProof.Generation != t.Generation {
		t.PartialProof = nil
	}
}

func (t *monitorTrace) decision(reason string) {
	t.Reason = reason
	t.DecisionUnixMs = time.Now().UnixMilli()
	if reason == fullFailure || reason == partialFailure {
		t.Switches++
		t.recovery(0, time.Time{})
	}
}

func (t *monitorTrace) probes(n, running int) {
	t.Probes += uint64(n)
	t.PeakRunning = max(t.PeakRunning, running)
}

func (t *monitorTrace) backoff(start time.Time, delay time.Duration) {
	t.BackoffStartUnixMs = start.UnixMilli()
	t.BackoffMs = delay.Milliseconds()
}

func (t *monitorTrace) recovery(successes int, at time.Time) {
	t.RecoverySuccesses = successes
	switch successes {
	case 0:
		t.RecoveryFirstUnixMs, t.RecoverySecondUnixMs = 0, 0
	case 1:
		t.RecoveryFirstUnixMs = at.UnixMilli()
	case 2:
		t.RecoverySecondUnixMs = at.UnixMilli()
	}
}

type Trace struct {
	monitorTrace
	Tag     string `json:"tag"`
	Pin     string `json:"pin"`
	Pending int    `json:"pending"`
	Running int    `json:"running"`
}

func (m *Monitor) Trace() Trace {
	m.mu.Lock()
	defer m.mu.Unlock()
	snapshot := m.trace
	snapshot.current = nil
	if h := snapshot.AttemptHistory; h != nil {
		snapshot.AttemptHistory = &attemptHistory{Current: h.Current.snapshot(), Last: h.Last.snapshot()}
	}
	if snapshot.PartialProof != nil {
		proof := *snapshot.PartialProof
		snapshot.PartialProof = &proof
	}
	return Trace{snapshot, m.selected, m.pin, len(m.pending), m.budget.running}
}
