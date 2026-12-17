//go:build failover_testtrace

package failover

import "time"

// All trace fields are updated under the monitor lock. No request or
// configuration objects are retained by the diagnostic build.
type monitorTrace struct {
	Generation     uint64 `json:"generation"`
	Reason         string `json:"reason"`
	DecisionUnixMs int64  `json:"decisionUnixMs"`
	Probes         uint64 `json:"probes"`
	Switches       uint64 `json:"switches"`
}

func (t *monitorTrace) reset() { t.Generation++ }
func (t *monitorTrace) decision(reason string) {
	t.Reason = reason
	t.DecisionUnixMs = time.Now().UnixMilli()
	if reason == fullFailure || reason == partialFailure {
		t.Switches++
	}
}
func (t *monitorTrace) probes(n int) { t.Probes += uint64(n) }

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
	return Trace{m.trace, m.selected, m.pin, len(m.pending), m.budget.running}
}
