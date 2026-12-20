//go:build failover_testtrace

package failover

import (
	"context"
	"errors"
	"slices"
	"time"
)

type attemptEvent struct {
	Seq     int    `json:"seq"`
	Ms      int64  `json:"ms"`
	Kind    string `json:"kind"`
	Tag     string `json:"tag"`
	Rank    int    `json:"rank"`
	Target  int    `json:"target"`
	Result  string `json:"result"`
	Running int    `json:"running"`
}

type attemptRecord struct {
	Episode    uint64         `json:"episode"`
	Generation uint64         `json:"generation"`
	Overflow   bool           `json:"overflow"`
	Events     []attemptEvent `json:"events"`

	token    *detection
	start    time.Time
	reserves [2]string
	targets  [2]int
}

type attemptHistory struct {
	Current *attemptRecord `json:"current,omitempty"`
	Last    *attemptRecord `json:"last,omitempty"`
}

func (a *attemptRecord) snapshot() *attemptRecord {
	if a == nil {
		return nil
	}
	return &attemptRecord{Episode: a.Episode, Generation: a.Generation, Overflow: a.Overflow, Events: slices.Clone(a.Events)}
}

func (m *Monitor) beginAttemptLocked(now time.Time) {
	if m.trace.AttemptHistory == nil {
		m.trace.AttemptHistory = &attemptHistory{}
	}
	m.trace.AttemptHistory.Current = &attemptRecord{
		Episode: m.trace.episodes, Generation: m.trace.Generation,
		Events: make([]attemptEvent, 0, 32), token: m.active, start: now,
	}
}

// A canceled worker may still be draining while the next episode is queued.
// Its late events belong only to its own record, if still retained.
func (m *Monitor) attemptLocked(d *detection) *attemptRecord {
	h := m.trace.AttemptHistory
	if h == nil || d == nil {
		return nil
	}
	if h.Current != nil && h.Current.token == d {
		return h.Current
	}
	if h.Last != nil && h.Last.token == d {
		return h.Last
	}
	return nil
}

func (m *Monitor) cancelAttemptLocked(d *detection) {
	if a := m.attemptLocked(d); a != nil {
		a.add("cancel", d.source, -1, "", m.budget.running)
		h := m.trace.AttemptHistory
		h.Last, h.Current = a, nil
	}
}

func (m *Monitor) finishAttemptLocked(d *detection, tag, result string) {
	if a := m.attemptLocked(d); a != nil {
		a.add("finish", tag, -1, result, m.budget.running)
		a.token = nil
		h := m.trace.AttemptHistory
		if h.Current == a {
			h.Last, h.Current = a, nil
		}
	}
}

func (e *episode) traceSelection(targets []Target) {
	e.m.mu.Lock()
	defer e.m.mu.Unlock()
	if a := e.m.attemptLocked(e.d); a != nil {
		for i, path := range e.reserves {
			a.reserves[i] = path.Tag
		}
		for i, target := range e.pair {
			a.targets[i] = slices.Index(targets, target) + 1
		}
	}
}

func (a *attemptRecord) add(kind, tag string, i int, result string, running int) {
	if len(a.Events) >= 128 {
		a.Overflow = true
		return
	}
	var rank, target int
	if tag != "" {
		rank = slices.Index(a.reserves[:], tag) + 1
	}
	if i >= 0 {
		target = a.targets[i]
	}
	a.Events = append(a.Events, attemptEvent{
		Seq: len(a.Events) + 1, Ms: time.Since(a.start).Milliseconds(), Kind: kind,
		Tag: tag, Rank: rank, Target: target, Result: result, Running: running,
	})
}

func (e *episode) traceEvent(kind, tag string, i int, result string) {
	e.m.mu.Lock()
	defer e.m.mu.Unlock()
	// A retained GET may drain after cancellation. Record its completion,
	// but never report a new choice for an inactive episode.
	if kind == "best" && e.m.active != e.d {
		return
	}
	if a := e.m.attemptLocked(e.d); a != nil {
		a.add(kind, tag, i, result, e.m.budget.running)
	}
}

func attemptResult(err error) string {
	switch {
	case err == nil:
		return "success"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case networkFailure(err):
		return "networkFailure"
	default:
		return "invalid"
	}
}

func (e *episode) traceGet(tag string, err error) {
	e.traceEvent("getEnd", tag, -1, attemptResult(err))
}

// Count down on completion or skipped admission, not when a caller
// eventually waits on the pair. All changes are under Monitor.mu.
type pairTrace struct {
	e         *episode
	tag       string
	remaining int
	result    string
}

func (e *episode) tracePair(tag string) *pairTrace {
	e.traceEvent("pairStart", tag, -1, "")
	return &pairTrace{e: e, tag: tag, remaining: len(e.pair), result: "success"}
}

func (p *pairTrace) wait(i int, slots chan struct{}) {
	if len(slots) == cap(slots) {
		p.e.traceEvent("wait", p.tag, i, "slot")
	}
}

func (p *pairTrace) start(i int) {
	p.e.traceEvent("probeStart", p.tag, i, "")
}

func (p *pairTrace) skip(i int) {
	p.complete(-1, len(p.e.pair)-i, "canceled")
}

func (p *pairTrace) end(i int, err error) {
	p.complete(i, 1, attemptResult(err))
}

func (p *pairTrace) complete(i, n int, result string) {
	m := p.e.m
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.attemptLocked(p.e.d)
	if a == nil {
		return
	}
	if i >= 0 {
		a.add("probeEnd", p.tag, i, result, m.budget.running)
	}
	if result != "success" && (p.result == "success" || p.result == "canceled") {
		p.result = result
	}
	p.remaining -= n
	if p.remaining == 0 {
		a.add("pairEnd", p.tag, -1, p.result, m.budget.running)
	}
}
