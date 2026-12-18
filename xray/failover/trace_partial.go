//go:build failover_testtrace

package failover

import (
	"slices"
	"time"
)

type partialProof struct {
	Episode        uint64         `json:"episode"`
	Generation     uint64         `json:"generation"`
	Switches       uint64         `json:"switches"`
	Source         string         `json:"source"`
	Winner         string         `json:"winner"`
	EpisodeUnixMs  int64          `json:"episodeUnixMs"`
	DecisionUnixMs int64          `json:"decisionUnixMs"`
	DecisionMs     int64          `json:"decisionMs"`
	Probes         [6]probeResult `json:"probes"`
}

type probeResult struct {
	Tag     string `json:"tag"`
	Round   int    `json:"round"`
	Target  int    `json:"target"`
	StartMs int64  `json:"startMs"`
	EndMs   int64  `json:"endMs"`
	Result  string `json:"result"`
}

// The first two rows belong to the source, the last two to the ranked
// reserves. A losing reserve can never supply part of the winning proof.
type partialAttempt struct {
	start time.Time
	round int
	rows  [4][2]probeResult
}

func (t *monitorTrace) admit(now time.Time) {
	t.episodes++
	t.current = &partialAttempt{start: now}
}

func (e *episode) traceRound(round int) {
	e.m.mu.Lock()
	defer e.m.mu.Unlock()
	if a := e.m.trace.current; a != nil && e.m.active == e.d {
		a.round = round
		// A confirmation retry can invalidate the overlapping first round.
		a.rows[round-1] = [2]probeResult{}
	}
}

func (e *episode) traceProbe(tag string, i int, start time.Time, err error) {
	end := time.Now()
	if tag == e.d.source && !networkFailure(err) {
		return
	}
	e.m.mu.Lock()
	defer e.m.mu.Unlock()
	a := e.m.trace.current
	if a == nil || e.m.active != e.d || a.round == 0 {
		return
	}
	target := slices.Index(e.m.policy.Targets, e.pair[i]) + 1
	if target == 0 {
		return
	}
	p := probeResult{Tag: tag, Round: a.round, Target: target, StartMs: start.Sub(a.start).Milliseconds(), EndMs: end.Sub(a.start).Milliseconds()}
	if tag == e.d.source {
		p.Result = "networkFailure"
		a.rows[a.round-1][i] = p
		return
	}
	if err == nil && a.round == 2 {
		for j, r := range e.reserves {
			if r.Tag == tag {
				p.Result = "success"
				a.rows[2+j][i] = p
				return
			}
		}
	}
}

func (t *monitorTrace) pin(source string, decision Decision, now time.Time) {
	t.decision(decision.Reason)
	t.DecisionUnixMs = now.UnixMilli()
	a := t.current
	if decision.Reason != partialFailure || a == nil {
		return
	}
	for _, winner := range a.rows[2:] {
		if winner[0].Tag != decision.Tag || winner[1].Tag != decision.Tag {
			continue
		}
		if winner[0].Target == winner[1].Target {
			return
		}
		for i, probe := range winner {
			for _, row := range a.rows[:2] {
				if row[i].Tag != source || row[i].Target != probe.Target {
					return
				}
			}
		}
		// pinLocked advances the generation under the same lock.
		t.PartialProof = &partialProof{
			Episode: t.episodes, Generation: t.Generation + 1, Switches: t.Switches,
			Source: source, Winner: decision.Tag, EpisodeUnixMs: a.start.UnixMilli(),
			DecisionUnixMs: now.UnixMilli(), DecisionMs: now.Sub(a.start).Milliseconds(),
			Probes: [6]probeResult{a.rows[0][0], a.rows[0][1], a.rows[1][0], a.rows[1][1], winner[0], winner[1]},
		}
		return
	}
}
