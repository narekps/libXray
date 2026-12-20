//go:build failover_testtrace

package failover

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func proofJSON(t *testing.T, tr Trace) map[string]any {
	t.Helper()
	data, err := json.Marshal(tr)
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(data, &fields))
	value, ok := fields["partialProof"]
	if !ok {
		return nil
	}
	require.IsType(t, map[string]any{}, value)
	return value.(map[string]any)
}

func TestPartialProof(t *testing.T) {
	t.Parallel()
	for _, winner := range []string{"B", "C"} {
		t.Run(winner, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				f.policy.Targets = []Target{
					{Exit: "one", Group: "skip"},
					{Exit: "x", Group: "red", IP: "192.0.2.1", SPKI: "private"},
					{Exit: "z", Group: "red"},
					{Exit: "y", Group: "green", IP: "192.0.2.2"},
				}
				f.Update(f.policy, true, 1)
				f.healthy["A"] = true
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					if tag == "A" {
						if target.Exit == "x" {
							time.Sleep(30 * time.Millisecond)
							return io.EOF
						}
						<-ctx.Done()
						return ctx.Err()
					}
					time.Sleep(100 * time.Millisecond)
					if tag == "B" && winner == "C" && target.Exit == "y" {
						return io.EOF
					}
					return nil
				}
				base := f.Trace()
				f.stall("A")
				at := time.Now()
				time.Sleep(12 * time.Second)
				synctest.Wait()
				require.Nil(t, proofJSON(t, f.Trace()), "do not expose an incomplete source pair")
				time.Sleep(500 * time.Millisecond)
				synctest.Wait()
				tr := f.Trace()
				require.Equal(t, winner, tr.Pin)
				require.Equal(t, base.Generation+1, tr.Generation)
				first, second := 5500, 5530
				if winner == "C" {
					first, second = 5630, 5630
				}
				probe := func(tag string, r, id, start, end int, result string) map[string]any {
					return map[string]any{"tag": tag, "round": float64(r), "target": float64(id), "startMs": float64(start), "endMs": float64(end), "result": result}
				}
				want := map[string]any{
					"episode": 1.0, "generation": float64(tr.Generation), "switches": 1.0,
					"source": "A", "winner": winner, "episodeUnixMs": float64(at.UnixMilli()),
					"decisionUnixMs": float64(tr.DecisionUnixMs), "decisionMs": 12500.0,
					"probes": []any{
						probe("A", 1, 2, 0, 30, "networkFailure"), probe("A", 1, 4, 0, 5500, "networkFailure"),
						probe("A", 2, 2, 5500, 5530, "networkFailure"), probe("A", 2, 4, 5500, 12500, "networkFailure"),
						probe(winner, 2, 2, first, first+100, "success"), probe(winner, 2, 4, second, second+100, "success"),
					},
				}
				require.Equal(t, want, proofJSON(t, tr))
				f.Update(f.policy, true, 2)
				require.Nil(t, proofJSON(t, f.Trace()))
				require.Equal(t, want, proofJSON(t, tr), "previous snapshots must not change")
			})
		})
	}
}

func TestPartialProofCancellation(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"progress", "epoch", "invalid", "budget", "selector"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				f.healthy["A"] = true
				if mode == "budget" {
					// Even if the source cancels the reserve GET before
					// admission, one GET plus all six probes must not fit.
					f.fillBudget(t, 16)
				}
				unblock := make(chan struct{})
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					if tag == "A" {
						if mode == "invalid" {
							return errors.New("not a network error")
						}
						return io.EOF
					}
					<-unblock
					return nil
				}
				f.fail("A")
				switch mode {
				case "epoch":
					f.Update(f.policy, true, 2)
				case "progress":
					f.traffic("A")
				case "selector":
					f.live = []string{"A"}
				}
				close(unblock)
				synctest.Wait()
				require.Empty(t, f.Trace().Pin)
				require.Nil(t, proofJSON(t, f.Trace()))
				require.Zero(t, f.running())
			})
		})
	}
}

func TestPartialProofLateEpisode(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.healthy["A"] = true
		release := make(chan struct{})
		f.probes.verify = func(ctx context.Context, tag string, target Target) error {
			if tag == "A" {
				<-release
				return io.EOF
			}
			if tag == "B" {
				return io.EOF
			}
			return nil
		}
		f.stall("A")
		require.Equal(t, 2, f.running())
		// A fresh native choice admits a second episode before the
		// first one's canceled workers report their network errors.
		require.Equal(t, "B", f.Pick("B"))
		f.traffic("B")
		f.stall("B")
		at := time.Now()
		time.Sleep(time.Second)
		close(release)
		time.Sleep(4 * time.Second)
		synctest.Wait()
		tr := f.Trace()
		p := proofJSON(t, tr)
		require.Equal(t, "C", tr.Pin)
		require.Equal(t, 2.0, p["episode"])
		require.Equal(t, 1.0, p["switches"])
		require.Equal(t, float64(at.UnixMilli()), p["episodeUnixMs"])
		require.Equal(t, "B", p["source"])
		require.Equal(t, "C", p["winner"])
		require.Equal(t, 5000.0, p["decisionMs"])
		for _, row := range p["probes"].([]any) {
			probe := row.(map[string]any)
			require.NotEqual(t, "A", probe["tag"])
			require.GreaterOrEqual(t, probe["startMs"], 1000.0)
		}
	})
}

// A reported decision alone must never manufacture a proof, even if
// production admission or verification were to regress independently.
func TestPartialProofRequiresResults(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"missing", "canceled", "unknown", "split", "retry"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			m := &Monitor{active: &detection{source: "A"}}
			m.policy.Targets = []Target{{Exit: "x"}, {Exit: "y"}}
			e := episode{m: m, d: m.active, pair: m.policy.Targets, reserves: []Path{{Tag: "B"}, {Tag: "C"}}}
			start := time.Now()
			m.trace.admit(start)
			e.traceRound(1)
			if mode == "retry" {
				e.traceProbe("A", 1, start, io.EOF)
				e.traceRound(1)
			}
			e.traceProbe("A", 0, start, io.EOF)
			switch mode {
			case "canceled":
				e.traceProbe("A", 1, start, context.Canceled)
			case "unknown":
				e.traceProbe("A", 1, start, errors.New("invalid configuration"))
			case "split":
				e.traceProbe("A", 1, start, io.EOF)
			}
			e.traceRound(2)
			for i := range 2 {
				e.traceProbe("A", i, start, io.EOF)
			}
			e.traceProbe("B", 0, start, nil)
			if mode == "split" {
				e.traceProbe("C", 1, start, nil)
			} else {
				e.traceProbe("B", 1, start, nil)
			}
			m.trace.pin("A", Decision{"B", partialFailure}, time.Now())
			m.trace.reset()
			require.Nil(t, proofJSON(t, m.Trace()))
		})
	}
}

func TestPartialProofCascade(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"partial", "full", "progress"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				f.healthy["A"] = true
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					if tag == "A" {
						return io.EOF
					}
					return nil
				}
				f.fail("A")
				first := proofJSON(t, f.Trace())
				require.NotNil(t, first)
				f.healthy["B"] = mode != "full"
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					if tag == "B" {
						return io.EOF
					}
					return nil
				}
				f.stall("B")
				require.Equal(t, first, proofJSON(t, f.Trace()))
				if mode == "progress" {
					f.traffic("B")
				}
				time.Sleep(4 * time.Second)
				synctest.Wait()
				tr := f.Trace()
				got := proofJSON(t, tr)
				switch mode {
				case "partial":
					require.Equal(t, "C", tr.Pin)
					require.Equal(t, "C", got["winner"])
					require.Equal(t, "B", got["source"])
					require.Equal(t, 2.0, got["episode"])
					require.Equal(t, 2.0, got["switches"])
					require.Equal(t, float64(tr.Generation), got["generation"])
				case "full":
					require.Equal(t, "C", tr.Pin)
					require.Nil(t, got)
				case "progress":
					require.Equal(t, "progress", tr.Reason)
					require.Equal(t, first, got)
				}
			})
		})
	}
}
