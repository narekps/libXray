//go:build failover_testtrace

package failover

import (
	"context"
	"encoding/json"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAttemptHistory(t *testing.T) {
	t.Parallel()
	t.Run("failed and next generation", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			f := setupMonitor(t)
			render := func() string {
				b, err := json.Marshal(f.Trace())
				require.NoError(t, err)
				return string(b)
			}
			require.NotContains(t, render(), "attemptHistory")
			f.healthy["B"], f.healthy["C"] = false, false
			f.fail("A")
			require.Contains(t, render(), `"attemptHistory":{"last":{"episode":1,"generation":1,"overflow":false,"events":[`)
			require.Contains(t, render(), `"kind":"finish","tag":"","rank":0,"target":0,"result":"unconfirmed","running":0`)
			before := f.Trace()
			last := before.AttemptHistory.Last
			require.Nil(t, before.AttemptHistory.Current)
			require.Equal(t, "unconfirmed", last.Events[len(last.Events)-1].Result)
			time.Sleep(34 * time.Second)
			f.Update(f.policy, true, 2)
			f.stall("A")
			h := f.Trace().AttemptHistory
			require.Equal(t, last, h.Last)
			require.Equal(t, uint64(2), h.Current.Episode)
			require.Equal(t, uint64(2), h.Current.Generation)
			require.NotEqual(t, h.Current.Episode, h.Last.Episode)
			h.Current.Events[0].Kind = "edited"
			h.Last.Events[0].Kind = "edited"
			copy := f.Trace().AttemptHistory
			require.NotEqual(t, "edited", copy.Current.Events[0].Kind)
			require.Equal(t, last, copy.Last)
			f.Update(f.policy, false, 3)
			synctest.Wait()
			after := f.Trace().AttemptHistory
			require.Nil(t, after.Current)
			require.Equal(t, uint64(2), after.Last.Generation)
			require.Equal(t, "canceled", after.Last.Events[len(after.Last.Events)-1].Result)
			require.Equal(t, uint64(1), last.Episode)
		})
	})
	t.Run("overflow", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			m := &Monitor{active: &detection{source: "A"}}
			m.beginAttemptLocked(time.Now())
			e := episode{m: m, d: m.active}
			for range 128 {
				e.traceEvent("getEnd", "A", -1, "success")
			}
			snapshot := m.Trace().AttemptHistory.Current
			require.Len(t, snapshot.Events, 128)
			require.False(t, snapshot.Overflow)
			e.traceEvent("getEnd", "A", -1, "success")
			overflow := m.Trace().AttemptHistory.Current
			require.True(t, overflow.Overflow)
			require.Equal(t, snapshot.Events, overflow.Events)
			require.False(t, snapshot.Overflow)
		})
	})
	t.Run("late cancellation", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			f := setupMonitor(t)
			f.healthy["A"] = true
			release := make(chan struct{})
			f.probes.verify = func(ctx context.Context, tag string, target Target) error {
				if tag == "A" {
					<-release
					return ctx.Err()
				}
				return io.EOF
			}
			f.stall("A")
			require.Equal(t, 2, f.running())
			f.Pick("B")
			f.traffic("B")
			f.stall("B")
			h := f.Trace().AttemptHistory
			require.Equal(t, uint64(2), h.Current.Episode)
			require.Empty(t, h.Current.Events)
			require.Equal(t, uint64(1), h.Last.Episode)
			cancel := h.Last.Events[len(h.Last.Events)-1]
			require.Equal(t, "cancel", cancel.Kind)
			require.Equal(t, 2, cancel.Running)
			close(release)
			synctest.Wait()
			after := f.Trace().AttemptHistory
			require.NotNil(t, after.Current, "late completion must leave the next episode active")
			require.Equal(t, uint64(2), after.Current.Episode)
			for _, event := range after.Current.Events {
				require.False(t, event.Tag == "A" && event.Kind == "probeEnd")
			}
			finish := after.Last.Events[len(after.Last.Events)-1]
			require.Equal(t, "finish", finish.Kind)
			require.Equal(t, "canceled", finish.Result)
			require.Equal(t, 0, finish.Running)
			require.Equal(t, cancel.Seq+4, finish.Seq)
			require.Equal(t, cancel, h.Last.Events[len(h.Last.Events)-1])
		})
	})
	t.Run("best and slot order", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			f := setupMonitor(t)
			f.policy.Targets = append([]Target{{Exit: "one", IP: "192.0.2.1", SPKI: "private"}}, f.policy.Targets...)
			f.Update(f.policy, true, 1)
			f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
				switch tag {
				case "B":
					return 0, io.EOF
				case "A":
					time.Sleep(time.Second)
				}
				return time.Second, nil
			}
			f.probes.verify = func(ctx context.Context, tag string, target Target) error {
				switch tag {
				case "A":
					time.Sleep(time.Second)
					return io.EOF
				case "C":
					time.Sleep(2 * time.Second)
					return io.EOF
				}
				return nil
			}
			f.stall("A")
			time.Sleep(10 * time.Second)
			synctest.Wait()
			tr := f.Trace()
			require.Equal(t, "B", tr.Pin)
			require.NotNil(t, tr.PartialProof)
			require.Equal(t, "B", tr.PartialProof.Winner)
			for _, probe := range tr.PartialProof.Probes[4:] {
				require.Equal(t, "B", probe.Tag)
			}
			h := tr.AttemptHistory.Last
			require.Equal(t, tr.Generation-1, h.Generation)
			b, err := json.Marshal(h)
			require.NoError(t, err)
			require.NotContains(t, string(b), "192.0.2.1")
			require.NotContains(t, string(b), "private")
			var prev int64
			counts := map[string]int{}
			var get, best, slot, start, pending, next attemptEvent
			for i, event := range h.Events {
				require.Equal(t, i+1, event.Seq)
				require.GreaterOrEqual(t, event.Ms, prev)
				require.LessOrEqual(t, event.Running, 3)
				prev = event.Ms
				counts[event.Kind]++
				switch {
				case event.Kind == "getEnd" && event.Tag == "C":
					get = event
				case event.Kind == "best":
					best = event
				case event.Kind == "wait" && event.Tag == "C":
					slot = event
				case event.Kind == "probeStart" && event.Tag == "C" && event.Target == 3:
					start = event
				case event.Kind == "wait" && event.Tag == "B":
					pending = event
				case event.Kind == "pairStart" && event.Tag == "B":
					next = event
				}
			}
			require.Equal(t, "success", get.Result)
			require.Equal(t, 2, get.Rank)
			require.Equal(t, "C", best.Tag)
			require.Equal(t, 2, best.Rank)
			require.Less(t, get.Seq, best.Seq)
			require.Less(t, best.Seq, slot.Seq)
			require.Equal(t, 3, slot.Running)
			require.Equal(t, 3, slot.Target)
			require.Equal(t, 2, slot.Rank)
			require.Equal(t, 2, start.Rank)
			require.Equal(t, 1, pending.Rank)
			require.Equal(t, 1, next.Rank)
			require.Equal(t, "slot", slot.Result)
			require.Equal(t, int64(1000), start.Ms-slot.Ms)
			require.Equal(t, "pair", pending.Result)
			require.Less(t, start.Seq, pending.Seq)
			require.Less(t, pending.Seq, next.Seq)
			require.Equal(t, int64(2000), next.Ms-pending.Ms)
			require.Equal(t, 4, counts["pairStart"])
			require.Equal(t, 4, counts["pairEnd"])
			require.Equal(t, 8, counts["probeStart"])
			require.Equal(t, 8, counts["probeEnd"])
			require.Equal(t, partialFailure, h.Events[len(h.Events)-1].Result)
		})
	})
}
