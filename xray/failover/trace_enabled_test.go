//go:build failover_testtrace

package failover

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAutoFailoverDecisionTrace(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.fail("A")
		tr := f.Trace()
		require.Equal(t, "B", tr.Tag)
		require.Equal(t, "B", tr.Pin)
		require.Equal(t, "full", tr.Reason)
		require.Equal(t, time.Now().UnixMilli(), tr.DecisionUnixMs)
		require.Equal(t, uint64(1), tr.Switches)
		require.Equal(t, uint64(f.requests.Load()), tr.Probes)
		require.Zero(t, tr.Running)
		f.Update(Policy{V: 1}, true, 1)
		require.Empty(t, f.Trace().Pin)
		require.Equal(t, "A", f.Pick("A"))
	})
}

func TestTraceRecovery(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.fail("A")
		round := func(ok bool, delay time.Duration) Trace {
			f.healthy["A"] = ok
			time.Sleep(delay)
			f.traffic("B")
			return f.Trace()
		}
		one := round(true, 30*time.Second)
		require.Equal(t, 1, one.RecoverySuccesses)
		require.Equal(t, time.Now().UnixMilli(), one.RecoveryFirstUnixMs)
		require.Zero(t, one.RecoverySecondUnixMs)
		failed := round(false, 30*time.Second)
		require.Zero(t, failed.RecoverySuccesses)
		require.Zero(t, failed.RecoveryFirstUnixMs)
		first := round(true, time.Minute)
		both := round(true, 2*time.Minute)
		require.Equal(t, "recovered", both.Reason)
		require.Equal(t, 2, both.RecoverySuccesses)
		require.Equal(t, first.RecoveryFirstUnixMs, both.RecoveryFirstUnixMs)
		require.Equal(t, time.Now().UnixMilli(), both.RecoverySecondUnixMs)
		require.Equal(t, both.RecoverySecondUnixMs, both.DecisionUnixMs)
		f.healthy["A"] = false
		f.fail("A")
		next := f.Trace()
		require.Equal(t, "B", next.Pin)
		require.Zero(t, next.RecoverySuccesses)
		require.Zero(t, next.RecoveryFirstUnixMs)
		require.Zero(t, next.RecoverySecondUnixMs)
	})
}

func TestTraceAdmission(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
			time.Sleep(time.Second)
			return 0, io.EOF
		}
		f.fail("A")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		tr := f.Trace()
		require.Equal(t, "unconfirmed", tr.Reason)
		require.Equal(t, 3, tr.PeakRunning)
		require.Zero(t, tr.Running)
		require.Equal(t, tr.DecisionUnixMs, tr.BackoffStartUnixMs)
		require.Equal(t, f.retry["A"].at.Sub(time.UnixMilli(tr.BackoffStartUnixMs)).Milliseconds(), tr.BackoffMs)
		require.GreaterOrEqual(t, tr.BackoffMs, int64(30_000))
		require.Less(t, tr.BackoffMs, int64(33_000))
		f.stall("A")
		denied := f.Trace()
		require.Equal(t, "backoff", denied.Reason)
		require.Equal(t, tr.BackoffStartUnixMs, denied.BackoffStartUnixMs)
		require.Equal(t, tr.BackoffMs, denied.BackoffMs)
		require.Equal(t, tr.Probes, denied.Probes)
	})
}

func TestTraceRecoveryAdmission(t *testing.T) {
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
		require.Equal(t, partialFailure, f.Trace().Reason)
		// The partial episode can already peak at three. Measure recovery separately.
		require.LessOrEqual(t, f.Trace().PeakRunning, 3)
		f.mu.Lock()
		f.trace.PeakRunning = 0
		f.mu.Unlock()
		time.Sleep(30 * time.Second)
		f.traffic("B")
		require.Equal(t, 3, f.Trace().PeakRunning)
	})
}
