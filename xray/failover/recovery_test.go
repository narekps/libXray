package failover

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRecoveryRequiresActivity(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.fail("A")
		f.healthy["A"] = true
		before := f.requests.Load()
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		require.Equal(t, before, f.requests.Load())
		require.Equal(t, "B", f.Pick("A"))
		f.traffic("B")
		require.Equal(t, []string{"A"}, f.recorded())
		time.Sleep(29 * time.Second)
		f.traffic("B")
		require.Equal(t, "B", f.Pick("A"))
		time.Sleep(time.Second)
		synctest.Wait()
		require.Equal(t, []string{"A", "A"}, f.recorded())
		require.Equal(t, "A", f.Pick("A"))
	})
}

func TestRecoveryRetry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.fail("A")
		f.samples["A"] = time.Now().Add(time.Second)
		before := f.requests.Load()
		for i, delay := range []int{30, 30, 60, 120, 300, 300} {
			f.healthy["A"] = i == 0 || i >= 4
			time.Sleep(time.Duration(delay)*time.Second - time.Millisecond)
			f.traffic("B")
			require.Equal(t, before+int32(i), f.requests.Load())
			require.Equal(t, "B", f.Pick("A"))
			time.Sleep(time.Millisecond)
			synctest.Wait()
			require.Equal(t, before+int32(i+1), f.requests.Load())
		}
		require.Equal(t, []string{"A", "A", "A"}, f.recorded())
		require.Equal(t, "A", f.Pick("A"))
	})
}

func TestPartialRecovery(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.healthy["A"] = true
		var x, y atomic.Int32
		failed := true
		f.probes.verify = func(ctx context.Context, tag string, target Target) error {
			if tag == "A" {
				if target.Exit == "x" {
					x.Add(1)
				} else {
					y.Add(1)
				}
				if failed && (target.Exit == "y" || x.Load() <= 2) {
					return io.EOF
				}
			}
			return nil
		}
		f.fail("A")
		require.Equal(t, "B", f.Pick("A"))
		require.Equal(t, int32(2), x.Load())
		require.Equal(t, int32(2), y.Load())
		p := f.policy
		p.Targets = p.Targets[:1]
		f.Update(p, true, 1)
		time.Sleep(2 * time.Minute)
		f.traffic("B")
		require.Equal(t, "B", f.Pick("A"))
		require.Empty(t, f.recorded())
		f.Update(f.policy, true, 1)
		time.Sleep(30 * time.Second)
		f.traffic("B")
		require.Empty(t, f.recorded(), "failed independent checks")
		failed = false
		for _, delay := range []int{30, 60} {
			require.Equal(t, "B", f.Pick("A"))
			time.Sleep(time.Duration(delay) * time.Second)
			f.traffic("B")
		}
		require.Equal(t, int32(5), x.Load())
		require.Equal(t, int32(5), y.Load())
		require.Equal(t, []string{"A", "A"}, f.recorded())
		require.Equal(t, "A", f.Pick("A"))
	})
}

func TestRecoveryCanceled(t *testing.T) {
	t.Parallel()
	for _, cascade := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			f := setupMonitor(t)
			f.fail("A")
			require.Equal(t, "B", f.Pick("A"))
			var canceled atomic.Bool
			normal := f.probes.measure
			f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
				if tag != "A" {
					return normal(ctx, tag)
				}
				<-ctx.Done()
				canceled.Store(true)
				return time.Second, nil
			}
			time.Sleep(30 * time.Second)
			f.traffic("B")
			if cascade {
				f.healthy["B"] = false
				f.fail("B")
				require.Equal(t, "C", f.Pick("A"))
			} else {
				f.Update(f.policy, true, 2)
				synctest.Wait()
				require.Equal(t, "A", f.Pick("A"))
			}
			require.True(t, canceled.Load())
			require.Empty(t, f.recorded())
		})
	}
}

func TestRecoveryTargetIdentity(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.healthy["A"] = true
		p := f.policy
		p.Targets = append([]Target{{Exit: "three", Group: "other"}}, p.Targets...)
		f.Update(p, true, 1)
		f.probes.verify = func(ctx context.Context, tag string, target Target) error {
			if target.Exit == "three" {
				t.Error("the second reserve cannot become a recovery target")
			}
			if tag == "A" && !f.healthy["C"] {
				return io.EOF
			}
			return nil
		}
		f.healthy["C"] = false
		f.fail("A")
		require.Equal(t, "B", f.Pick("A"))
		f.healthy["C"] = true
		for range 2 {
			time.Sleep(30 * time.Second)
			f.traffic("B")
		}
		require.Equal(t, "A", f.Pick("A"))
	})
}

func TestRecoverySourceRemoved(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.fail("A")
		require.Equal(t, "B", f.Pick("C"))
		before := f.requests.Load()
		f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
			f.requests.Add(1)
			f.mu.Lock()
			f.live = []string{"B", "C"}
			f.mu.Unlock()
			return time.Second, nil
		}
		time.Sleep(30 * time.Second)
		f.traffic("B")
		require.Equal(t, before+1, f.requests.Load(), "removed source must not trigger a retry loop")
		require.Empty(t, f.recorded())
		f.samples["C"] = time.Now()
		require.Equal(t, "C", f.Pick("C"))
	})
}

func TestFreshSelectionSurvivesUpdate(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.fail("A")
		f.healthy["A"] = true
		for range 2 {
			time.Sleep(30 * time.Second)
			f.traffic("B")
		}
		p := f.policy
		p.Targets = nil
		f.Update(p, true, 1)
		require.Equal(t, "A", f.Pick("C"), "a policy update must not make a stale sample fresh")
	})
}
