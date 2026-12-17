package failover

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/session"
)

type monitorFixture struct {
	*Monitor
	policy   Policy
	live     []string
	healthy  map[string]bool
	samples  map[string]time.Time
	records  []string
	requests atomic.Int32
	id       atomic.Uint64
}

func (f *monitorFixture) RecordMeasurement(tag string, elapsed time.Duration, at time.Time) {
	if elapsed > 0 {
		f.samples[tag] = at
		f.records = append(f.records, tag)
	}
}

func (f *monitorFixture) recorded() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.records...)
}

func (f *monitorFixture) LastSuccess(tag string) time.Time { return f.samples[tag] }

func setupMonitor(t *testing.T) *monitorFixture {
	p := testPolicy()
	p.Paths = append(p.Paths, Path{Tag: "C", Exit: "three"})
	p.Targets = []Target{{Exit: "x", Group: "red"}, {Exit: "y", Group: "green"}}
	f := &monitorFixture{policy: p, live: []string{"A", "B", "C"}, healthy: map[string]bool{"B": true, "C": true}, samples: map[string]time.Time{}}
	probes := probeSet{router: ranking{"A", "B", "C"}, balancer: "pool", measure: func(ctx context.Context, tag string) (time.Duration, error) {
		f.requests.Add(1)
		if !f.healthy[tag] {
			return 0, io.EOF
		}
		return time.Second, nil
	}}
	f.Monitor = newMonitor(probes, func() uint64 { return f.id.Load() }, func(string) []string { return f.live }, f)
	f.Update(p, true, 1)
	t.Cleanup(f.Close)
	return f
}

func (f *monitorFixture) send(tag string) {
	emit(f.Monitor, f.id.Add(1), tag, session.FlowSent)
}

func (f *monitorFixture) traffic(tag string) {
	f.send(tag)
	emit(f.Monitor, f.id.Load(), tag, session.FlowFirstReply)
	synctest.Wait()
}

func (f *monitorFixture) stall(tag string) {
	f.Pick(tag)
	for range 3 {
		f.send(tag)
	}
	time.Sleep(1800 * time.Millisecond)
	synctest.Wait()
}

func (f *monitorFixture) fail(tag string) {
	f.stall(tag)
	time.Sleep(4 * time.Second)
	synctest.Wait()
}

func (f *monitorFixture) running() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.budget.running
}

func TestPartialOverlap(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		last error
		want string
	}{
		{"four failures", io.EOF, "B"},
		{"late source success", nil, "A"},
		{"local error", errors.New("configuration"), "A"},
		{"canceled probe", context.Canceled, "A"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				f.healthy["A"] = true
				var source, reserve atomic.Int32
				third, fourth := make(chan struct{}), make(chan struct{})
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					if tag != "A" {
						if tag != "B" {
							t.Errorf("unexpected fallback %s", tag)
						}
						reserve.Add(1)
						return nil
					}
					if source.Add(1) <= 2 {
						return io.EOF
					}
					wait, outcome := third, io.EOF
					if target.Exit == "y" {
						wait, outcome = fourth, tc.last
					}
					select {
					case <-wait:
						return outcome
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				f.fail("A")
				require.Equal(t, int32(4), source.Load())
				require.Equal(t, int32(2), reserve.Load(), "verify both targets while the source is pending")
				require.Equal(t, "A", f.Pick("A"))
				close(third)
				synctest.Wait()
				require.Equal(t, "A", f.Pick("A"), "three failures are insufficient")
				close(fourth)
				synctest.Wait()
				require.Equal(t, tc.want, f.Pick("A"))
				require.Zero(t, f.running())
			})
		})
	}
}

func TestPartialSlowReserve(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"fallback", "budget", "source success", "progress", "offline"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				f.healthy["A"] = true
				var source, first, second, canceled atomic.Int32
				unblock := make(chan struct{})
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					switch tag {
					case "A":
						if source.Add(1) <= 2 {
							return io.EOF
						}
						select {
						case <-unblock:
							if mode == "source success" {
								return nil
							}
							return io.EOF
						case <-ctx.Done():
							return ctx.Err()
						}
					case "B":
						if first.Add(1) == 1 {
							<-ctx.Done()
							if ctx.Err() == context.Canceled {
								canceled.Add(1)
							}
							return ctx.Err()
						}
					case "C":
						second.Add(1)
					}
					return nil
				}
				f.stall("A")
				if mode == "budget" {
					// Leave exactly three requests for the overlapping round.
					f.mu.Lock()
					used := len(f.budget.requests)
					f.mu.Unlock()
					f.fillBudget(t, 19-used)
				}
				time.Sleep(4 * time.Second)
				synctest.Wait()
				require.Equal(t, int32(4), source.Load())
				require.Equal(t, int32(1), first.Load(), "reserve occupies only the third slot")
				require.Equal(t, 3, f.running())
				switch mode {
				case "progress":
					f.traffic("A")
				case "offline":
					f.Update(f.policy, false, 2)
				default:
					close(unblock)
				}
				synctest.Wait()
				require.Equal(t, "A", f.Pick("A"))
				if mode == "fallback" {
					require.Equal(t, int32(2), first.Load(), "use a freed source slot before the slow probe finishes")
					require.Equal(t, 1, f.running())
					time.Sleep(5 * time.Second)
					synctest.Wait()
					require.Equal(t, int32(2), second.Load())
					require.Equal(t, "C", f.Pick("A"))
				} else {
					require.Equal(t, int32(1), canceled.Load())
					require.Zero(t, second.Load())
				}
				require.Zero(t, f.running())
				if mode == "budget" {
					require.Len(t, f.budget.requests, 22)
				} else {
					require.LessOrEqual(t, len(f.budget.requests), 11)
				}
			})
		})
	}
}

func TestCascadeAndRecovery(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.fail("A")
		require.Equal(t, "B", f.Pick("A"))
		f.healthy["A"] = true
		time.Sleep(30 * time.Second)
		f.traffic("B")
		require.Equal(t, []string{"A"}, f.recorded())
		time.Sleep(29 * time.Second)
		f.traffic("B")
		require.Equal(t, "B", f.Pick("A"), "hold at 59 seconds")
		time.Sleep(time.Second)
		synctest.Wait()
		require.Equal(t, []string{"A", "A"}, f.recorded())
		require.Equal(t, "A", f.Pick("A"))
		require.NotEqual(t, "C", f.Pick("C"), "stale native sample")
		f.samples["C"] = time.Now()
		require.Equal(t, "C", f.Pick("C"), "fresh native choice")
	})
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.fail("A")
		require.Equal(t, "B", f.Pick("A"))
		time.Sleep(12 * time.Second)
		f.healthy["B"] = false
		f.healthy["A"] = true
		f.fail("B")
		require.Equal(t, "C", f.Pick("A"), "skip quarantined A even when ranked first")
		f.healthy["C"] = false
		before := f.requests.Load()
		f.fail("C")
		require.Equal(t, before, f.requests.Load(), "no third episode")
		require.Equal(t, "C", f.Pick("A"))
		for range 2 {
			time.Sleep(30 * time.Second)
			f.traffic("C")
		}
		require.Equal(t, "C", f.Pick("A"), "A's recovery cannot clear B's hold")
		require.LessOrEqual(t, f.requests.Load(), int32(22))
	})
}

func TestMonitorInvalidation(t *testing.T) {
	t.Parallel()
	for _, why := range []string{"network", "epoch", "progress", "choice", "candidate", "off", "close"} {
		t.Run(why, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				f.stall("A")
				require.Positive(t, f.requests.Load())
				switch why {
				case "network":
					f.Update(f.policy, false, 1)
				case "epoch":
					f.Update(f.policy, true, 2)
				case "progress":
					f.traffic("A")
				case "choice":
					f.Pick("C")
				case "candidate":
					f.mu.Lock()
					f.live = []string{"A", "C"}
					f.mu.Unlock()
				case "off":
					f.Update(Policy{}, true, 1)
				case "close":
					f.Close()
					f.Update(f.policy, true, 1)
				}
				time.Sleep(5 * time.Second)
				synctest.Wait()
				f.live = []string{"A", "B", "C"}
				require.Equal(t, "A", f.Pick("A"))
				if why != "candidate" {
					require.Equal(t, int32(2), f.requests.Load(), "canceled confirmation")
				}
			})
		})
	}
}

func TestMissingTag(t *testing.T) {
	t.Parallel()
	for _, gone := range []string{"A", "B"} {
		synctest.Test(t, func(t *testing.T) {
			f := setupMonitor(t)
			f.fail("A")
			require.Equal(t, "B", f.Pick("C"))
			time.Sleep(time.Nanosecond)
			f.samples["C"] = time.Now()
			f.live = []string{"C"}
			if gone == "A" {
				f.live = append(f.live, "B")
			} else {
				f.live = append(f.live, "A")
			}
			require.Equal(t, "C", f.Pick("C"))
			f.live = []string{"A", "B", "C"}
			require.Equal(t, "C", f.Pick("C"))
		})
	}
}

func TestSelectionWithoutFreshRanking(t *testing.T) {
	t.Parallel()
	t.Run("stale", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := setupMonitor(t)
			f.samples["C"] = time.Now()
			f.fail("A")
			require.Equal(t, "B", f.Pick("A"))
			f.healthy["A"] = true
			for range 2 {
				time.Sleep(30 * time.Second)
				f.traffic("B")
			}
			f.probes.router = ranking{"C"}
			require.Equal(t, "B", f.Pick("C"), "do not accept an observation older than the switch")
			require.Equal(t, "B", f.Pick(""), "an empty result would delegate to the core fallback")
			f.samples["C"] = time.Now()
			require.Equal(t, "C", f.Pick("C"), "fresh selection ends the fallback")
			f.Update(Policy{}, false, 1)
			require.Empty(t, f.Pick(""))
		})
	})
	t.Run("cascade", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := setupMonitor(t)
			f.fail("A")
			require.Equal(t, "B", f.Pick("A"))
			f.healthy["B"] = false
			f.fail("B")
			require.Equal(t, "C", f.Pick("A"))
			f.healthy["B"] = true
			for range 2 {
				time.Sleep(30 * time.Second)
				f.traffic("C")
			}
			require.Equal(t, []string{"B", "B"}, f.recorded())
			f.probes.router = ranking{"A"}
			f.samples["A"] = time.Now()
			require.Equal(t, "C", f.Pick("A"), "an ordinary success cannot clear A's quarantine")
			f.probes.router = ranking{}
			require.Equal(t, "C", f.Pick(""))
			f.Update(f.policy, true, 1)
			require.Equal(t, "C", f.Pick("A"), "the fallback survives policy refresh")
			f.live = []string{"A", "B"}
			require.Equal(t, "B", f.Pick("A"), "use the recovered path if the last winner disappears")
			f.live = []string{"A", "B", "C"}
			f.probes.router = ranking{"A", "B"}
			require.Equal(t, "B", f.Pick("A"), "a qualified fresh candidate takes precedence")
		})
	})
}

func TestCascadeSourceDisappears(t *testing.T) {
	t.Parallel()
	for _, at := range []string{"pick", "update", "recovery"} {
		t.Run(at, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				p := f.policy
				p.Paths = append(p.Paths, Path{Tag: "D", Exit: "four"})
				f.live = append(f.live, "D")
				f.Update(p, true, 1)
				f.fail("A")
				require.Equal(t, "B", f.Pick("A"))
				f.samples["D"] = time.Now()
				f.healthy["B"] = false
				f.fail("B")
				require.Equal(t, "C", f.Pick("A"))
				time.Sleep(time.Nanosecond)
				f.probes.router = ranking{"A"}
				f.samples["A"] = time.Now() // still quarantined
				switch at {
				case "pick":
					f.live = []string{"A", "C", "D"}
				case "update":
					p.Paths = []Path{p.Paths[0], p.Paths[2], p.Paths[3]}
					f.Update(p, true, 1)
				case "recovery":
					original := f.probes.measure
					f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
						if tag == "B" {
							f.mu.Lock()
							f.live = []string{"A", "C", "D"}
							f.mu.Unlock()
							return time.Second, nil
						}
						return original(ctx, tag)
					}
					time.Sleep(30 * time.Second)
					f.traffic("C")
					require.Empty(t, f.recorded())
				}
				require.Equal(t, "C", f.Pick("A"), "a missing source cannot clear the previous quarantine")
				require.Equal(t, "C", f.Pick("D"), "the previous generation's sample is stale")
				require.Equal(t, "C", f.Pick(""), "keep the verified winner when the strategy is empty")
				f.samples["D"] = time.Now()
				require.Equal(t, "D", f.Pick("D"), "fresh native choice must not remain pinned")
				f.Update(p, true, 2)
				require.Equal(t, "A", f.Pick("A"), "new network must forget the winner")
			})
		})
	}
}
