package failover

import (
	"context"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/session"
)

func delayedResult(ctx context.Context, delay time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(delay):
		return nil
	}
}

func TestPartialReserveOrder(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		best string
		want string
	}{
		{"empty", "", "B"},
		{"unknown", "D", "B"},
		{"first", "B", "B"},
		{"only one", "C", "B"},
		{"same exit", "C", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				m := new(Monitor)
				ctx := episodeFixture(m, successful, func(_ context.Context, tag string, _ Target) error {
					if tag != "B" {
						t.Errorf("unexpected target probe via %s", tag)
					}
					if tc.name == "same exit" {
						return io.EOF // Even after B fails, C is ineligible.
					}
					return nil
				})
				emit(m, 4, "A", session.FlowFailed)
				paths := m.policy.Paths
				switch tc.name {
				case "only one":
					paths = paths[:2]
				case "same exit":
					paths[2].Exit = paths[0].Exit
				}
				e := episode{m: m, d: m.active, probes: m.probes, origin: paths[0], reserves: paths[1:], pair: m.policy.Targets}
				checks := targetChecks{episode: &e, slots: make(chan struct{}, maxConcurrent)}
				got := checks.reserve(ctx, measurement{tag: tc.best}, time.Time{}, nil)
				require.Equal(t, tc.want, got.tag)
			})
		})
	}

	for _, tc := range []struct {
		name  string
		order []string
		pin   string
	}{
		{"normal", []string{"C"}, "C"},
		{"slow", []string{"C"}, "C"},
		{"fallback", []string{"C", "B"}, "B"},
		{"split", []string{"C", "B"}, ""},
		{"late GET", []string{"B"}, "B"},
		{"cancel", []string{"C"}, ""},
		{"hedge", []string{"C", "B"}, ""},
		{"full", nil, "C"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				start := time.Now()
				slow := tc.name == "slow" || tc.name == "hedge"
				f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
					if tag == "B" || tag == "A" && tc.name == "full" {
						return 0, io.EOF
					}
					delay := 500 * time.Millisecond
					if tag == "A" {
						delay = time.Second
					} else if tc.name == "late GET" {
						delay = 2 * time.Second
					}
					if slow {
						delay += 2 * time.Second
					}
					return delay, delayedResult(ctx, delay)
				}
				var mu sync.Mutex
				var order []string
				var firstSource, fallback time.Duration
				calls := map[string]int{}
				limits := map[string]time.Duration{}
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					mu.Lock()
					key := tag + target.Exit
					calls[key]++
					if tag == "A" && firstSource == 0 {
						firstSource = time.Since(start)
					}
					if tag != "A" && target.Exit == "x" {
						order = append(order, tag)
						if tag == "B" {
							fallback = time.Since(start)
						}
					}
					deadline, _ := ctx.Deadline()
					limits[key] = time.Until(deadline)
					mu.Unlock()
					if tag == "A" {
						if slow {
							<-ctx.Done()
							return ctx.Err()
						}
						return io.EOF
					}
					switch tc.name {
					case "cancel", "hedge":
						if tc.name == "hedge" && key == "Cx" {
							return delayedResult(ctx, 6500*time.Millisecond)
						}
						<-ctx.Done()
						return ctx.Err()
					case "fallback", "split":
						// Leave Cx and (for split) By successful on different paths.
						if key == "Cy" || tc.name == "split" && key == "Bx" {
							time.Sleep(time.Millisecond)
							return io.EOF
						}
					}
					return nil
				}
				f.stall("A")
				if tc.name == "cancel" {
					time.Sleep(6 * time.Second)
					f.traffic("A")
				}
				time.Sleep(time.Until(start.Add(27 * time.Second)))
				synctest.Wait()
				require.Equal(t, tc.order, order)
				require.Equal(t, tc.pin, f.pin)
				require.Zero(t, f.running())
				require.LessOrEqual(t, f.admitted(), 11)
				if tc.name == "full" {
					require.Empty(t, calls)
					require.False(t, f.quarantine["A"].partial)
					return
				}
				require.Equal(t, 2, calls["Ax"])
				require.Equal(t, 2, calls["Ay"])
				if tc.pin != "" {
					q := f.quarantine["A"]
					require.NotNil(t, q)
					require.True(t, q.partial)
					require.Equal(t, f.policy.Paths[1:], q.reserves)
					require.Equal(t, 1, calls[tc.pin+"x"])
					require.Equal(t, 1, calls[tc.pin+"y"])
				}
				switch tc.name {
				case "normal", "fallback":
					require.Equal(t, 2500*time.Millisecond, limits["Cx"])
					if tc.name == "fallback" {
						require.Equal(t, 5*time.Second, limits["Bx"])
					}
				case "late GET":
					require.Equal(t, 2800*time.Millisecond, firstSource, "do not wait for C")
				case "hedge":
					require.Equal(t, 20*time.Second, fallback)
					require.Equal(t, 7*time.Second, limits["Cx"])
					require.Equal(t, 27*time.Second, fallback+limits["Bx"])
					require.Equal(t, 11, f.admitted())
				}
			})
		})
	}
}

func TestSlowPartialTargets(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{
		"source", "reserve", "fast", "failed GET", "healthy", "fallback", "late fallback",
		"first wins", "split", "deadline", "budget", "progress", "offline", "source veto", "healthy source", "reordered", "early failure",
	} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				if mode == "budget" {
					f.fillBudget(t, 12)
				} else {
					f.fillBudget(t, 11)
				}
				start := time.Now()
				f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
					delay := 3 * time.Second
					if tag == "A" {
						if mode == "deadline" || mode == "source veto" {
							delay = 4550 * time.Millisecond
						}
						if mode == "source" {
							delay = 1800 * time.Millisecond
						}
						if mode == "fast" || mode == "failed GET" || mode == "reserve" {
							delay = 1800*time.Millisecond - time.Nanosecond
							if mode == "reserve" {
								time.Sleep(2 * time.Second)
								return delay, nil
							}
						}
						time.Sleep(delay)
						return delay, nil
					}
					if tag == "B" && mode == "reserve" {
						time.Sleep(1800 * time.Millisecond)
						return 1800 * time.Millisecond, nil
					}
					if mode == "failed GET" {
						return delay, io.EOF
					}
					<-ctx.Done()
					return 0, ctx.Err()
				}
				var mu sync.Mutex
				calls := map[string]int{}
				var fallbackAt time.Duration
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					mu.Lock()
					key := tag + target.Exit
					calls[key]++
					n := calls[key]
					if tag == "C" && fallbackAt == 0 {
						fallbackAt = time.Since(start)
					}
					mu.Unlock()
					if tag == "A" {
						if mode == "healthy source" {
							return nil
						}
						if mode == "source veto" && n == 2 {
							// Leave one slot free while the source can still veto the hedge.
							if target.Exit == "x" {
								return io.EOF
							}
							return delayedResult(ctx, 6800*time.Millisecond)
						}
						<-ctx.Done()
						return ctx.Err()
					}
					if tag == "B" {
						switch mode {
						case "source", "reserve", "fast", "failed GET":
							if target.Exit == "x" {
								return delayedResult(ctx, 7*time.Second-time.Millisecond)
							}
							return nil
						case "healthy":
							return delayedResult(ctx, 2600*time.Millisecond)
						case "fallback":
							return io.EOF
						default:
							if target.Exit == "x" {
								return delayedResult(ctx, 6500*time.Millisecond)
							}
							if mode == "first wins" {
								return delayedResult(ctx, 4*time.Second)
							}
							<-ctx.Done()
							return ctx.Err()
						}
					}
					switch mode {
					case "source", "reserve", "fast", "failed GET", "split":
						if target.Exit == "x" {
							return io.EOF
						}
						return nil
					case "deadline":
						return delayedResult(ctx, 6800*time.Millisecond)
					default:
						return delayedResult(ctx, 6500*time.Millisecond)
					}
				}
				f.Pick("A")
				for i := range 3 {
					kind := session.FlowQueued
					// Later dials may fail before the oldest queue timer fires.
					if i == 1 && mode == "early failure" || i > 0 && mode == "reordered" {
						kind = session.FlowFailed
					}
					emit(f.Monitor, f.id.Add(1), "A", kind)
					if i == 1 && mode == "early failure" {
						emit(f.Monitor, 1, "A", session.FlowFailed)
					}
					time.Sleep(700 * time.Millisecond)
				}
				at := func(d time.Duration) { time.Sleep(time.Until(start.Add(d))); synctest.Wait() }
				at(10 * time.Second)
				mu.Lock()
				early := calls["Bx"]
				mu.Unlock()
				require.Zero(t, early, "no reserve target before the second round")
				at(20 * time.Second)
				switch mode {
				case "progress", "offline", "late fallback", "first wins", "reordered", "early failure":
					require.Equal(t, 3, f.running(), "a pending reserve and both fallback targets must fit")
					require.Equal(t, 20*time.Second, fallbackAt)
					require.Equal(t, 22, f.admitted())
					if mode == "progress" {
						f.traffic("A")
					}
					if mode == "offline" {
						f.Update(f.policy, false, 2)
					}
				}
				at(27 * time.Second)
				require.Zero(t, f.running())
				require.LessOrEqual(t, f.admitted(), 22)
				want := "A"
				switch mode {
				case "source", "reserve", "healthy", "first wins":
					want = "B"
				case "fallback", "late fallback", "reordered", "early failure":
					want = "C"
				}
				require.Equal(t, want, f.Pick("A"))
				if want != "A" {
					require.Equal(t, 2, calls["Ax"])
					require.Equal(t, 2, calls["Ay"])
					require.Equal(t, 1, calls[want+"x"])
					require.Equal(t, 1, calls[want+"y"])
					require.True(t, f.quarantine["A"].partial)
				}
				switch mode {
				case "healthy", "source", "reserve", "source veto":
					require.Zero(t, calls["Cx"]+calls["Cy"])
				case "budget":
					require.Equal(t, 22, f.admitted())
				case "deadline":
					require.Equal(t, 20250*time.Millisecond, fallbackAt, "wait for the last source failure")
				case "healthy source":
					require.Zero(t, calls["Bx"]+calls["By"]+calls["Cx"]+calls["Cy"])
				}
			})
		})
	}
}

func TestSlowPartialPublication(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		at   time.Duration
		want string
	}{
		{"just before", 27*time.Second - time.Nanosecond, "B"},
		{"at deadline", 27 * time.Second, "A"},
		{"after deadline", 27*time.Second + time.Millisecond, "A"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				start := time.Now()
				f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
					if tag == "A" {
						time.Sleep(2 * time.Second)
						return 2 * time.Second, nil
					}
					<-ctx.Done()
					return 0, ctx.Err()
				}
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					if tag != "A" {
						return nil
					}
					<-ctx.Done()
					return ctx.Err()
				}
				// Both reserve targets have already succeeded by the time
				// the live selector runs under the publication lock.
				f.allowed = func(string) []string {
					time.Sleep(time.Until(start.Add(tc.at)))
					return f.live
				}
				f.stallQueued("A")
				time.Sleep(time.Until(start.Add(28 * time.Second)))
				synctest.Wait()
				require.Equal(t, 9, f.admitted())
				require.Equal(t, tc.want, f.Pick("A"))
				require.Zero(t, f.running())
				if tc.want == "A" {
					require.Empty(t, f.quarantine)
					require.Empty(t, f.pin)
					require.True(t, f.switched.IsZero())
				} else {
					require.Equal(t, tc.at, f.switched.Sub(start))
				}
			})
		})
	}
}

func TestSlowPartialPin(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"winner", "fast winner", "other reserve"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
					if tag == "A" {
						time.Sleep(3 * time.Second)
						return 3 * time.Second, nil
					}
					<-ctx.Done()
					return 0, ctx.Err()
				}
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					if tag == "A" {
						<-ctx.Done()
						return ctx.Err()
					}
					if tag == "B" && mode == "other reserve" {
						if target.Exit == "x" {
							time.Sleep(2 * time.Second)
							return nil
						}
						return io.EOF
					}
					if mode == "winner" && target.Exit == "x" {
						time.Sleep(1800 * time.Millisecond)
					} else {
						time.Sleep(1800*time.Millisecond - time.Nanosecond)
					}
					return nil
				}
				f.stallQueued("A")
				time.Sleep(15500 * time.Millisecond)
				synctest.Wait()
				tag := f.Pick("A")
				want := "B"
				if mode == "other reserve" {
					want = "C"
				}
				require.Equal(t, want, tag)
				before := f.admitted()
				start := time.Now()
				// The third request would expire 111 ms before its reply.
				for _, delay := range []int{0, 702, 1409} {
					time.Sleep(time.Until(start.Add(time.Duration(delay) * time.Millisecond)))
					emit(f.Monitor, f.id.Add(1), tag, session.FlowQueued)
				}
				time.Sleep(1411 * time.Millisecond)
				emit(f.Monitor, f.id.Load(), tag, session.FlowSent)
				time.Sleep(500 * time.Millisecond)
				emit(f.Monitor, f.id.Load(), tag, session.FlowFirstReply)
				synctest.Wait()
				if mode == "winner" {
					require.Equal(t, before, f.admitted())
					f.stallQueued(tag)
					require.Greater(t, f.admitted(), before)
				} else {
					require.Greater(t, f.admitted(), before, "only a slow, successful target on the winner may protect the pin")
				}
			})
		})
	}
}
