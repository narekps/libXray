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

func TestPartialPendingGETDeadline(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"late timer", "between targets", "before join", "after pair"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				m := new(Monitor)
				ctx := episodeFixture(m, func(ctx context.Context, tag string) (time.Duration, error) {
					delay := time.Millisecond
					if mode == "late timer" {
						delay += firstRoundLimit
					}
					return delay, delayedResult(ctx, delay)
				}, func(ctx context.Context, tag string, target Target) error {
					if mode == "between targets" && target.Exit == "y" {
						time.Sleep(2 * time.Millisecond)
					}
					if mode != "late timer" {
						return io.EOF
					}
					<-ctx.Done()
					time.Sleep(100 * time.Millisecond)
					return ctx.Err()
				})
				emit(m, 4, "A", session.FlowSent)
				time.Sleep(2 * time.Second)
				synctest.Wait()
				paths := m.policy.Paths
				e := episode{m: m, d: m.active, probes: m.probes, origin: paths[0], reserves: paths[1:], pair: m.policy.Targets}
				results := make(chan measurement, 1)
				go func() { results <- e.measure(ctx, "C", 12*time.Second) }()
				if mode == "before join" {
					// Both verifiers fail immediately, but their workers
					// release their slots only after the GET has returned.
					synctest.Wait()
					m.mu.Lock()
					m.acquireLocked = func(*detection) func() {
						return func() { time.Sleep(2 * time.Millisecond) }
					}
					m.mu.Unlock()
				}
				// Delay cancellation delivery. A successful GET can reach the
				// queue during cleanup or between pair completion and sampling.
				stop := func() {
					if mode == "after pair" {
						time.Sleep(2 * time.Millisecond)
					}
				}
				best, first := e.overlapReserve(ctx, map[string]context.CancelFunc{"C": stop}, results)
				require.True(t, first.failed)
				require.Empty(t, results)
				if mode == "between targets" {
					require.Equal(t, "C", best.tag)
					require.Equal(t, 2*time.Millisecond, first.ended.Sub(first.started))
				} else {
					require.Empty(t, best)
				}
				if mode == "before join" {
					require.Equal(t, first.started, first.ended)
				}
			})
		})
	}
}

// A fast source with a slow retained reserve GET still uses the slow reserve
// deadline: limits follow the reserve's speed, not the source's.
func TestPartialPendingSlowGET(t *testing.T) {
	t.Parallel()
	slow, fast := 1800*time.Millisecond, 1800*time.Millisecond-time.Nanosecond
	for _, tc := range []struct {
		name    string
		get     time.Duration
		publish time.Duration
		want    string
	}{
		{"slow GET", slow, 0, "C"},
		{"fast GET", fast, 0, "C"},
		{"slow GET before deadline", slow, 27*time.Second - time.Nanosecond, "C"},
		{"slow GET at deadline", slow, 27 * time.Second, ""},
		{"fast GET at deadline", fast, 27 * time.Second, "C"},
		{"slow GET hedge", slow, 0, "B"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				hedge := tc.name == "slow GET hedge"
				// The three flows open now and expire after 1.8 s.
				start := time.Now()
				var mu sync.Mutex
				calls := map[string]int{}
				limits := map[string]time.Duration{}
				var fallback time.Duration
				f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
					switch tag {
					case "A":
						return time.Second, delayedResult(ctx, time.Second)
					case "C":
						// The hedge starts 650 ms into the episode and ends
						// during the first source round.
						return tc.get, delayedResult(ctx, tc.get)
					}
					<-ctx.Done()
					return 0, ctx.Err()
				}
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					mu.Lock()
					key := tag + target.Exit
					calls[key]++
					n := calls[key]
					deadline, _ := ctx.Deadline()
					limits[key] = time.Until(deadline)
					if tag == "B" && fallback == 0 {
						fallback = time.Since(start)
					}
					mu.Unlock()
					switch {
					case tag == "A" && n == 2 && !hedge:
						return io.EOF
					case tag == "A", hedge && key == "Cy":
						<-ctx.Done()
						return ctx.Err()
					case hedge && key == "Cx":
						// Hold the last slot so the other target starts late.
						return delayedResult(ctx, 6500*time.Millisecond)
					}
					return nil
				}
				if tc.publish > 0 {
					f.allowed = func(string) []string {
						time.Sleep(time.Until(start.Add(tc.publish)))
						return f.live
					}
				}
				f.stall("A")
				time.Sleep(time.Until(start.Add(28 * time.Second)))
				synctest.Wait()
				require.Zero(t, f.running())
				require.Equal(t, tc.want, f.pin)
				if tc.get == slow {
					require.Equal(t, 7*time.Second, limits["Cx"], "a slow retained GET selects the per-target deadline limit")
				} else {
					// No reply median: twice the measured GET plus one second.
					require.Equal(t, 2*tc.get+time.Second, limits["Cx"], "a fast retained GET keeps the measured limit")
				}
				if hedge {
					require.Equal(t, 20*time.Second, fallback, "hedge the pending pair when the last window begins")
					require.Equal(t, 7*time.Second, limits["Bx"])
					require.Equal(t, 27*time.Second, fallback+limits["Bx"])
					require.Equal(t, map[string]int{"Ax": 2, "Ay": 2, "Bx": 1, "By": 1, "Cx": 1, "Cy": 1}, calls)
					require.Equal(t, 11, f.admitted())
				} else {
					require.Equal(t, map[string]int{"Ax": 2, "Ay": 2, "Cx": 1, "Cy": 1}, calls)
					require.Equal(t, 9, f.admitted())
				}
				if tc.want == "" {
					require.Empty(t, f.quarantine)
					require.True(t, f.switched.IsZero(), "publication at the deadline is too late")
					return
				}
				require.True(t, f.quarantine["A"].partial)
				switched := f.switched.Sub(start)
				switch {
				case tc.publish > 0:
					require.Equal(t, tc.publish, switched)
				case hedge:
					require.Equal(t, fallback, switched)
				default:
					// Detection (1.8 s), the source GET (1 s) and the first round (5.5 s).
					require.Equal(t, 8300*time.Millisecond, switched)
				}
			})
		})
	}
}

func TestPartialPendingGET(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		source time.Duration
		keep   string
		want   string
	}{
		{"normal", time.Second, "C", "C"},
		{"slow", 3 * time.Second, "C", "C"},
		{"first failed", time.Second, "C", "C"},
		{"before hedge", 300 * time.Millisecond, "B", "B"},
		{"same exit", time.Second, "B", "B"},
		{"late", time.Second, "C", "B"},
		{"late cleanup", time.Second, "C", "B"},
		{"cancel", time.Second, "C", ""},
		{"drain", time.Second, "C", "C"},
		{"source veto", time.Second, "C", ""},
		{"veto cleanup", time.Second, "C", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				if tc.name == "same exit" {
					f.policy.Paths[2].Exit = "one"
					entry := "other"
					f.policy.Paths[2].Entry = &entry
					f.Update(f.policy, true, 1)
				}
				f.fillBudget(t, 13) // Three GETs and exactly 4+2 checks left.
				var mu sync.Mutex
				ends := map[string]time.Duration{}
				calls := map[string]int{}
				var first time.Duration
				var start time.Time
				f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
					defer func() {
						mu.Lock()
						defer mu.Unlock()
						ends[tag] = time.Since(start)
					}()
					if tag == "A" {
						return tc.source, delayedResult(ctx, tc.source)
					}
					if tag == "B" && tc.name == "first failed" {
						return 0, io.EOF
					}
					if tag != tc.keep {
						<-ctx.Done()
						if tc.name == "drain" {
							time.Sleep(150 * time.Millisecond)
						}
						return 0, ctx.Err()
					}
					delay := 500 * time.Millisecond
					switch tc.name {
					case "late", "late cleanup", "source veto", "veto cleanup":
						delay = firstRoundLimit + time.Millisecond
					case "drain":
						delay = 50 * time.Millisecond
					}
					duration := time.Until(start.Add(tc.source + delay))
					return duration, delayedResult(ctx, duration)
				}
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					mu.Lock()
					if first == 0 {
						first = time.Since(start)
					}
					key := tag + target.Exit
					calls[key]++
					n := calls[key]
					mu.Unlock()
					if tag != "A" {
						return nil
					}
					if n == 1 {
						if tc.name == "source veto" || tc.name == "veto cleanup" && target.Exit == "x" {
							return delayedResult(ctx, time.Second)
						}
						<-ctx.Done()
						if tc.name == "late cleanup" || tc.name == "veto cleanup" {
							time.Sleep(100 * time.Millisecond)
						}
						return ctx.Err()
					}
					return io.EOF
				}
				start = time.Now().Add(1800 * time.Millisecond)
				f.stall("A")
				time.Sleep(tc.source + 100*time.Millisecond)
				synctest.Wait()
				running := f.running()
				if tc.name == "cancel" {
					f.traffic("A")
				}
				time.Sleep(10 * time.Second)
				synctest.Wait()
				require.Zero(t, f.running())
				require.Equal(t, tc.want, f.pin)
				if tc.name == "drain" {
					require.Equal(t, tc.source+150*time.Millisecond, first)
					require.Equal(t, 1, running, "canceled GET still owns its slot")
				} else {
					require.Equal(t, tc.source, first)
					require.Equal(t, 3, running, "one GET alongside both source probes")
				}
				require.LessOrEqual(t, f.admitted(), 22)
				if tc.name == "before hedge" {
					require.NotContains(t, ends, "C")
				} else if tc.name == "same exit" {
					require.Equal(t, tc.source, ends["C"])
				} else if tc.name != "first failed" && tc.name != "drain" {
					require.Equal(t, tc.source, ends["B"])
				}
				switch tc.name {
				case "late", "late cleanup":
					require.Equal(t, tc.source+firstRoundLimit, ends["C"])
				case "cancel":
					require.Equal(t, tc.source+100*time.Millisecond, ends["C"])
				case "source veto", "veto cleanup":
					require.Equal(t, tc.source+time.Second, ends["C"])
				}
				if tc.want != "" {
					require.Equal(t, map[string]int{"Ax": 2, "Ay": 2, tc.want + "x": 1, tc.want + "y": 1}, calls)
					require.Equal(t, 13+len(ends)+6, f.admitted())
				}
			})
		})
	}
}
