package failover

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/app/observatory/burst"
	"github.com/xtls/xray-core/common/session"
)

type ranking []string

func (r ranking) RankedTags(name string) []string {
	if name != "pool" {
		return nil
	}
	return r
}

func episodeFixture(m *Monitor, measure func(context.Context, string) (time.Duration, error), verify func(context.Context, string, Target) error) context.Context {
	p := testPolicy()
	p.Paths = append(p.Paths, Path{Tag: "C", Exit: "three"})
	p.Targets = []Target{{Exit: "x", Group: "red"}, {Exit: "y", Group: "green"}}
	m.watermark = func() uint64 { return 0 }
	m.probes = probeSet{ranking{"B", "C"}, "pool", measure, verify}
	var ctx context.Context
	m.startLocked = func(c context.Context, _ string) { ctx = c }
	m.resetLocked(p, true)
	m.selectLocked("A")
	for id := uint64(1); id <= 3; id++ {
		emit(m, id, "A", session.FlowFailed)
	}
	return ctx
}

func successful(context.Context, string) (time.Duration, error) { return time.Second, nil }

func TestEpisodeEvidence(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		loss error
		want string
	}{
		{"four failures", io.EOF, "B"},
		{"one target loss", nil, ""},
		{"second failure arrives first", nil, ""},
		{"invalid pin", burst.ErrInvalidMeasurement, ""},
		{"cancel", context.Canceled, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				m := new(Monitor)
				var mu sync.Mutex
				counts := map[string]int{}
				ctx := episodeFixture(m, successful, func(ctx context.Context, tag string, target Target) error {
					mu.Lock()
					counts[tag+target.Exit]++
					mu.Unlock()
					if tag == "A" {
						if tc.name == "second failure arrives first" {
							if target.Exit == "x" {
								time.Sleep(time.Millisecond)
								return nil
							}
							return io.EOF
						}
						if target.Exit == "y" {
							return tc.loss
						}
						return io.EOF
					}
					return nil
				})
				emit(m, 4, "A", session.FlowFailed)
				got := m.Evaluate(ctx, "A")
				require.Equal(t, tc.want, got.Tag)
				if tc.want != "" {
					require.Equal(t, "partial", got.Reason)
					require.Equal(t, map[string]int{"Ax": 2, "Ay": 2, "Bx": 1, "By": 1}, counts)
				} else {
					require.Zero(t, counts["Bx"]+counts["Cx"])
				}
			})
		})
	}
	for _, recovering := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			var calls []time.Duration
			m := new(Monitor)
			ctx := episodeFixture(m, func(ctx context.Context, tag string) (time.Duration, error) {
				if tag == "A" {
					calls = append(calls, time.Since(start))
					if !recovering || time.Since(start) < 4*time.Second {
						return 0, io.EOF
					}
				}
				return time.Second, nil
			}, nil)
			emit(m, 4, "A", session.FlowFailed)
			got := m.Evaluate(ctx, "A")
			require.Equal(t, []time.Duration{0, 4 * time.Second}, calls)
			if recovering {
				require.Empty(t, got)
			} else {
				require.Equal(t, Decision{"B", "full"}, got)
			}
		})
	}
}

func TestReserveTimeout(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ median, measure, want time.Duration }{
		{0, 0, 5 * time.Second},
		{time.Millisecond, 0, 2500 * time.Millisecond},
		{0, 2 * time.Second, 5 * time.Second},
		{time.Second, 3 * time.Second, 3 * time.Second},
		{0, 4 * time.Second, 7 * time.Second},
	} {
		require.Equal(t, tc.want, reserveTimeout(tc.median, tc.measure))
	}
}

func TestInconclusiveMeasurement(t *testing.T) {
	t.Parallel()
	for _, err := range []error{context.Canceled, burst.ErrInvalidMeasurement, errors.New("local"), &tls.CertificateVerificationError{Err: io.EOF}} {
		synctest.Test(t, func(t *testing.T) {
			m := new(Monitor)
			ctx := episodeFixture(m, func(ctx context.Context, tag string) (time.Duration, error) {
				if tag == "A" {
					return 0, err
				}
				return time.Second, nil
			}, nil)
			emit(m, 4, "A", session.FlowFailed)
			require.Empty(t, m.Evaluate(ctx, "A"))
		})
	}
}

func TestStandardHedge(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		slow bool
		want time.Duration
	}{
		{"delayed", true, 650 * time.Millisecond}, {"immediate", false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				m := new(Monitor)
				start := time.Now()
				var launched time.Duration
				var canceled bool
				ctx := episodeFixture(m, func(ctx context.Context, tag string) (time.Duration, error) {
					deadline, _ := ctx.Deadline()
					limit := 12 * time.Second
					if tag == "A" {
						limit = 5 * time.Second
					}
					if time.Until(deadline) != limit {
						t.Errorf("unexpected %s timeout %v", tag, time.Until(deadline))
					}
					switch tag {
					case "A":
						<-ctx.Done()
						return 0, ctx.Err()
					case "B":
						if tc.slow {
							<-ctx.Done()
							canceled = errors.Is(ctx.Err(), context.Canceled)
						}
						return 0, io.EOF
					default:
						launched = time.Since(start)
						return time.Second, nil
					}
				}, nil)
				emit(m, 4, "A", session.FlowFailed)
				require.Equal(t, Decision{"C", "full"}, m.Evaluate(ctx, "A"))
				require.Equal(t, tc.want, launched)
				require.Equal(t, tc.slow, canceled)
				require.Equal(t, 5*time.Second, time.Since(start))
			})
		})
	}
}

func TestFirstErrorAfterSlowSymptom(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m, _ := detectorPair()
		var ctx context.Context
		m.startLocked = func(c context.Context, _ string) { ctx = c }
		var attempts []time.Duration
		start := time.Now()
		m.probes = probeSet{router: ranking{"B"}, balancer: "pool", measure: func(ctx context.Context, tag string) (time.Duration, error) {
			if tag == "A" {
				attempts = append(attempts, time.Since(start))
				return 0, io.EOF
			}
			return time.Second, nil
		}}
		emit(m, 1, "A", session.FlowSent)
		time.Sleep(3 * time.Second)
		emit(m, 2, "A", session.FlowFailed)
		time.Sleep(time.Second)
		emit(m, 3, "A", session.FlowFailed)
		require.Equal(t, Decision{"B", "full"}, m.Evaluate(ctx, "A"))
		require.Equal(t, []time.Duration{4 * time.Second, 7 * time.Second}, attempts)
	})
}

func TestEpisodeCancellation(t *testing.T) {
	t.Parallel()
	for _, tc := range []string{"no symptoms", "traffic", "network", "switch", "budget", "quarantine", "no reserve", "progress during verification", "symptoms ended"} {
		t.Run(tc, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				m := new(Monitor)
				var count int
				var once sync.Once
				ctx := episodeFixture(m, func(ctx context.Context, tag string) (time.Duration, error) {
					if tc == "no symptoms" && tag == "A" {
						time.Sleep(time.Millisecond)
					}
					if tc == "quarantine" && tag == "B" {
						t.Error("probed quarantined path")
					}
					if tc == "no reserve" && tag != "A" {
						return 0, io.EOF
					}
					return time.Second, nil
				}, func(ctx context.Context, tag string, target Target) error {
					if tag == "A" {
						switch tc {
						case "traffic":
							once.Do(func() { emit(m, 5, "A", session.FlowFirstReply) })
						case "network":
							once.Do(func() { m.mu.Lock(); defer m.mu.Unlock(); m.resetLocked(testPolicy(), false) })
						case "switch":
							once.Do(func() { m.mu.Lock(); defer m.mu.Unlock(); m.selectLocked("C") })
						case "symptoms ended":
							time.Sleep(5100 * time.Millisecond)
						}
						return io.EOF
					}
					if tc == "no reserve" {
						return io.EOF
					}
					if tc == "progress during verification" {
						once.Do(func() { emit(m, 5, "A", session.FlowFirstReply) })
					}
					return nil
				})
				if tc != "no symptoms" {
					emit(m, 4, "A", session.FlowFailed)
				}
				if tc == "traffic" || tc == "progress during verification" {
					emit(m, 5, "A", session.FlowSent)
				}
				m.acquireLocked = func(d *detection) func() {
					count++
					if tc == "budget" && count > 6 {
						return nil
					}
					return func() {}
				}
				if tc == "quarantine" {
					m.excludedLocked = func(tag string) bool { return tag == "B" }
				}
				got := m.Evaluate(ctx, "A")
				if tc == "quarantine" {
					require.Equal(t, "C", got.Tag)
				} else {
					require.Empty(t, got)
				}
				if tc == "no symptoms" {
					require.Equal(t, 2, count)
				}
			})
		})
	}
}

func TestPartialRounds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m := new(Monitor)
		var mu sync.Mutex
		times := map[string][]time.Duration{}
		start := time.Now()
		ctx := episodeFixture(m, func(ctx context.Context, tag string) (time.Duration, error) {
			if tag == "A" {
				time.Sleep(time.Millisecond)
			}
			return time.Second, nil
		}, func(ctx context.Context, tag string, target Target) error {
			deadline, _ := ctx.Deadline()
			mu.Lock()
			times[tag+target.Exit] = append(times[tag+target.Exit], time.Until(deadline))
			mu.Unlock()
			if tag == "A" {
				<-ctx.Done()
				return ctx.Err()
			}
			if tag == "B" {
				return io.EOF
			}
			return nil
		})
		emit(m, 4, "A", session.FlowSent)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		m.paths["C"].clock.record(time.Now(), 2700*time.Millisecond)
		got := m.Evaluate(ctx, "A")
		require.Equal(t, Decision{"C", "partial"}, got)
		require.Equal(t, 14501*time.Millisecond, time.Since(start))
		for _, target := range []string{"x", "y"} {
			require.Equal(t, []time.Duration{5500 * time.Millisecond, 7 * time.Second}, times["A"+target])
			require.Equal(t, []time.Duration{6400 * time.Millisecond}, times["C"+target])
		}
		require.Contains(t, append(times["Bx"], times["By"]...), 3*time.Second)
	})
}

func TestPartialReserveEvidence(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		want string
	}{
		{"second wins", "C"}, {"failed GET with working targets", "B"}, {"one success per reserve", ""}, {"unused hedge", "C"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				m := new(Monitor)
				ctx := episodeFixture(m, func(ctx context.Context, tag string) (time.Duration, error) {
					if tag == "A" {
						time.Sleep(time.Millisecond)
					}
					if tag == "B" && (tc.name == "second wins" || tc.name == "failed GET with working targets") {
						return 0, io.EOF
					}
					return time.Second, nil
				}, func(ctx context.Context, tag string, target Target) error {
					if tag == "A" {
						return io.EOF
					}
					if tc.name == "second wins" && tag == "B" {
						return io.EOF
					}
					if tc.name == "failed GET with working targets" && tag == "C" {
						return io.EOF
					}
					if tc.name == "one success per reserve" && ((tag == "B" && target.Exit == "x") || (tag == "C" && target.Exit == "y")) {
						return io.EOF
					}
					if tc.name == "unused hedge" {
						if tag == "B" {
							return io.EOF
						}
						deadline, _ := ctx.Deadline()
						if time.Until(deadline) != 5*time.Second {
							t.Error("expected default timeout")
						}
					}
					return nil
				})
				emit(m, 4, "A", session.FlowFailed)
				require.Equal(t, tc.want, m.Evaluate(ctx, "A").Tag)
			})
		})
	}
}

func TestSlowReserveConfirmation(t *testing.T) {
	t.Parallel()
	full := Decision{"B", "full"}
	for _, tc := range []struct {
		name    string
		elapsed time.Duration
		reply   error
		want    Decision
		checks  int
	}{
		{"fast GET", 1800*time.Millisecond - time.Nanosecond, nil, full, 0},
		{"at threshold", 1800 * time.Millisecond, nil, Decision{}, 2},
		{"both unreachable", 2 * time.Second, io.ErrUnexpectedEOF, full, 2},
		{"invalid response", 2 * time.Second, burst.ErrInvalidMeasurement, Decision{}, 2},
		{"local failure", 2 * time.Second, errors.New("configuration"), Decision{}, 2},
		{"canceled probe", 2 * time.Second, context.Canceled, Decision{}, 2},
		{"no pair", 2 * time.Second, io.EOF, Decision{}, 0},
		{"no verifier", 2 * time.Second, io.EOF, Decision{}, 0},
		{"explicit failure", 2 * time.Second, nil, full, 0},
		{"late body completion", 2 * time.Second, io.EOF, full, 2},
		{"fast hedge", 1700 * time.Millisecond, nil, Decision{"C", "full"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				m := new(Monitor)
				var mu sync.Mutex
				var checked []string
				ctx := episodeFixture(m, func(ctx context.Context, tag string) (time.Duration, error) {
					if tag == "A" {
						if tc.name == "explicit failure" {
							return 0, io.EOF
						}
						<-ctx.Done()
						if tc.name == "late body completion" {
							return 5 * time.Second, nil
						}
						return 0, ctx.Err()
					}
					if tc.name == "fast hedge" && tag == "B" {
						<-ctx.Done()
						return 0, ctx.Err()
					}
					if tag == "C" && tc.name != "fast hedge" {
						return 0, io.EOF
					}
					time.Sleep(tc.elapsed)
					return tc.elapsed, nil
				}, func(ctx context.Context, tag string, target Target) error {
					mu.Lock()
					checked = append(checked, tag+target.Exit)
					mu.Unlock()
					if target.Exit == "x" {
						return io.EOF
					}
					return tc.reply
				})
				switch tc.name {
				case "no pair":
					m.policy.Targets = m.policy.Targets[:1]
				case "no verifier":
					m.probes.verify = nil
				}
				emit(m, 4, "A", session.FlowFailed)
				got := m.Evaluate(ctx, "A")
				require.Equal(t, tc.want, got)
				if tc.checks == 0 {
					require.Empty(t, checked)
				} else {
					require.ElementsMatch(t, []string{"Ax", "Ay"}, checked)
				}
			})
		})
	}
}

func (f *monitorFixture) admitted() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.budget.requests)
}

func (f *monitorFixture) stallQueued(tag string) {
	f.Pick(tag)
	for range 3 {
		emit(f.Monitor, f.id.Add(1), tag, session.FlowQueued)
	}
	time.Sleep(1800 * time.Millisecond)
	synctest.Wait()
}

func TestSlowTimeoutEvidence(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{
		"sent", "late flush", "late reserve", "second reserve", "split successes",
		"queued", "not overdue", "other tag", "old generation", "fast reserve", "reset",
		"progress", "canceled", "new network", "no pair", "budget", "target succeeds", "invalid target",
	} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				if mode == "no pair" {
					f.policy.Targets = f.policy.Targets[:1]
					f.Update(f.policy, true, 1)
				}
				if mode == "old generation" {
					f.Pick("A")
					f.send("A")
					f.Update(f.policy, true, 2)
				}
				used := 11
				if mode == "budget" {
					used = 14 // One slot short of a full round on the reserve.
				}
				f.fillBudget(t, used)
				delay := 1800 * time.Millisecond
				switch mode {
				case "fast reserve":
					delay--
				case "late reserve":
					delay = 6 * time.Second
				}
				f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
					switch tag {
					case "A":
						if mode == "reset" {
							return 0, io.EOF
						}
						<-ctx.Done()
						return 0, ctx.Err()
					case "B":
						time.Sleep(delay)
						return delay, nil
					default:
						<-ctx.Done()
						return 0, ctx.Err()
					}
				}
				var mu sync.Mutex
				calls := map[string]int{}
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					key := tag + target.Exit
					mu.Lock()
					calls[key]++
					n := calls[key]
					mu.Unlock()
					if tag == "A" {
						if n == 2 && target.Exit == "y" {
							switch mode {
							case "target succeeds":
								return nil
							case "invalid target":
								return burst.ErrInvalidMeasurement
							}
						}
						<-ctx.Done()
						return ctx.Err()
					}
					time.Sleep(100 * time.Millisecond)
					if key == "By" && (mode == "second reserve" || mode == "split successes") ||
						key == "Cx" && mode == "split successes" {
						return io.EOF
					}
					return nil
				}
				switch mode {
				case "queued", "late flush", "not overdue", "other tag", "old generation":
					f.stallQueued("A")
				default:
					f.stall("A")
				}
				time.Sleep(6 * time.Second) // The source GET has timed out, the first pair is still running.
				synctest.Wait()
				switch mode {
				case "late flush":
					emit(f.Monitor, 1, "A", session.FlowSent)
				case "not overdue":
					f.send("A")
				case "other tag":
					f.send("B")
				case "old generation":
					emit(f.Monitor, 1, "A", session.FlowSent)
				}
				time.Sleep(1350 * time.Millisecond)
				synctest.Wait()
				switch mode {
				case "sent", "late flush", "second reserve", "split successes", "progress", "canceled", "new network", "budget":
					require.Equal(t, 3, f.running(), "both source checks and one reserve must overlap")
					require.Equal(t, "A", f.Pick("A"))
				}
				switch mode {
				case "progress":
					f.traffic("A")
				case "canceled":
					for id := uint64(1); id <= 3; id++ {
						emit(f.Monitor, id, "A", session.FlowCanceled)
					}
				case "new network":
					f.Update(f.policy, true, 2)
				}
				time.Sleep(12 * time.Second)
				synctest.Wait()
				require.Zero(t, f.running())
				require.LessOrEqual(t, f.admitted(), min(used+11, 22))
				switch mode {
				case "sent", "late flush", "late reserve", "second reserve":
					want, total := "B", 9
					expected := map[string]int{"Ax": 2, "Ay": 2, "Bx": 1, "By": 1}
					if mode == "second reserve" {
						want, total = "C", 11
						expected["Cx"], expected["Cy"] = 1, 1
					}
					require.Equal(t, want, f.Pick("A"))
					require.Equal(t, expected, calls)
					require.Equal(t, used+total, f.admitted())
					q := f.quarantine["A"]
					require.NotNil(t, q)
					require.True(t, q.partial)
					require.Equal(t, f.policy.Targets, q.pair)
					require.Len(t, q.reserves, 2)
				case "queued", "not overdue", "other tag", "old generation":
					require.Equal(t, "B", f.Pick("A"))
					require.Equal(t, map[string]int{"Ax": 1, "Ay": 1}, calls)
					require.False(t, f.quarantine["A"].partial)
				case "fast reserve", "reset":
					require.Equal(t, "B", f.Pick("A"))
					require.Empty(t, calls)
					require.False(t, f.quarantine["A"].partial)
				default:
					require.Equal(t, "A", f.Pick("A"))
					require.Empty(t, f.quarantine)
					if mode == "budget" {
						require.Equal(t, 22, f.admitted())
					}
				}
			})
		})
	}
}

func TestSlowReservePending(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"timeout", "progress", "offline", "budget", "progress during drain"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				if mode == "budget" {
					f.fillBudget(t, 18) // Three GETs and only one independent check left.
				}
				f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
					switch tag {
					case "A":
						<-ctx.Done()
						return 0, ctx.Err()
					case "B":
						time.Sleep(2 * time.Second)
						return 2 * time.Second, nil
					default:
						<-ctx.Done()
						time.Sleep(250 * time.Millisecond) // Delayed hedge cleanup still owns a slot.
						return 0, ctx.Err()
					}
				}
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					<-ctx.Done()
					return ctx.Err()
				}
				f.stallQueued("A")
				time.Sleep(2 * time.Second)
				synctest.Wait()
				require.Equal(t, 2, f.running(), "wait for the canceled hedge before admitting either target")
				if mode == "progress during drain" {
					f.traffic("A")
				}
				time.Sleep(250 * time.Millisecond)
				synctest.Wait()
				require.Equal(t, "A", f.Pick("A"))
				switch mode {
				case "progress during drain":
					require.Equal(t, 3, f.admitted())
					require.Zero(t, f.running())
					return
				case "budget":
					time.Sleep(3 * time.Second)
					synctest.Wait()
					require.Equal(t, 22, f.admitted())
					require.Equal(t, "A", f.Pick("A"))
					require.Zero(t, f.running())
					return
				}
				require.Equal(t, 3, f.running(), "both targets must overlap the source GET")
				require.Equal(t, 5, f.admitted())
				switch mode {
				case "progress":
					f.traffic("A")
				case "offline":
					f.Update(f.policy, false, 2)
				case "timeout":
					time.Sleep(5500*time.Millisecond - time.Nanosecond)
					synctest.Wait()
					require.Equal(t, 2, f.running())
					require.Equal(t, "A", f.Pick("A"))
					time.Sleep(time.Nanosecond)
				}
				synctest.Wait()
				require.Zero(t, f.running())
				require.Equal(t, 5, f.admitted())
				if mode == "timeout" {
					require.Equal(t, "B", f.Pick("A"))
				} else {
					require.Equal(t, "A", f.Pick("A"))
				}
			})
		})
	}
}

func TestSlowReserveFirstRound(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"partial", "target success", "invalid target", "full", "late reserve", "late reserve target success"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				f.fillBudget(t, 11)
				reserveDelay := 1800 * time.Millisecond
				if mode == "late reserve" || mode == "late reserve target success" {
					reserveDelay = 6 * time.Second
				}
				f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
					switch tag {
					case "A":
						if mode == "full" || reserveDelay > 5*time.Second {
							<-ctx.Done()
							return 0, ctx.Err()
						}
						time.Sleep(4500 * time.Millisecond)
						return 4500 * time.Millisecond, nil
					case "B":
						time.Sleep(reserveDelay)
						return reserveDelay, nil
					default:
						<-ctx.Done()
						return 0, ctx.Err()
					}
				}
				var mu sync.Mutex
				calls := map[string][]time.Duration{}
				timeouts := func(key string) []time.Duration {
					mu.Lock()
					defer mu.Unlock()
					return append([]time.Duration(nil), calls[key]...)
				}
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					deadline, _ := ctx.Deadline()
					key := tag + target.Exit
					mu.Lock()
					calls[key] = append(calls[key], time.Until(deadline))
					mu.Unlock()
					switch key {
					case "Ay":
						time.Sleep(500 * time.Millisecond)
						if mode == "target success" || mode == "late reserve target success" {
							return nil
						}
						if mode == "invalid target" {
							return burst.ErrInvalidMeasurement
						}
						return io.EOF
					case "Ax", "By":
						return io.EOF
					default:
						return nil
					}
				}
				f.stallQueued("A")
				time.Sleep(reserveDelay)
				synctest.Wait()
				for _, key := range []string{"Ax", "Ay"} {
					require.Equal(t, []time.Duration{5500 * time.Millisecond}, timeouts(key))
				}
				require.Equal(t, "A", f.Pick("A"))
				if reserveDelay < 5*time.Second {
					time.Sleep(2600 * time.Millisecond)
					synctest.Wait()
					require.Equal(t, "A", f.Pick("A"), "wait for the source GET even after two failures")
					require.Equal(t, 16, f.admitted())
				}
				if mode == "partial" {
					// A quick first round must still pass the explicit failure guard.
					time.Sleep(4 * time.Second)
					synctest.Wait()
					require.Equal(t, 16, f.admitted())
				}
				time.Sleep(time.Second)
				synctest.Wait()
				require.Zero(t, f.running())
				switch mode {
				case "partial":
					require.Equal(t, "C", f.Pick("A"))
					require.True(t, f.quarantine["A"].partial)
					for _, key := range []string{"Ax", "Ay"} {
						require.Equal(t, []time.Duration{5500 * time.Millisecond, 7 * time.Second}, timeouts(key))
					}
					require.Equal(t, 22, f.admitted(), "11 requests including both reserves")
				case "full", "late reserve":
					require.Equal(t, "B", f.Pick("A"))
					require.False(t, f.quarantine["A"].partial)
					require.Equal(t, 16, f.admitted())
				default:
					require.Equal(t, "A", f.Pick("A"))
					require.Equal(t, 16, f.admitted(), "do not repeat a successful or inconclusive pair")
				}
			})
		})
	}
}

func TestSlowReserveConfirmationRetry(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"recovered target", "still broken", "early success", "progress during retry", "offline during fresh pair", "budget", "sent after retry"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				if mode == "budget" {
					f.fillBudget(t, 15) // Only one request left after the retry.
				}
				var attempts int
				f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
					switch tag {
					case "A":
						attempts++
						if attempts == 1 {
							time.Sleep(2 * time.Second)
							return 0, io.EOF
						}
						<-ctx.Done()
						return 0, ctx.Err()
					case "B":
						time.Sleep(1800 * time.Millisecond)
						return 1800 * time.Millisecond, nil
					default:
						return 0, io.EOF
					}
				}
				start := time.Now().Add(1800 * time.Millisecond) // stall launches the episode.
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					switch time.Since(start) {
					case 1800 * time.Millisecond:
						if mode == "early success" && target.Exit == "y" {
							return nil
						}
					case 15 * time.Second:
						if mode == "sent after retry" && tag != "A" {
							return nil
						}
					case 11 * time.Second: // 2s failure, 4s guard, 5s retry.
						if mode == "offline during fresh pair" {
							<-ctx.Done()
							return ctx.Err()
						}
						if mode == "recovered target" && target.Exit == "y" {
							return nil
						}
					default:
						t.Errorf("unexpected independent probe at %v", time.Since(start))
					}
					return io.EOF
				}
				if mode == "sent after retry" {
					f.stall("A")
				} else {
					f.stallQueued("A")
				}
				time.Sleep(6 * time.Second)
				synctest.Wait()
				require.Equal(t, 1, f.running(), "only the confirmation GET is pending")
				if mode == "progress during retry" {
					f.traffic("A")
				}
				time.Sleep(5 * time.Second)
				synctest.Wait()
				if mode == "sent after retry" {
					time.Sleep(4 * time.Second)
					synctest.Wait()
					require.Equal(t, "A", f.Pick("A"), "a retry leaves no budget for both reserve targets")
					require.Equal(t, 11, f.admitted())
					require.Zero(t, f.running())
					return
				}
				if mode == "offline during fresh pair" {
					require.Equal(t, 2, f.running())
					f.Update(f.policy, false, 2)
					synctest.Wait()
				}
				require.Zero(t, f.running())
				require.Equal(t, 2, attempts)
				if mode == "still broken" {
					require.Equal(t, "B", f.Pick("A"))
				} else {
					require.Equal(t, "A", f.Pick("A"))
				}
				switch mode {
				case "early success", "progress during retry":
					require.Equal(t, 6, f.admitted())
				case "budget":
					require.Equal(t, 22, f.admitted())
				default:
					require.Equal(t, 8, f.admitted(), "repeat both probes after the retry times out")
				}
			})
		})
	}
}

func TestReserveExtension(t *testing.T) {
	t.Parallel()
	for _, delay := range []time.Duration{11 * time.Second, 13 * time.Second} {
		synctest.Test(t, func(t *testing.T) {
			m := new(Monitor)
			ctx := episodeFixture(m, func(ctx context.Context, tag string) (time.Duration, error) {
				if tag == "A" {
					<-ctx.Done()
					return 0, ctx.Err()
				}
				if tag == "C" {
					return 0, io.EOF
				}
				select {
				case <-ctx.Done():
					return 0, ctx.Err()
				case <-time.After(delay):
					return delay, nil
				}
			}, func(context.Context, string, Target) error { return io.EOF })
			emit(m, 4, "A", session.FlowQueued)
			time.Sleep(2 * time.Second)
			synctest.Wait()
			got := m.Evaluate(ctx, "A")
			if delay == 11*time.Second {
				require.Equal(t, Decision{"B", fullFailure}, got)
				require.True(t, m.continuingLocked(m.active))
				emit(m, 4, "A", session.FlowSent)
				require.False(t, m.continuingLocked(m.active), "a flush before publication invalidates a queued-only decision")
			} else {
				require.Empty(t, got)
			}
		})
	}
}
func TestPartialWithoutReserveMeasurement(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, want string }{
		{"slow GET", "B"},
		{"both GETs fail", "B"},
		{"second GET rate limited", "C"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				m := new(Monitor)
				start := time.Now()
				var mu sync.Mutex
				var first time.Duration
				var inFlight, total, peak int
				ctx := episodeFixture(m, func(ctx context.Context, tag string) (time.Duration, error) {
					if tag == "A" {
						time.Sleep(time.Second)
						return time.Second, nil
					}
					switch tc.name {
					case "slow GET":
						<-ctx.Done()
						return 0, ctx.Err()
					case "second GET rate limited":
						if tag == "B" {
							time.Sleep(800 * time.Millisecond)
							return 800 * time.Millisecond, nil
						}
						return 0, burst.ErrInvalidMeasurement
					default:
						return 0, io.EOF
					}
				}, func(ctx context.Context, tag string, target Target) error {
					mu.Lock()
					if first == 0 {
						first = time.Since(start)
					}
					mu.Unlock()
					if tag == "A" || tag == "B" && tc.want == "C" && target.Exit == "y" {
						return io.EOF
					}
					return nil
				})
				m.acquireLocked = func(*detection) func() {
					inFlight++
					total++
					peak = max(peak, inFlight)
					return func() { m.mu.Lock(); defer m.mu.Unlock(); inFlight-- }
				}
				emit(m, 4, "A", session.FlowFailed)
				got := m.Evaluate(ctx, "A")
				require.Equal(t, time.Second, first)
				require.Equal(t, Decision{tc.want, "partial"}, got)
				require.LessOrEqual(t, total, 11)
				require.LessOrEqual(t, peak, 3)
				require.Zero(t, inFlight)
			})
		})
	}
}

func TestReserveExtensionEndsWithSymptoms(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"expires", "pending ends", "renewed"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				m := new(Monitor)
				ctx := episodeFixture(m, func(ctx context.Context, tag string) (time.Duration, error) {
					<-ctx.Done()
					return 0, ctx.Err()
				}, nil)
				emit(m, 4, "A", session.FlowFailed)
				want := 10*time.Second + time.Nanosecond
				switch mode {
				case "pending ends":
					emit(m, 5, "A", session.FlowSent)
					time.Sleep(3 * time.Second)
					synctest.Wait()
					time.AfterFunc(9*time.Second, func() { emit(m, 5, "A", session.FlowFailed) })
					want = 9 * time.Second
				case "renewed":
					time.AfterFunc(time.Second, func() { emit(m, 5, "A", session.FlowFailed) })
					want += time.Second
				}
				start := time.Now()
				require.Empty(t, m.Evaluate(ctx, "A"))
				require.Equal(t, want, time.Since(start))
			})
		})
	}
}

func directFirstMonitor(t *testing.T, sameExit bool) *monitorFixture {
	t.Helper()
	f := setupMonitor(t)
	f.policy.Paths = directFirstPaths()
	if sameExit {
		f.policy.Paths[3].Exit = f.policy.Paths[0].Exit
		f.policy.Paths[3].Group = f.policy.Paths[0].Group
	}
	f.live = append(f.live, "D")
	f.probes.router = ranking{"B", "C", "D"}
	f.healthy["B"], f.healthy["C"], f.healthy["D"] = false, false, true
	f.Update(f.policy, true, 1)
	return f
}

func TestDirectOutage(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := directFirstMonitor(t, false)
		p := f.policy
		p.Targets = nil
		f.Update(p, true, 1)
		m := f.Monitor
		var ctx context.Context
		m.startLocked = func(c context.Context, _ string) { ctx = c }
		start := time.Now()
		var mu sync.Mutex
		launched := map[string]time.Duration{}
		m.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
			mu.Lock()
			launched[tag] = time.Since(start)
			mu.Unlock()
			if tag == "D" {
				return time.Second, nil
			}
			<-ctx.Done()
			return 0, ctx.Err()
		}
		m.Pick("A")
		for id := uint64(1); id <= 4; id++ {
			emit(m, id, "A", session.FlowFailed)
		}
		got := m.Evaluate(ctx, "A")
		require.Equal(t, ranking{"B", "C", "D"}, m.probes.router)
		require.Equal(t, Decision{"D", "full"}, got, "launched: %v", launched)
		require.Equal(t, map[string]time.Duration{"A": 0, "B": 0, "D": 650 * time.Millisecond}, launched)
		require.Len(t, m.budget.requests, 3)
		require.Zero(t, m.budget.running)
	})
}

func TestRelayPin(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name              string
		sameExit, partial bool
		want              string
	}{
		{"full", false, false, "D"},
		{"same exit full", true, false, "D"},
		{"quarantined relay", false, false, "C"},
		{"all down", false, false, "A"},
		{"partial", false, true, "D"},
		{"same exit partial", true, true, "A"},
		{"one target down", false, true, "A"},
		{"incomplete relay proof", false, true, "A"},
		{"split successes", false, true, "A"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := directFirstMonitor(t, tc.sameExit)
				f.healthy["A"] = tc.partial
				if tc.partial {
					// Finish the failed B and successful D GETs before A. Otherwise
					// a fast A can also start a speculative target pair on B.
					measure := f.probes.measure
					f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
						if tag == "A" {
							time.Sleep(time.Millisecond)
						}
						return measure(ctx, tag)
					}
				}
				switch tc.name {
				case "quarantined relay":
					f.quarantine = map[string]*recovery{"D": {due: time.Now().Add(time.Minute)}}
					f.healthy["C"] = true
					// The original second direct reserve remains available.
				case "all down":
					f.healthy["D"] = false
				}
				var mu sync.Mutex
				checks := map[string]int{}
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					mu.Lock()
					checks[tag+target.Exit]++
					mu.Unlock()
					if tag == "A" && tc.name == "one target down" && target.Exit == "y" {
						return nil
					}
					if tc.name == "split successes" && tag != "A" {
						if tag == "B" && target.Exit == "x" || tag == "D" && target.Exit == "y" {
							return nil
						}
						// Let the other check succeed before this failure cancels it.
						time.Sleep(time.Millisecond)
						return io.EOF
					}
					if tag == "D" && (tc.name != "incomplete relay proof" || target.Exit != "y") {
						return nil
					}
					return io.EOF
				}
				f.fail("A")
				if tc.partial {
					// Advance past the source GET and both delayed reserve failures.
					time.Sleep(3 * time.Millisecond)
					synctest.Wait()
				}
				require.Equal(t, tc.want, f.Pick("A"))
				require.Equal(t, ranking{"B", "C", "D"}, f.probes.router)
				require.LessOrEqual(t, f.admitted(), 11)
				require.Zero(t, f.running())
				switch tc.name {
				case "partial":
					require.Equal(t, map[string]int{"Ax": 2, "Ay": 2, "Dx": 1, "Dy": 1}, checks)
					require.Equal(t, 9, f.admitted())
				case "split successes":
					require.Equal(t, map[string]int{"Ax": 2, "Ay": 2, "Bx": 1, "By": 1, "Dx": 1, "Dy": 1}, checks)
					require.Equal(t, 11, f.admitted())
				}
				if tc.sameExit {
					require.Zero(t, checks["Dx"]+checks["Dy"])
				}
				if tc.name == "full" {
					f.healthy["A"] = true
					for range 2 {
						time.Sleep(30 * time.Second)
						f.traffic("D")
					}
					require.Equal(t, []string{"A", "A"}, f.recorded())
					require.Equal(t, "A", f.Pick("A"))
				}
			})
		})
	}
}
