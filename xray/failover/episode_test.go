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
			}, nil)
			emit(m, 4, "A", session.FlowSent)
			time.Sleep(2 * time.Second)
			synctest.Wait()
			got := m.Evaluate(ctx, "A")
			if delay == 11*time.Second {
				require.Equal(t, "B", got.Tag)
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
