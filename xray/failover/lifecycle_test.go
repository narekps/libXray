package failover

import (
	"context"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/app/router"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/outbound"
	routingSession "github.com/xtls/xray-core/features/routing/session"
)

func TestHedgeBetweenSymptoms(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"slow", "failed", "idle", "progress", "rerouted", "offline"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				f.Pick("A")
				start := time.Now()
				var confirmed, hedge time.Duration
				f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
					switch tag {
					case "A":
						confirmed = time.Since(start)
						return 0, io.EOF
					case "B":
						if mode == "failed" {
							time.Sleep(400 * time.Millisecond)
							return 0, io.EOF
						}
						select {
						case <-time.After(3500 * time.Millisecond):
							return 3500 * time.Millisecond, nil
						case <-ctx.Done():
							return 0, ctx.Err()
						}
					default:
						hedge = time.Since(start)
						time.Sleep(50 * time.Millisecond)
						return 50 * time.Millisecond, nil
					}
				}
				// The third timeout starts the episode at 3.2s. The final dial
				// failure removes it at 3.48s, before the next timeout at 3.9s.
				for i := range 4 {
					if i == 3 && mode == "idle" {
						break
					}
					time.Sleep(time.Until(start.Add(time.Duration(i) * 700 * time.Millisecond)))
					id := f.id.Add(1)
					emit(f.Monitor, id, "A", session.FlowQueued)
					first := time.Now().Add(20 * time.Millisecond)
					time.AfterFunc(2080*time.Millisecond, func() {
						f.OnFlow(session.FlowEvent{ID: id, Tag: "A", Kind: session.FlowFailed, At: time.Now(), FirstDialFailure: first})
					})
				}
				time.Sleep(time.Until(start.Add(3899 * time.Millisecond)))
				synctest.Wait()
				require.Equal(t, 2, f.admitted(), "no extra probes between symptoms")
				switch mode {
				case "progress":
					f.traffic("A")
				case "rerouted":
					f.Pick("B")
				case "offline":
					f.Update(f.policy, false, 2)
				}
				time.Sleep(200 * time.Millisecond)
				synctest.Wait()
				if mode == "slow" || mode == "failed" {
					require.Equal(t, 3900*time.Millisecond, hedge)
					require.Equal(t, 4020*time.Millisecond, confirmed)
					require.Equal(t, "C", f.Pick("A"))
					require.Equal(t, 4, f.admitted())
				} else {
					time.Sleep(15 * time.Second)
					synctest.Wait()
					require.Zero(t, hedge)
					require.Empty(t, f.pin)
					require.Equal(t, 2, f.admitted())
				}
				require.Zero(t, f.running())
			})
		})
	}
}

func TestReturnToTagIgnoresOldFlows(t *testing.T) {
	t.Parallel()
	for _, late := range []string{"timeout", "reply", "failed", "first event", "symptoms"} {
		t.Run(late, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				m, log := detectorPair()
				var reserved uint64
				m.watermark = func() uint64 { return reserved }
				emit(m, 1, "A", session.FlowSent)
				time.Sleep(time.Second)
				emit(m, 1, "A", session.FlowFirstReply)
				switch late {
				case "timeout", "reply", "failed":
					emit(m, 2, "A", session.FlowSent)
				case "symptoms":
					emit(m, 2, "A", session.FlowFailed)
				}
				// Pick also supports legacy callers that reserve a stream ID
				// before a sequential selection callback.
				reserved = 3
				m.Pick("B")
				emit(m, 3, "B", session.FlowQueued)
				reserved = 4
				m.Pick("A")
				emit(m, 4, "A", session.FlowFailed)
				emit(m, 5, "A", session.FlowFailed)
				switch late {
				case "timeout":
					time.Sleep(3 * time.Second)
					synctest.Wait()
				case "failed":
					emit(m, 2, "A", session.FlowFailed)
				case "first event":
					emit(m, 2, "A", session.FlowQueued)
					emit(m, 2, "A", session.FlowFailed)
				}
				require.Zero(t, log.starts)
				emit(m, 6, "A", session.FlowFailed)
				require.Equal(t, 1, log.starts)
				if late == "reply" {
					emit(m, 2, "A", session.FlowFirstReply)
				}
				require.NotNil(t, m.active)
				require.Empty(t, m.pending)
				require.Equal(t, 2500*time.Millisecond, m.paths["A"].clock.threshold(time.Now()))
			})
		})
	}
}

// pausedSelector holds concurrent decisions before either reaches the monitor.
type pausedSelector struct {
	outbound.Manager
	pending chan chan string
}

func (s pausedSelector) Select([]string) []string {
	choice := make(chan string)
	s.pending <- choice
	return []string{<-choice}
}

func TestConcurrentRouteReservations(t *testing.T) {
	t.Parallel()
	m, log := detectorPair()
	s := pausedSelector{pending: make(chan chan string)}
	r := new(router.Router)
	cfg := &router.Config{
		BalancingRule: []*router.BalancingRule{{Tag: "pool", OutboundSelector: []string{"A", "B"}}},
		Rule:          []*router.RoutingRule{{Networks: []net.Network{net.Network_TCP}, TargetTag: &router.RoutingRule_BalancingTag{BalancingTag: "pool"}}},
	}
	require.NoError(t, r.Init(t.Context(), cfg, nil, s, nil))
	t.Cleanup(func() { r.Close() })
	m.watermark = r.FlowWatermark
	require.NoError(t, r.SetFlowSink("pool", m))
	require.NoError(t, r.SetFlowSelectionPolicy("pool", m.PickFlow))
	require.NoError(t, r.Start())
	// The first two A streams have not reported a failure yet. Both
	// subsequent selections reach the selector before B leaves A.
	pick := func() func(string) *session.Flow {
		result := make(chan *session.Flow, 1)
		go func() {
			target := net.TCPDestination(net.LocalHostIP, 80)
			route, err := r.PickRoute(&routingSession.Context{Outbound: &session.Outbound{Target: target}})
			if err != nil {
				t.Error(err)
				result <- nil
				return
			}
			tag := route.GetOutboundTag()
			ctx := route.(*router.Route).FlowReservation().Bind(t.Context(), tag)
			result <- session.FlowFromContext(ctx, tag)
		}()
		choice := <-s.pending
		return func(tag string) *session.Flow {
			choice <- tag
			flow := <-result
			require.NotNil(t, flow)
			return flow
		}
	}
	old, late := pick()("A"), pick()("A")
	b, a := pick(), pick()
	b("B")
	fresh := a("A")
	require.Equal(t, uint64(4), r.FlowWatermark())
	old.Finish(io.ErrUnexpectedEOF)
	late.Finish(io.ErrUnexpectedEOF)
	fresh.Finish(io.ErrUnexpectedEOF)
	pick()("A").Finish(io.ErrUnexpectedEOF)
	require.Zero(t, log.starts, "old streams must not trigger a new detection")
	pick()("A").Finish(io.ErrUnexpectedEOF)
	require.Equal(t, 1, log.starts, "the first stream after returning to A was lost")
}

func TestNativeChangeDuringPartialCheck(t *testing.T) {
	t.Parallel()
	for _, at := range []time.Duration{7700 * time.Millisecond, 11200 * time.Millisecond} {
		t.Run(at.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				f.probes.measure = func(context.Context, string) (time.Duration, error) {
					time.Sleep(50 * time.Millisecond)
					return 50 * time.Millisecond, nil
				}
				var mu sync.Mutex
				checks := map[string]int{}
				f.probes.verify = func(ctx context.Context, tag string, target Target) error {
					mu.Lock()
					checks[tag+target.Exit]++
					mu.Unlock()
					if tag == "B" {
						return nil
					}
					<-ctx.Done()
					return ctx.Err()
				}
				stall := func(tag string) {
					for i := range 3 {
						if i > 0 {
							time.Sleep(700 * time.Millisecond)
						}
						f.send(tag)
					}
					time.Sleep(1800 * time.Millisecond)
					synctest.Wait()
				}
				f.Pick("A")
				start := time.Now()
				stall("A")
				time.Sleep(time.Until(start.Add(at)))
				synctest.Wait()
				require.Equal(t, 2, f.running(), "the old source pair must still be pending")
				require.Equal(t, "C", f.Pick("C"))
				f.traffic("C")
				require.Empty(t, f.pin)
				require.Empty(t, f.quarantine)
				require.Zero(t, f.running())
				first := f.admitted()
				require.Equal(t, map[time.Duration]int{7700 * time.Millisecond: 4, 11200 * time.Millisecond: 8}[at], first)
				clear(checks)
				second := time.Now()
				stall("C")
				require.Greater(t, f.admitted(), first, "a new failure after the native reply needs its own checks")
				time.Sleep(5550 * time.Millisecond)
				synctest.Wait()
				require.Equal(t, 3, f.running(), "both source probes and the old path as a reserve")
				time.Sleep(time.Until(second.Add(15750*time.Millisecond - time.Nanosecond)))
				synctest.Wait()
				require.Equal(t, "C", f.Pick("C"), "reserve success alone cannot end the second source round")
				time.Sleep(time.Nanosecond)
				synctest.Wait()
				require.Equal(t, "B", f.Pick("C"))
				require.Equal(t, map[string]int{"Cx": 2, "Cy": 2, "Ax": 1, "Bx": 1, "By": 1}, checks)
				require.Equal(t, first+9, f.admitted())
				require.Len(t, f.budget.episodes, 2)
				require.Len(t, f.quarantine, 1)
				require.True(t, f.quarantine["C"].partial)
				before := f.admitted()
				f.stall("B")
				require.Equal(t, before, f.admitted(), "a third episode cannot spend the cascade slot")
			})
		})
	}
}

func TestNativeChangeRequiresCurrentReply(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{
		"no reply", "queued only", "canceled", "old reply", "different tag",
		"returned", "new selection", "policy", "network", "old progress", "budget",
	} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				f.stall("A")
				if mode == "old progress" {
					f.traffic("A") // The old episode ended before the native change.
				}
				require.Equal(t, "C", f.Pick("C"))
				synctest.Wait()
				next := "C"
				switch mode {
				case "no reply":
					f.send("C")
				case "queued only":
					id := f.id.Add(1)
					emit(f.Monitor, id, "C", session.FlowQueued)
					emit(f.Monitor, id, "C", session.FlowFirstReply)
				case "canceled":
					f.send("C")
					emit(f.Monitor, f.id.Load(), "C", session.FlowCanceled)
					emit(f.Monitor, f.id.Load(), "C", session.FlowFirstReply)
				case "old reply":
					emit(f.Monitor, 1, "A", session.FlowFirstReply)
				case "different tag":
					next = f.Pick("B")
					f.traffic("B")
				case "returned":
					f.traffic("C")
					next = f.Pick("A")
				case "new selection":
					f.traffic("C")
					f.Pick("B")
					f.Pick("C")
					f.traffic("C")
				case "network":
					f.traffic("C")
					f.Update(f.policy, true, 2)
				case "policy":
					f.Update(f.policy, true, 1)
					f.Pick("C")
					f.traffic("C")
				case "old progress":
					f.traffic("C")
				case "budget":
					f.traffic("C")
					f.fillBudget(t, 22-f.admitted())
				}
				before := f.admitted()
				f.stall(next)
				require.Equal(t, before, f.admitted())
				require.Empty(t, f.pin)
				require.Empty(t, f.quarantine)
			})
		})
	}
}

func TestNativeChangeConsumesOneSlot(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"progress", "rerouted", "expired"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
					<-ctx.Done()
					return 0, ctx.Err()
				}
				f.stall("A")
				first := time.Now()
				f.Pick("C")
				f.traffic("C")
				if mode == "expired" {
					time.Sleep(30 * time.Second)
				} else {
					time.Sleep(27 * time.Second)
				}
				before := f.admitted()
				f.stall("C")
				require.Greater(t, f.admitted(), before)
				next := "C"
				if mode == "rerouted" {
					next = f.Pick("B")
				}
				f.traffic(next)
				time.Sleep(time.Until(first.Add(33 * time.Second)))
				before = f.admitted()
				f.stall(next)
				require.Equal(t, before, f.admitted(), "the first admission expired but the second still owns the window")
				require.Empty(t, f.pin)
			})
		})
	}
}

func TestPerTagRetryAndGlobalAdmission(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.healthy["B"], f.healthy["C"] = false, false
		for _, delay := range []time.Duration{34, 67, 133} {
			f.fail("A")
			time.Sleep(delay * time.Second)
		}
		f.fail("A") // The next retry for A is at least five minutes away.
		before := f.requests.Load()
		f.fail("B")
		require.Equal(t, before, f.requests.Load(), "shared admission still protects the cascade slot")
		time.Sleep(30 * time.Second)
		f.fail("B")
		require.Greater(t, f.requests.Load(), before, "A's delay must not block B")
		f.traffic("B")
		time.Sleep(time.Minute)
		before = f.requests.Load()
		f.fail("A")
		require.Equal(t, before, f.requests.Load(), "B's progress must not reset A's delay")
		f.traffic("A")
		f.fail("A")
		require.Greater(t, f.requests.Load(), before, "fresh A progress clears A's delay")
	})
}
