package failover

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/session"
)

func TestQueuedFlow(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m, log := detectorPair()
		emit(m, 1, "A", session.FlowQueued)
		require.Len(t, m.pending, 1)
		timer := m.pending[1].timer
		time.Sleep(time.Second)
		emit(m, 1, "A", session.FlowSent)
		require.Same(t, timer, m.pending[1].timer)
		time.Sleep(800 * time.Millisecond)
		synctest.Wait()
		emit(m, 2, "A", session.FlowFailed)
		require.Zero(t, log.starts)
		emit(m, 3, "A", session.FlowFailed)
		require.Equal(t, 1, log.starts)
		require.True(t, m.continuingLocked(m.active))
		time.Sleep(200 * time.Millisecond)
		emit(m, 1, "A", session.FlowFirstReply)
		require.Nil(t, m.active)
		require.Empty(t, m.pending)
		median, ok := m.paths["A"].clock.median(time.Now())
		require.True(t, ok)
		require.Equal(t, time.Second, median, "latency starts at flush")
	})
	synctest.Test(t, func(t *testing.T) {
		m, log := detectorPair()
		for id := uint64(1); id <= 3; id++ {
			emit(m, id, "A", session.FlowQueued)
			emit(m, id, "A", session.FlowCanceled)
		}
		emit(m, 4, "A", session.FlowQueued)
		emit(m, 4, "A", session.FlowFirstReply)
		require.Zero(t, m.paths["A"].clock.count, "no sample before flush")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.Empty(t, m.pending)
		require.Zero(t, log.starts)
	})
	synctest.Test(t, func(t *testing.T) {
		m, log := detectorPair()
		emit(m, 1, "A", session.FlowQueued)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		emit(m, 1, "A", session.FlowSent)
		emit(m, 1, "A", session.FlowFailed)
		emit(m, 2, "A", session.FlowFailed)
		require.Zero(t, log.starts, "one symptom per stream")
		emit(m, 3, "A", session.FlowFailed)
		require.Equal(t, 1, log.starts)
		require.False(t, m.continuingLocked(m.active))
	})
}

func TestQueuedHang(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.Pick("A")
		begin := time.Now()
		var checks []time.Duration
		f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
			if tag == "A" {
				checks = append(checks, time.Since(begin))
				<-ctx.Done()
				return 0, ctx.Err()
			}
			return time.Millisecond, nil
		}
		for range 3 {
			emit(f.Monitor, f.id.Add(1), "A", session.FlowQueued)
			time.Sleep(700 * time.Millisecond)
		}
		time.Sleep(6100 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, []time.Duration{3200 * time.Millisecond}, checks)
		require.Equal(t, "B", f.Pick("A"))
	})
}

func TestQueuedRetries(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"outage", "recovers", "late evidence", "progress", "generation"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				f.Pick("A")
				begin := time.Now()
				var checks []time.Duration
				f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
					if tag == "A" {
						checks = append(checks, time.Since(begin))
						if mode != "recovers" || time.Since(begin) < 4*time.Second {
							return 0, io.EOF
						}
					}
					return time.Millisecond, nil
				}
				// A queued stream times out at 1.8s, before the handler
				// reports exhaustion of the five attempts at 2.08s.
				for i := range 6 {
					if mode == "late evidence" && i == 3 {
						time.Sleep(time.Millisecond)
					}
					if mode != "late evidence" {
						time.Sleep(time.Until(begin.Add(time.Duration(i) * 700 * time.Millisecond)))
					}
					id := f.id.Add(1)
					emit(f.Monitor, id, "A", session.FlowQueued)
					first := time.Now().Add(20 * time.Millisecond)
					if mode == "late evidence" && i >= 3 || mode == "progress" && i == 5 {
						continue
					}
					time.AfterFunc(time.Until(first.Add(2060*time.Millisecond)), func() {
						f.OnFlow(session.FlowEvent{ID: id, Tag: "A", Kind: session.FlowFailed, At: time.Now(), FirstDialFailure: first})
					})
				}
				if mode == "progress" {
					emit(f.Monitor, 6, "A", session.FlowSent)
					emit(f.Monitor, 6, "A", session.FlowFirstReply)
				}
				if mode == "generation" {
					f.Update(f.policy, true, 2)
					f.Pick("A")
				}
				time.Sleep(time.Until(begin.Add(4020 * time.Millisecond)))
				synctest.Wait()
				want := []time.Duration{3200 * time.Millisecond, 4020 * time.Millisecond}
				if mode == "late evidence" {
					want[0] = 1800 * time.Millisecond
				}
				if mode == "progress" || mode == "generation" {
					want = want[:1]
				}
				require.Equal(t, want, checks)
				if mode == "outage" || mode == "late evidence" {
					require.Equal(t, "B", f.Pick("A"))
				} else {
					require.Equal(t, "A", f.Pick("A"))
				}
				time.Sleep(3 * time.Second)
			})
		})
	}
}

func TestQueuedCancellationDuringConfirmation(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"confirm", "blocked", "partial", "renewal"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := setupMonitor(t)
				f.Pick("A")
				normal := f.probes.measure
				if mode == "blocked" {
					f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
						f.requests.Add(1)
						<-ctx.Done()
						return 0, ctx.Err()
					}
				}
				begin := time.Now()
				for range 3 {
					emit(f.Monitor, f.id.Add(1), "A", session.FlowQueued)
				}
				time.Sleep(time.Millisecond)
				emit(f.Monitor, f.id.Add(1), "A", session.FlowQueued)
				time.Sleep(1999 * time.Millisecond)
				synctest.Wait()
				require.Equal(t, int32(2), f.requests.Load())
				current := func() *detection {
					f.mu.Lock()
					defer f.mu.Unlock()
					return f.active
				}
				active := current()
				require.NotNil(t, active)
				for id := uint64(1); id <= 3; id++ {
					emit(f.Monitor, id, "A", session.FlowCanceled)
				}
				require.Same(t, active, current(), "one overdue flow still needs a reply")
				if mode == "renewal" {
					emit(f.Monitor, 4, "A", session.FlowFailed)
				}
				if mode == "partial" || mode == "renewal" {
					synctest.Wait()
					require.Same(t, active, current())
					time.Sleep(4 * time.Second)
					synctest.Wait()
					require.Equal(t, "B", f.Pick("A"))
					return
				}

				emit(f.Monitor, 4, "A", session.FlowCanceled)
				synctest.Wait()
				require.Nil(t, current())
				require.Nil(t, f.working, "stop both confirmation and blocked probes immediately")
				require.Empty(t, f.pending)
				require.Zero(t, f.budget.running)
				require.Len(t, f.budget.requests, 2)
				require.Len(t, f.budget.episodes, 1)
				time.Sleep(4 * time.Second)
				synctest.Wait()
				require.True(t, f.retryAt.IsZero())
				require.Zero(t, f.retries)
				require.Empty(t, f.retryTag)
				require.Equal(t, "A", f.Pick("A"))
				f.probes.measure = normal
				f.stall("A")
				require.Equal(t, int32(2), f.requests.Load(), "keep the reserved cascade slot")
				time.Sleep(time.Until(begin.Add(30 * time.Second)))
				f.fail("A")
				require.Equal(t, "B", f.Pick("A"), "eligible at the original 30s admission boundary")
			})
		})
	}
}

func TestQueuedCancelAfterTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m, log := detectorPair()
		emit(m, 1, "A", session.FlowQueued)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		emit(m, 1, "A", session.FlowCanceled)
		emit(m, 2, "A", session.FlowFailed)
		emit(m, 3, "A", session.FlowFailed)
		require.Zero(t, log.starts)
		emit(m, 4, "A", session.FlowFailed)
		require.Equal(t, 1, log.starts)
	})
}

func TestQueuedRenewalUsesTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m, _ := detectorPair()
		for id := uint64(1); id <= 3; id++ {
			emit(m, id, "A", session.FlowFailed)
		}
		emit(m, 4, "A", session.FlowQueued)
		time.Sleep(2 * time.Second)
		emit(m, 4, "A", session.FlowFailed)
		require.Empty(t, m.pending)
		require.True(t, m.continuingLocked(m.active))
		time.Sleep(9800 * time.Millisecond)
		require.True(t, m.continuingLocked(m.active))
		time.Sleep(time.Millisecond)
		require.False(t, m.continuingLocked(m.active), "a late failure must not restart the 10s window")
	})
}
