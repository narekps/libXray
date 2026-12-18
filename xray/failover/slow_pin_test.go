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

func pinReserve(t *testing.T, mode string) *monitorFixture {
	t.Helper()
	f := setupMonitor(t)
	delay := 1800 * time.Millisecond
	wait := delay + firstRoundLimit
	switch mode {
	case "fast":
		delay--
		wait = sourceLimit
	case "partial":
		wait += 7 * time.Second
	case "reset":
		wait = confirmationDelay
	}
	f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
		if tag == "B" {
			time.Sleep(delay)
			return delay, nil
		}
		if tag == "A" && mode == "reset" {
			return 0, io.EOF
		}
		<-ctx.Done()
		return 0, ctx.Err()
	}
	f.probes.verify = func(ctx context.Context, tag string, target Target) error {
		if tag == "B" {
			return nil
		}
		<-ctx.Done()
		return ctx.Err()
	}
	if mode == "partial" {
		f.stall("A")
	} else {
		f.stallQueued("A")
	}
	time.Sleep(wait)
	synctest.Wait()
	require.Equal(t, "B", f.Pick("A"))
	require.Zero(t, f.running())
	f.probes.measure = func(ctx context.Context, tag string) (time.Duration, error) {
		if tag == "C" {
			select {
			case <-time.After(3 * time.Second):
				return 3 * time.Second, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		<-ctx.Done()
		return 0, ctx.Err()
	}
	f.probes.verify = func(ctx context.Context, tag string, target Target) error {
		<-ctx.Done()
		return ctx.Err()
	}
	return f
}

func TestSlowPinCascade(t *testing.T) {
	t.Parallel()
	// Milliseconds from pinning B. A reply from an older request can still
	// arrive after new requests have started hanging on the same path.
	type stream struct{ queued, reply int }
	for _, tc := range []struct {
		name              string
		initial           []stream
		outage, lastReply int
	}{
		{"late reply during outage", []stream{{112, 2053}, {814, 4168}, {1508, 0}}, 2111, 4168},
		{"three queued before first reply", []stream{{142, 3475}, {843, 0}, {1541, 5657}, {2252, 4166}, {2945, 0}}, 3534, 5657},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := pinReserve(t, "slow")
				require.Equal(t, 5, f.admitted())
				start := time.Now()
				schedule := func(s stream) {
					time.AfterFunc(time.Duration(s.queued)*time.Millisecond, func() {
						id := f.id.Add(1)
						emit(f.Monitor, id, "B", session.FlowQueued)
						if s.reply > 0 {
							time.Sleep(time.Duration(s.reply-s.queued-500) * time.Millisecond)
							emit(f.Monitor, id, "B", session.FlowSent)
							time.Sleep(500 * time.Millisecond)
							emit(f.Monitor, id, "B", session.FlowFirstReply)
						}
					})
				}
				for _, s := range tc.initial {
					schedule(s)
				}
				for i := range 8 {
					schedule(stream{queued: tc.outage + 16 + 700*i})
				}
				time.Sleep(time.Duration(tc.lastReply) * time.Millisecond)
				synctest.Wait()
				require.Equal(t, 5, f.admitted(), "initial requests spent the cascade slot before progress")
				outage := start.Add(time.Duration(tc.outage) * time.Millisecond)
				time.Sleep(time.Until(outage.Add(4 * time.Second)))
				synctest.Wait()
				require.Equal(t, 7, f.admitted(), "fresh requests should start a second episode")
				time.Sleep(8500 * time.Millisecond)
				synctest.Wait()
				require.Equal(t, "C", f.Pick("A"))
				require.Equal(t, 9, f.admitted())
				require.Zero(t, f.running())
				f.stall("C")
				require.Len(t, f.budget.episodes, 2, "no third admission within 30 seconds")
			})
		})
	}
}

func TestSlowPinLateFlush(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := pinReserve(t, "slow")
		f.probes.verify = func(ctx context.Context, tag string, target Target) error {
			if tag == "C" {
				return nil
			}
			<-ctx.Done()
			return ctx.Err()
		}
		for range 3 {
			emit(f.Monitor, f.id.Add(1), "B", session.FlowQueued)
		}
		id := f.id.Load()
		time.Sleep(time.Second)
		f.traffic("B")
		time.Sleep(4*time.Second - time.Nanosecond)
		synctest.Wait()
		require.Equal(t, 5, f.admitted(), "a first reply must not shorten existing timers")
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		require.Equal(t, 7, f.admitted())
		time.Sleep(6 * time.Second)
		emit(f.Monitor, id, "B", session.FlowSent)
		time.Sleep(2500 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, "B", f.Pick("A"), "a late flush requires both rounds")
		require.Equal(t, 13, f.admitted(), "two GETs, four source checks and both reserve checks")
		require.Equal(t, 2, f.running())
		time.Sleep(7 * time.Second)
		synctest.Wait()
		require.Equal(t, "C", f.Pick("A"))
		require.True(t, f.quarantine["B"].partial)
		require.Zero(t, f.running())
	})
}

func TestSlowPinWindow(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"slow", "reset", "fast", "partial", "boundary", "delayed", "expired", "reply", "sent only", "failure", "new network", "progress"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := pinReserve(t, mode)
				before := f.admitted()
				wait := 1800 * time.Millisecond
				kind := session.FlowQueued
				var deliveryLag time.Duration
				switch mode {
				case "slow", "reset", "progress":
					wait = 5 * time.Second
				case "boundary":
					time.Sleep(5*time.Second - time.Nanosecond)
					wait = 5 * time.Second
				case "delayed":
					// Queued at 4.99s, delivered after the 5s window.
					deliveryLag = 20 * time.Millisecond
					time.Sleep(4990*time.Millisecond + deliveryLag)
					wait = 5*time.Second - deliveryLag
				case "expired":
					time.Sleep(5 * time.Second)
				case "reply":
					f.traffic("B")
				case "sent only":
					kind = session.FlowSent
				case "failure":
					kind = session.FlowFailed
					wait = 0
				case "new network":
					f.Update(f.policy, true, 2)
					f.Pick("B")
				}
				for range 3 {
					f.OnFlow(session.FlowEvent{ID: f.id.Add(1), Tag: "B", Kind: kind, At: time.Now().Add(-deliveryLag)})
				}
				if wait > 0 {
					if mode == "slow" {
						time.Sleep(time.Second)
						emit(f.Monitor, f.id.Load(), "B", session.FlowSent)
						wait -= time.Second
					}
					time.Sleep(wait - time.Nanosecond)
					synctest.Wait()
					require.Equal(t, before, f.admitted())
					time.Sleep(time.Nanosecond)
				}
				synctest.Wait()
				if mode == "new network" {
					f.mu.Lock()
					symptom := f.pending[f.id.Load()].symptom
					f.mu.Unlock()
					require.NotNil(t, symptom, "new networks use the normal threshold")
					require.Equal(t, before, f.admitted(), "network changes do not refund the first admission")
					return
				}
				require.Equal(t, before+2, f.admitted())
				if mode == "progress" {
					f.traffic("B")
					require.Zero(t, f.running())
					f.stallQueued("B")
					require.Equal(t, before+2, f.admitted(), "progress does not refund the cascade slot")
				}
			})
		})
	}
}
