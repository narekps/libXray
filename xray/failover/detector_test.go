package failover

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xtls/xray-core/common/session"
)

func TestDetectorWindow(t *testing.T) {
	t.Parallel()
	var clock replyClock
	now := time.Now()
	if got := clock.threshold(now); got != 1800*time.Millisecond {
		t.Errorf("empty threshold = %v, want 1.8s", got)
	}
	clock.record(now, 2*time.Second)
	if got := clock.threshold(now); got != 4500*time.Millisecond {
		t.Errorf("threshold for 2s = %v, want 4.5s", got)
	}
	for _, tc := range []struct {
		interval time.Duration
		want     int
	}{
		{10*time.Second - time.Millisecond, 1},
		{10 * time.Second, 1},
		{10*time.Second + time.Millisecond, 0},
	} {
		t.Run(tc.interval.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				m, log := detectorPair()
				emit(m, 1, "A", session.FlowFailed)
				time.Sleep(time.Second)
				emit(m, 2, "A", session.FlowFailed)
				if log.starts != 0 {
					t.Fatal("two flows started a check")
				}
				time.Sleep(tc.interval - time.Second)
				emit(m, 3, "A", session.FlowFailed)
				if log.starts != tc.want {
					t.Fatalf("starts = %d, want %d", log.starts, tc.want)
				}
			})
		})
	}
}

func emit(m *Monitor, id uint64, tag string, kind session.FlowKind) {
	m.OnFlow(session.FlowEvent{ID: id, Tag: tag, Kind: kind, At: time.Now()})
}

type detectionLog struct {
	starts int
	source string
	done   <-chan struct{}
}

func testPolicy() Policy {
	return Policy{V: 1, Enabled: true, Paths: []Path{{Tag: "A", Exit: "one"}, {Tag: "B", Exit: "two"}}}
}

func detectorPair() (*Monitor, *detectionLog) {
	log := new(detectionLog)
	m := &Monitor{
		watermark: func() uint64 { return 0 },
		startLocked: func(ctx context.Context, source string) {
			log.starts++
			log.source = source
			log.done = ctx.Done()
		},
	}
	m.resetLocked(testPolicy(), true)
	m.selectLocked("A")
	return m, log
}

func TestReplyHistory(t *testing.T) {
	t.Parallel()
	now := time.Now()
	var clock replyClock
	clock.record(now, 3*time.Second)
	require.Equal(t, 5*time.Second, clock.threshold(now))
	clock.record(now, time.Second)
	require.Equal(t, 2500*time.Millisecond, clock.threshold(now), "even sample count uses lower median")
	for range 8 {
		clock.record(now, 2*time.Second)
	}
	for range 7 {
		clock.record(now, time.Millisecond)
	}
	require.Equal(t, 4500*time.Millisecond, clock.threshold(now))
	clock.record(now, time.Millisecond)
	require.Equal(t, 1800*time.Millisecond, clock.threshold(now), "only the last 15 replies count")

	clock = replyClock{}
	clock.record(now, 2*time.Second)
	require.Equal(t, 4500*time.Millisecond, clock.threshold(now.Add(time.Minute-time.Millisecond)))
	require.Equal(t, 1800*time.Millisecond, clock.threshold(now.Add(time.Minute)))
	clock.record(now.Add(time.Minute), time.Second)
	clock.record(now.Add(2*time.Minute), 2*time.Second)
	require.Equal(t, 4500*time.Millisecond, clock.threshold(now.Add(2*time.Minute)), "expiry also applies before appending")
}

func TestDetectorTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m, log := detectorPair()
		emit(m, 1, "A", session.FlowSent)
		time.Sleep(2 * time.Second)
		emit(m, 1, "A", session.FlowFirstReply)
		emit(m, 2, "A", session.FlowSent)
		emit(m, 3, "A", session.FlowSent)
		emit(m, 4, "A", session.FlowSent)
		time.Sleep(4500*time.Millisecond - time.Millisecond)
		m.mu.Lock()
		before := log.starts
		m.mu.Unlock()
		require.Zero(t, before)
		time.Sleep(time.Millisecond)
		synctest.Wait()
		require.Equal(t, 1, log.starts)
		require.True(t, m.continuingLocked(m.active))
		time.Sleep(11 * time.Second)
		require.True(t, m.continuingLocked(m.active), "pending timeouts still count")
		for id := uint64(2); id <= 4; id++ {
			emit(m, id, "A", session.FlowFailed)
		}
		require.Empty(t, m.pending)
		require.False(t, m.continuingLocked(m.active), "timeout followed by failure counts only once")
		require.Equal(t, 1, log.starts)
	})
}

func TestDetectorNoBackgroundRetry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m, log := detectorPair()
		for id := uint64(1); id <= 3; id++ {
			emit(m, id, "A", session.FlowFailed)
		}
		require.Equal(t, 1, log.starts)
		d := m.active
		require.False(t, m.continuingLocked(d))
		emit(m, 4, "B", session.FlowFailed)
		require.False(t, m.continuingLocked(d))
		emit(m, 5, "A", session.FlowFailed)
		require.True(t, m.continuingLocked(d))
		time.Sleep(10 * time.Second)
		require.True(t, m.continuingLocked(d))
		time.Sleep(time.Millisecond)
		require.False(t, m.continuingLocked(d))
		m.finishLocked(d)
		time.Sleep(5 * time.Minute)
		require.Equal(t, 1, log.starts)
		require.Empty(t, m.pending)
	})
}

func TestDetectorSelectionAndProgress(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m, log := detectorPair()
		emit(m, 1, "A", session.FlowFailed)
		emit(m, 2, "A", session.FlowFailed)
		m.selectLocked("B")
		emit(m, 3, "A", session.FlowFailed)
		require.Zero(t, log.starts, "third symptom on a previously selected tag")
		emit(m, 4, "B", session.FlowFailed)
		emit(m, 5, "B", session.FlowFailed)
		emit(m, 6, "A", session.FlowSent)
		emit(m, 6, "A", session.FlowFirstReply)
		emit(m, 7, "B", session.FlowFailed)
		require.Equal(t, "B", log.source)
		old := m.active
		emit(m, 8, "A", session.FlowSent)
		emit(m, 8, "A", session.FlowFirstReply)
		require.Same(t, old, m.active)
		emit(m, 9, "B", session.FlowSent)
		emit(m, 9, "B", session.FlowFirstReply)
		require.Nil(t, m.active)
		select {
		case <-log.done:
		default:
			t.Fatal("progress did not cancel checks")
		}
		emit(m, 10, "B", session.FlowFailed)
		emit(m, 11, "B", session.FlowFailed)
		require.Equal(t, 1, log.starts, "progress clears the series")
		emit(m, 12, "B", session.FlowFailed)
		require.Equal(t, 2, log.starts)
		emit(m, 13, "B", session.FlowFailed)
		m.finishLocked(old)
		require.False(t, m.continuingLocked(old))
		require.True(t, m.continuingLocked(m.active))
		m.selectLocked("A")
		select {
		case <-log.done:
		default:
			t.Fatal("new selection did not cancel checks")
		}
		require.Nil(t, m.active)
	})
}

func TestDetectorGeneration(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m, log := detectorPair()
		emit(m, 1, "A", session.FlowSent)
		for id := uint64(2); id <= 4; id++ {
			emit(m, id, "A", session.FlowFailed)
		}
		require.Equal(t, 1, log.starts)
		m.watermark = func() uint64 { return 6 }
		m.resetLocked(testPolicy(), true)
		select {
		case <-log.done:
		default:
			t.Fatal("new generation did not cancel checks")
		}
		m.selectLocked("A")
		emit(m, 7, "A", session.FlowFailed)
		emit(m, 8, "A", session.FlowFailed)
		emit(m, 6, "A", session.FlowFailed)
		emit(m, 5, "A", session.FlowSent)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.Empty(t, m.pending)
		require.Equal(t, 1, log.starts, "late failure or timer admitted an old flow")
		emit(m, 9, "A", session.FlowFailed)
		require.Equal(t, 2, log.starts)
		d := m.active
		emit(m, 1, "A", session.FlowFirstReply)
		require.Same(t, d, m.active)
		select {
		case <-log.done:
			t.Fatal("late reply canceled fresh work")
		default:
		}
	})
}

func TestDetectorInactiveAndCanceled(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m, log := detectorPair()
		for _, tc := range []struct {
			policy Policy
			ready  bool
			tag    string
		}{
			{testPolicy(), false, "A"},
			{Policy{V: 1, Paths: testPolicy().Paths}, true, "A"},
			{Policy{V: 2, Enabled: true, Paths: testPolicy().Paths}, true, "A"},
			{testPolicy(), true, "other"},
		} {
			m.resetLocked(tc.policy, tc.ready)
			m.selectLocked(tc.tag)
			for id := uint64(1); id <= 3; id++ {
				emit(m, id, tc.tag, session.FlowFailed)
			}
			emit(m, 4, tc.tag, session.FlowSent)
			require.Empty(t, m.pending)
			require.Zero(t, log.starts)
		}
		m.resetLocked(testPolicy(), true)
		m.selectLocked("A")
		for id := uint64(5); id <= 7; id++ {
			emit(m, id, "A", session.FlowSent)
			emit(m, id, "A", session.FlowCanceled)
		}
		time.Sleep(3 * time.Second)
		synctest.Wait()
		require.Empty(t, m.pending)
		require.Zero(t, log.starts)
	})
}

func TestDetectorConcurrentFlows(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m, log := detectorPair()
		for id := uint64(1); id <= 64; id++ {
			go func() {
				emit(m, id, "A", session.FlowSent)
				time.Sleep(1800 * time.Millisecond)
				emit(m, id, "A", session.FlowFailed)
			}()
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.Equal(t, 1, log.starts)
		require.Empty(t, m.pending)
	})
}
