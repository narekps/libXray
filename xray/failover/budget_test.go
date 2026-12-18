package failover

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRequestBudget(t *testing.T) {
	t.Parallel()
	var b budget
	now := time.Now()
	d := new(detection)
	for range 3 {
		require.True(t, b.acquire(now, d))
	}
	require.False(t, b.acquire(now, d))
	b.running -= 3
	for range 8 {
		require.True(t, b.acquire(now, d))
		b.running--
	}
	require.False(t, b.acquire(now, d), "twelfth request")
	d = new(detection)
	for range 10 {
		require.True(t, b.acquire(now.Add(time.Second), d))
		b.running--
	}
	require.True(t, b.acquire(now.Add(2*time.Second), nil), "recovery shares the same budget")
	b.running--
	require.False(t, b.acquire(now.Add(time.Minute-time.Nanosecond), d))
	require.True(t, b.acquire(now.Add(time.Minute), d))
	require.False(t, b.acquire(now.Add(time.Minute), d), "episode cap outlives window")
}

func TestEpisodeAdmission(t *testing.T) {
	t.Parallel()
	var b budget
	now := time.Now()
	require.True(t, b.admit(now, false))
	require.False(t, b.admit(now.Add(time.Second), false))
	require.True(t, b.admit(now.Add(2*time.Second), true))
	require.False(t, b.admit(now.Add(29*time.Second), true))
	require.True(t, b.admit(now.Add(30*time.Second), true))
}

func TestPersistentBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.fail("A")
		require.Equal(t, "B", f.Pick("A"))
		f.Update(f.policy, false, 1)
		f.Update(f.policy, true, 2)
		before := f.requests.Load()
		f.fail("A")
		require.Equal(t, before, f.requests.Load(), "network reset spent the reserved cascade slot")
		time.Sleep(time.Minute)
		f.fillBudget(t, 22)
		f.Update(testPolicy(), true, 2)
		f.Update(Policy{}, false, 2)
		f.Update(f.policy, true, 3)
		f.fail("A")
		require.Equal(t, "A", f.Pick("A"))
		require.Equal(t, before, f.requests.Load())
		time.Sleep(time.Minute)
		f.fail("A")
		require.Equal(t, "B", f.Pick("A"))
	})
}

func TestUncertainty(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.healthy["B"], f.healthy["C"] = false, false
		for _, seconds := range []int{30, 60, 120, 300, 300} {
			before := f.requests.Load()
			f.fail("A")
			require.Greater(t, f.requests.Load(), before)
			require.Equal(t, "A", f.Pick("A"))
			f.mu.Lock()
			delay := time.Until(f.retry["A"].at)
			f.mu.Unlock()
			base := time.Duration(seconds) * time.Second
			require.GreaterOrEqual(t, delay, base)
			require.LessOrEqual(t, delay, base+base/10)
			if seconds > 30 {
				before = f.requests.Load()
				time.Sleep(delay - 3*time.Second)
				f.stall("A")
				require.Equal(t, before, f.requests.Load(), "retry delay still in force")
				time.Sleep(1200 * time.Millisecond)
			} else {
				time.Sleep(delay)
			}
		}
		f.traffic("A")
		f.mu.Lock()
		cleared := f.retry["A"].at.IsZero()
		f.mu.Unlock()
		require.True(t, cleared)
		time.Sleep(30 * time.Second)
		f.fail("A")
		f.mu.Lock()
		delay := time.Until(f.retry["A"].at)
		f.mu.Unlock()
		require.GreaterOrEqual(t, delay, 30*time.Second)
		require.LessOrEqual(t, delay, 33*time.Second)
	})
}

func (f *monitorFixture) fillBudget(t *testing.T, n int) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	for range n {
		require.True(t, f.budget.acquire(time.Now(), nil))
		f.budget.running--
	}
}

func TestRecoverySharesRollingWindow(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := setupMonitor(t)
		f.fail("A")
		require.Equal(t, "B", f.Pick("A"))
		f.healthy["A"] = true
		f.fillBudget(t, 19)
		// Three episode requests started at 1.8s (two) and 5.8s (one).
		// At 61.8s the two oldest expire and allow the overdue round.
		time.Sleep(30 * time.Second)
		f.traffic("B")
		require.Empty(t, f.recorded())
		time.Sleep(26*time.Second - time.Millisecond)
		f.traffic("B")
		require.Empty(t, f.recorded())
		time.Sleep(time.Millisecond)
		synctest.Wait()
		require.Equal(t, []string{"A"}, f.recorded())
		require.Equal(t, "B", f.Pick("A"))
	})
}
