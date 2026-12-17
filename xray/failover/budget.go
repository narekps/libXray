package failover

import "time"

const (
	maxEpisode    = 11
	maxRequests   = 22
	maxConcurrent = 3
)

// The budget belongs to the instance, not the policy generation. All accesses
// are under Monitor.mu. A canceled request still consumes its window slot.
type budget struct {
	requests, episodes []time.Time
	running            int
}

func recent(times []time.Time, cutoff time.Time) []time.Time {
	for len(times) > 0 && !times[0].After(cutoff) {
		times = times[1:]
	}
	return times
}

func (b *budget) admit(now time.Time, cascade bool) bool {
	b.episodes = recent(b.episodes, now.Add(-30*time.Second))
	b.requests = recent(b.requests, now.Add(-time.Minute))
	if len(b.episodes) >= 2 || len(b.episodes) == 1 && !cascade || len(b.requests) > maxRequests-2 {
		return false
	}
	b.episodes = append(b.episodes, now)
	return true
}

func (b *budget) acquire(now time.Time, d *detection) bool {
	b.requests = recent(b.requests, now.Add(-time.Minute))
	if b.running >= maxConcurrent || len(b.requests) >= maxRequests || d != nil && d.requests >= maxEpisode {
		return false
	}
	if d != nil {
		d.requests++
	}
	b.requests = append(b.requests, now)
	b.running++
	return true
}

func (m *Monitor) requestLocked(d *detection) func() {
	if !m.budget.acquire(time.Now(), d) {
		return nil
	}
	m.trace.probes(1, m.budget.running)
	return func() {
		m.mu.Lock()
		m.budget.running--
		m.mu.Unlock()
	}
}

// Reserve the full second episode until the early cascade window ends.
func (m *Monitor) recoveryDueLocked(now time.Time, n int) time.Time {
	b := &m.budget
	b.requests = recent(b.requests, now.Add(-time.Minute))
	if extra := len(b.requests) + n - maxRequests; extra > 0 {
		return b.requests[extra-1].Add(time.Minute)
	}
	if m.cascade && len(b.requests)+n > maxRequests-maxEpisode {
		return m.switched.Add(30 * time.Second)
	}
	return time.Time{}
}
