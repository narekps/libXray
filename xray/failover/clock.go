package failover

import (
	"slices"
	"time"
)

const (
	minWait   = 1800 * time.Millisecond
	maxWait   = 5 * time.Second
	sampleTTL = time.Minute
)

// replyClock measures the first nonempty response per path. All timestamps
// come from the process's monotonic clock, including the core's flow events.
type replyClock struct {
	samples [15]time.Duration
	count   int
	last    time.Time
}

func (c *replyClock) expire(now time.Time) {
	if now.Sub(c.last) >= sampleTTL {
		c.count = 0
	}
}

func (c *replyClock) record(now time.Time, elapsed time.Duration) {
	c.expire(now)
	if c.count == len(c.samples) {
		copy(c.samples[:], c.samples[1:])
		c.count--
	}
	c.samples[c.count] = elapsed
	c.count++
	c.last = now
}

func (c *replyClock) median(now time.Time) (time.Duration, bool) {
	c.expire(now)
	if c.count == 0 {
		return 0, false
	}
	sorted := c.samples
	slices.Sort(sorted[:c.count])
	return sorted[(c.count-1)/2], true
}

func (c *replyClock) threshold(now time.Time) time.Duration {
	median, _ := c.median(now)
	// Limit before doubling to avoid overflowing a duration.
	return min(maxWait, max(minWait, 2*min(median, maxWait)+500*time.Millisecond))
}
