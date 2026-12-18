package failover

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"
)

type Decision struct{ Tag, Reason string }

const (
	fullFailure       = "full"
	partialFailure    = "partial"
	sourceLimit       = 5 * time.Second
	slowReserveGET    = 1800 * time.Millisecond
	firstRoundLimit   = 5500 * time.Millisecond
	confirmationDelay = 4 * time.Second
)

type episode struct {
	m        *Monitor
	d        *detection
	probes   probeSet
	origin   Path
	reserves []Path
	pair     []Target
}

// Evaluate evaluates the detection scheduled by startLocked. The caller owns
// publication, including a final check of the token and the live outbound.
func (m *Monitor) Evaluate(ctx context.Context, source string) Decision {
	m.mu.Lock()
	d, p, probes := m.active, m.policy, m.probes
	m.mu.Unlock()
	if ctx.Err() != nil || d == nil || d.source != source || probes.router == nil || probes.measure == nil {
		return Decision{}
	}
	ranked := probes.router.RankedTags(probes.balancer)
	m.mu.Lock()
	if ctx.Err() != nil || d != m.active || source != m.selected {
		m.mu.Unlock()
		return Decision{}
	}
	if m.excludedLocked != nil {
		ranked = slices.DeleteFunc(slices.Clone(ranked), m.excludedLocked)
	}
	m.mu.Unlock()
	reserves, pair := Select(p.Paths, p.Targets, source, ranked)
	if len(reserves) == 0 {
		return Decision{}
	}
	e := episode{m: m, d: d, probes: probes, reserves: reserves, pair: pair}
	for _, path := range p.Paths {
		if path.Tag == source {
			e.origin = path
			break
		}
	}
	src, best, first := e.standard(ctx)
	if !e.continuing(ctx) {
		return Decision{}
	}
	// A slow successful GET can indicate shared congestion. Use only
	// that GET's duration, excluding the hedge delay and source wait.
	full := networkFailure(src) && best.tag != ""
	slowTimeout := full && errors.Is(src, context.DeadlineExceeded) && best.elapsed >= slowReserveGET
	if src == nil || slowTimeout {
		if first.started.IsZero() {
			first = e.firstRound(ctx)
		}
		m.mu.Lock()
		valid := first.failed && ctx.Err() == nil && m.continuingLocked(d)
		if valid && slowTimeout {
			// A flush may have arrived during the first pair. Reuse that
			// round and require partial evidence for an overdue sent stream.
			full = !m.overdueSentLocked(source)
			d.queuedOnly = full
		}
		m.mu.Unlock()
		if !valid {
			return Decision{}
		}
	}
	if full {
		m.mu.Lock()
		d.slowFull = best.elapsed >= slowReserveGET
		m.mu.Unlock()
		return Decision{best.tag, fullFailure}
	}
	if src == nil || slowTimeout {
		decision := e.partial(ctx, best, first.started)
		if decision.Tag != "" {
			// Keep both excluded reserve exits when later checking recovery.
			m.mu.Lock()
			d.reserves = reserves
			m.mu.Unlock()
		}
		return decision
	}
	return Decision{}
}

func (e *episode) continuing(ctx context.Context) bool {
	e.m.mu.Lock()
	defer e.m.mu.Unlock()
	return ctx.Err() == nil && e.m.continuingLocked(e.d)
}

// A nil release from the optional instance budget denies this request.
func (e *episode) acquire(ctx context.Context) func() {
	e.m.mu.Lock()
	defer e.m.mu.Unlock()
	if ctx.Err() != nil || e.m.active != e.d {
		return nil
	}
	if e.m.acquireLocked != nil {
		return e.m.acquireLocked(e.d)
	}
	return func() {}
}

type measurement struct {
	tag     string
	elapsed time.Duration
	err     error
	retried bool
}

func (e *episode) measure(ctx context.Context, tag string, limit time.Duration) measurement {
	release := e.acquire(ctx)
	if release == nil {
		return measurement{tag: tag, err: context.Canceled}
	}
	defer release()
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	elapsed, err := e.probes.measure(ctx, tag)
	if err == nil && ctx.Err() != nil {
		err = ctx.Err()
	}
	return measurement{tag: tag, elapsed: elapsed, err: err}
}

func (e *episode) confirm(ctx context.Context, first time.Time) bool {
	timer := time.NewTimer(confirmationDelay)
	defer timer.Stop()
	for {
		e.m.mu.Lock()
		for _, s := range e.d.trigger {
			if !s.firstError.IsZero() && s.firstError.Before(first) {
				first = s.firstError
			}
		}
		e.m.mu.Unlock()
		timer.Reset(time.Until(first.Add(confirmationDelay)))
		select {
		case <-e.d.errorUpdated:
			continue
		case <-timer.C:
			return e.continuing(ctx)
		case <-ctx.Done():
			return false
		}
	}
}

func (e *episode) sourceCheck(ctx context.Context, firstDone chan<- struct{}) measurement {
	start := time.Now()
	r := e.measure(ctx, e.d.source, sourceLimit)
	close(firstDone)
	if !networkFailure(r.err) || time.Since(start) >= confirmationDelay {
		return r
	}
	if !e.continuing(ctx) || !e.confirm(ctx, time.Now()) {
		return measurement{tag: e.d.source, err: context.Canceled}
	}
	r = e.measure(ctx, e.d.source, sourceLimit)
	r.retried = true
	// A recovered source ends this episode, including the partial branch.
	if r.err == nil {
		r.err = context.Canceled
	}
	return r
}

// standard runs one source and at most two hedged reserve GETs. Join all
// workers before moving on so no late request overlaps the next round.
func (e *episode) standard(ctx context.Context) (error, measurement, sourceRound) {
	ctx, cancel := context.WithCancel(ctx)
	backups, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	defer stop()
	results := make(chan measurement, 3)
	firstDone := make(chan struct{})
	wg.Go(func() { results <- e.sourceCheck(ctx, firstDone) })
	launched, pending := 0, 0
	launch := func() {
		tag := e.reserves[launched].Tag
		launched++
		pending++
		wg.Go(func() { results <- e.measure(backups, tag, 12*time.Second) })
	}
	launch()
	hedge := time.NewTimer(650 * time.Millisecond)
	defer hedge.Stop()
	limit := time.NewTimer(sourceLimit)
	defer limit.Stop()
	var source, best measurement
	var pendingEnded <-chan struct{}
	// A dial may finish between two overdue streams. Keep a due hedge
	// armed until fresh evidence arrives or the normal deadline expires.
	var retryHedge <-chan struct{}
	tryHedge := func() {
		if launched >= len(e.reserves) || best.tag != "" {
			return
		}
		if !e.continuing(ctx) {
			retryHedge = e.d.symptomAdded
			return
		}
		retryHedge = nil
		launch()
	}
	for source.tag == "" || pending > 0 || retryHedge != nil {
		select {
		case <-ctx.Done():
			return ctx.Err(), measurement{}, sourceRound{}
		case <-pendingEnded:
			limit.Reset(0)
		case <-limit.C:
			// After the normal deadline recheck at the first instant outside
			// the inclusive symptom window and whenever an overdue flow ends.
			e.m.mu.Lock()
			checked := time.Now()
			valid := e.m.continuingLocked(e.d)
			expires := e.d.renewed.Add(symptomWindow + time.Nanosecond)
			e.m.mu.Unlock()
			if !valid {
				return context.Canceled, measurement{}, sourceRound{}
			}
			pendingEnded = e.d.pendingEnded
			if expires.After(checked) {
				limit.Reset(time.Until(expires))
			}
		case <-hedge.C:
			tryHedge()
		case <-retryHedge:
			tryHedge()
		case r := <-results:
			if r.tag == e.d.source {
				source = r
				// A live source is sufficient to start independent checks.
				// Cancel outstanding GETs before using both slots for the pair.
				if !networkFailure(r.err) {
					return r.err, best, sourceRound{}
				}
				continue
			}
			pending--
			if best.tag == "" {
				if r.err == nil {
					best = r
					retryHedge = nil
					stop()
				} else {
					tryHedge()
				}
			}
			// A canceled hedge owns its slot until its result arrives.
			// Start the pair only while the original GET is still pending.
			if pending == 0 && best.elapsed >= slowReserveGET && e.continuing(ctx) {
				select {
				case <-firstDone:
				default:
					err, first := e.overlap(ctx, results)
					return err, best, first
				}
			}
		}
	}
	return source.err, best, sourceRound{}
}

// Only the source GET remains in results. Join both checks even if the
// pair finishes first, then evaluate the evidence together.
func (e *episode) overlap(ctx context.Context, results <-chan measurement) (error, sourceRound) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var first sourceRound
	var wg sync.WaitGroup
	wg.Go(func() { first = e.firstRound(ctx) })
	src := <-results
	if src.err != nil && !errors.Is(src.err, context.DeadlineExceeded) {
		cancel()
	}
	wg.Wait()
	// Failures observed before a confirmation retry cannot corroborate
	// its timeout. Require a fresh pair, retaining any earlier veto.
	if src.retried && first.failed {
		first = sourceRound{}
	}
	return src.err, first
}

func reserveTimeout(median, measured time.Duration) time.Duration {
	if median <= 0 {
		median = measured
	}
	if median <= 0 {
		return sourceLimit
	}
	return min(7*time.Second, max(2500*time.Millisecond, 2*min(median, 7*time.Second)+time.Second))
}

type sourceRound struct {
	started time.Time
	failed  bool
}

func (e *episode) firstRound(ctx context.Context) sourceRound {
	if len(e.pair) != 2 || e.probes.verify == nil || !e.continuing(ctx) {
		return sourceRound{}
	}
	started := time.Now()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	checks := targetChecks{episode: e, slots: make(chan struct{}, maxConcurrent)}
	checks.startPair(ctx, cancel, e.d.source, firstRoundLimit).Wait()
	return sourceRound{started, ctx.Err() == nil}
}

func (e *episode) partial(ctx context.Context, best measurement, started time.Time) Decision {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if time.Since(started) < confirmationDelay && !e.confirm(ctx, time.Now()) {
		return Decision{}
	}
	if !e.continuing(ctx) {
		return Decision{}
	}

	// Admit both source probes first. A source success or inconclusive
	// result cancels all speculative work, even a queued reserve target.
	checks := targetChecks{episode: e, slots: make(chan struct{}, maxConcurrent)}
	second := checks.startPair(ctx, cancel, e.d.source, 7*time.Second)
	winner := checks.reserve(ctx, best)
	if winner == "" {
		cancel()
	}
	second.Wait()
	if !e.continuing(ctx) {
		return Decision{}
	}
	return Decision{winner, partialFailure}
}

type targetChecks struct {
	*episode
	slots chan struct{}
}

func (e *targetChecks) reserve(ctx context.Context, best measurement) string {
	// Preserve topology/ranking order. A normal GET can supply a timing
	// sample but only the two independent targets verify a partial recovery.
	for _, p := range e.reserves {
		if p.Exit == e.origin.Exit || !e.continuing(ctx) {
			continue
		}
		e.m.mu.Lock()
		var median time.Duration
		if state := e.m.paths[p.Tag]; state != nil {
			median, _ = state.clock.median(time.Now())
		}
		e.m.mu.Unlock()
		var measured time.Duration
		if best.tag == p.Tag {
			measured = best.elapsed
		}
		attempt, stop := context.WithCancel(ctx)
		pair := e.startPair(attempt, stop, p.Tag, reserveTimeout(median, measured))
		pair.Wait()
		ok := attempt.Err() == nil
		stop()
		if ok {
			return p.Tag
		}
	}
	return ""
}

// Start probes in order, waiting for a free slot before spending budget
// or starting the per-target deadline. A failed pair cancels its context.
func (e *targetChecks) startPair(ctx context.Context, cancel context.CancelFunc, tag string, timeout time.Duration) *sync.WaitGroup {
	var wg sync.WaitGroup
	for _, target := range e.pair {
		select {
		case <-ctx.Done():
			return &wg
		case e.slots <- struct{}{}:
		}
		release := e.acquire(ctx)
		if release == nil {
			<-e.slots
			cancel()
			break
		}
		wg.Go(func() {
			defer func() {
				release()
				<-e.slots
			}()
			probe, stop := context.WithTimeout(ctx, timeout)
			defer stop()
			err := e.probes.verify(probe, tag, target)
			if err == nil {
				err = probe.Err()
			}
			if tag == e.d.source {
				if !networkFailure(err) {
					cancel()
				}
			} else if err != nil {
				cancel()
			}
		})
	}
	return &wg
}
