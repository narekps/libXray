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
	targetLimit       = 7 * time.Second
	// Leave three seconds of the 30-second window for the next client reply.
	partialDecisionLimit = 27 * time.Second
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
	e.traceSelection(p.Targets)
	sourceResult, best, first := e.standard(ctx)
	e.traceEvent("best", best.tag, -1, "")
	src := sourceResult.err
	if !e.continuing(ctx) {
		return Decision{}
	}
	// A slow successful GET can indicate shared congestion. Use only
	// that GET's duration, excluding the hedge delay and source wait.
	full := networkFailure(src) && best.tag != ""
	slowTimeout := full && errors.Is(src, context.DeadlineExceeded) && best.elapsed >= slowReserveGET
	if src == nil || slowTimeout {
		if first.started.IsZero() {
			first = e.firstRound(ctx, nil)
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
		d.slowPin = best.elapsed >= slowReserveGET
		m.mu.Unlock()
		return Decision{best.tag, fullFailure}
	}
	if src == nil || slowTimeout {
		var deadline time.Time
		if best.elapsed >= slowReserveGET || src == nil && sourceResult.elapsed >= slowReserveGET {
			// Symptoms are ordered by expiry, not by the opening of each flow.
			earliest := d.trigger[0].started
			for _, s := range d.trigger[1:] {
				if s.started.Before(earliest) {
					earliest = s.started
				}
			}
			deadline = earliest.Add(partialDecisionLimit)
		}
		winner := e.partial(ctx, best, first.started, deadline)
		if winner.tag == "" {
			return Decision{}
		}
		// Only the winner's own successful target checks qualify the pin.
		// Keep both excluded reserve exits when later checking recovery.
		m.mu.Lock()
		d.publishBefore = deadline
		d.slowPin = winner.elapsed >= slowReserveGET
		d.reserves = reserves
		m.mu.Unlock()
		return Decision{winner.tag, partialFailure}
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
	tag      string
	elapsed  time.Duration
	finished time.Time
	err      error
	retried  bool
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
	finished := time.Now()
	if err == nil && ctx.Err() != nil {
		err = ctx.Err()
	}
	e.traceGet(tag, err)
	return measurement{tag: tag, elapsed: elapsed, finished: finished, err: err}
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
// workers before the second round so no late GET can affect its outcome.
func (e *episode) standard(ctx context.Context) (measurement, measurement, sourceRound) {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	results := make(chan measurement, 3)
	firstDone := make(chan struct{})
	wg.Go(func() { results <- e.sourceCheck(ctx, firstDone) })
	launched := 0
	pending := make(map[string]context.CancelFunc, len(e.reserves))
	launch := func() {
		tag := e.reserves[launched].Tag
		launched++
		backup, stop := context.WithCancel(ctx)
		pending[tag] = stop
		wg.Go(func() {
			defer stop()
			results <- e.measure(backup, tag, 12*time.Second)
		})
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
	for source.tag == "" || len(pending) > 0 || retryHedge != nil {
		select {
		case <-ctx.Done():
			return measurement{err: ctx.Err()}, measurement{}, sourceRound{}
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
				return measurement{err: context.Canceled}, measurement{}, sourceRound{}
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
				if r.err == nil && best.tag == "" && len(pending) > 0 {
					best, first := e.overlapReserve(ctx, pending, results)
					return r, best, first
				}
				if !networkFailure(r.err) {
					return r, best, sourceRound{}
				}
				continue
			}
			delete(pending, r.tag)
			if best.tag == "" {
				if r.err == nil {
					best = r
					retryHedge = nil
					for _, stop := range pending {
						stop()
					}
				} else {
					tryHedge()
				}
			}
			// A canceled hedge owns its slot until its result arrives.
			// Start the pair only while the original GET is still pending.
			if len(pending) == 0 && best.elapsed >= slowReserveGET && e.continuing(ctx) {
				select {
				case <-firstDone:
				default:
					src, first := e.overlap(ctx, results)
					return src, best, first
				}
			}
		}
	}
	return source, best, sourceRound{}
}

// A live source leaves one slot beside its first target pair. Keep only
// an already launched, independent reserve, preferring the later hedge.
func (e *episode) overlapReserve(ctx context.Context, pending map[string]context.CancelFunc, results <-chan measurement) (measurement, sourceRound) {
	var keep string
	for _, p := range e.reserves {
		if pending[p.Tag] != nil && p.Exit != e.origin.Exit {
			keep = p.Tag
		}
	}
	if keep == "" || len(e.pair) != 2 || e.probes.verify == nil {
		return measurement{}, sourceRound{}
	}

	var best measurement
	record := func(r measurement) {
		delete(pending, r.tag)
		if r.tag == keep && r.err == nil {
			best = r
		}
	}
	for tag, stop := range pending {
		if tag != keep {
			stop()
			// The canceled GET still owns its slot until release. The
			// retained result may arrive first on the same channel.
			for pending[tag] != nil {
				record(<-results)
			}
		}
	}
	first := e.firstRound(ctx, pending[keep])
	// Never extend the round to wait for the retained GET.
	select {
	case r := <-results:
		record(r)
	default:
	}
	// Timer delivery and probe cleanup can lag the actual cutoff.
	if !first.failed || !best.finished.Before(first.ended) || !best.finished.Before(first.started.Add(firstRoundLimit)) {
		best = measurement{}
	}
	return best, first
}

// Only the source GET remains in results. Join both checks even if the
// pair finishes first, then evaluate the evidence together.
func (e *episode) overlap(ctx context.Context, results <-chan measurement) (measurement, sourceRound) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var first sourceRound
	var wg sync.WaitGroup
	wg.Go(func() { first = e.firstRound(ctx, nil) })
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
	return src, first
}

func reserveTimeout(median, measured time.Duration) time.Duration {
	if median <= 0 {
		median = measured
	}
	if median <= 0 {
		return sourceLimit
	}
	return min(targetLimit, max(2500*time.Millisecond, 2*min(median, targetLimit)+time.Second))
}

type sourceRound struct {
	started, ended time.Time
	failed         bool
}

func (e *episode) firstRound(ctx context.Context, stopGET context.CancelFunc) sourceRound {
	if len(e.pair) != 2 || e.probes.verify == nil || !e.continuing(ctx) {
		return sourceRound{}
	}
	started := time.Now()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	veto := cancel
	if stopGET != nil {
		limit := time.AfterFunc(firstRoundLimit, stopGET)
		defer limit.Stop()
		defer stopGET()
		veto = func() {
			cancel()
			stopGET()
		}
	}
	checks := targetChecks{episode: e, slots: make(chan struct{}, maxConcurrent)}
	e.traceRound(1)
	pair := checks.startPair(ctx, veto, e.d.source, firstRoundLimit)
	pair.Wait()
	// Slot release and scheduling the waiter are not part of the round.
	ended := pair.finished[0]
	if pair.finished[1].After(ended) {
		ended = pair.finished[1]
	}
	return sourceRound{started: started, ended: ended, failed: ctx.Err() == nil}
}

func (e *episode) partial(ctx context.Context, best measurement, started, deadline time.Time) measurement {
	var hedgeAt time.Time
	if !deadline.IsZero() {
		var stop context.CancelFunc
		ctx, stop = context.WithDeadline(ctx, deadline)
		defer stop()
		hedgeAt = deadline.Add(-targetLimit)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if time.Since(started) < confirmationDelay && !e.confirm(ctx, time.Now()) {
		return measurement{}
	}
	if !e.continuing(ctx) {
		return measurement{}
	}

	// Admit both source probes first. A source success or inconclusive
	// result cancels all speculative work, even a queued reserve target.
	checks := targetChecks{episode: e, slots: make(chan struct{}, maxConcurrent)}
	e.traceRound(2)
	second := checks.startPair(ctx, cancel, e.d.source, targetLimit)
	winner := checks.reserve(ctx, best, hedgeAt, second)
	if winner.tag == "" {
		cancel()
	}
	second.Wait()
	if !e.continuing(ctx) {
		return measurement{}
	}
	return winner
}

type targetChecks struct {
	*episode
	slots chan struct{}
}

func (e *targetChecks) reserve(ctx context.Context, best measurement, hedgeAt time.Time, second *targetPairRun) measurement {
	work, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer workers.Wait()
	defer cancel()
	results := make(chan measurement, len(e.reserves))
	// Prefer the successful GET without changing ranks for tracing or recovery.
	order := e.reserves
	if len(order) == 2 && order[1].Tag == best.tag && order[1].Exit != e.origin.Exit {
		order = []Path{order[1], order[0]}
	}
	pending := 0
	for _, p := range order {
		if p.Exit == e.origin.Exit {
			continue
		}
		// Try the next reserve after failure. Only hedge a pending pair
		// once both source rounds failed and the last full window begins.
		if pending > 0 {
			e.traceEvent("wait", p.Tag, -1, "pair")
			var hedge <-chan time.Time
			if !hedgeAt.IsZero() {
				hedge = time.After(time.Until(hedgeAt))
			}
			select {
			case <-ctx.Done():
				return measurement{}
			case r := <-results:
				pending--
				if r.tag != "" {
					return r
				}
			case <-hedge:
				second.Wait()
			}
		}
		if !e.continuing(work) {
			break
		}
		limit := targetLimit
		if hedgeAt.IsZero() {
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
			limit = reserveTimeout(median, measured)
		}
		attempt, stop := context.WithCancel(work)
		pair := e.startPair(attempt, stop, p.Tag, limit)
		pending++
		workers.Go(func() {
			defer stop()
			pair.Wait()
			if attempt.Err() != nil {
				results <- measurement{}
				return
			}
			cancel()
			results <- measurement{tag: p.Tag, elapsed: max(pair.elapsed[0], pair.elapsed[1])}
		})
	}
	for ; pending > 0; pending-- {
		if r := <-results; r.tag != "" {
			return r
		}
	}
	return measurement{}
}

type targetPairRun struct {
	sync.WaitGroup
	elapsed  [2]time.Duration
	finished [2]time.Time
}

// Start probes in order, waiting for a free slot before spending budget
// or starting the per-target deadline. A failed pair cancels its context.
func (e *targetChecks) startPair(ctx context.Context, cancel context.CancelFunc, tag string, timeout time.Duration) *targetPairRun {
	var wg targetPairRun
	trace := e.tracePair(tag)
	for i, target := range e.pair {
		trace.wait(i, e.slots)
		select {
		case <-ctx.Done():
			trace.skip(i)
			return &wg
		case e.slots <- struct{}{}:
		}
		release := e.acquire(ctx)
		if release == nil {
			<-e.slots
			cancel()
			trace.skip(i)
			break
		}
		trace.start(i)
		wg.Go(func() {
			defer func() {
				release()
				<-e.slots
			}()
			probe, stop := context.WithTimeout(ctx, timeout)
			defer stop()
			started := time.Now()
			err := e.probes.verify(probe, tag, target)
			if tag == e.d.source {
				wg.finished[i] = time.Now()
			}
			if err == nil {
				err = probe.Err()
			}
			if tag == e.d.source {
				if !networkFailure(err) {
					cancel()
				}
			} else if err != nil {
				cancel()
			} else {
				wg.elapsed[i] = time.Since(started)
			}
			e.traceProbe(tag, i, started, err)
			trace.end(i, err)
		})
	}
	return &wg
}
