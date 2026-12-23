package engine

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/riverpondlabs/eventboat/internal/obs"
	"github.com/riverpondlabs/eventboat/internal/registry"
	"github.com/riverpondlabs/eventboat/internal/store"
)

// sourceCommitter is the per-source worker that receives coalesced frontier
// advances, calls Source.Commit with the maximum and persists the returned
// state (CONTEXT.md "Source committer"). It decouples watermark persistence
// from the committing goroutine, so a source may hold an internal lock across
// emit without deadlocking the pipeline (candidate 01: the file source does
// exactly that, deliberately).
//
// Coalescing: post keeps the highest unpersisted frontier and wakes the
// worker at most once per value. A failed Commit or state write keeps the
// pending value and is retried on the next advance — or by the shutdown
// flush, which Run runs synchronously after drain with a bounded,
// non-cancelled context (the engine ctx is already cancelled; a cancelled
// Commit would discard the last frontier).
//
// Observability (phase-1 fix, follow-up-review must-fix 3): a failed Commit
// or SetSourceState is never silently dropped. Every failed attempt ticks
// eventboat_source_commit_failures_total{stage=source_commit|state_write};
// the log line fires only when the failure TEXT changes (first failure of an
// episode, or a new error replacing it) plus one recovery line, so a store
// that fails on every retry cannot produce unbounded log volume. `persisted`
// advances only on a successful state write (or a nil-state acknowledgement,
// which never advances it), so a failure is never misreported as durable.
//
// The monotonic guard lives here (the engine's old srcPersisted): a late
// out-of-order advance can never regress the persisted state, and a frontier
// at or below the persisted one is a no-op.
type sourceCommitter struct {
	pipeline string
	node     string
	src      registry.Source
	store    store.SpoolStore
	timeout  time.Duration
	obs      *obs.Obs
	logf     func(format string, args ...any) // nil = discard

	mu        sync.Mutex
	pending   int64  // highest frontier posted, not yet persisted
	persisted int64  // highest frontier whose state was persisted
	fails     int    // consecutive failed attempts in the current episode
	lastErr   error  // the episode's latest error; nil once persisted again
	logged    string // error text already logged (the transition gate)

	wake chan struct{}
	done chan struct{} // closed when the worker goroutine exits
}

func newSourceCommitter(pipeline, node string, src registry.Source, st store.SpoolStore, timeout time.Duration, ob *obs.Obs, logf func(string, ...any)) *sourceCommitter {
	return &sourceCommitter{
		pipeline: pipeline,
		node:     node,
		src:      src,
		store:    st,
		timeout:  timeout,
		obs:      ob,
		logf:     logf,
		wake:     make(chan struct{}, 1),
		done:     make(chan struct{}),
	}
}

// post records one frontier advance (coalesced maximum) and wakes the worker
// when there is unpersisted work. Non-blocking: it runs on the committing
// goroutine, outside the tracker lock.
func (c *sourceCommitter) post(frontier int64) {
	if frontier <= 0 {
		return
	}
	c.mu.Lock()
	if frontier > c.pending {
		c.pending = frontier
	}
	need := c.pending > c.persisted
	c.mu.Unlock()
	if !need {
		return
	}
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// run is the committer goroutine; it exits when the engine context is
// cancelled (Run then flushes whatever is still pending).
func (c *sourceCommitter) run(ctx context.Context) {
	defer close(c.done)
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.wake:
			c.commit(ctx)
		}
	}
}

// wait blocks until the worker has exited, or the bound elapses (a source
// wedged in Commit ignores the cancelled engine ctx; hanging Run on it would
// trade a replay window for a stuck shutdown — the pending frontier is only a
// duplicate-delivery question).
func (c *sourceCommitter) wait(bound time.Duration) {
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case <-c.done:
	case <-timer.C:
	}
}

// commit attempts one pending frontier. A failed commit or state write keeps
// the pending value: the next advance (or the shutdown flush) retries it.
func (c *sourceCommitter) commit(ctx context.Context) {
	c.mu.Lock()
	frontier, persisted := c.pending, c.persisted
	c.mu.Unlock()
	if frontier <= persisted {
		return
	}
	state, err := c.src.Commit(ctx, frontier)
	if err != nil {
		c.recordFailure("source_commit", frontier, fmt.Errorf("source commit: %w", err))
		return
	}
	if state == nil {
		// Acknowledged by the source itself (kafka: the offsets live in the
		// broker group). Nothing to write; `persisted` deliberately stays put
		// so every later frontier still wakes the worker — but a recovered
		// failure episode is closed.
		c.recordSuccess(frontier, false)
		return
	}
	if err := c.store.SetSourceState(c.pipeline, c.node, state, frontier); err != nil {
		c.recordFailure("state_write", frontier, fmt.Errorf("state write: %w", err))
		return
	}
	c.mu.Lock()
	if frontier > c.persisted {
		c.persisted = frontier
	}
	c.mu.Unlock()
	c.recordSuccess(frontier, true)
}

// recordFailure observes one failed persistence attempt: the stage counter
// ticks on EVERY attempt (that is what counters are for), while the log fires
// only when the failure text changes — first failure of an episode or a new
// error — so retries alone stay quiet and log volume is bounded by the number
// of distinct failures, not the number of retries.
func (c *sourceCommitter) recordFailure(stage string, frontier int64, err error) {
	c.obs.RecordSourceCommitFailure(c.pipeline, c.node, stage)
	c.mu.Lock()
	first := err.Error() != c.logged
	if first {
		c.logged = err.Error()
	}
	c.fails++
	c.lastErr = err
	c.mu.Unlock()
	if first && c.logf != nil {
		c.logf("eventboat: pipeline %q source %q: persisting watermark frontier %d failed (%s: %v); NOT persisted, retrying on the next advance",
			c.pipeline, c.node, frontier, stage, err)
	}
}

// recordSuccess closes a failure episode. persistedAtStore says whether the
// frontier became durable in the store (true) or was acknowledged by the
// source with no state to write (false); only the former printed a
// "persisted" recovery line.
func (c *sourceCommitter) recordSuccess(frontier int64, persistedAtStore bool) {
	c.mu.Lock()
	fails := c.fails
	c.fails, c.lastErr, c.logged = 0, nil, ""
	c.mu.Unlock()
	if fails == 0 || c.logf == nil {
		return
	}
	if persistedAtStore {
		c.logf("eventboat: pipeline %q source %q: watermark frontier %d persisted after %d failed attempt(s)",
			c.pipeline, c.node, frontier, fails)
		return
	}
	c.logf("eventboat: pipeline %q source %q: frontier %d acknowledged by the source after %d failed attempt(s)",
		c.pipeline, c.node, frontier, fails)
}

// flush is the shutdown path: one final synchronous attempt with a bounded,
// non-cancelled context, so a clean stop leaves the source state at the
// latest frontier even when the async worker never got to it. It only runs
// after the worker has exited (Run waits first): a still-in-flight commit
// must not race a second Source.Commit call. A failure here is the last
// attempt of this process: the frontier is explicitly NOT persisted and the
// messages beyond it re-deliver on the next start (at-least-once).
func (c *sourceCommitter) flush() {
	select {
	case <-c.done:
	default:
		return // still in flight after the drain bound: it persists its own pending value
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	c.commit(ctx)
	c.mu.Lock()
	unpersisted := c.pending > c.persisted
	err := c.lastErr
	frontier := c.pending
	c.mu.Unlock()
	if unpersisted && err != nil && c.logf != nil {
		c.logf("eventboat: pipeline %q source %q: shutdown flush could not persist watermark frontier %d (%v); messages beyond the persisted state will be re-delivered on the next start",
			c.pipeline, c.node, frontier, err)
	}
}
