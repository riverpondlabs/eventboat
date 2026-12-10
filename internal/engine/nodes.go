package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/riverpondlabs/eventboat/internal/delivery"
	"github.com/riverpondlabs/eventboat/internal/ir"
	"github.com/riverpondlabs/eventboat/internal/registry"
	"github.com/riverpondlabs/eventboat/internal/store"
)

// runTransform applies one transform node's plugin. Plugins with per-worker
// state implement TransformCloner and get an independent clone per goroutine
// (wasm module instances are not goroutine-safe and die on traps,
// review-m3 R4); stateless plugins (script programs are immutable, split has
// no state) share one Init'ed instance. A failed Clone is worker-fatal: the
// master instance is exactly what the plugin declared unsafe to share, so
// the engine fails the pipeline instead of racing workers on it.
func (e *Engine) runTransform(node *ir.Node) {
	defer e.wg.Done()
	t := e.transforms[node.Name]
	if cloner, ok := t.(registry.TransformCloner); ok {
		clone, err := cloner.Clone()
		if err != nil {
			e.failNode(node.Name, fmt.Errorf("transform worker clone: %w", err))
			return
		}
		t = clone
		defer func() { _ = t.Close() }()
	}
	ch := e.chans[node.Name]
	for {
		select {
		case <-e.ctx.Done():
			return
		case inst := <-ch:
			e.processTransform(node, inst, t)
		}
	}
}

// processTransform applies the plugin to one message: delivery retries per
// the incoming edge's policy (review R6), then dead letter — a transform
// failure never fails the node. Zero outputs filter the message (committed
// as filtered, NoMatch — the same semantics as an edge predicate with no
// matching edge);
// N outputs fan out with the commit accounting expanded for the extra
// branches, the split plugin's 1→N contract.
func (e *Engine) processTransform(node *ir.Node, inst *instance, t registry.Transform) {
	e.Metrics.TransformRuns.Add(1)
	policy := e.deliveryOf(inst.via)
	start := time.Now()

	var outputs []*registry.Message
	var aerr error
	for attempt := 0; attempt <= policy.retries; attempt++ {
		if attempt > 0 {
			e.Metrics.Retries.Add(1)
			if !e.sleepBackoff(policy, attempt) {
				// Shutting down mid-retry: leave uncommitted for replay.
				return
			}
		}
		outputs, aerr = t.Apply(&inst.msg)
		if aerr == nil {
			break
		}
	}

	flavor := ""
	if f, ok := t.(registry.TransformFlavor); ok {
		flavor = f.Flavor()
	}
	kind, backtrace := registry.FailureOther, ""
	if aerr != nil {
		kind, backtrace = failureKind(aerr)
	}
	// record runs for every execution (success and failure). The flavor — read
	// through TransformFlavor, the ONLY flavor channel — selects the
	// per-flavor instruments; the typed kind read off the TransformError
	// selects the budget/timeout counters, never the error text.
	record := func(failed bool) {
		switch flavor {
		case "script":
			e.Opts.Obs.RecordScript(e.IR.Config.Key(), node.Name, time.Since(start), failed && kind == registry.FailureSteps)
		case "wasm":
			e.Opts.Obs.RecordWasm(e.IR.Config.Key(), node.Name, time.Since(start), failed && kind == registry.FailureTimeout)
		default:
			// Generic branch (the documented promise — split and third-party
			// flavors): no per-flavor instrument exists, so the execution is
			// recorded through the generic channels instead — the engine's
			// run accounting here, and, on a failure, the dead-letter class
			// the engine writes below.
		}
	}

	if aerr != nil {
		record(true)
		e.deadLetter(inst, node.Name, string(kind), node.Config.Plugin+": "+aerr.Error(), backtrace)
		return
	}
	record(false)
	if len(outputs) == 0 {
		e.Metrics.NoMatch.Add(1)
		e.Opts.Obs.RecordNoMatch(e.IR.Config.Key(), node.Name)
		e.commit.done(inst.seq)
		return
	}
	if len(outputs) > 1 {
		e.commit.add(inst.seq, len(outputs)-1)
	}
	for _, out := range outputs {
		e.fanOut(node, inst.seq, *out)
	}
}

// failureKind reads the typed failure kind and backtrace off a transform
// error: an error that is not a *registry.TransformError (or carries no kind)
// is a generic "other" failure. The engine never inspects the message text.
func failureKind(err error) (registry.FailureKind, string) {
	var te *registry.TransformError
	if errors.As(err, &te) {
		if te.Kind != "" {
			return te.Kind, te.Backtrace
		}
		return registry.FailureOther, te.Backtrace
	}
	return registry.FailureOther, ""
}

// runSink batches and writes one sink node; batching is engine-owned
// (redesign-v3.md §6.4).
func (e *Engine) runSink(node *ir.Node) {
	defer e.wg.Done()
	ch := e.chans[node.Name]
	sink := e.sinks[node.Name]

	size := 1
	if node.Config.Batch != nil {
		size = node.Config.Batch.Size
	}
	flushEvery := e.Opts.BatchFlush
	if node.Config.Batch != nil && node.Config.Batch.TimeoutMs > 0 {
		flushEvery = time.Duration(node.Config.Batch.TimeoutMs) * time.Millisecond
	}
	var ticker *time.Ticker
	var tickC <-chan time.Time
	if size > 1 {
		ticker = time.NewTicker(flushEvery)
		defer ticker.Stop()
		tickC = ticker.C
	}

	pending := make([]*instance, 0, size)
	flush := func() {
		if len(pending) == 0 {
			return
		}
		batch := pending
		pending = make([]*instance, 0, size)
		e.writeBatch(node, sink, batch)
	}
	for {
		select {
		case <-e.ctx.Done():
			flush()
			return
		case <-tickC:
			flush()
		case inst := <-ch:
			pending = append(pending, inst)
			if len(pending) >= size {
				flush()
			}
		}
	}
}

// writeBatch encodes, writes with per-edge delivery retries, and commits or
// dead letters. Mixed-edge batches take the strictest rule per dimension
// (review-2026-09): the max retry count, and the max explicit TimeoutMs —
// DefaultTimeout applies only when no edge in the batch sets one, so a short
// edge timeout can never truncate a longer write sharing the batch. Dead-letter
// attribution stays per instance (its own via-edge).
func (e *Engine) writeBatch(node *ir.Node, sink registry.Sink, insts []*instance) {
	// The loader materialized the encoder (candidate 06).
	encoder, err := e.codec(node.Config.Encoder, e.Reg)
	if err != nil {
		for _, inst := range insts {
			e.deadLetter(inst, node.Name, store.DLClassCodec, "codec: "+err.Error(), "")
		}
		return
	}

	type ready struct {
		inst *instance
		msg  registry.Message
	}
	var batch []ready
	policy := deliveryPolicy{backoff: "exponential"}
	backoffMixed := false
	timeoutMs := 0
	retryAll := false
	retryClasses := map[delivery.Kind]bool{}
	for _, inst := range insts {
		m := inst.msg
		if m.Decoded != nil {
			out, encErr := encoder.Encode(m.Decoded)
			if encErr != nil {
				e.deadLetter(inst, node.Name, store.DLClassEncode, "encode: "+encErr.Error(), "")
				continue
			}
			m.Out = out
		}
		if node.OrderKey != nil {
			if key, kerr := node.OrderKey.EvalString(m.Decoded, m.Meta); kerr == nil {
				m.Key = []byte(key)
			}
		}
		if inst.via != nil {
			if inst.via.Retries > policy.retries {
				policy.retries = inst.via.Retries
			}
			if inst.via.TimeoutMs > timeoutMs {
				timeoutMs = inst.via.TimeoutMs
			}
			// Mixed batches take the strictest rule per dimension: the
			// largest cap, and jitter if any edge asks for it. Disagreeing
			// backoff kinds fall back to exponential (the historical rule).
			if viaMax := time.Duration(inst.via.MaxIntervalMs) * time.Millisecond; viaMax > policy.maxInterval {
				policy.maxInterval = viaMax
			}
			if inst.via.Jitter == "full" {
				policy.jitter = "full"
			}
			if policy.backoff == "" {
				policy.backoff = inst.via.Backoff
			} else if policy.backoff != inst.via.Backoff {
				backoffMixed = true
			}
			if len(inst.via.RetryOn) == 0 {
				// An edge without retry_on keeps the historical retry-all
				// rule, and a mixed batch takes the most permissive rule.
				retryAll = true
			} else {
				for _, class := range inst.via.RetryOn {
					retryClasses[delivery.Kind(class)] = true
				}
			}
		} else {
			retryAll = true
		}
		batch = append(batch, ready{inst: inst, msg: m})
	}
	if len(batch) == 0 {
		return
	}
	if backoffMixed || policy.backoff == "" {
		policy.backoff = "exponential"
	}
	if !retryAll && len(retryClasses) > 0 {
		policy.retryOn = retryClasses
	}
	timeout := e.Opts.DefaultTimeout
	if timeoutMs > 0 {
		timeout = time.Duration(timeoutMs) * time.Millisecond
	}

	msgs := make([]registry.Message, len(batch))
	for i, r := range batch {
		msgs[i] = r.msg
	}
	var lastErr error
	for attempt := 0; attempt <= policy.retries; attempt++ {
		if attempt > 0 {
			e.Metrics.Retries.Add(1)
			e.Opts.Obs.RecordRetry(e.IR.Config.Key(), node.Name)
			if !e.sleepBackoff(policy, attempt) {
				return // shutdown: uncommitted, replayed later
			}
		}
		writeCtx, cancel := context.WithTimeout(e.ctx, timeout)
		writeStart := time.Now()
		werr := sink.Write(writeCtx, msgs)
		e.Opts.Obs.RecordSinkWrite(e.IR.Config.Key(), node.Name, time.Since(writeStart))
		cancel()
		if werr == nil {
			for _, r := range batch {
				e.commit.done(r.inst.seq)
			}
			return
		}
		lastErr = werr
		if policy.retryOn != nil && !policy.retryOn[delivery.KindOf(werr)] {
			// The edge does not retry this class: sending the same payload
			// again would only repeat the failure.
			break
		}
	}
	reason := "delivery: sink write failed after retries: " + lastErr.Error()
	if policy.retryOn != nil && !policy.retryOn[delivery.KindOf(lastErr)] {
		reason = fmt.Sprintf("delivery: sink write failed (class %s is not in retry_on): %v", delivery.KindOf(lastErr), lastErr)
	}
	for _, r := range batch {
		if r.inst.via != nil && !r.inst.via.Required {
			e.Metrics.OptionalDrops.Add(1)
			e.Opts.Obs.RecordOptionalDrop(e.IR.Config.Key(), r.inst.via.From+" -> "+node.Name)
			e.commit.done(r.inst.seq)
			continue
		}
		// The sink's final error text is part of the dead-letter reason: a
		// guardrail refusal (victorialogs encoded-line checks) must be
		// triageable from the DLQ row alone, not inferred from "delivery
		// failed".
		e.deadLetter(r.inst, node.Name, store.DLClassDelivery, reason, "")
	}
}

// deadLetter writes a durable dead letter and commits the branch. A failing
// dead letter write NEVER drops the message: it retries until it succeeds or
// the engine shuts down (invariant 4: degraded, not lossy).
func (e *Engine) deadLetter(inst *instance, node, class, reason, backtrace string) {
	e.deadLetterMsg(inst.seq, inst.msg, node, edgeLabel(inst.via), class, reason, backtrace)
}

// deadLetterMsg is the normal (invariant 4) dead-letter path: it retries with
// the ENGINE ctx until the write succeeds or the engine shuts down; on
// shutdown the message stays uncommitted and is replayed on restart. A
// successful record commits the branch; Abandon's path force-terminates
// instead (the message is canceled, not processed).
func (e *Engine) deadLetterMsg(seq int64, msg registry.Message, node, edge, class, reason, backtrace string) {
	dl := e.deadLetterRecord(msg, node, edge, class, reason, backtrace)
	if err := e.writeDeadLetter(e.ctx, seq, dl); err == nil {
		e.commit.done(seq)
	}
}

// deadLetterRecord assembles the durable record for one terminally failed
// message (run attribution: the engine's MetaStamps win, a replayed message
// keeps its own). class is the coarse failure class known where the failure
// was produced — never re-derived later.
func (e *Engine) deadLetterRecord(msg registry.Message, node, edge, class, reason, backtrace string) store.DeadLetter {
	runID := ""
	if e.Opts.MetaStamps != nil {
		if v, ok := e.Opts.MetaStamps["job_run_id"].(string); ok {
			runID = v
		}
	}
	if runID == "" {
		if m, ok := msg.Meta["job_run_id"].(string); ok {
			runID = m // replayed message keeps its original run attribution
		}
	}
	return store.DeadLetter{
		Pipeline:  e.IR.Config.Name,
		MessageID: msg.ID,
		RunID:     runID,
		Node:      node,
		Edge:      edge,
		Reason:    reason,
		Class:     class,
		Backtrace: backtrace,
		Raw:       msg.Raw,
		Codec:     msg.Codec,
		Meta:      msg.Meta,
		Cursor:    msg.Cursor,
		SrcName:   msg.SrcName,
		SrcSeq:    msg.SrcSeq,
	}
}

// writeDeadLetter durably records one dead letter, retrying until success or
// ctx cancellation (backoff Options.DLBackoff). The normal path passes the
// engine ctx — retry forever, invariant 4; Abandon passes a caller-bounded
// ctx — a failed write stops the attempt and the message stays uncommitted
// (candidate 02). A nil return means the record is durable.
func (e *Engine) writeDeadLetter(ctx context.Context, seq int64, dl store.DeadLetter) error {
	for {
		err := e.Store.WriteDeadLetter(dl)
		if err == nil {
			e.Metrics.DeadLettered.Add(1)
			e.Opts.Obs.RecordDeadLetter(e.IR.Config.Key(), dl.Node, classLabel(dl.Class))
			e.finishSpan(seq, "dead_letter", dl.Reason)
			return nil
		}
		e.Metrics.DlqFailures.Add(1)
		e.Opts.Obs.RecordDlqFailure(e.IR.Config.Key())
		select {
		case <-time.After(e.Opts.DLBackoff):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// classLabel maps an empty dead-letter class (a record written before
// candidate 07, or by a caller that does not know) to the generic "other"
// metric label, so reason_class is never empty.
func classLabel(class string) string {
	if class == "" {
		return string(registry.FailureOther)
	}
	return class
}

// deliveryPolicy is the resolved retry policy of one edge (or of a mixed
// sink batch, merged by writeBatch).
type deliveryPolicy struct {
	retries     int
	backoff     string
	maxInterval time.Duration
	jitter      string
	// retryOn restricts retries to these sink failure classes; nil retries
	// every class (the historical rule). Only sink writes consult it —
	// transform failures are classified by a different taxonomy.
	retryOn map[delivery.Kind]bool
}

func (e *Engine) deliveryOf(edge *ir.Edge) deliveryPolicy {
	if edge == nil {
		return deliveryPolicy{backoff: "exponential"}
	}
	return deliveryPolicy{
		retries:     edge.Retries,
		backoff:     edge.Backoff,
		maxInterval: time.Duration(edge.MaxIntervalMs) * time.Millisecond,
		jitter:      edge.Jitter,
	}
}

func (e *Engine) sleepBackoff(policy deliveryPolicy, attempt int) bool {
	d := backoffDelay(policy, attempt, e.Opts.BackoffBase)
	select {
	case <-time.After(d):
		return true
	case <-e.ctx.Done():
		return false
	}
}

// backoffDelay computes the retry sleep: the base doubles per attempt for
// exponential backoff (capped at max_interval_ms, or 30s by default), stays
// flat for constant, and full jitter then picks uniformly in [0, delay].
func backoffDelay(policy deliveryPolicy, attempt int, base time.Duration) time.Duration {
	d := base
	if policy.backoff != "constant" {
		d <<= min(attempt-1, 16)
	}
	limit := 30 * time.Second
	if policy.maxInterval > 0 {
		limit = policy.maxInterval
	}
	if d > limit {
		d = limit
	}
	if policy.jitter == "full" && d > 0 {
		d = time.Duration(rand.Int64N(int64(d) + 1))
	}
	return d
}

func edgeLabel(edge *ir.Edge) string {
	if edge == nil {
		return ""
	}
	return edge.From + " -> " + edge.To
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
