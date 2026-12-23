package engine

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/riverpondlabs/eventboat/internal/obs"
	"github.com/riverpondlabs/eventboat/internal/registry"
	"github.com/riverpondlabs/eventboat/internal/store"
	"github.com/riverpondlabs/eventboat/internal/testkit"
)

// Task C (follow-up-review must-fix 3): sourceCommitter failures were silent
// — a failed Source.Commit or SetSourceState kept the pending frontier but
// dropped the error. The contract now: every failed attempt ticks
// eventboat_source_commit_failures_total{stage=source_commit|state_write};
// the log fires on failure-text transitions plus one recovery line (bounded
// per episode, not per retry); a failure is never reported as persisted.

// flakySource commits successfully after failN failed attempts, mirroring a
// Kafka-shaped source whose broker commit transiently fails.
type flakySource struct {
	mu      sync.Mutex
	nextSeq int64
	failN   int
	failErr error
	calls   int
	emitFn  func(registry.Message) error

	started chan struct{}
	once    sync.Once
}

func newFlakySource(failN int) *flakySource {
	return &flakySource{failN: failN, failErr: errString("kafka source: commit: broker unreachable"), started: make(chan struct{})}
}

func (s *flakySource) Init([]byte) error { return nil }

func (s *flakySource) Run(ctx context.Context, emit func(registry.Message) error) error {
	s.mu.Lock()
	s.emitFn = emit
	s.mu.Unlock()
	s.once.Do(func() { close(s.started) })
	<-ctx.Done()
	return nil
}

func (s *flakySource) Commit(_ context.Context, through int64) ([]byte, error) {
	s.mu.Lock()
	s.calls++
	fail := s.failN > 0
	if fail {
		s.failN--
	}
	err := s.failErr
	s.mu.Unlock()
	if fail {
		return nil, err
	}
	return []byte(fmt.Sprintf(`{"through":%d}`, through)), nil
}

func (s *flakySource) Close() error { return nil }

func (s *flakySource) emit(raw string) error {
	<-s.started
	s.mu.Lock()
	s.nextSeq++
	seq := s.nextSeq
	emit := s.emitFn
	s.mu.Unlock()
	return emit(registry.Message{Raw: []byte(raw), SrcName: "flaky", SrcSeq: seq})
}

func (s *flakySource) attempts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *flakySource) setFailErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failErr = err
}

func registerFlakySource(t *testing.T, h *harness, src *flakySource) {
	t.Helper()
	if err := h.reg.RegisterSource("flaky", 1, manualSchema, nil, func(cfg map[string]any) (registry.Source, error) {
		return src, nil
	}); err != nil {
		t.Fatal(err)
	}
}

const flakyYAML = `
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: flaky }
sources:
  in:
    decoder: json
    flaky: {}
sinks:
  out:
    depends_on: [in]
    mem: { id: out }
`

// logCapture records Logf lines under a mutex (the committer worker and the
// shutdown flush log from different goroutines).
type logCapture struct {
	mu    sync.Mutex
	lines []string
}

func (l *logCapture) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *logCapture) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.lines...)
}

func (l *logCapture) count(substr string) int {
	n := 0
	for _, line := range l.snapshot() {
		if strings.Contains(line, substr) {
			n++
		}
	}
	return n
}

// commitFailureValue scrapes the counter for one stage from the Prometheus
// exposition (same pattern as sourceCounterValue).
func commitFailureValue(t *testing.T, o *obs.Obs, stage string) int64 {
	t.Helper()
	h := o.Handler()
	if h == nil {
		t.Fatal("no prometheus handler")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if !strings.HasPrefix(line, "eventboat_source_commit_failures_total{") {
			continue
		}
		if !strings.Contains(line, `stage="`+stage+`"`) {
			continue
		}
		fields := strings.Fields(line)
		v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			t.Fatalf("parse %q: %v", line, err)
		}
		return int64(v)
	}
	return 0
}

// A Source.Commit failure is observable: every failed attempt ticks the
// source_commit stage, exactly one log line covers the whole same-error
// episode, the line says the frontier is NOT persisted, and the recovery is
// logged once when the retry finally lands.
func TestSourceCommitterCommitFailuresObservable(t *testing.T) {
	o, err := obs.Setup(context.Background(), obs.Config{Prometheus: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = o.Shutdown(context.Background()) }()
	logs := &logCapture{}

	h := newHarness(t)
	src := newFlakySource(2) // attempts 1 and 2 fail, attempt 3 succeeds
	registerFlakySource(t, h, src)
	pip := h.build(flakyYAML)
	st := &testkit.StoreWrapper{Inner: store.NewMemory()}
	opts := fastOptions()
	opts.Obs = o
	opts.Logf = logs.logf
	eng, _ := runEngine(t, pip, st, h.reg, opts)

	for i := 1; i <= 3; i++ {
		if err := src.emit(fmt.Sprintf(`{"i":%d}`, i)); err != nil {
			t.Fatal(err)
		}
		waitFor(t, func() bool { return src.attempts() >= i })
	}
	waitFor(t, func() bool {
		_, seq, err := st.SourceState("flaky", "in")
		return err == nil && seq == 3
	})

	if got := commitFailureValue(t, o, "source_commit"); got != 2 {
		t.Fatalf("source_commit failures = %d, want 2 (per attempt)", got)
	}
	if got := commitFailureValue(t, o, "state_write"); got != 0 {
		t.Fatalf("state_write failures = %d, want 0", got)
	}
	if n := logs.count("failed (source_commit:"); n != 1 {
		t.Fatalf("failure log lines = %d, want exactly 1 for the episode:\n%s", n, strings.Join(logs.snapshot(), "\n"))
	}
	if n := logs.count("NOT persisted"); n != 1 {
		t.Fatalf("lines naming the non-persisted state = %d, want 1", n)
	}
	if n := logs.count("persisted after 2 failed attempt(s)"); n != 1 {
		t.Fatalf("recovery lines = %d, want 1:\n%s", n, strings.Join(logs.snapshot(), "\n"))
	}
	waitCommit(t, eng)
}

// A SetSourceState failure is distinguished from a Source.Commit failure by
// its stage and its log text, and recovers the same bounded way.
func TestSourceCommitterStateWriteFailuresDistinguished(t *testing.T) {
	o, err := obs.Setup(context.Background(), obs.Config{Prometheus: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = o.Shutdown(context.Background()) }()
	logs := &logCapture{}

	h := newHarness(t)
	src := newFlakySource(0) // the source always commits fine
	registerFlakySource(t, h, src)
	pip := h.build(flakyYAML)
	st := &testkit.StoreWrapper{Inner: store.NewMemory()}
	var mu sync.Mutex
	writes := 0
	st.SetSourceStateHook = func(_, _ string, _ []byte, _ int64) error {
		mu.Lock()
		defer mu.Unlock()
		writes++
		if writes <= 2 {
			return errString("sqlite: database is locked")
		}
		return nil
	}
	opts := fastOptions()
	opts.Obs = o
	opts.Logf = logs.logf
	eng, _ := runEngine(t, pip, st, h.reg, opts)

	for i := 1; i <= 3; i++ {
		if err := src.emit(fmt.Sprintf(`{"i":%d}`, i)); err != nil {
			t.Fatal(err)
		}
		waitFor(t, func() bool { return src.attempts() >= i })
	}
	waitFor(t, func() bool {
		_, seq, err := st.SourceState("flaky", "in")
		return err == nil && seq == 3
	})

	if got := commitFailureValue(t, o, "state_write"); got != 2 {
		t.Fatalf("state_write failures = %d, want 2 (per attempt)", got)
	}
	if got := commitFailureValue(t, o, "source_commit"); got != 0 {
		t.Fatalf("source_commit failures = %d, want 0 (the source never failed)", got)
	}
	if n := logs.count("failed (state_write:"); n != 1 {
		t.Fatalf("failure log lines = %d, want 1:\n%s", n, strings.Join(logs.snapshot(), "\n"))
	}
	if n := logs.count("persisted after 2 failed attempt(s)"); n != 1 {
		t.Fatalf("recovery lines = %d, want 1", n)
	}
	waitCommit(t, eng)
}

// The shutdown flush is the last attempt of the process: when it fails, the
// frontier is explicitly reported as not persisted and re-deliverable, and
// the store keeps nothing.
func TestSourceCommitterFlushFailureReported(t *testing.T) {
	o, err := obs.Setup(context.Background(), obs.Config{Prometheus: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = o.Shutdown(context.Background()) }()
	logs := &logCapture{}

	h := newHarness(t)
	src := newFlakySource(1000) // never succeeds
	registerFlakySource(t, h, src)
	pip := h.build(flakyYAML)
	st := &testkit.StoreWrapper{Inner: store.NewMemory()}
	opts := fastOptions()
	opts.Obs = o
	opts.Logf = logs.logf
	eng, stop := runEngine(t, pip, st, h.reg, opts)

	if err := src.emit(`{"i":1}`); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return src.attempts() >= 1 })
	waitCommit(t, eng)
	stop() // drain, stop the worker, flush once more — it fails again

	if _, seq, _ := st.SourceState("flaky", "in"); seq != 0 {
		t.Fatalf("source state frontier = %d, want 0 (nothing persisted)", seq)
	}
	if n := logs.count("shutdown flush could not persist"); n != 1 {
		t.Fatalf("flush-failure lines = %d, want 1:\n%s", n, strings.Join(logs.snapshot(), "\n"))
	}
	if n := logs.count("re-delivered on the next start"); n != 1 {
		t.Fatalf("lines naming the re-delivery consequence = %d, want 1", n)
	}
	// The episode logged once for the live failure; the flush adds its own
	// line — never one per retry.
	if n := logs.count("failed (source_commit:"); n != 1 {
		t.Fatalf("live failure lines = %d, want 1 (bounded per episode):\n%s", n, strings.Join(logs.snapshot(), "\n"))
	}
	if got := commitFailureValue(t, o, "source_commit"); got < 2 {
		t.Fatalf("source_commit failures = %d, want >= 2 (live attempt + flush attempt)", got)
	}
}

// --- direct unit tests: the log gate and the nil-state acknowledgement, no
// engine needed (the committer's own contract). ---

// Repeated failures with the same text log once; a different error is a new
// signal and logs again; success closes the episode and re-arms the gate.
func TestSourceCommitterLogGateBoundedPerEpisode(t *testing.T) {
	src := newFlakySource(3)
	st := &testkit.StoreWrapper{Inner: store.NewMemory()}
	logs := &logCapture{}
	c := newSourceCommitter("p", "in", src, st, time.Second, nil, logs.logf)
	ctx := context.Background()

	c.post(1)
	c.commit(ctx) // failure 1: logs
	src.setFailErr(errString("kafka source: commit: coordinator moving"))
	c.post(2)
	c.commit(ctx) // failure 2, NEW text: logs again
	src.setFailErr(errString("kafka source: commit: coordinator moving"))
	c.post(3)
	c.commit(ctx) // failure 3, same text as 2: silent
	src.setFailErr(nil)
	src.mu.Lock()
	src.failN = 0
	src.mu.Unlock()
	c.post(4)
	c.commit(ctx) // success: recovery line, episode closed

	if n := logs.count("failed (source_commit:"); n != 2 {
		t.Fatalf("failure lines = %d, want 2 (one per distinct error text):\n%s", n, strings.Join(logs.snapshot(), "\n"))
	}
	if n := logs.count("persisted after 3 failed attempt(s)"); n != 1 {
		t.Fatalf("recovery lines = %d, want 1:\n%s", n, strings.Join(logs.snapshot(), "\n"))
	}
	if _, seq, err := st.SourceState("p", "in"); err != nil || seq != 4 {
		t.Fatalf("source state = %d/%v, want 4/nil", seq, err)
	}
	// A new episode after recovery logs again.
	src.setFailErr(errString("kafka source: commit: broker unreachable"))
	src.mu.Lock()
	src.failN = 1
	src.mu.Unlock()
	c.post(5)
	c.commit(ctx)
	if n := logs.count("failed (source_commit:"); n != 3 {
		t.Fatalf("failure lines after a new episode = %d, want 3:\n%s", n, strings.Join(logs.snapshot(), "\n"))
	}
}

// A source that acknowledges with nil state (kafka: offsets live in the
// broker) closes a failure episode without ever claiming a store
// persistence, and `persisted` stays behind so every frontier still wakes
// the worker.
func TestSourceCommitterNilStateAcknowledgement(t *testing.T) {
	st := &testkit.StoreWrapper{Inner: store.NewMemory()}
	logs := &logCapture{}
	// A nil-state source (kafka-shaped: the broker holds the offsets).
	nilSrc := &nilStateSource{flakySource: newFlakySource(1)}
	c := newSourceCommitter("p", "in", nilSrc, st, time.Second, nil, logs.logf)
	ctx := context.Background()

	c.post(1)
	c.commit(ctx) // fails once
	if n := logs.count("failed (source_commit:"); n != 1 {
		t.Fatalf("failure lines = %d, want 1", n)
	}
	c.post(2)
	c.commit(ctx) // succeeds with nil state
	if n := logs.count("acknowledged by the source after 1 failed attempt(s)"); n != 1 {
		t.Fatalf("ack lines = %d, want 1:\n%s", n, strings.Join(logs.snapshot(), "\n"))
	}
	if n := logs.count("persisted after"); n != 0 {
		t.Fatalf("nil-state success must not claim a store persistence:\n%s", strings.Join(logs.snapshot(), "\n"))
	}
	c.mu.Lock()
	persisted, pending := c.persisted, c.pending
	c.mu.Unlock()
	if persisted != 0 || pending != 2 {
		t.Fatalf("persisted=%d pending=%d, want 0/2 (nil state never advances persisted)", persisted, pending)
	}
}

// nilStateSource commits with a nil state document (kafka-shaped: the broker
// holds the offsets, there is nothing to persist locally).
type nilStateSource struct {
	*flakySource
}

func (s *nilStateSource) Commit(ctx context.Context, through int64) ([]byte, error) {
	state, err := s.flakySource.Commit(ctx, through)
	if err != nil {
		return nil, err
	}
	_ = state
	return nil, nil // acknowledged, no local state
}
