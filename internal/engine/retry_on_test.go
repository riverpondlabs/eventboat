package engine

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/riverpondlabs/eventboat/internal/delivery"
	"github.com/riverpondlabs/eventboat/internal/store"
)

const retryOnYAML = `
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: retry-on }
sources:
  in: { decoder: json, manual: { id: in } }
sinks:
  out:
    depends_on:
      in:
        delivery: { retries: 3, backoff: constant, %s }
    mem: { id: out }
`

// retry_on narrows retries to the listed sink failure classes: an
// unlisted class dead-letters after the first attempt (the same bytes would
// fail again), a listed one exhausts retries. Both end in a dead letter
// whose reason says which rule applied.
func TestRetryOnSelectsFailureClasses(t *testing.T) {
	cases := []struct {
		name       string
		policy     string
		failKind   delivery.Kind
		wantWrites int
		wantReason string
	}{
		{
			name:       "listed class retries to exhaustion",
			policy:     "retry_on: [unavailable]",
			failKind:   delivery.Unavailable,
			wantWrites: 4, // initial attempt + retries: 3
			wantReason: "after retries",
		},
		{
			name:       "unlisted class stops immediately",
			policy:     "retry_on: [timeout]",
			failKind:   delivery.Unavailable,
			wantWrites: 1,
			wantReason: "class unavailable is not in retry_on",
		},
		{
			name:       "unclassified failure is other",
			policy:     "retry_on: [timeout, connection]",
			failKind:   "",
			wantWrites: 1,
			wantReason: "class other is not in retry_on",
		},
		{
			name:       "omitted retry_on keeps retry-all",
			policy:     "",
			failKind:   delivery.Unavailable,
			wantWrites: 4,
			wantReason: "after retries",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			pip := h.build(fmt.Sprintf(retryOnYAML, tc.policy))
			st := store.NewMemory()
			eng, _ := runEngine(t, pip, st, h.reg, fastOptions())
			h.sink("out").fail = func(int) error {
				err := errors.New("sink down")
				if tc.failKind == "" {
					return err
				}
				return delivery.Classify(err, tc.failKind)
			}

			h.source("in").Emit([]byte(`{"a":1}`), "")
			waitCommit(t, eng)

			_, writes, _ := h.sink("out").snapshot()
			if writes != tc.wantWrites {
				t.Fatalf("sink writes = %d, want %d", writes, tc.wantWrites)
			}
			dl := assertOnlyDLClass(t, st, "retry-on", store.DLClassDelivery)
			if !strings.Contains(dl.Reason, tc.wantReason) {
				t.Fatalf("dead-letter reason = %q, want %q", dl.Reason, tc.wantReason)
			}
		})
	}
}

// Mixed batches take the union of the edges' classes; one edge without
// retry_on keeps the retry-all rule for the batch.
func TestRetryOnMixedBatchIsMostPermissive(t *testing.T) {
	h := newHarness(t)
	pip := h.build(`
apiVersion: eventboat/v1
kind: Pipeline
metadata: { name: retry-mixed }
sources:
  a: { decoder: json, manual: { id: a } }
  b: { decoder: json, manual: { id: b } }
sinks:
  out:
    depends_on:
      a:
        delivery: { retries: 2, backoff: constant, retry_on: [timeout] }
      b:
        delivery: { retries: 2, backoff: constant, retry_on: [unavailable] }
    batch: { size: 2, timeout_ms: 5 }
    mem: { id: out }
`)
	st := store.NewMemory()
	eng, _ := runEngine(t, pip, st, h.reg, fastOptions())
	h.sink("out").fail = func(int) error { return delivery.Classify(errors.New("sink down"), delivery.Unavailable) }

	h.source("a").Emit([]byte(`{"i":1}`), "")
	h.source("b").Emit([]byte(`{"i":2}`), "")
	waitCommit(t, eng)

	// unavailable is in b's set, so the union retries the batch: one initial
	// attempt plus the batch's two retries.
	if _, writes, _ := h.sink("out").snapshot(); writes != 3 {
		t.Fatalf("mixed-batch writes = %d, want 3 (retry per union)", writes)
	}
}
