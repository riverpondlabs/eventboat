package builtin

import (
	"context"
	"errors"
	"sort"
	"sync"
	"testing"

	"github.com/segmentio/kafka-go"
)

// fakeKafkaCommitter stands in for *kafka.Reader.CommitMessages so the retry
// contract is testable without a broker: it records every submitted batch and
// can fail the first N calls.
type fakeKafkaCommitter struct {
	mu      sync.Mutex
	batches [][]kafka.Message
	failN   int
	err     error
}

func (f *fakeKafkaCommitter) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.batches = append(f.batches, append([]kafka.Message(nil), msgs...))
	if f.failN > 0 {
		f.failN--
		return f.err
	}
	return nil
}

func (f *fakeKafkaCommitter) snapshot() [][]kafka.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]kafka.Message(nil), f.batches...)
}

func (f *fakeKafkaCommitter) lastBatch() []kafka.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.batches) == 0 {
		return nil
	}
	return f.batches[len(f.batches)-1]
}

func newFakeKafkaSource(c kafkaCommitter) *kafkaSource {
	return &kafkaSource{commits: c, pending: map[int64]kafka.Message{}}
}

func kafkaMsg(partition int, offset int64) kafka.Message {
	return kafka.Message{Topic: "events", Partition: partition, Offset: offset}
}

// --- Task A (follow-up-review §B.1): the broker commit is a fallible external
// action, so Commit must not consume its retry set before it succeeds. A
// failed CommitMessages leaves pending and lastCommitted untouched; the next
// Commit with the same frontier re-submits the identical batch. ---

// First broker commit fails, the same-frontier retry succeeds: the retry
// submits the identical batch, and pending is cleared only after the success.
func TestKafkaCommitRetriesSameFrontierAfterBrokerFailure(t *testing.T) {
	fake := &fakeKafkaCommitter{failN: 1, err: errors.New("broker unreachable")}
	s := newFakeKafkaSource(fake)
	for seq := int64(1); seq <= 3; seq++ {
		s.pending[seq] = kafkaMsg(0, seq)
	}
	ctx := context.Background()

	if _, err := s.Commit(ctx, 3); err == nil {
		t.Fatal("first commit must surface the broker failure")
	}
	// The failure consumed nothing: the watermark did not advance and the
	// messages stay pending for the retry.
	if s.lastCommitted != 0 {
		t.Fatalf("lastCommitted = %d after a failed commit, want 0", s.lastCommitted)
	}
	if len(s.pending) != 3 {
		t.Fatalf("pending holds %d entries after a failed commit, want 3", len(s.pending))
	}

	if _, err := s.Commit(ctx, 3); err != nil {
		t.Fatalf("same-frontier retry: %v", err)
	}
	batches := fake.snapshot()
	if len(batches) != 2 {
		t.Fatalf("broker saw %d batches, want 2 (fail + retry)", len(batches))
	}
	want := []kafka.Message{kafkaMsg(0, 1), kafkaMsg(0, 2), kafkaMsg(0, 3)}
	for i, b := range batches {
		if len(b) != len(want) {
			t.Fatalf("batch %d = %d messages, want %d (the failed set re-submitted intact)", i+1, len(b), len(want))
		}
		for j := range want {
			if b[j].Offset != want[j].Offset || b[j].Partition != want[j].Partition {
				t.Fatalf("batch %d[%d] = %+v, want %+v", i+1, j, b[j], want[j])
			}
		}
	}
	if s.lastCommitted != 3 || len(s.pending) != 0 {
		t.Fatalf("after retry: lastCommitted=%d pending=%d, want 3/0", s.lastCommitted, len(s.pending))
	}
}

// A later, higher frontier must re-include the failed batch instead of
// masking it: the watermark never skipped over unacknowledged messages.
func TestKafkaCommitHigherFrontierReincludesFailedBatch(t *testing.T) {
	fake := &fakeKafkaCommitter{failN: 1, err: errors.New("rebalance in progress")}
	s := newFakeKafkaSource(fake)
	for seq := int64(1); seq <= 5; seq++ {
		s.pending[seq] = kafkaMsg(0, seq)
	}
	ctx := context.Background()

	if _, err := s.Commit(ctx, 5); err == nil {
		t.Fatal("first commit must fail")
	}
	// Two more messages arrive while the failure is outstanding.
	for seq := int64(6); seq <= 8; seq++ {
		s.pending[seq] = kafkaMsg(0, seq)
	}
	if _, err := s.Commit(ctx, 8); err != nil {
		t.Fatalf("higher-frontier commit: %v", err)
	}
	b := fake.lastBatch()
	if len(b) != 8 {
		t.Fatalf("higher-frontier batch = %d messages, want 8 (failed 1..5 re-included)", len(b))
	}
	for i, m := range b {
		if m.Offset != int64(i+1) {
			t.Fatalf("batch[%d].Offset = %d, want %d", i, m.Offset, i+1)
		}
	}
	if s.lastCommitted != 8 || len(s.pending) != 0 {
		t.Fatalf("lastCommitted=%d pending=%d, want 8/0", s.lastCommitted, len(s.pending))
	}
}

// A batch spanning several partitions fails atomically and is re-submitted
// with every partition's messages: nothing from either partition is dropped.
func TestKafkaCommitMultiPartitionFailureRetriedIntact(t *testing.T) {
	fake := &fakeKafkaCommitter{failN: 1, err: errors.New("coordinator moving")}
	s := newFakeKafkaSource(fake)
	// Interleaved partitions, as a group consumer fetches them.
	msgs := []kafka.Message{
		kafkaMsg(0, 10), kafkaMsg(1, 4), kafkaMsg(2, 7),
		kafkaMsg(0, 11), kafkaMsg(1, 5), kafkaMsg(2, 8),
	}
	for seq, m := range msgs {
		s.pending[int64(seq+1)] = m
	}
	ctx := context.Background()

	if _, err := s.Commit(ctx, 6); err == nil {
		t.Fatal("first multi-partition commit must fail")
	}
	if _, err := s.Commit(ctx, 6); err != nil {
		t.Fatalf("retry: %v", err)
	}
	b := fake.lastBatch()
	perPart := map[int]int{}
	for _, m := range b {
		perPart[m.Partition]++
	}
	if len(b) != 6 || perPart[0] != 2 || perPart[1] != 2 || perPart[2] != 2 {
		t.Fatalf("retry batch = %v (per-partition %v), want all 6 messages across partitions 0/1/2", b, perPart)
	}
	if s.lastCommitted != 6 || len(s.pending) != 0 {
		t.Fatalf("lastCommitted=%d pending=%d, want 6/0", s.lastCommitted, len(s.pending))
	}
}

// After a successful commit the pending set is exactly empty and the returned
// state stays nil (offsets live in the consumer group).
func TestKafkaCommitSuccessClearsPendingAndReturnsNilState(t *testing.T) {
	fake := &fakeKafkaCommitter{}
	s := newFakeKafkaSource(fake)
	s.pending[1] = kafkaMsg(0, 1)
	s.pending[2] = kafkaMsg(0, 2)
	state, err := s.Commit(context.Background(), 2)
	if err != nil {
		t.Fatal(err)
	}
	if state != nil {
		t.Fatalf("state = %s, want nil (offsets live in the broker)", state)
	}
	if len(s.pending) != 0 || s.lastCommitted != 2 {
		t.Fatalf("pending=%d lastCommitted=%d, want 0/2", len(s.pending), s.lastCommitted)
	}
	// A repeat of the same frontier is a clean no-op: nothing to submit, no
	// watermark regression.
	if state, err = s.Commit(context.Background(), 2); err != nil || state != nil {
		t.Fatalf("repeat commit: state=%s err=%v", state, err)
	}
	if n := len(fake.snapshot()); n != 1 {
		t.Fatalf("broker saw %d batches after a repeat frontier, want 1", n)
	}
}

// Concurrent Commit calls over overlapping frontiers stay safe: the watermark
// ends at the maximum, pending ends empty, and every message was submitted at
// least once (re-submission is idempotent at the broker).
func TestKafkaCommitConcurrentCallsSafe(t *testing.T) {
	fake := &fakeKafkaCommitter{}
	s := newFakeKafkaSource(fake)
	const n = 60
	for seq := int64(1); seq <= n; seq++ {
		s.pending[seq] = kafkaMsg(int(seq%3), seq)
	}
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			frontier := int64(10 + i*7) // overlapping frontiers up to 59
			if _, err := s.Commit(ctx, frontier); err != nil {
				t.Errorf("commit to %d: %v", frontier, err)
			}
		}(i)
	}
	wg.Wait()
	// Final sweep commits the maximum frontier.
	if _, err := s.Commit(ctx, n); err != nil {
		t.Fatal(err)
	}
	if s.lastCommitted != n {
		t.Fatalf("lastCommitted = %d, want %d", s.lastCommitted, n)
	}
	if len(s.pending) != 0 {
		t.Fatalf("pending holds %d entries, want 0", len(s.pending))
	}
	seen := map[int64]bool{}
	for _, b := range fake.snapshot() {
		for _, m := range b {
			seen[m.Offset] = true
		}
	}
	for seq := int64(1); seq <= n; seq++ {
		if !seen[seq] {
			t.Fatalf("offset %d was never submitted to the broker", seq)
		}
	}
}

// A source with no committer installed (Run never started) folds an empty
// frontier set without touching pending: nothing is acknowledged behind the
// engine's back.
func TestKafkaCommitWithoutCommitterKeepsPending(t *testing.T) {
	s := &kafkaSource{pending: map[int64]kafka.Message{1: kafkaMsg(0, 1)}}
	if _, err := s.Commit(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	if s.lastCommitted != 0 || len(s.pending) != 1 {
		t.Fatalf("lastCommitted=%d pending=%d, want 0/1 (nothing acknowledged without a broker)", s.lastCommitted, len(s.pending))
	}
	// With an empty pending (the real pre-Run shape) the frontier still folds.
	s2 := &kafkaSource{pending: map[int64]kafka.Message{}}
	if _, err := s2.Commit(context.Background(), 7); err != nil {
		t.Fatal(err)
	}
	if s2.lastCommitted != 7 {
		t.Fatalf("lastCommitted = %d, want 7", s2.lastCommitted)
	}
}

// The engine-facing regression: sourceCommitter retries a failed Commit with
// the same frontier (its pending value survives the failure), so the fixed
// kafkaSource re-submits instead of reporting an empty success.
func TestKafkaCommitEngineRetryLoopRecovers(t *testing.T) {
	fake := &fakeKafkaCommitter{failN: 2, err: errors.New("transient")} // fails twice
	s := newFakeKafkaSource(fake)
	for seq := int64(1); seq <= 4; seq++ {
		s.pending[seq] = kafkaMsg(0, seq)
	}
	ctx := context.Background()
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		if _, err = s.Commit(ctx, 4); err == nil {
			break // sourceCommitter keeps its frontier and retries until nil
		}
	}
	if err != nil {
		t.Fatalf("commit never recovered: %v", err)
	}
	if s.lastCommitted != 4 || len(s.pending) != 0 {
		t.Fatalf("lastCommitted=%d pending=%d, want 4/0", s.lastCommitted, len(s.pending))
	}
	if n := len(fake.snapshot()); n != 3 {
		t.Fatalf("broker saw %d batches, want 3 (two failures then the success)", n)
	}
}

// The submission preserves srcSeq order within a batch (the frontier's
// contiguous prefix), whatever partitions the messages interleaved onto.
func TestKafkaCommitSubmitsInSeqOrder(t *testing.T) {
	fake := &fakeKafkaCommitter{}
	s := newFakeKafkaSource(fake)
	for seq := int64(1); seq <= 5; seq++ {
		s.pending[seq] = kafkaMsg(int(5-seq), seq) // partitions in reverse
	}
	if _, err := s.Commit(context.Background(), 5); err != nil {
		t.Fatal(err)
	}
	b := fake.lastBatch()
	got := make([]int64, 0, len(b))
	for _, m := range b {
		got = append(got, m.Offset)
	}
	if !sort.SliceIsSorted(got, func(i, j int) bool { return got[i] < got[j] }) {
		t.Fatalf("submitted offsets out of seq order: %v", got)
	}
}
