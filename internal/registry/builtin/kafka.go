package builtin

import (
	"context"
	"fmt"
	"sync"

	"github.com/segmentio/kafka-go"

	"github.com/riverpondlabs/eventboat/internal/registry"
)

type kafkaSourceConfig struct {
	Brokers []string `json:"brokers" schema:"minItems=1,desc=Kafka broker addresses"`
	Topics  []string `json:"topics" schema:"minItems=1"`
	GroupID string   `json:"group_id" schema:"default=eventboat,desc=Consumer group id"`
}

func registerKafkaSource(reg *registry.Registry) error {
	return registry.RegisterSourceT(reg, "kafka", 1, nil, func(c kafkaSourceConfig) (registry.Source, error) {
		return &kafkaSource{brokers: c.Brokers, topics: c.Topics, group: c.GroupID}, nil
	}, registry.WithDescription("Consumes Kafka topics in a consumer group; offsets commit after processing."), registry.WithExample(map[string]any{"brokers": []any{"localhost:9092"}, "topics": []any{"events"}}))
}

// kafkaCommitter is the broker-facing offset-commit action. *kafka.Reader
// satisfies it; tests substitute a fake to exercise the retry contract
// without a broker.
type kafkaCommitter interface {
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
}

// kafkaSource consumes Kafka topics with kafka-go. Offsets are committed only
// when the engine reports messages committed (Commit), which preserves
// at-least-once across crashes.
type kafkaSource struct {
	brokers []string
	topics  []string
	group   string

	mu            sync.Mutex
	reader        *kafka.Reader
	commits       kafkaCommitter          // where offsets are committed: the reader (tests fake it)
	pending       map[int64]kafka.Message // srcSeq -> uncommitted message
	nextSeq       int64
	lastCommitted int64 // highest srcSeq already folded by Commit
}

func (s *kafkaSource) Init(state []byte) error { return nil } // offsets live in the consumer group

func (s *kafkaSource) Run(ctx context.Context, emit func(registry.Message) error) error {
	s.mu.Lock()
	s.reader = kafka.NewReader(kafka.ReaderConfig{
		Brokers:     s.brokers,
		GroupID:     s.group,
		GroupTopics: s.topics,
	})
	s.commits = s.reader
	s.pending = map[int64]kafka.Message{}
	s.mu.Unlock()
	for {
		msg, err := s.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil // cancelled: a voluntary stop, not a failure
			}
			continue
		}
		s.mu.Lock()
		s.nextSeq++
		seq := s.nextSeq
		s.pending[seq] = msg
		s.mu.Unlock()
		meta := map[string]any{
			"kafka_topic":     msg.Topic,
			"kafka_partition": int64(msg.Partition),
			"kafka_offset":    msg.Offset,
			"kafka_key":       string(msg.Key),
		}
		if err := emit(registry.Message{Raw: msg.Value, Meta: meta, SrcName: "kafka", SrcSeq: seq}); err != nil {
			// Refusal: report the source failed (default policy). The Kafka
			// offset was not committed, so the broker re-delivers it.
			if ctx.Err() != nil {
				return nil // engine shutdown under the emit: voluntary stop
			}
			return err
		}
	}
}

// Commit acknowledges every pending message up to throughSrcSeq with the
// broker. Retry contract (phase-1 fix, follow-up-review §B.1): pending
// entries and the lastCommitted watermark are consumed ONLY after
// CommitMessages succeeds. A failed broker commit therefore leaves the whole
// range in pending, so the next Commit — same frontier or higher —
// re-collects and re-submits it (re-committing an offset is idempotent, and
// a higher frontier re-includes the failed batch instead of masking it).
// Consuming the set before the broker call silently turned every transient
// failure into an unbounded redelivery debt: the retry found nothing to
// commit and reported success while the group offset never advanced again.
func (s *kafkaSource) Commit(ctx context.Context, throughSrcSeq int64) ([]byte, error) {
	s.mu.Lock()
	// Collect the submission set WITHOUT consuming it. Commit runs on every
	// frontier advance (~per message), so the scan must start at the
	// watermark, not at 1: with the watermark advancing only on success, the
	// scan stays O(new work) on the happy path; a failure regrows the window
	// to exactly the unacknowledged range.
	var toCommit []kafka.Message
	for seq := s.lastCommitted + 1; seq <= throughSrcSeq; seq++ {
		if m, ok := s.pending[seq]; ok {
			toCommit = append(toCommit, m)
		}
	}
	c := s.commits
	s.mu.Unlock()
	if len(toCommit) == 0 {
		// Nothing to submit: every message through the frontier is already
		// broker-committed (or none ever existed — Run not started). The
		// watermark may advance — no unacknowledged message sits behind it.
		s.mu.Lock()
		if throughSrcSeq > s.lastCommitted {
			s.lastCommitted = throughSrcSeq
		}
		s.mu.Unlock()
		return nil, nil
	}
	if c == nil {
		// Unreachable in production (only Run populates pending, and Run also
		// installs the committer). Refuse rather than fold unacknowledged
		// messages: pending and the watermark stay untouched.
		return nil, nil
	}
	if err := c.CommitMessages(ctx, toCommit...); err != nil {
		// Failed: pending and the watermark stay untouched so the retry
		// re-submits exactly this range (plus anything newer).
		return nil, fmt.Errorf("kafka source: commit: %w", err)
	}
	s.mu.Lock()
	// Delete the submitted range. Concurrent Commits interleave safely: each
	// deletes only seqs it collected, a repeat delete is a no-op, and the
	// monotonic guard keeps the watermark from ever regressing.
	for seq := s.lastCommitted + 1; seq <= throughSrcSeq; seq++ {
		delete(s.pending, seq)
	}
	if throughSrcSeq > s.lastCommitted {
		s.lastCommitted = throughSrcSeq
	}
	s.mu.Unlock()
	return nil, nil
}

func (s *kafkaSource) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.reader != nil {
		return s.reader.Close()
	}
	return nil
}

type kafkaSinkConfig struct {
	Brokers []string `json:"brokers" schema:"minItems=1,desc=Kafka broker addresses"`
	Topic   string   `json:"topic"`
}

func registerKafkaSink(reg *registry.Registry) error {
	return registry.RegisterSinkT(reg, "kafka", 1, func(c kafkaSinkConfig) (registry.Sink, error) {
		return &kafkaSink{writer: &kafka.Writer{
			Addr:         kafka.TCP(c.Brokers...),
			Topic:        c.Topic,
			Balancer:     &kafka.Hash{}, // stable partitioning by Key when present
			RequiredAcks: kafka.RequireOne,
			BatchSize:    1, // engine owns batching
		}}, nil
	}, registry.WithDescription("Writes engine-encoded messages to a Kafka topic."), registry.WithExample(map[string]any{"brokers": []any{"localhost:9092"}, "topic": "events"}))
}

type kafkaSink struct {
	writer *kafka.Writer
}

func (s *kafkaSink) Write(ctx context.Context, msgs []registry.Message) error {
	kmsgs := make([]kafka.Message, 0, len(msgs))
	for _, m := range msgs {
		kmsgs = append(kmsgs, kafka.Message{Key: m.Key, Value: encodedBytes(m), Headers: []kafka.Header{
			{Key: "eventboat-message-id", Value: []byte(m.ID)},
		}})
	}
	if err := s.writer.WriteMessages(ctx, kmsgs...); err != nil {
		return fmt.Errorf("kafka sink: %w", err)
	}
	return nil
}

func (s *kafkaSink) Close() error { return s.writer.Close() }
