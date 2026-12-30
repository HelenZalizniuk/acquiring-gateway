package kafkaconsumer

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"acquiring-gateway/internal/observability"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type memoryStore struct {
	mu      sync.Mutex
	claimed map[string]bool
}

func newMemoryStore() *memoryStore {
	return &memoryStore{claimed: make(map[string]bool)}
}

func (s *memoryStore) TryBegin(_ context.Context, eventID, _ string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.claimed[eventID] {
		return false, nil
	}
	s.claimed[eventID] = true
	return true, nil
}

func (s *memoryStore) RollbackClaim(_ context.Context, eventID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.claimed, eventID)
	return nil
}

func silentConsumerLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestConsumer_DeduplicationAndRollbackOnFailure(t *testing.T) {
	store := newMemoryStore()
	calls := 0
	var failNext bool

	c := &Consumer{
		store: store,
		cfg: Config{
			MaxRetries:     2,
			InitialBackoff: time.Millisecond,
			MaxBackoff:     2 * time.Millisecond,
		},
		logger: silentConsumerLogger(),
		handler: func(_ context.Context, _ Message) error {
			calls++
			if failNext {
				return errors.New("temporary downstream failure")
			}
			return nil
		},
	}

	raw, _ := json.Marshal(Message{
		EventID:     "evt-100",
		EventType:   "PaymentCompleted",
		AggregateID: "pay-1",
	})
	kmsg := kafka.Message{Value: raw}

	// 1. First delivery succeeds
	if err := c.processWithRetry(context.Background(), kmsg); err != nil {
		t.Fatalf("first delivery failed: %v", err)
	}
	if calls != 1 {
		t.Fatalf("handler calls = %d, want 1", calls)
	}

	// 2. Duplicate delivery is skipped idempotently
	if err := c.processWithRetry(context.Background(), kmsg); err != nil {
		t.Fatalf("duplicate delivery returned error: %v", err)
	}
	if calls != 1 {
		t.Fatalf("duplicate should not invoke handler, calls = %d", calls)
	}

	// 3. Exhausted retries rollback claim so future redelivery can succeed
	failNext = true
	raw2, _ := json.Marshal(Message{EventID: "evt-200", EventType: "PaymentFailed"})
	if err := c.processWithRetry(context.Background(), kafka.Message{Value: raw2}); err == nil {
		t.Fatal("expected error when retries exhausted")
	}

	failNext = false
	if err := c.processWithRetry(context.Background(), kafka.Message{Value: raw2}); err != nil {
		t.Fatalf("expected redelivery after rollback to succeed, got: %v", err)
	}
}

func TestConsumer_PropagatesTraceParent(t *testing.T) {
	prevProp := otel.GetTextMapPropagator()
	t.Cleanup(func() { otel.SetTextMapPropagator(prevProp) })
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	const (
		wantTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
		validTP     = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	)

	var gotTraceID string
	c := &Consumer{
		store: newMemoryStore(),
		cfg: Config{
			MaxRetries:     1,
			InitialBackoff: time.Millisecond,
			MaxBackoff:     2 * time.Millisecond,
		},
		logger: silentConsumerLogger(),
		handler: func(ctx context.Context, _ Message) error {
			gotTraceID = observability.TraceIDFromContext(ctx)
			return nil
		},
	}

	raw, _ := json.Marshal(Message{
		EventID:     "evt-trace-1",
		EventType:   "PaymentCompleted",
		AggregateID: "pay-trace-1",
	})
	kmsg := kafka.Message{
		Value:   raw,
		Headers: []kafka.Header{{Key: "traceparent", Value: []byte(validTP)}},
	}

	if err := c.processWithRetry(context.Background(), kmsg); err != nil {
		t.Fatalf("processWithRetry failed: %v", err)
	}
	if gotTraceID != wantTraceID {
		t.Fatalf("handler trace_id = %q, want %q", gotTraceID, wantTraceID)
	}
}
