package observability

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func TestTraceParentRoundTrip(t *testing.T) {
	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})

	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
	})
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	ctx, span := tp.Tracer("test").Start(context.Background(), "root")
	defer span.End()

	wantTraceID := TraceIDFromContext(ctx)
	if wantTraceID == "" {
		t.Fatal("expected valid trace_id from active span")
	}

	raw := InjectTraceParent(ctx)
	if raw == "" {
		t.Fatal("expected non-empty traceparent header")
	}

	restoredCtx := ExtractTraceParent(context.Background(), raw)
	gotTraceID := TraceIDFromContext(restoredCtx)
	if gotTraceID != wantTraceID {
		t.Fatalf("restored trace_id = %q, want %q", gotTraceID, wantTraceID)
	}

	attrs := LogAttrsWithTrace(restoredCtx)
	if len(attrs) != 2 {
		t.Fatalf("len(LogAttrsWithTrace) = %d, want 2", len(attrs))
	}
}

func TestExtractTraceParent_Empty(t *testing.T) {
	ctx := context.Background()
	got := ExtractTraceParent(ctx, "   ")
	if TraceIDFromContext(got) != "" {
		t.Fatalf("expected empty trace_id for blank traceparent")
	}
	if attrs := LogAttrsWithTrace(got); attrs != nil {
		t.Fatalf("expected nil attrs, got %v", attrs)
	}
}

func TestInitTracer_NoEndpoint(t *testing.T) {
	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})

	// Reset propagator to a no-op before calling InitTracer
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")

	shutdown, err := InitTracer(context.Background(), "test-svc")
	if err != nil {
		t.Fatalf("InitTracer: %v", err)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	// Verify W3C propagator is registered and extracts traceparent
	const validTP = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	ctx := ExtractTraceParent(context.Background(), validTP)
	if got := TraceIDFromContext(ctx); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("expected trace_id extracted via global propagator, got %q", got)
	}
}
