package gateway

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	// gRPC client connection pool spawns background transport goroutines until Close().
	goleak.VerifyTestMain(m,
		goleak.IgnoreTopFunction("google.golang.org/grpc/internal/grpcsync.(*CallbackSerializer).run"),
	)
}

func silentGatewayLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestGateway_StranglerFigRouting(t *testing.T) {
	legacySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Served-By", "legacy")
		w.WriteHeader(http.StatusOK)
	}))
	defer legacySrv.Close()

	gw, err := New(Config{
		LegacyURL:      legacySrv.URL,
		NewPaymentsURL: "127.0.0.1:59999",
		MigratedMerchants: map[string]struct{}{
			"merchant-migrated": {},
		},
	}, silentGatewayLogger())
	if err != nil {
		t.Fatalf("New gateway: %v", err)
	}
	defer func() { _ = gw.Close() }()

	handler := gw.Handler()

	// 1. Non-migrated merchant goes to legacy
	reqLegacy := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/payments", nil)
	reqLegacy.Header.Set(HeaderMerchantID, "merchant-old")
	recLegacy := httptest.NewRecorder()
	handler.ServeHTTP(recLegacy, reqLegacy)

	if recLegacy.Header().Get("X-Served-By") != "legacy" {
		t.Fatalf("expected legacy backend, got %q", recLegacy.Header().Get("X-Served-By"))
	}

	// 2. Non-payment path with X-Route-Target: new returns 404
	reqNotFound := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/reports", nil)
	reqNotFound.Header.Set(HeaderRouteTarget, "new")
	recNotFound := httptest.NewRecorder()
	handler.ServeHTTP(recNotFound, reqNotFound)

	if recNotFound.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown path on new service, got %d", recNotFound.Code)
	}
}

func BenchmarkGateway_ResolveTarget(b *testing.B) {
	gw := &Gateway{
		migrated: map[string]struct{}{
			"merchant-1": {},
			"merchant-2": {},
			"merchant-3": {},
		},
	}
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/payments", nil)
	req.Header.Set(HeaderMerchantID, "merchant-2")

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if target := gw.resolveTarget(req); target != "new" {
			b.Fatalf("unexpected target: %s", target)
		}
	}
}
