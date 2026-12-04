package observability

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestHTTPMetricsAndAdminServer(t *testing.T) {
	reg := prometheus.NewRegistry()
	metrics := NewHTTPMetrics(reg, "test-gateway")

	appHandler := metrics.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))

	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v1/payments", nil)
	rec := httptest.NewRecorder()
	appHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201", rec.Code)
	}

	adminSrv := NewAdminServer(":0", reg, nil, false)

	// Verify /healthz
	healthReq := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/healthz", nil)
	healthRec := httptest.NewRecorder()
	adminSrv.Handler.ServeHTTP(healthRec, healthReq)
	if healthRec.Code != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", healthRec.Code)
	}

	// Verify /metrics contains recorded HTTP counter
	metricsReq := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", nil)
	metricsRec := httptest.NewRecorder()
	adminSrv.Handler.ServeHTTP(metricsRec, metricsReq)
	if metricsRec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", metricsRec.Code)
	}
	if !strings.Contains(metricsRec.Body.String(), `http_requests_total{method="POST",service="test-gateway",status="201"} 1`) {
		t.Fatalf("expected metric not found in output:\n%s", metricsRec.Body.String())
	}
}
