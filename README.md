# Acquiring Gateway

[![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![Architecture](https://img.shields.io/badge/Architecture-Clean%20%7C%20EDA%20%7C%20Saga-1f6feb)](#architecture--core-features)
[![gRPC](https://img.shields.io/badge/RPC-gRPC%20%2B%20Protobuf-244c5a?logo=grpc&logoColor=white)](https://grpc.io/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-Event%20Streaming-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Temporal](https://img.shields.io/badge/Temporal-Saga%20Orchestration-000000)](https://temporal.io/)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-Helm-326CE5?logo=kubernetes&logoColor=white)](https://kubernetes.io/)
[![Observability](https://img.shields.io/badge/Prometheus%20%7C%20OpenTelemetry-Observability-E6522C)](#observability)
[![License](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

High-performance **FinTech acquiring gateway** for card-not-present and merchant payment flows. The platform is built on **Clean Architecture**, **Event-Driven Architecture (EDA)**, and **Temporal Saga orchestration**, with strict transactional integrity, idempotent APIs, and production-grade concurrency controls.

It provides an HTTP edge (API Gateway / Strangler Fig routing), a gRPC payment microservice, a transactional outbox publisher into Apache Kafka, and a Temporal worker that coordinates charge, notification, and compensation steps.

---

## Overview

Merchants submit payments through a stable HTTP contract (`POST /v1/payments`). The gateway routes traffic either to the legacy HTTP stack or to the new gRPC payment service (migrated merchants). The payment service persists the payment and an outbox event in a **single PostgreSQL transaction**, then Temporal orchestrates the saga. An outbox worker publishes confirmed events to Kafka with `acks=all`; consumers process them with **at-least-once** delivery and **event-id idempotency**.

| Concern | Design choice |
|---|---|
| Duplicate merchant retries | Unique `idempotency_key` + lookup-before-insert |
| Dual-write (DB vs broker) | Transactional Outbox (`payments` + `outbox_events`) |
| Cross-step consistency | Temporal Saga with compensating activities |
| Message order | Kafka key = `payment_id` / `aggregate_id` |
| Transient faults | gRPC retry policy + Temporal activity backoff |
| Security & operability | Explicit HTTP server timeouts, isolated pprof on `:6060`, structured `slog`, fail-fast env config |

---

## Key Tech Stack

| Layer | Technologies |
|---|---|
| **Language / frameworks** | Go 1.26, `net/http`, gRPC, Protocol Buffers |
| **Data & messaging** | PostgreSQL 15 (ACID, `pgxpool` connection pooling), Apache Kafka (outbox publisher + consumer group) |
| **Distributed saga** | Temporal Workflow Engine — activities, compensation, retry / timeout policies |
| **Performance & diagnostics** | High-concurrency worker pool, Prometheus metrics, isolated pprof (`:6060`), OpenTelemetry tracing, graceful shutdown (`SIGINT` / `SIGTERM`) |
| **Deployment** | Docker scratch/distroless-style images, Helm chart, Kubernetes / kind deployment manifests, Flux monitoring stack |

**Core libraries:** `jackc/pgx/v5`, `segmentio/kafka-go`, `go.temporal.io/sdk`, `google.golang.org/grpc`, `google.golang.org/protobuf`.

---

## Architecture & Core Features

```
                    ┌─────────────────────┐
   Merchants ──HTTP─►  API Gateway :8000  │  Strangler Fig routing
                    └──────────┬──────────┘
               legacy HTTP     │  migrated merchants → gRPC
                 :8080         ▼
                    ┌─────────────────────┐
                    │ Payment Service     │  gRPC :8081
                    │ transport → service │
                    │          → repository
                    └──────────┬──────────┘
                               │  same pgx.Tx
                    ┌──────────▼──────────┐
                    │ PostgreSQL          │  payments + outbox_events
                    └──────────┬──────────┘
           Temporal saga       │           Outbox worker pool
           localhost:7233      │           Kafka acks=all
                    ┌──────────▼──────────┐
                    │ Apache Kafka        │  payments.events
                    └──────────┬──────────┘
                               ▼
                    Idempotent consumer (processed_events)
```

### Storage & transactional integrity

- HTTP payment API with JSON decoding, `201 Created` / `409 Conflict` / `500` mapping, and explicit server timeouts.
- **Idempotency-key** uniqueness in PostgreSQL; concurrent duplicates recover via unique-violation handling.
- **Transactional Outbox**: insert into `payments` and `outbox_events` on one `pgx.Tx`. Commit or full rollback — never a payment without an event.
- Migrations cover the base payment schema, Kafka outbox / processed events, and W3C `traceparent` propagation.

### Clean architecture & distributed saga

- Strict layering: `transport` → `service` → `repository`.
- Gateway talks to the new service over **gRPC** (`PaymentService.ProcessPayment`).
- Temporal workflow `ProcessPaymentWorkflow`: **Charge → Notify → Complete**, with **Compensate** on notification / completion failure (status `REFUNDED`, outbox `PaymentCompensated`). Charge and completion update PostgreSQL and write outbox events; notification is an intentional simulated activity (`SendNotificationActivity`) that can fail for idempotency keys prefixed with `fail-notify-`.
- Activity timeouts, exponential backoff (more aggressive on compensation), and non-retryable `InvalidArgument`.

### Event-driven architecture

- Outbox worker claims `PENDING` rows with `FOR UPDATE SKIP LOCKED`.
- Kafka publisher uses **`RequiredAcks: RequireAll`**, message key = aggregate / payment ID.
- Events are marked processed **only after broker acknowledgement**.
- Consumer group, manual offset commit, **dedup table `processed_events`** on `event_id` for at-least-once duplicates.

### Concurrency & performance tuning

- Channel-based **worker pool** (`jobs`, `processedIDs`) coordinated with `sync.WaitGroup`.
- Parallel Kafka publishes, then **batch** `MarkAsProcessed`.
- Failures isolated via `MarkAsFailed`; `ctx.Done()` stops producers and workers.
- `context.WithoutCancel` used only to flush successful IDs during shutdown.
- Memory / CPU profiling via **pprof** on a dedicated `http.ServeMux` on the outbox worker.

### Observability

- Prometheus `/metrics` and PostgreSQL `/healthz` checks are exposed by internal admin servers in the API gateway, payment service, outbox worker, and Kafka consumer processes.
- HTTP gateway metrics include request count and duration; pgx pool metrics expose acquired, idle, total, and maximum connections.
- OpenTelemetry tracing uses OTLP/gRPC when `OTEL_EXPORTER_OTLP_ENDPOINT` is configured and W3C `traceparent` for HTTP → gRPC → Temporal → Kafka propagation.
- JSON structured logs include `trace_id` and `span_id` when an active span is available.
- The Helm deployment includes Prometheus annotations and readiness probes for application pods.

---

## Project Structure

```
acquiring-gateway/
├── cmd/
│   ├── api-gateway/          # HTTP Strangler Fig gateway (:8000)
│   ├── payment-service/      # gRPC payment service + Temporal worker (:8081)
│   ├── outbox-worker/        # Outbox → Kafka publisher + isolated pprof (:6060)
│   └── payment-consumer/     # Kafka consumer + idempotent handler
├── internal/
│   ├── config/               # Environment loading & validation (fail-fast)
│   ├── db/                   # PostgreSQL pool (pgxpool)
│   ├── gateway/              # Routing, gRPC client, retry policy
│   ├── paymentsvc/           # New payment bounded context
│   │   ├── repository/       # Persistence + outbox writes
│   │   ├── service/          # Domain / idempotency / compensation
│   │   ├── transport/grpc/   # gRPC adapters
│   │   ├── temporal/         # Workflows, activities, policies
│   │   ├── outbox/           # Publisher, worker pool, claim/mark
│   │   └── kafkaconsumer/    # Consumer, retries, processed_events
│   ├── repository/           # Legacy HTTP payment persistence
│   ├── service/
│   └── transport/http/
├── api/proto/payment/v1/     # payment.proto (source of truth)
├── gen/go/payment/v1/        # Generated gRPC / protobuf stubs
├── migrations/               # SQL schema (payments, outbox, processed_events)
├── scripts/                  # Operational / integration checks
├── deploy/
│   ├── helm/acquiring-gateway/ # Helm chart and application deployments
│   └── monitoring/           # Flux, Prometheus, Grafana, Loki, and OTEL manifests
├── Dockerfile                # Multi-target scratch runtime image
├── Dockerfile.migrator       # PostgreSQL migration image
├── docker-compose.yml        # Postgres, Temporal, Kafka
├── .env.example              # Environment template (copy to .env)
└── Makefile                  # protoc generation, lint, race tests & runners
```

---

## How to Run & Test

### Prerequisites

- Go **1.26+**
- Docker / Docker Compose
- `golangci-lint` (optional, for `make lint`)
- `protoc` (only if regenerating stubs: `make proto`)

### 1. Local infrastructure

```bash
docker compose up -d
```

This starts PostgreSQL (`:5432`), Temporal (`:7233`, UI `:8088`), and Kafka (`:9092`).

Apply migrations against the local database:

```bash
for migration in migrations/*.sql; do
  psql "postgres://postgres:secretpassword@localhost:5432/acquiring?sslmode=disable" \
    -v ON_ERROR_STOP=1 -f "$migration"
done
```

### 2. Environment setup

Copy the example environment file (`.env` is git-ignored and automatically loaded by `Makefile`):

```bash
cp .env.example .env
```

`DATABASE_URL` is **required** (no hardcoded credentials in binaries) and pre-configured in `.env.example` to match `docker-compose.yml`.

### 3. Services

| Process | Make target | Direct command | Port |
|---|---|---|---|
| API Gateway | `make run-gateway` | `go run ./cmd/api-gateway` | `:8000` |
| Payment service (gRPC + Temporal) | `make run-payment-service` | `go run ./cmd/payment-service` | `:8081` |
| Legacy HTTP gateway | — | `set -a && source .env && set +a && go run .` | `:8080` |
| **Outbox worker** | `make run-outbox-worker` | `go run ./cmd/outbox-worker` | pprof `:6060` |
| Kafka consumer | `make run-consumer` | `go run ./cmd/payment-consumer` | — |

### 4. Linting & unit tests

```bash
make lint   # runs golangci-lint (gosec, errcheck, errorlint, govet, etc.)
make test   # runs go test -race ./...
```

### Deployment guide

The full step-by-step deployment guide for a local `kind` Kubernetes cluster and the monitoring stack is available in [deployment_guide.md](deployment_guide.md):

- creating and loading the local Docker images into a cluster;
- deploying Flux, Prometheus, Grafana, Loki, Fluent Bit, and the OpenTelemetry Operator;
- installing PostgreSQL, Temporal, Kafka, and the application through Helm;
- checking health endpoints, metrics, payments, and logs;
- accessing Grafana and Prometheus with `kubectl port-forward`.

### Memory profiling

With the outbox worker running:

```bash
go tool pprof http://localhost:6060/debug/pprof/heap
```

Useful extra endpoints: `/debug/pprof/profile`, `/debug/pprof/goroutine`, `/debug/pprof/allocs`.

### Idempotency check

Requires the HTTP payment API on `:8080` (or set `BASE_URL`):

```bash
./scripts/test_idempotency.sh
```

The script sends two identical `POST /v1/payments` requests: first expects **201 Created**, second expects **409 Conflict**.

### Example payment request (gateway)

```bash
curl -X POST http://localhost:8000/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-Merchant-ID: merchant-qa-001" \
  -H "X-Route-Target: new" \
  -d '{
    "merchant_id": "merchant-qa-001",
    "amount": "100.00",
    "currency": "USD",
    "idempotency_key": "demo-001"
  }'
```

---

## Configuration (selected)

| Variable | Default | Used by |
|---|---|---|
| `DATABASE_URL` | **required** (see `.env.example`) | all data-plane processes |
| `GATEWAY_ADDR` | `:8000` | API Gateway |
| `NEW_PAYMENTS_URL` | `localhost:8081` | Gateway → gRPC |
| `MIGRATED_MERCHANTS` | empty | Strangler Fig allow-list |
| `LEGACY_URL` | `http://localhost:8080` | Legacy HTTP upstream |
| `ADMIN_ADDR` | service-specific (`:9091`, `:9092`, `:9093`) | Metrics / health admin server |
| `PAYMENT_GRPC_ADDR` | `:8081` | Payment service |
| `TEMPORAL_HOST_PORT` | `localhost:7233` | Payment service |
| `TEMPORAL_NAMESPACE` | `default` | Temporal namespace |
| `TEMPORAL_QUEUE` | `payment-saga` | Temporal worker queue |
| `HTTP_ADDR` | `:8080` | Legacy HTTP server |
| `PPROF_ADDR` | `:6060` | Outbox worker |
| `KAFKA_BROKERS` | `localhost:9092` | Outbox worker / consumer |
| `KAFKA_TOPIC` | `payments.events` | Outbox worker / consumer |
| `KAFKA_GROUP_ID` | `payment-event-consumers` | Kafka consumer |
| `OUTBOX_WORKERS` | `8` | Outbox worker pool |
| `OUTBOX_BATCH_SIZE` | `50` | Outbox claim batch |
| `OUTBOX_POLL_INTERVAL` | `1s` | Outbox polling interval |
| `OUTBOX_STALE_AFTER` | `30s` | Retry age for stale outbox events |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | empty (tracing disabled) | OTLP/gRPC trace collector endpoint |
| `OTEL_EXPORTER_OTLP_INSECURE` | derived from the endpoint | Disable TLS for the OTLP exporter |

---

## Implemented Platform Capabilities

- Multi-process Docker runtime image and migration image
- Helm chart, Kubernetes Deployments / Services, migration Job, and kind deployment guide
- Prometheus `/metrics`, PostgreSQL health checks, readiness probes, and PostgreSQL pool metrics
- OpenTelemetry tracing across HTTP, gRPC, Temporal, and Kafka boundaries
- Outbox pprof / profiling endpoint
- Make targets for protobuf generation, linting, and race tests

## Monitoring Stack Verification

The repository implements the Kubernetes / Flux level of the monitoring assignment:

| Requirement | Implementation | Status |
|---|---|---|
| Kubernetes dev environment | `kind`, Helm chart and application Deployments | Implemented |
| Flux-managed Helm releases | Prometheus stack, Loki, Fluent Bit and OpenTelemetry Operator | Implemented |
| OpenTelemetry Operator | `deploy/monitoring/otel-collector.yaml` and Flux HelmRelease | Implemented |
| Fluent Bit for cluster logs | Fluent Bit DaemonSet HelmRelease exports Kubernetes logs to Loki | Implemented |
| Prometheus metrics | `/metrics` endpoints and Prometheus pod annotations / scraping | Implemented |
| Grafana Loki datasource | Loki datasource in the Prometheus/Grafana Helm values | Implemented |
| Loki Explore demo | Loki Explore screenshots and query examples below | Implemented |
| End-to-end TraceID | W3C `traceparent` plus `trace_id` in structured logs | Implemented |

The TraceID is propagated from the HTTP/gateway span through gRPC, Temporal workflow activities, PostgreSQL transactional outbox and Kafka consumer. Kafka carries `traceparent` as a message header, while `consumer.handle`, outbox publishing and Temporal activities restore or create spans with the same trace context.

### Grafana Loki Explore demo

The Loki Explore view contains application and Kubernetes pod metadata together with the propagated `trace_id`.

```logql
{namespace="default"} |= "trace_id"
```

![Loki: filtered application logs with propagated TraceID](docs/images/grafana-loki-trace-id.png)

The `PaymentCreated`/`event processed` example below demonstrates the same trace across the Kafka consumer boundary:

```logql
{namespace="default"} |= "event processed"
```

![Loki: processed payment event with TraceID](docs/images/grafana-loki-event-processed.png)

## Known Remaining Work

- Startup lifecycle refactoring to remove direct `os.Exit` paths and coordinate all background goroutines
- Standard gRPC health serving and production reflection controls
- Additional outbox / Kafka metrics and SLO dashboards
- Dead-letter handling for malformed or unknown Kafka events
- GitHub Actions for lint, race tests, protobuf drift, image build, and image scanning
- Terraform / managed-infrastructure definitions

---

## License

Licensed under the [MIT License](LICENSE).