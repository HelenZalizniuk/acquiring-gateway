# Acquiring Gateway — Full Deployment Guide (From Scratch)

This guide covers a clean, from-scratch local deployment of `acquiring-gateway`, its infrastructure (PostgreSQL, Temporal, Kafka), and the monitoring stack (Flux, OpenTelemetry Operator, Prometheus, Grafana, Loki, Fluent Bit) on a local `kind` cluster.

All commands are non-blocking (no `-w` watch flags) so you can run them step-by-step without hanging the terminal.

## 0. Full Cleanup (Wipe Everything)

Run these commands if you want to delete the existing cluster and start completely fresh:

```bash
kind delete cluster --name acquiring-gateway
kind get clusters
pkill -f "kubectl port-forward" 2>/dev/null || true
```

## 1. Prerequisites

Ensure the following CLI tools are installed and available in your shell:

* `docker` (`docker --version` and `docker info` — install: `curl -fsSL https://get.docker.com | sh` or Docker Desktop with WSL2 integration)
* `kind` (`kind --version` — install: `go install sigs.k8s.io/kind@latest` or `curl -Lo ./kind https://kind.sigs.k8s.io/dl/latest/kind-linux-amd64 && chmod +x ./kind && sudo mv ./kind /usr/local/bin/kind`)
* `kubectl` (`kubectl version --client` — install: `curl -LO "https://dl.k8s.io/release/$(curl -L -s https://dl.k8s.io/release/stable.txt)/bin/linux/amd64/kubectl" && sudo install -o root -g root -m 0755 kubectl /usr/local/bin/kubectl`)
* `helm` (`helm version` — install: `curl https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | bash`)
* `flux` (`flux --version` — install: `curl -s https://fluxcd.io/install.sh | sudo bash`)
* `go` (`go version` — install: `sudo apt update && sudo apt install -y golang-go` or download from `https://go.dev/dl/`)
* `curl` (`curl --version` — install: `sudo apt update && sudo apt install -y curl`)

## 2. Create the Cluster & Build Images

### 2.1. Create the `kind` cluster

```bash
kind create cluster --name acquiring-gateway
kubectl get nodes
```

Expected: node `acquiring-gateway-control-plane` is in status `Ready`.

### 2.2. Build and load Docker images into `kind`

Build the main application image and the migrator image:

```bash
docker build -t acquiring-gateway:latest -f Dockerfile .
docker build -t acquiring-gateway-migrator:latest -f Dockerfile.migrator .
```

Load both images into the `kind` cluster:

```bash
kind load docker-image acquiring-gateway:latest --name acquiring-gateway
kind load docker-image acquiring-gateway-migrator:latest --name acquiring-gateway
```

## 3. Deploy Monitoring & Observability (GitOps via Flux)

### 3.1. Install Flux controllers and create `monitoring` namespace

```bash
flux install
kubectl wait --for=condition=Ready pods --all -n flux-system --timeout=180s
kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f -
```

### 3.2. Apply Flux sources and HelmReleases

```bash
kubectl apply -f deploy/monitoring/monitoring-namespace.yaml
kubectl apply -f deploy/monitoring/monitoring-sources.yaml
kubectl apply -f deploy/monitoring/monitoring-releases.yaml
```

Check the current status of HelmReleases and monitoring pods (non-blocking):

```bash
kubectl get helmreleases -n flux-system
kubectl get pods -n monitoring
```

Wait until all HelmReleases show `READY: True` and monitoring pods are `Running` before proceeding to the next step.

### 3.3. Apply OpenTelemetry Collector (after operator CRD is established)

```bash
kubectl wait --for=condition=Established crd/opentelemetrycollectors.opentelemetry.io --timeout=180s
kubectl apply -f deploy/monitoring/otel-collector.yaml
kubectl get pods -A | grep -E 'fluent|flux|otel|operator'
```

## 4. Start Core Dependencies in `default` (PostgreSQL & Temporal)

### 4.1. Clean up any existing `default` resources (safe on a fresh cluster)

```bash
helm uninstall acquiring-gateway -n default --ignore-not-found
kubectl delete job acquiring-gateway-migrations -n default --ignore-not-found
kubectl delete deploy api-gateway kafka outbox-worker payment-consumer payment-service -n default --ignore-not-found
kubectl delete svc api-gateway kafka payment-service postgres temporal -n default --ignore-not-found
kubectl delete pod postgres temporal curl-check -n default --ignore-not-found
```

### 4.2. Start PostgreSQL

```bash
kubectl run postgres --image=postgres:16-alpine -n default \
  --env="POSTGRES_PASSWORD=secretpassword" \
  --env="POSTGRES_DB=acquiring" \
  --port=5432
kubectl expose pod postgres -n default --port=5432 --target-port=5432
kubectl wait --for=condition=Ready pod/postgres -n default --timeout=120s
```

### 4.3. Start Temporal

```bash
kubectl run temporal --image=temporalio/auto-setup:latest -n default --port=7233 \
  --env="DB=postgres12" \
  --env="DB_PORT=5432" \
  --env="POSTGRES_SEEDS=postgres" \
  --env="POSTGRES_USER=postgres" \
  --env="POSTGRES_PWD=secretpassword"
kubectl expose pod temporal -n default --port=7233 --target-port=7233
kubectl wait --for=condition=Ready pod/temporal -n default --timeout=180s
kubectl logs pod/temporal -n default --tail=30
```

Wait until `Search attributes have been added` appears in the Temporal logs before installing `acquiring-gateway`.

## 5. Deploy `acquiring-gateway` via Helm (Local Images)

In `deploy/helm/acquiring-gateway/values.yaml`, image repositories may point to `ghcr.io/...`, which can cause `403 Forbidden` / `ImagePullBackOff` in a local `kind` cluster.

### 5.1. Clean up any stuck migration Job (safe to run even on a fresh cluster)

```bash
kubectl delete job acquiring-gateway-migrations -n default --ignore-not-found
```

### 5.2. Install or upgrade the chart using the local `kind` images

```bash
helm upgrade --install acquiring-gateway deploy/helm/acquiring-gateway \
  -n default \
  -f deploy/helm/acquiring-gateway/values.yaml \
  --set image.repository=acquiring-gateway \
  --set image.tag=latest \
  --set image.pullPolicy=IfNotPresent \
  --set migrations.image.repository=acquiring-gateway-migrator \
  --set migrations.image.tag=latest \
  --set migrations.image.pullPolicy=IfNotPresent \
  --timeout 2m
```

### 5.3. Recovery Branch (Only If Step 5.2 Fails After Migrations)

```bash
kubectl delete job acquiring-gateway-migrations -n default --ignore-not-found
helm upgrade --install acquiring-gateway deploy/helm/acquiring-gateway \
  -n default \
  -f deploy/helm/acquiring-gateway/values.yaml \
  --set image.repository=acquiring-gateway \
  --set image.tag=latest \
  --set image.pullPolicy=IfNotPresent \
  --set migrations.image.repository=acquiring-gateway-migrator \
  --set migrations.image.tag=latest \
  --set migrations.image.pullPolicy=IfNotPresent \
  --timeout 2m
```

### 5.4. Verify migration Job and application pods (non-blocking)

```bash
helm status acquiring-gateway -n default
kubectl get jobs,pods,svc,endpoints -n default
kubectl logs job/acquiring-gateway-migrations -n default
```

Expected: `acquiring-gateway-migrations` completes (`1/1`), and all service pods reach `Running`/`Ready`.

## 6. End-to-End Verification

### 6.1. Test internal `healthz` and `metrics` (distroless images, no `sh`/`exec` inside pods)

```bash
kubectl run curl-check --rm -i --restart=Never -n default --image=curlimages/curl:latest -- \
  sh -c 'curl -sf --max-time 5 http://api-gateway:9091/healthz && echo " api-ok" && curl -sf --max-time 5 http://payment-service:9092/healthz && echo " pay-ok"'
kubectl run curl-check --rm -i --restart=Never -n default --image=curlimages/curl:latest -- \
  sh -c 'curl -sf --max-time 5 http://api-gateway:9091/metrics | head -n 20; echo "---"; curl -sf --max-time 5 http://payment-service:9092/metrics | head -n 20'
```

### 6.2. Test `api-gateway` health check via port-forward

```bash
kubectl port-forward -n default svc/api-gateway 18080:8080 &
PID_SVC=$!
sleep 1
curl -i http://127.0.0.1:18080/healthz
kill $PID_SVC 2>/dev/null || true
```

Expected: `HTTP/1.1 200 OK` with body `ok`.

### 6.3. Send a valid payment request (gRPC path)

> **Note:** `amount` must be a **string** (not a number). Required fields: `merchant_id`, `amount`, `currency`, `idempotency_key`.

```bash
kubectl port-forward -n default svc/api-gateway 18080:8080 &
PID_SVC=$!
sleep 1
curl -i -sS -X POST http://127.0.0.1:18080/v1/payments \
  -H 'Content-Type: application/json' \
  -H 'X-Route-Target: new' \
  -H 'X-Merchant-ID: m-1' \
  -d '{"merchant_id":"m-1","amount":"1000","currency":"USD","idempotency_key":"idem-1"}' || true
kill $PID_SVC 2>/dev/null || true
```

Expected: `HTTP/1.1 201 Created` with `"status":"COMPLETED"` and a generated `payment_id`.

### 6.4. Verify logs across the full pipeline

```bash
kubectl logs deploy/payment-service -n default --tail=15
kubectl logs deploy/outbox-worker -n default --tail=15
kubectl logs deploy/payment-consumer -n default --tail=15
```

Expected:

* `payment-service`: `ProcessPaymentWorkflow completed` and `ProcessPayment success via temporal`
* `outbox-worker`: `outbox event published` (`PaymentCreated`, `PaymentCompleted`) to topic `payments.events`
* `payment-consumer`: `event processed` for both events with the matching `trace_id`

## 7. Access Grafana & Prometheus (for Screenshots)

### 7.1. Grafana

```bash
kubectl port-forward -n monitoring svc/monitoring-kube-prometheus-stack-grafana 3000:80
```

Open `http://127.0.0.1:3000` in your browser. Press `Ctrl+C` when done.

### 7.2. Prometheus

```bash
kubectl port-forward -n monitoring svc/monitoring-kube-prometheus-prometheus 9090:9090
```

Open `http://127.0.0.1:9090` in your browser. Press `Ctrl+C` when done.

## 8. Pause & Resume (Without Deleting)

### 8.1. Stop (pause) the cluster

```bash
docker stop acquiring-gateway-control-plane
```

*(If you have multiple nodes, stop them all at once:)*

```bash
docker ps --filter "name=acquiring-gateway" -q | xargs -r docker stop
```

### 8.2. Start (resume) the cluster

```bash
docker start acquiring-gateway-control-plane
```

*(Or start all stopped cluster containers:)*

```bash
docker ps -a --filter "name=acquiring-gateway" -q | xargs -r docker start
```

Check pod status after resuming (non-blocking):

```bash
kubectl get pods -A
```

## 9. Code Quality Check (CI Parity)

Before committing changes, run formatting, linting, and tests:

```bash
gofmt -w .
make lint && make test
```