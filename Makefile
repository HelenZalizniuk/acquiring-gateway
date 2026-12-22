-include .env
export

PROTO_DIR := api/proto
GEN_DIR   := gen/go

PROTO_FILES := $(shell find $(PROTO_DIR) -name '*.proto')
export PATH := $(HOME)/.local/bin:$(shell go env GOPATH)/bin:$(PATH)

# --- Cross-compilation & Docker image build ---
SERVICE    ?= api-gateway
IMAGE_NAME ?= acquiring-$(SERVICE)
IMAGE_TAG  ?= $(IMAGE_NAME):latest

HOST_OS    := $(shell go env GOOS)
HOST_ARCH  := $(shell go env GOARCH)

.PHONY: proto proto-tools proto-clean lint test \
	run-gateway run-payment-service run-outbox-worker run-consumer \
	linux arm macos windows image clean

## Install protoc plugins into GOPATH/bin
proto-tools:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.5
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

## Generate Go + gRPC stubs from api/proto
proto: proto-tools
	@command -v protoc >/dev/null || { \
		echo "error: protoc not found. Install protobuf compiler:"; \
		echo "  Ubuntu/WSL: sudo apt-get install -y protobuf-compiler"; \
		echo "  macOS:      brew install protobuf"; \
		exit 1; \
	}
	@mkdir -p $(GEN_DIR)
	protoc \
		-I $(PROTO_DIR) \
		--go_out=$(GEN_DIR) --go_opt=paths=source_relative \
		--go-grpc_out=$(GEN_DIR) --go-grpc_opt=paths=source_relative \
		$(PROTO_FILES)
	@echo "generated → $(GEN_DIR)"

proto-clean:
	rm -rf $(GEN_DIR)

## Quality & tests
lint:
	golangci-lint run ./...

test:
	go test -race ./...

## Local service runners (automatically load .env)
run-gateway:
	go run ./cmd/api-gateway

run-payment-service:
	go run ./cmd/payment-service

run-outbox-worker:
	go run ./cmd/outbox-worker

run-consumer:
	go run ./cmd/payment-consumer

## Cross-compilation targets
linux:
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o bin/$(SERVICE)-linux-amd64 ./cmd/$(SERVICE)

arm:
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="-s -w" -o bin/$(SERVICE)-linux-arm64 ./cmd/$(SERVICE)

macos:
	CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build -trimpath -ldflags="-s -w" -o bin/$(SERVICE)-darwin-arm64 ./cmd/$(SERVICE)

windows:
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o bin/$(SERVICE)-windows-amd64.exe ./cmd/$(SERVICE)

## Build Docker image for the current host OS/arch (without buildx)
image:
	docker build \
		--build-arg TARGETOS=$(HOST_OS) \
		--build-arg TARGETARCH=$(HOST_ARCH) \
		--build-arg SERVICE=$(SERVICE) \
		-t $(IMAGE_TAG) .

## Remove compiled binaries and Docker image
clean:
	rm -rf bin/
	docker rmi $(IMAGE_TAG)