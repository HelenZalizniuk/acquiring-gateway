FROM quay.io/projectquay/golang:1.26 AS builder

ARG TARGETOS=linux
ARG TARGETARCH=amd64
ARG SERVICE=api-gateway

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/${SERVICE}

FROM scratch
COPY --from=builder /etc/pki/tls/certs/ca-bundle.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /out/app /app

USER 65532:65532
ENTRYPOINT ["/app"]