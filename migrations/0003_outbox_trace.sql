-- W3C traceparent for end-to-end tracing across async PostgreSQL Outbox -> Kafka boundary.
ALTER TABLE outbox_events
    ADD COLUMN IF NOT EXISTS traceparent TEXT;