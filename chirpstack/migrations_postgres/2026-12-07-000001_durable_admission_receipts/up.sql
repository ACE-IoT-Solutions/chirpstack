-- Transport delivery identity is distinct from the radio deduplication window.
-- No FK to intake: a committed completion may retire its payload while the
-- bounded receipt ledger still confirms retries of that exact delivery.
CREATE TABLE durable_uplink_receipt (
    delivery_id uuid PRIMARY KEY,
    gateway_id bytea NOT NULL CHECK (octet_length(gateway_id)=8),
    region text NOT NULL CHECK (octet_length(region) BETWEEN 1 AND 128),
    event text NOT NULL CHECK (event IN ('up','ack')),
    payload_sha256 bytea NOT NULL CHECK (octet_length(payload_sha256)=32),
    origin_created_ms bigint NOT NULL CHECK (origin_created_ms>0),
    origin_deadline_ms bigint NOT NULL CHECK (origin_deadline_ms>0),
    intake_id uuid NOT NULL,
    reception bytea NOT NULL CHECK (octet_length(reception)<=4096),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    retain_until timestamptz NOT NULL
);
CREATE INDEX durable_uplink_receipt_retention ON durable_uplink_receipt(retain_until);
CREATE INDEX durable_uplink_receipt_intake ON durable_uplink_receipt(intake_id);
