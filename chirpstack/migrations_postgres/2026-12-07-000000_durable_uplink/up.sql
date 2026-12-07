-- No migration changes existing device/session/nonce rows. Opt-in workers only.
CREATE TABLE durable_uplink (
    id uuid PRIMARY KEY,
    sequence bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    kind text NOT NULL CHECK (kind IN ('uplink','txack')),
    group_key bytea NOT NULL CHECK (octet_length(group_key) = 32),
    region text NOT NULL,
    common_name text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    collect_until timestamptz NOT NULL,
    group_until timestamptz NOT NULL,
    available_at timestamptz NOT NULL,
    lease_until timestamptz,
    generation bigint NOT NULL DEFAULT 0,
    state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','processing','complete','rejected')),
    frame bytea NOT NULL CHECK (octet_length(frame) <= 65536),
    last_error text,
    attempts bigint NOT NULL DEFAULT 0
);
CREATE INDEX durable_uplink_group ON durable_uplink(group_key, group_until);
CREATE INDEX durable_uplink_due ON durable_uplink(state, available_at, lease_until);
CREATE TABLE durable_uplink_outbox (
    id uuid PRIMARY KEY,
    intake_id uuid NOT NULL REFERENCES durable_uplink(id),
    ordinal integer NOT NULL CHECK (ordinal BETWEEN 0 AND 15),
    kind text NOT NULL CHECK (kind IN ('uplink','join','ack','txack','log','status','location','downlink')),
    application_id uuid NOT NULL,
    vars jsonb NOT NULL CHECK (octet_length(vars::text) <= 65536),
    payload bytea NOT NULL CHECK (octet_length(payload) <= 65536),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    available_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_until timestamptz,
    generation bigint NOT NULL DEFAULT 0,
    state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','sending','sent','ambiguous','expired')),
    attempts bigint NOT NULL DEFAULT 0,
    last_error text,
    UNIQUE(intake_id, ordinal)
);
CREATE INDEX durable_uplink_outbox_due ON durable_uplink_outbox(state, available_at, lease_until);

-- Active command identifiers cannot alias another unresolved dispatch.
CREATE UNIQUE INDEX durable_uplink_downlink_identity ON durable_uplink_outbox
((vars->>'gateway_id'),(vars->>'downlink_id')) WHERE kind='downlink' AND state<>'sent';

CREATE TABLE durable_uplink_owner (
    intake_id uuid NOT NULL REFERENCES durable_uplink(id) ON DELETE CASCADE,
    owner bytea NOT NULL CHECK (octet_length(owner) BETWEEN 1 AND 33),
    PRIMARY KEY(intake_id,owner)
);
CREATE INDEX durable_uplink_owner_key ON durable_uplink_owner(owner);
CREATE TABLE durable_downlink_frame (
    downlink_id bigint PRIMARY KEY,
    intake_id uuid NOT NULL REFERENCES durable_uplink(id),
    data bytea NOT NULL CHECK (octet_length(data) <= 65536)
);

CREATE TABLE durable_gateway_wire (
    gateway_id bytea PRIMARY KEY REFERENCES gateway(gateway_id) ON DELETE CASCADE,
    json boolean NOT NULL
);
