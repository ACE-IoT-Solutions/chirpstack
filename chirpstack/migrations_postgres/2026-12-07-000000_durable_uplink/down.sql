-- Never run while work or delivery is pending; operator must drain/inspect first.
DROP TABLE durable_gateway_wire;
DROP TABLE durable_downlink_frame;
DROP TABLE durable_uplink_owner;
DROP TABLE durable_uplink_outbox;
DROP TABLE durable_uplink;
