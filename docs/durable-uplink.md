# Durable uplink processing candidate

This ACE fork is based on ChirpStack 4.20.2, upstream revision
`fbdd5bf76b67807670a0240b11bffc7034ac09d5`. Development of the fork was authorized
on 7 December 2026. This is experimental implementation work, **not an accepted
zero-loss release**. No retained cluster rollout or fault qualification is implied.

## Configuration and rollout boundary

The feature is disabled by default. PostgreSQL is required; SQLite builds retain
the stock path and refuse this option. The global application integration must be
MQTT at QoS 1:

```toml
[network.durable_uplink]
enabled = true
max_pending_rows = 128
max_reserved_bytes = 536870912
processing_workers = 2
recovery_window = "5s"

[integration]
enabled = ["mqtt"]

[integration.mqtt]
qos = 1
```

All participating network-server instances must use the same implementation and
mode. Mixed stock/durable processing is not a supported rollout: a stock member
can bypass the intake and advance counters independently. Enabling this option
requires a separately authorized, coordinated operational procedure and testing.
It does not authorize migration or activation on an existing deployment.

The migration is additive: intake, outbox, device-ownership, downlink-metadata and registered-gateway wire-format tables, with no updates to existing device,
session, frame-counter or DevNonce records. Include all new tables in encrypted
PostgreSQL backups/PITR. Do not run the down migration with retained work: dropping
the tables destroys the queue and outbox. Disable admission and establish a
reviewed drain/custody procedure before considering rollback.

## Processing contract

* Intake persists PHY bytes, radio metadata and receiver facts in PostgreSQL.
  Region/radio/PHY grouping is length-framed and hash-bound. The collection window
  uses database time, with a separate bounded grouping window rather than a
  permanent PHY uniqueness constraint. Duplicate receiver identity/uplink IDs are
  coalesced. Collection does not hold an open SQL transaction.
* A worker claims due work with `FOR UPDATE SKIP LOCKED`, an expiring lease and an
  increasing generation. Device-owner edges order uplinks by a database sequence;
  receiver TX-ACK bookkeeping takes precedence over waiting new uplinks. Native
  device reads lock rows while processing. Processing locks/checks that generation and lease before
  any device updates and again before commit. An expired generation cannot commit.
* Storage calls within that Tokio task use one connection/transaction, including
  native counter/session/nonce updates and outbox inserts. The connection scope
  does not propagate to spawned tasks. Outbox admission failures poison processing
  so a void-returning integration hook cannot silently commit without its event.
  SQL statement/idle/transaction timeouts bound held transactions. Cancellation
  leaves an open transaction that the pool must discard.
* Application events are captured before the native integration's detached task
  boundary. Dispatch uses the native integration implementations. MQTT dispatch
  has a separate serialized connection and waits for its matching successful
  PUBACK. Failure/cancellation discards that connection; an old acknowledgement
  cannot satisfy a later item. Local `AsyncClient` queue acceptance is insufficient.
* Committed intake IDs become stable uplink deduplication IDs. Retrying an outbox
  item can deliver the same event more than once after an ambiguous acknowledgement.
  Consumers must deduplicate by the event's stable identity. This is at-least-once
  publication, not exactly one MQTT callback or proof of customer consumption.
* Downlink intent is retained in the same SQL transaction. Before an external send,
  it is durably marked ambiguous. It is never automatically resent after an
  uncertain send. Only a matching gateway/downlink ID and exactly one positive
  receiver TX ACK can clear that ambiguity. An OK TX ACK means the receiver reports
  programming the command; it does not attest exactly one RF transmission. An
  unresolved command consumes capacity and requires investigation. A second
  command for that device is refused while the previous disposition is unresolved.
* Receiver TX ACKs enter the same recoverable intake. Native downlink metadata is
  persisted in PostgreSQL, consumed in the TX-ACK transaction and restored on
  rollback. Native counter/queue bookkeeping and its application events therefore
  share the worker transaction. Registered gateway JSON/protobuf wire format is
  persisted so a replacement worker does not guess from its volatile local cache.

The gateway MQTT client enables manual acknowledgements and acknowledges committed
intake. It rejects incompatible uplink QoS and missing/excessive MQTT 5 message
expiry, advertises a 64 KiB packet maximum and sixteen receive-inflight packets,
and requires a stable client identity with a bounded persistent session. Admission
retries retain one packet and a monotonic deadline, with no unbounded spawned
admission tasks. At the deadline an unconfirmed delivery is explicitly counted,
logged and cleared from the transport so stale packets cannot pin the connection.
This is an expiry disposition, not successful application processing. Cancellation
at commit can be ambiguous: reconcile database records before classifying loss.
Already admitted PostgreSQL work is not evicted at this deadline.

The owner approved QoS 1 and short bounded recovery on 7 December 2026. The bridge
and broker still need compatible bounded durable delivery: the pinned Gateway
Bridge's MQTT 3.1.1 path cannot simply be configured to supply MQTT 5 message expiry.
Neither PUBACK alone nor these server controls establish replicated broker custody
or the bridge's crash recovery. No retained bridge/broker settings are changed.

## Bounds and observations

Two processing workers per instance are the development default (validated range
1..8), with one-second observation/pruning outside the processing loop. Actual
two-host headroom, connection-pool sizing and latency remain to be measured.

Admission is serialized for capacity/group creation, not for processing. Each
retained intake is limited to 64 KiB and 32 receiver facts. Each intake can create
at most sixteen outbox items, each with at most 64 KiB payload and 64 KiB serialized
variables (the database independently checks the JSONB representation). Thus the
row limit and an independent conservative reservation ceiling bound logical
payloads. Each admission reserves 3,211,264 bytes of potential intake/outbox/metadata;
this avoids a global byte-counter lock throughout processing. Indexes, tuple overhead, WAL,
backups and filesystem capacity need separate measurement and limits. Existing
work is never evicted to admit new traffic. Sent output/complete intake is pruned
only after the grouping window; pending, rejected or ambiguous records remain.

Metrics expose item counts, payload bytes and oldest age by queue/state, plus the
database epoch of the last successful observation. Stale observation must not be
interpreted as an empty queue. Diagnostic failure strings omit payloads and
credentials. These metrics are not a qualified alarm/notification deployment.

## Validation and outstanding work

The focused tests include grouping/receiver bounds, an inert MQTT receipt peer,
and ignored-by-default SQL/native-handler transaction tests. Run the SQL test **only** against the separately owned, empty
loopback fixture described by its explicit DSN check:

```sh
TZ=UTC \
ACE_DURABLE_TEST_DSN='postgres://ace_patch_unit@127.0.0.1:25432/ace_durable_unit?sslmode=disable' \
TEST_POSTGRESQL_DSN='postgres://ace_patch_unit@127.0.0.1:25432/ace_upstream_final?sslmode=disable' \
TEST_REDIS_URL='redis://127.0.0.1:26379' \
  cargo test -p chirpstack --locked uplink::durable -- --include-ignored --nocapture --test-threads=1
```

The test creates a unique schema and synthetic queue/counter rows. It exercises
rollback, task-local isolation/cancellation, expired-generation fencing, atomic
outbox admission, capacity concurrency, pruning and downlink ambiguity. The native-handler control additionally uses a public upstream LoRaWAN vector
and in-process gateway/application mocks: rollback preserves the real device
counter/session and emits nothing; commit stores one decoded stable-identity event
and a completed claim cannot process it twice. It does not execute a live LoRaWAN frame, kill a server, promote a database or qualify a
broker/receiver failure. Native Rust checks/tests use an empty ignored `ui/build`
directory for embedding; they are not a built UI or a deployable OCI artifact.

Durable mode refuses relay/application-layer/external join-server and roaming
paths that are outside the local Class A transaction contract. Stock mode retains
those upstream paths. Before acceptance, complete the source-path review (including
detached tasks and native TX-ACK bookkeeping),
real MQTT reconnect/ACK qualification, bounded retention/operator recovery and
per-device concurrency/order tests. Recoverable gateway TX-ACK handling and metadata lifetime still require live
receiver/ambiguity qualification. Then qualify
every crash boundary, PG promotion, Valkey/broker/host loss, encrypted PITR,
96-device load/latency and queued Class A downlinks on the intended platforms.
The existing fault-testing freeze remains in force. None of these open gates is
waived by making this fork or by passing synthetic SQL controls.
