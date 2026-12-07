# Gateway admission receipt protocol, version 1

This development protocol transfers custody of a normalized gateway uplink or
receiver TX-ACK to PostgreSQL intake. It does not attest LoRaWAN validity,
application delivery, receiver programming or RF emission. It is separate from
MQTT PUBACK. All participating nodes need the same fork/protocol configuration;
the feature remains disabled by default.

## Request

The receiver must persist a bounded queued copy **before publishing**. Keep its
encoded bytes, delivery UUID, original creation time and deadline immutable across reconnects,
MQTT packet-ID changes and retries. Subscribe successfully to the own-gateway
receipt/command topic before publishing the first queued item.

Publish unretained at QoS 1 to
`<prefix>/gateway/<gateway-eui>/event/up` or `.../event/ack`, with:

| MQTT 5 property | Required value |
|---|---|
| Correlation Data | Non-nil delivery UUID, exactly 16 binary bytes |
| Response Topic | Exactly `<prefix>/gateway/<gateway-eui>/command/admitted` |
| Message Expiry Interval | Positive whole seconds, at most the configured recovery window |
| User Property `ace-origin-created-ms` | Exactly one canonical positive decimal UTC epoch-millisecond capture time |
| User Property `ace-origin-deadline-ms` | Exactly one canonical positive decimal UTC epoch-millisecond deadline |

The gateway EUI is sixteen lowercase hexadecimal characters and must match both
the event namespace and decoded payload. The prefix is the configured namespace,
not an arbitrary reply destination. Retained requests, broader/different response
topics, nil/malformed identities and duplicate/noncanonical timestamp properties
are refused. New custody requires the original deadline to be in the future and
no more than one recovery window after the original creation time. Creation must
not be later than PostgreSQL's current time. A sender
clock ahead is refused; do not advance/rewrite timestamps to
compensate. Receiver clock qualification is required before deployment.

The body is the exact protobuf or JSON gateway event. A retry must retain the
same serialized bytes: even JSON reformatting changes the SHA-256 binding.
Normalized reception facts are limited to 4 KiB; the existing 64 KiB wire/intake
and 32-receiver bounds still apply. Statistics are outside this custody protocol. Normalized uplink metadata preserves
`ace_admission_delivery_id`, `ace_origin_created_ms` and `ace_origin_deadline_ms`
for downstream freshness checks; retries never rewrite the first reception.

## Response

After the intake and its receipt ledger entry commit together, the network server
publishes an unretained QoS 1 JSON response to the fixed own-gateway command topic.
The response carries the request's Correlation Data, `application/json` content
type, UTF-8 payload indicator and bounded message expiry. Its schema is
[admission-receipt.schema.json](admission-receipt.schema.json).

The sender must verify the trusted publisher path (TLS/broker authorization),
exact topic, correlation UUID, schema version/status, gateway, event kind, original
creation time, deadline and SHA-256 of its stored wire bytes. Require a canonical non-nil intake
UUID. Only then may it record successful custody and durably remove its queued
copy. A broker PUBACK alone never permits that removal. A missing or mismatched
receipt leaves custody unconfirmed. Power loss during the sender's own filesystem
transition must recover to the same delivery identity, not a fresh publication.

`status: admitted` means PostgreSQL commit under the required `on` or
`remote_apply` session policy. It does not independently prove replica/fsync/host
custody: the deployment's synchronous replication, fencing and storage policies
still need qualification. Uplink intake IDs become the native uplink event's
stable deduplication ID. Receiver ACK receipt IDs identify intake work, not proof
of a successful radio transmission.

## Retry, retirement and bounds

The ledger binds delivery UUID, gateway, region, event, exact body digest and
original creation time and deadline. Changing any binding is refused. Concurrent retries reserve
one intake and return the same identity. A known delivery may be confirmed after
its completed intake payload retires; it does not enqueue another processing
attempt, refresh timestamps, extend the deadline or renew ledger retention.

A ledger entry keeps the normalized reception facts and expires two recovery
windows after its original admission. This bounded confirmation history is
separate from the radio grouping window. It has no foreign key forcing completed
intake payloads to remain on disk. Cleanup of this metadata never deletes
unfinished intake, outbox or uncertain downlink work.

There are at most 4,096 retained ledger entries, at most 32 entries per intake and
4 KiB reception data plus a conservative 512-byte header reservation per entry.
The 18 MiB ledger reservation is deducted from the existing total byte ceiling;
it is not additional unbounded storage. At the default 512 MiB ceiling and 128
intake rows, logical payload reservations remain inside that ceiling. Index,
tuple, WAL, filesystem and other-role overhead require separate sizing.

At capacity, new custody is refused without evicting accepted work. Existing
bindings can still be confirmed at capacity. Receipt enqueue failure does not
roll back committed custody: the receiver retries, and the server regenerates the
same receipt. Outbound and inbound MQTT in-flight limits are sixteen; the existing
bounded request channel also applies. No unbounded receipt-publication tasks are
spawned. Queue observations include the retained ledger; enqueue failure has its
own counter.

The sender must stop sending expired payloads and report expiry/overflow or
unconfirmed custody explicitly. An unconfirmed deadline is not automatically a
proven missing application event: admission may have committed before its receipt
was lost. Do not count these cases as successful delivery or replay/reset device
state to make a test pass.

## Deployment gates

The pinned stock Gateway Bridge's MQTT 3.1.1 client cannot implement these headers
or the durable sender transition merely by changing its QoS setting. The bounded
persistent sender/client remains integration work. Existing broker command grants
already permit network-server publication and own-receiver subscription; receivers,
Area Managers and exporters cannot forge a network-server receipt. Current policy
unit controls are not live broker/TLS qualification.

Required remaining evidence includes the actual receiver persistence/restart path,
broker loss/reconnect and TLS/ACL controls, complete fault matrix, per-receiver
resource bounds, workload/headroom/latency, controller freshness and hardware.
No retained-cluster rollout, RF traffic, original identity reset or fault testing
is authorized by these source/unit changes.
