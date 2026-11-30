# Experimental single-partition quorum routing

See [configuration and guarantees](../conf/cluster.md#experimental-quorum-configuration).

Leader and followers accept ordinary non-retained QoS 0/1 publications. A bounded
nonblocking admission gate calls `replication.Node.Publish`; up to 128 requests
may run concurrently, and excess attempts return busy immediately rather than
queuing behind a global proposal lock. Each MQTT client's publish lock preserves
its ordering; cross-client ordering is the committed Raft log order.
Raw payloads over the kernel's 1 MiB limit are rejected before JSON encoding;
the complete encoded publication must also fit that limit. JSON/base64 overhead
therefore makes the usable MQTT payload smaller. Request counts do not bound
all decoded network packets, WAL history or total process memory.
PUBACK follows successful
majority commit and local FSM application, not subscriber acknowledgment. No
bridge, retained write or local delivery runs before commit. Followers disconnect
publishers without successful acknowledgment if forwarding cannot commit. QoS 0 also commits before delivery,
but MQTT QoS 0 has no acknowledgment with which to report success to the caller.

Every node polls its own applied `Entries` in log order, delivers locally without
forwarding, then fsyncs the completed batch's index in `delivery.wal`. The WAL
is bound to node and cluster identity. Delivery errors retry the failed entry;
poisoned cursor writes stop the consumer until restart. Monitoring exposes the
cursor and failure flag.

Shutdown and initialization rollback close Raft and the network transport
concurrently, interrupting in-flight RPCs instead of waiting for size-scaled
snapshot deadlines. Only Node.Close closes the Raft store, after Raft shutdown.
Admission closes under the same lock that registers in-flight work; shutdown
then waits for those registered requests before closing the delivery cursor.

The cursor marks successful local routing attempts, NOT durable subscriber
receipt. There is no transaction between socket writes and cursor writes. A crash
or partial fanout can repeat delivery to some/all subscribers. There is no MQTT
retry deduplication across connections or lost PUBACKs; retries can append another
entry. A timeout or leadership loss is an uncertain outcome, not proof of abort.

Without replicated sessions, only clean online sessions and ordinary QoS 0/1
subscriptions are supported.
Entries consumed with no subscribers are checkpointed. Subscriptions and outbound
inflight state are in memory and are lost on restart; clients must reconnect and
resubscribe. This is durable publication acceptance, not an offline subscriber
queue or exactly-once MQTT implementation. The committed log and local cursor must
be backed up/restored as one node's state, never independently reset or mixed.

With `sessionPersistence`, the same ordered journal carries session commands.
The materialized view is rebuilt from a checkpoint plus a committed suffix and does not depend on
the transient delivery cursor. A successful inbound PUBREC follows the commit of
the original message; PUBCOMP follows the commit that removes it and enqueues
durable subscriber deliveries. Outbound PUBLISH/PUBREL phase and Packet ID are
recovered on a new node. A new CONNECT changes the epoch, so a stale owner
cannot mutate the replacement session. A clean session is not resumable.
Durable session storage is still experimental. A configured
[`sessionQuota`](sessionstore/RUNTIME.md#pending-message-quota-and-capacity)
applies to all matching durable queues before a successful publisher ACK.
Use the same quota on all members; changing it requires a coordinated
restart, since mismatched quota profiles do not form a Raft quorum.
The admission policy for each command is recorded in the log so replay
preserves past outcomes even after configuration changes. Rejected
commands occupy history until reclamation. Transient routing remains subject
to cursor replay, including when a crash interrupts a batch.

## Replicated history reclamation

With session persistence, members report their own fsynced delivery cursors
over authenticated forwarding. In normal operation, Raft folds the prefix
covered by every member into a deterministic checkpoint. At 50% of the
history entry or byte limit, it may compact up to the majority's durable
cursor so an offline minority cannot indefinitely pin history. A returning
node installs the checkpoint and replays the retained suffix without
re-enqueuing durable items. It advances a delivery cursor behind the floor
without replaying the reclaimed **transient** deliveries, and reports
`transientDeliveryGaps` (a process-local count) in the quorum status.

The checkpoint preserves durable subscriptions, queued messages, and inbound
and outbound handshakes. Clean sessions do not leave a resumable record;
ownership epochs come from a monotonic sequence independent of record lifetime.
The leader commits cleanup of expired queued messages in bounded batches;
cleaning the queue does not remove messages already in a QoS exchange.
The broker waits for a reclaimable prefix of 128 entries or 4 MiB, then
checkpoints and rewrites the remaining Raft WAL after a durable snapshot. The
WAL records the required snapshot index and recovery fails closed if that
snapshot is missing or invalid. Back up the snapshots and both WALs together.

If a majority stops consuming, or live session state exceeds the 128 MiB
checkpoint limit, history can still fill. Watch `compactedThrough`,
`compactionFailed`, `memberCursors`, and entry/byte usage under
`GET /api/v1/capacity`. This is not a global disk quota or session expiry.
The node-local delivery cursor WAL is periodically replaced with its latest
durable record. The checkpoint and peer protocol require a coordinated
upgrade; older binaries must not reopen an upgraded data directory.

Retained messages/storage, shared subscriptions, will messages, standalone
session logs, bridge plugins, directed delivery, reserved `$` publication topics
and legacy cluster publication frames are rejected. The old direct-cluster
connection carries authenticated quorum forwarding, never legacy publications.
See [forwarding protocol](QUORUM_FORWARDING.md).
Default best-effort and reliable modes are unchanged when quorum is disabled.
