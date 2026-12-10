# ADR 0001: Topic design for booking events

- **Status:** Accepted
- **Date:** 2026-12-10

## Context

The booking service publishes events when a booking is created or cancelled. Several independent consumers will read them (room occupancy, notifications, analytics), each in its own consumer group.

Requirements:

- Events of the same room must be processed **in order**: a consumer must never see a cancellation before the creation it refers to, and occupancy depends on the sequence of events per room.
- No confirmed event may be lost if one broker fails.
- Consumers are deployed and versioned independently, and may read events written months earlier.
- Expected volume is low (tens of rooms, a few events per minute), but consumers should be able to scale horizontally.

## Decision

**Topic**

- A single topic `booking-events` for every booking event type (`BookingCreated`, `BookingCancelled`, future types).
- **Key = `roomId`.** All events of a room land in the same partition, which is the only ordering Kafka guarantees.
- **6 partitions**, replication factor 3, `min.insync.replicas=2`, `cleanup.policy=delete` (event history, not current state).

**Producer**

- `acks=all` and `enable.idempotence=true`, set explicitly even though they are the defaults since Kafka 3, to document intent.
- One `KafkaProducer` per application; the `send()` callback is always checked, and the producer is closed on shutdown so buffered records are flushed.

**Message format**

JSON (UTF-8) with a common envelope plus the event payload:

| Field | Purpose |
|---|---|
| `eventId` (UUID) | Identity of the event, used by consumers for deduplication |
| `eventType` | Type discriminator (`BookingCreated`, `BookingCancelled`), used to deserialize the payload |
| `occurredAt` (ISO-8601 UTC) | When it happened in the business domain, not when it reached Kafka |
| `schemaVersion` | Version of this event type's schema, starting at 1 |
| `bookingId`, `roomId` | Aggregate identifiers; `roomId` is also the record key |

Example:

```json
{"eventType":"BookingCreated","eventId":"74d53aec-...","occurredAt":"2026-12-07T15:31:39.611Z","schemaVersion":1,
 "bookingId":"5ff62a2e-...","roomId":"room-1","start":"2026-12-08T15:00:00Z","end":"2026-12-08T16:00:00Z","attendees":4}
```

**Consumers**

- At-least-once: auto-commit disabled, offsets committed **after** processing.
- Idempotent by `eventId` (processed-events table written in the same transaction as the side effect) or by natural key (upsert by `bookingId`) when the event represents state.
- Clean shutdown (`wakeup()` + `close()`) so the group rebalances immediately instead of waiting for `session.timeout.ms`.

## Alternatives considered

| Alternative | Why it was rejected |
|---|---|
| One topic per event type (`booking-created`, `booking-cancelled`) | No ordering across topics: a consumer could process the cancellation before the creation |
| Key = `bookingId` | Orders events of one booking, but not the events of a room, which occupancy and overlap checks need |
| No key | Sticky partitioner spreads events across partitions: no ordering at all |
| 1 partition | Total order, but only one consumer per group can read it |
| Many partitions (e.g. 100) | Far beyond the needed parallelism; more files, replicas and controller work, slower rebalances |
| `acks=1` / `min.insync.replicas=1` | A confirmed event can live on a single broker and be lost if it fails (see README, experiment 8) |
| Avro or Protobuf + Schema Registry | Enforced compatibility and smaller messages, but an extra service to run. Revisit if more teams or services consume the topic |
| Kafka transactions (exactly-once) | Only cover read-process-write within Kafka; consumers write to databases, so idempotency is needed anyway |

## Consequences

- Ordering is guaranteed **per room only**; there is no global order across rooms.
- **Maximum parallelism is 6 consumers per group.** 6 also splits evenly across 3 brokers (2 partition leaders each).
- **The partition count is effectively fixed.** Adding partitions changes `hash(roomId) % partitions`: old events of a room stay in their partition while new ones go to another, and ordering breaks during the transition. Growing beyond 6 means creating a new topic and migrating producers and consumers.
- **Hot key risk:** a very busy room loads one partition. Acceptable at the expected volume; monitor per-partition lag.
- **Schema changes must be backward compatible:** only add optional fields and bump `schemaVersion`; never remove or rename a field or change its type. A breaking change is a new event type. Without a registry this rule is enforced by code review and consumer tests.
- With RF 3 and `min.insync.replicas=2`, one broker can fail with no loss and no downtime. With two brokers down, producers fail (`TimeoutException` caused by `NOT_ENOUGH_REPLICAS`) instead of storing data with a single copy.
- An event that cannot be deserialized blocks its partition (poison pill). A dead-letter topic is left for when consumers are built on Spring Kafka.
- Retention keeps history for the default 7 days. A consumer down for longer loses events; consumers that need full history should build their own store.
