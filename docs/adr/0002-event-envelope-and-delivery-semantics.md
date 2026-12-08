# ADR-0002: Canonical envelope, at-least-once delivery, per-entity ordering

**Status:** Accepted

## Context

Multiple consumers with different runtimes (Spark, future services, operators reading the DLQ)
read the same streams. They need a stable shape to deserialize, a way to correlate a business
flow across hops, and explicit guarantees they can code against. Exactly-once across a Postgres
outbox, a broker, and an Iceberg sink is not achievable without coupling all three to one
transaction coordinator.

## Decision

1. **One envelope** for every event: `event_id`, `event_type`, `version`, `occurred_at`,
   `trace_id`, `source`, `payload`. JSON Schemas live in `event-backbone/schemas/` and are
   registered with Redpanda's schema registry at relay startup.
2. **At-least-once delivery.** Duplicates are legal; loss is not. `event_id` is the
   idempotency key.
3. **Partition key = entity id.** Ordering is guaranteed per order/invoice/shipment, which is
   the only ordering any consumer needs.
4. **Additive-only evolution** within a version. A breaking change ships a new topic suffix
   (`erp.orders.v2`) in parallel, so consumers migrate on their own schedule.
5. **Poison messages go to `erp.dlq.v1`** with error metadata after bounded retries, rather than
   blocking the partition.

## Alternatives considered

| Option | Why not |
|---|---|
| Kafka transactions / exactly-once | Covers broker-to-broker only. The outbox and Iceberg sink sit outside it, so it buys complexity without the end-to-end guarantee. |
| Per-topic bespoke payloads, no envelope | Every consumer re-implements tracing, dedupe, and versioning. |
| Avro with strict compatibility | Stronger tooling, but JSON keeps the stream human-inspectable with `rpk`. The envelope is Avro-compatible, so switching is a serializer change, not a contract change. |

## Consequences

- Bronze is append-only and may contain duplicates by design. Silver keeps exactly one row per
  entity (latest `occurred_at`, ties broken deterministically on `event_id`), which collapses
  redelivered events as a side effect.
- `trace_id` lets a single order be followed from ERP write to agent tool call.
- Global ordering across entities is explicitly not provided.
