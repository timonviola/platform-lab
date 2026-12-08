# ADR-0001: Transactional outbox for ERP change capture

**Status:** Accepted

## Context

Every business write in the ERP (order created, invoice paid, shipment dispatched) must become an
event on the mesh. The naive implementation writes to Postgres and then publishes to Kafka. That
is a dual write across two systems with no shared transaction: if the process dies, the network
partitions, or the broker is unavailable between the two steps, the database and the event stream
disagree permanently, and nothing detects it.

## Decision

`erp-core` writes an `outbox_events` row in the **same database transaction** as the business
row. A separate relay (`event-backbone`) polls unpublished rows, publishes them, waits for the
broker acknowledgement, and only then marks them published.

```
BEGIN; INSERT INTO orders ...; INSERT INTO outbox_events ...; COMMIT;   -- erp-core
SELECT ... WHERE published_at IS NULL ORDER BY created_at;              -- relay
produce(); await ack; UPDATE outbox_events SET published_at = now();    -- relay
```

## Alternatives considered

| Option | Why not |
|---|---|
| Dual write (DB then Kafka) | No atomicity. Silent divergence on partial failure. |
| Log-based CDC (Debezium on the WAL) | Strongest decoupling and no polling cost, but adds Kafka Connect and replication-slot management, and it publishes *table rows*, not *domain events*. The outbox lets the ERP decide the event shape. Remains the right move if polling load becomes material. |
| Publish from an `AFTER COMMIT` hook | Still a dual write, just moved. |

## Consequences

- The event stream can never contain an event for a rolled-back write, and can never miss one
  for a committed write.
- Delivery becomes at-least-once: a crash after the ack but before the `UPDATE` republishes.
  Consumers must be idempotent on `event_id` (ADR-0002).
- Publish latency is bounded below by the poll interval. Acceptable for analytics and agent
  read paths; not suitable for sub-100 ms reactive flows.
- The relay is a single logical consumer of the outbox. Scaling it horizontally needs
  `SELECT ... FOR UPDATE SKIP LOCKED` or partitioned polling, both straightforward from here.
- Verified under failure: a broker loss mid-publish produced a retry, no loss
  ([chaos-redpanda-broker-loss.md](../chaos-redpanda-broker-loss.md)).
