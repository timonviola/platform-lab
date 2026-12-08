# event-backbone

Transactional-outbox relay, written in Rust. It polls erp-core's `outbox_events`
table, wraps each row in the canonical event envelope, and publishes it to
Redpanda (Kafka API) with retries, partition keys, and dead-letter routing. It is
the only path by which ERP state changes leave Postgres; everything downstream
(the Spark bronze ingest, Iceberg tables, Trino) reads these topics.

```
erp-core ──(same DB txn)──> outbox_events ──poll──> event-backbone ──> erp.{orders,invoices,shipments}.v1
                                                          └──────────> erp.dlq.v1
```

Contracts: [docs/contracts.md](../docs/contracts.md). Decisions:
[ADR 0001](../docs/adr/0001-transactional-outbox.md) (outbox),
[ADR 0002](../docs/adr/0002-event-envelope-and-delivery-semantics.md) (envelope and
delivery semantics), [ADR 0003](../docs/adr/0003-service-language-choices.md) (Rust).

## Contract boundary with erp-core

| event-backbone owns | erp-core owns |
|---|---|
| Envelope (`event_id, event_type, version, occurred_at, trace_id, source, payload`) | `outbox_events` rows, written in the same transaction as the business write |
| Topic routing, partition keys, retries, DLQ | The internal shape of `payload_json` |
| Schema registration | Table DDL (`id` and `payload_json` are both `TEXT`; `traceparent` is nullable `TEXT`) |

The relay is schema-tolerant. It reads `event_type` and `payload_json` generically and
passes the payload through into `envelope.payload` unchanged. The only field it reads
from the payload is `<prefix>_id` (`order_id`, `invoice_id`, `shipment_id`) for the
partition key, and it falls back to the envelope's `event_id` if that field is
missing. A payload change in erp-core therefore never breaks publishing.

## Design decisions

### Outbox polling instead of log-based CDC

The relay runs `SELECT ... WHERE published_at IS NULL ORDER BY created_at LIMIT $1`
on an interval and marks rows with `UPDATE ... SET published_at = now()` once the
event is durably on a topic.

- **Why:** it needs no Postgres replication slot, no `wal_level=logical`, and no
  Debezium/Kafka Connect cluster. The outbox row is an explicit, versioned contract
  instead of a mirror of internal table layouts.
- **Trade-off:** latency is bounded by `POLL_INTERVAL_SECS` (2 s), and every poll is
  a query against the primary. The partial scan on `published_at IS NULL` stays cheap
  only while published rows are pruned or indexed.
- **Path to CDC:** keep the outbox table and swap the poller for Debezium's outbox
  event router. Envelope and topics are unchanged, so consumers are unaffected.

### At-least-once delivery: publish, then mark

Publishing to Kafka and updating Postgres are two separate steps, not one atomic
transaction. If the process dies after a successful publish but before the `UPDATE`
commits, the row is still unpublished on the next poll and is sent again.

- Duplicates are possible; loss is not. A row is only marked once Kafka has
  acknowledged it on its home topic or the DLQ.
- `event_id` is the outbox row's UUID (UUIDv5 of the key for non-UUID ids), so every
  publish of a row, whether a broker-level retry or a republish after a crash,
  carries the same `event_id`. Consumers dedupe on it (`demo-consumer` shows the
  pattern).
- Exactly-once would need Kafka transactions coordinated with the Postgres commit.
  That complexity is not justified while every consumer is idempotent.

### Partition key = entity id

The key is `payload.<prefix>_id`, so all events for one order, invoice, or shipment
land on the same partition in production order. Ordering is per entity, not global.
Topics are created with 3 partitions (replication factor 1 on kind).

### Retries, backoff, and DLQ classification

`poller.rs::process_row` is Postgres-agnostic: it takes an `OutboxRow` and a
`Producer` trait object and returns a `ProcessOutcome`, which keeps the logic
unit-testable without a broker.

| Failure | Classification | Handling |
|---|---|---|
| Unknown `event_type` prefix | Non-retryable | Straight to `erp.dlq.v1` (`retry_count: 0`, `original_topic: "unknown"`) |
| Publish error | Retryable | Up to 3 attempts, linear backoff `attempt × 200 ms`, then DLQ |
| Home topic and DLQ both fail | Transient (broker unavailable) | Logged at `error`, row left pending, rest of the batch skipped; next poll retries (`DeadLetterPublishFailed`) |

The two failure modes are separated by whether the DLQ accepts the message:

- **Poison message** (unroutable, or the home topic keeps rejecting it while the
  broker is up): the DLQ hand-off succeeds and the row is marked, so one bad row
  cannot wedge the relay.
- **Broker unavailable** (3 attempts × `message.timeout.ms=10000` exceeded, and
  the DLQ fails too): the row stays pending and the batch stops, because later rows
  may belong to the same entity and must not overtake it. The relay resumes from
  that row when the broker returns; the outbox absorbs the backlog.

`poller.rs::should_mark_published` encodes this rule and is unit-tested.

DLQ messages carry `error_message`, `original_topic`, `failed_at`, `retry_count`,
`outbox_event_id`, `original_event_type`, and a best-effort `original_envelope`
(schema: `schemas/erp.dlq.v1.json`).

### Schema registration against Redpanda's registry

On startup the relay registers the four topic schemas (`erp.*.v1-value`) with
Redpanda's embedded schema registry, which implements the Confluent REST API
(`POST /subjects/{subject}/versions`). No separate registry deployment is needed.

Registration is best-effort: failures are logged and startup continues. On kind the
Redpanda pod may not be ready when the relay starts, and the binding contract is the
envelope shape, which the relay builds itself. Evolution is additive-only within
`version: 1`; breaking changes bump `version` and the topic suffix. The
`schema-evolution-demo` binary shows an unchanged consumer struct reading payloads
with and without a new optional `priority` field.

### Kafka client: `rdkafka` with librdkafka statically linked

`rdkafka` is the most mature Rust Kafka client and has native tokio support. Its
dynamic-linking feature needs librdkafka >= 2.16, and Debian bookworm ships 2.0.2. So
`rdkafka-sys` builds the vendored librdkafka with cmake and links it statically. The
build needs `cmake`, `pkg-config`, and `python3`; the runtime image needs none of
them and no `librdkafka1`.

The producer sets `message.timeout.ms=10000` and a 10 s send timeout. It does not
enable idempotence (see Production gaps).

## Topics

| Topic | `event_type` prefix | Event types |
|---|---|---|
| `erp.orders.v1` | `order.` | `order.created`, `order.updated` |
| `erp.invoices.v1` | `invoice.` | `invoice.issued`, `invoice.paid` |
| `erp.shipments.v1` | `shipment.` | `shipment.dispatched`, `shipment.delivered` |
| `erp.dlq.v1` | n/a | Failed messages from any topic |

`trace_id` is the W3C trace id of the publish span written as a UUID (see
Telemetry). Without an active trace it falls back to `payload.trace_id` when that
parses as a UUID, otherwise a random UUID. `source` is always `erp-core`.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `DATABASE_URL` | `postgres://erp:erp@erp-postgres.erp.svc.cluster.local:5432/erp` | erp-core Postgres (Secret in k8s) |
| `KAFKA_BOOTSTRAP_SERVERS` | `redpanda.streaming.svc.cluster.local:9092` | Redpanda Kafka listener |
| `SCHEMA_REGISTRY_URL` | `http://redpanda.streaming.svc.cluster.local:8081` | Redpanda schema registry |
| `POLL_INTERVAL_SECS` | `2` | Poll interval |
| `POLL_BATCH_LIMIT` | `100` | Max rows per poll |
| `RUST_LOG` | `info` | `tracing` filter for log output and exported spans; k8s sets `info,event_backbone=debug` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | OTLP/HTTP base URL; unset disables trace and metric export |
| `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_METRIC_EXPORT_INTERVAL` | `event-backbone`, none, `60000` | Standard OpenTelemetry SDK settings |

Retry count (3) and backoff base (200 ms) are constants in `src/poller.rs`.

## Layout

```
src/
  envelope.rs           envelope construction and validation
  routing.rs            event_type -> topic, partition-key derivation
  dlq.rs                dead-letter message shape
  producer.rs           Producer trait + in-memory FakeProducer
  rdkafka_producer.rs   rdkafka FutureProducer adapter
  schema_registry.rs    best-effort registry client
  poller.rs             process_row: envelope -> publish -> retry -> DLQ
  telemetry.rs          OTLP setup, relay metrics, traceparent extract/inject
  main.rs               polling loop, sqlx, wiring (only file touching Postgres)
  bin/demo_consumer.rs          dedupe-by-event_id consumer
  bin/schema_evolution_demo.rs  additive-evolution demo
schemas/                JSON Schemas: envelope + four topics
```

## Build and test

```bash
cargo test            # no broker or database needed; uses FakeProducer
cargo build --release # needs cmake + pkg-config (+ python3) for vendored librdkafka
```

Tests cover envelope construction, routing and partition keys, the registry client
against an unreachable host, the full `process_row` pipeline (first-try publish,
unroutable -> DLQ, exhausted retries -> DLQ, double failure), the mark-published
rule, trace propagation (row `traceparent` -> publish span -> Kafka headers, fresh
trace for rows without one, DLQ headers), and the schema-evolution compatibility
check.

Against a running stack:

```bash
export DATABASE_URL=postgres://erp:erp@localhost:5432/erp
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export SCHEMA_REGISTRY_URL=http://localhost:8081
cargo run --bin event-backbone
cargo run --bin demo-consumer -- erp.orders.v1
```

## Telemetry

OpenTelemetry traces and metrics go out over OTLP/HTTP, configured only through the
standard `OTEL_*` variables. Without `OTEL_EXPORTER_OTLP_ENDPOINT` the global tracer
and meter stay no-op and only log output runs. `tracing` spans and events are
bridged with `tracing-opentelemetry`, so log lines emitted while publishing a row
become events on that row's span. `RUST_LOG` gates both: filtering out
`event_backbone::poller` at INFO also drops the publish spans. SIGTERM and Ctrl-C end the loop between poll
cycles and shut the providers down, flushing the last batch.

### Trace propagation through the outbox

erp-core stores the W3C `traceparent` of
the request span in `outbox_events.traceparent` in the same transaction as the
business write. The relay extracts it per row and starts a PRODUCER span
`publish <topic>` as its child, so the HTTP request and the asynchronous publish are
one trace. The span's context is injected as `traceparent` (and `tracestate`, if
set) Kafka record headers on the home-topic record and, on failure, the DLQ record.
Consumers continue the trace from the headers; the envelope `trace_id` holds the
same 128-bit trace id in UUID form for consumers that only read the payload (Spark
bronze). A NULL or malformed column starts a new trace. If tracing is disabled the
stored `traceparent` is forwarded unchanged, so the chain survives a relay without
an exporter.

### Spans and metrics

Span attributes: `messaging.system=kafka`, `messaging.destination.name`,
`messaging.operation.type=publish`, `messaging.message.id` (the `event_id`),
`outbox.event_type`; on DLQ routing or a double failure, `error.type` and error
status. A row retried across poll cycles yields one span per attempt cycle.

| Metric | Type | Attributes | Meaning |
|---|---|---|---|
| `outbox.events.published` | counter | `topic` | Rows published to their home topic |
| `outbox.events.dead_lettered` | counter | `reason` (`unroutable_event_type`, `retries_exhausted`) | Rows routed to the DLQ |
| `outbox.publish.retries` | counter | `topic` | Produce attempts after the first |
| `outbox.publish.duration` | histogram, s | `topic`, `outcome` (`ok`, `error`) | One produce call, including DLQ writes |
| `outbox.poll.duration` | histogram, s | | One poll cycle: select, publish, mark |
| `outbox.events.pending` | gauge | | Rows with `published_at IS NULL` |
| `outbox.oldest_pending.age` | gauge, s | | Age of the oldest pending row (outbox lag) |
| `outbox.broker_unavailable` | counter | | Rows left pending after topic and DLQ publish both failed |

The two gauges come from one aggregate query over pending rows after every poll
cycle. `outbox.oldest_pending.age` is the alerting signal: it grows during a broker
outage or a stalled relay even when no errors are logged.

## Deployment

The image is a two-stage build: `rust:1-bookworm` (floating tag; a transitive
dependency, `idna_adapter`, needs Cargo's `edition2024`) and `debian:bookworm-slim`
with `ca-certificates`, `procps` for the `pgrep` liveness probe, and a non-root user
(uid 10001). All three binaries ship in the image; the entrypoint is `event-backbone`.

In Kubernetes (`k8s/base/event-backbone/`) it runs as a single-replica Deployment in
`streaming` with no Service, requests 50m/64Mi and limits 250m/128Mi.

## Production gaps

| Gap | Path to close |
|---|---|
| Single replica; two replicas would double-publish | `SELECT ... FOR UPDATE SKIP LOCKED` in a transaction, or leader election via a Lease |
| Liveness is a process check | Health endpoint tied to DB + broker reachability and poll-loop progress |
| A broker blip ending between the last home-topic attempt and the DLQ write dead-letters a valid event | DLQ replay tool; classify errors (retriable vs. fatal) from rdkafka codes before dead-lettering |
| A broker outage stalls the whole relay, not just one entity | Per-entity cursors or partitioned pollers so unaffected entities keep flowing |
| Producer idempotence off | `enable.idempotence=true`, `acks=all` with RF >= 3 |
| Published rows never pruned | Periodic delete/partition drop of rows older than N days |
| Schema registration is not enforced | Fail startup on registration errors; set compatibility mode per subject; serialize with schema ids |
| Consumer dedupe in memory | Persistent dedupe table with TTL, or idempotent upserts keyed by `event_id` |
