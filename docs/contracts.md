# Interface contracts

These are the seams between components. Each component is free to change its internals; a change
to anything in this document is a cross-team change and requires an ADR or an amendment to an
existing one.

## Domain

A fictional B2B paper and packaging distributor. Four entities: **Customer**, **Order**,
**Invoice**, **Shipment**. The system of record is `erp-core`, a simulator of a legacy ERP whose
interfaces (OData-ish REST, SOAP, IDoc flat files, a nightly batch lock window) are intentionally
awkward. Nothing downstream is allowed to depend on those quirks; they are absorbed at the first
hop.

## Canonical event envelope

Every event on the mesh uses one envelope (`event-backbone/schemas/envelope.v1.json`):

```json
{
  "event_id":    "uuid",
  "event_type":  "order.created | order.updated | invoice.issued | invoice.paid | shipment.dispatched | shipment.delivered",
  "version":     1,
  "occurred_at": "ISO-8601 UTC",
  "trace_id":    "uuid; the W3C trace id of the originating request in UUID form (strip hyphens for Tempo)",
  "source":      "erp-core",
  "payload":     { "...": "per-topic schema in event-backbone/schemas/" }
}
```

| Rule | Contract |
|---|---|
| Evolution | Additive-only (new optional fields) within a version. A breaking change bumps `version` and ships on a new topic suffix (`.v2`) alongside the old one. |
| Idempotency | `event_id` is the deduplication key. Every consumer must be idempotent on it. |
| Ordering | Partition key = entity id (`order_id`, `invoice_id`, `shipment_id`). Ordering is guaranteed per entity, never globally. |
| Delivery | At-least-once. Duplicates are expected and legal; loss is not. |

Rationale: [ADR-0002](adr/0002-event-envelope-and-delivery-semantics.md).

## Topics

| Topic | Producer | Consumers |
|---|---|---|
| `erp.orders.v1` | event-backbone | bronze-ingest |
| `erp.invoices.v1` | event-backbone | bronze-ingest |
| `erp.shipments.v1` | event-backbone | bronze-ingest |
| `erp.dlq.v1` | event-backbone | operators, `replay_event` tool |

Topics are created explicitly and idempotently by
`k8s/base/event-backbone/redpanda-create-topics-job.yaml` before any producer or consumer starts.
Topic existence is part of the deployment, not a side effect of the first write.

## Transactional outbox (erp-core → event-backbone)

```sql
CREATE TABLE outbox_events (
  id             TEXT PRIMARY KEY,         -- UUID
  aggregate_type TEXT NOT NULL,            -- order | invoice | shipment
  aggregate_id   TEXT NOT NULL,            -- becomes the partition key
  event_type     TEXT NOT NULL,
  payload_json   TEXT NOT NULL,            -- JSON as text
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at   TIMESTAMPTZ,              -- NULL until acknowledged by the broker
  traceparent    TEXT                      -- W3C trace context of the writing request, nullable
);
```

- The outbox row is written in the **same Postgres transaction** as the business write.
- The poller selects `WHERE published_at IS NULL ORDER BY created_at`, publishes, waits for the
  broker ack, and only then sets `published_at`. A crash between ack and update republishes the
  event; consumers dedupe on `event_id`.
- `traceparent` is captured in the same transaction. The relay parents its publish span on it
  and forwards it as a Kafka record header, so a trace spans the async hop
  ([ADR-0007](adr/0007-opentelemetry-end-to-end.md)).
- `erp-core` owns this table's schema. event-backbone has read and `UPDATE published_at` access
  only.

Rationale: [ADR-0001](adr/0001-transactional-outbox.md).

## Cluster topology

`kind-cluster.yaml`: one control-plane node, two workers. Namespace per domain:

| Namespace | Owns | Workloads |
|---|---|---|
| `erp` | system of record | `erp-core`, `erp-postgres` |
| `streaming` | event mesh | `redpanda` (StatefulSet, Helm), `event-backbone` |
| `lakehouse` | storage, catalog, compute, query | `lakekeeper`, `lakekeeper-postgres`, `minio`, `trino-coordinator`, `trino-worker`, `SparkApplication`s |
| `gateway` | agent ingress | `mcp-gateway` |
| `observability` | telemetry | `lgtm` (OTel Collector, Prometheus, Tempo, Loki, Grafana) |
| `spark-operator` | cluster-scoped controller | `spark-operator` (watches `lakehouse`) |

Intended traffic paths (the allow-list a default-deny `NetworkPolicy` set would encode; see
[governance.md §2](governance.md#2-kubernetes-namespace-rbac-and-network-boundaries) for current
enforcement status):

| From | To | Why |
|---|---|---|
| `streaming/event-backbone` | `erp/erp-postgres:5432` | outbox polling |
| `lakehouse/bronze-ingest` | `streaming/redpanda:9092` | Kafka consume |
| `lakehouse/*` Spark, Trino | `lakehouse/lakekeeper:8181`, `lakehouse/minio:9000` | catalog + data files |
| `gateway/mcp-gateway` | `erp/erp-core:8080`, `lakehouse/trino:8080` | tool execution |
| all instrumented services | `observability/lgtm:4318` | OTLP export |
| `observability/lgtm` | Redpanda, Trino, Spark driver metrics ports | Prometheus scrape |

## Service addresses (in-cluster)

| Service | DNS | Port |
|---|---|---|
| erp-core API | `erp-core.erp.svc.cluster.local` | 8080 |
| erp-core Postgres | `erp-postgres.erp.svc.cluster.local` | 5432 |
| Redpanda Kafka API | `redpanda.streaming.svc.cluster.local` | 9092 |
| Redpanda schema registry | `redpanda.streaming.svc.cluster.local` | 8081 |
| Lakekeeper (Iceberg REST) | `lakekeeper.lakehouse.svc.cluster.local` | 8181 |
| Lakekeeper Postgres | `lakekeeper-postgres.lakehouse.svc.cluster.local` | 5432 |
| MinIO S3 / console | `minio.lakehouse.svc.cluster.local` | 9000 / 9001 |
| Trino coordinator | `trino.lakehouse.svc.cluster.local` | 8080 |
| mcp-gateway | `mcp-gateway.gateway.svc.cluster.local` | 7331 |
| OTLP gRPC / HTTP, Grafana | `lgtm.observability.svc.cluster.local` | 4317 / 4318, 3000 |

External access via `kind-cluster.yaml` NodePort mappings: `localhost:27331` (mcp-gateway),
`localhost:28080` (Trino), `localhost:28181` (Lakekeeper), `localhost:29001` (MinIO console),
`localhost:27300` (Grafana), `localhost:27318` (OTLP/HTTP, for host-run agents).
The host ports sit in an uncommon range to avoid colliding with local development services.

`erp-core` has no external exposure. An agent reaches ERP data only through `mcp-gateway`
([ADR-0005](adr/0005-mcp-gateway-as-sole-agent-ingress.md)).

## Lakehouse

- One Lakekeeper project, one warehouse `paper-company` on MinIO bucket `s3://warehouse/`.
- Iceberg namespaces: `bronze`, `silver`, `gold`.

| Layer | Contents | Writer |
|---|---|---|
| `bronze.orders`, `bronze.invoices`, `bronze.shipments` | Envelope fields plus raw `payload_json`, append-only | `bronze-ingest` |
| `silver.orders`, `silver.invoices`, `silver.shipments` | One row per entity, latest state, typed | `risk-analytics` (`SilverMaterializer` stage, see note) |
| `gold.risk_flags` | Per-invoice anomaly score and flag | `risk-analytics` |

- Spark and Trino both use Lakekeeper's REST endpoint
  (`org.apache.iceberg.rest.RESTCatalog`, `uri=http://lakekeeper.lakehouse.svc.cluster.local:8181/catalog`).
  No Hive metastore, no engine-local catalog state.
- Two logical principals: `lakehouse-writer` (Spark) and `lakehouse-reader` (Trino, and
  transitively `query_lakehouse`). Enforcement status: [governance.md §1](governance.md#1-lakekeeper-catalog).

Note: silver materialization currently runs as the first stage of `risk-analytics`, which also
generates a scaled synthetic dataset (500k rows) so the analytical path is exercised at a volume
where partitioning decisions matter. Splitting it into its own job is a planned change that does
not alter these table contracts.

## Spark jobs

| `SparkApplication` | Pattern | Input | Output | Lifecycle |
|---|---|---|---|---|
| `bronze-ingest` | Structured Streaming, append | `erp.{orders,invoices,shipments}.v1` | `bronze.*` | long-running, `restartPolicy: Always`, checkpoint on a PVC |
| `risk-analytics` | batch: 3-way join, `repartition`, windowed z-score | `silver.*` | `gold.risk_flags` | one-shot, `restartPolicy: Never` |

## MCP gateway

Every token is an HS256 JWT with a `scopes: []` claim. The signing key is mounted from the
Kubernetes Secret `gateway/mcp-jwt-secret`.

| Scope | Grants | Rate limit (per subject) |
|---|---|---|
| `read:erp` | `get_erp_order` | 60 req/min |
| `read:lakehouse` | `query_lakehouse`, `list_batch_failures`, `get_schema` | 30 req/min |
| `write:erp` | reserved for gated write-back | 10 req/min |
| `admin:replay` | `replay_event` | 5 req/min |

- `query_lakehouse` accepts a single `SELECT`/`WITH` statement, injects or caps `LIMIT` at 500
  rows, and enforces a 10 s timeout. These checks run in the gateway, independent of Trino.
- `get_erp_order` resolves through OData collection filtering
  (`GET /odata/Orders?$filter=id eq '<id>'&$format=json`); erp-core exposes no per-key route.
- Every tool call, including denials, produces exactly one row in the append-only audit log.

## Non-goals

- Integration with a real ERP or a cloud account. Everything runs on a laptop-sized `kind` cluster.
- Production-grade identity. Secrets and keys are development values; the path to production is
  documented in [governance.md](governance.md).
