# lakehouse-spark

Scala Spark jobs that write the Iceberg lakehouse through Lakekeeper's REST catalog.
Two jobs cover the two processing shapes the platform needs:

| Job | Shape | Reads | Writes | Lifecycle |
|---|---|---|---|---|
| `BronzeIngest` | Structured Streaming, one row in, one row out | `erp.{orders,invoices,shipments}.v1` | `bronze.{orders,invoices,shipments}` | Long-running, `restartPolicy: Always` |
| `RiskAnalytics` | Batch: dedupe, multi-way join, shuffle, window | bronze-shaped data | `silver.*`, `gold.risk_flags` | One-shot, `restartPolicy: Never` |

Upstream is [`event-backbone`](../event-backbone/README.md); the catalog, object store,
and Trino are in [`lakehouse-catalog`](../lakehouse-catalog/README.md). Contracts:
[docs/contracts.md](../docs/contracts.md); decision record:
[ADR 0004](../docs/adr/0004-iceberg-rest-catalog-and-query-engine.md).

## Versions

| Component | Version | Constraint |
|---|---|---|
| Scala | 2.12.18 | Default for the `apache/spark` images; Iceberg publishes `_2.12` runtimes |
| Spark | 3.5.1 | Base image `apache/spark:3.5.1-scala2.12-java17-python3-ubuntu` (JDK 17) |
| Iceberg | 1.5.2 | `iceberg-spark-runtime-3.5_2.12` + `iceberg-aws-bundle`; has `RESTCatalog` |

The `-3.5_2.12` artifact suffix is the compatibility contract: Spark, Scala, and
Iceberg move together. JDK 21 works for local `sbt test`/`sbt run` with the
`--add-opens` flags in `build.sbt`; the image runs JDK 17, Spark 3.5's supported line.

## Catalog wiring

All Iceberg access goes through `common/CatalogConfig.scala`.

- **REST (all deployed jobs):** `catalog-impl=org.apache.iceberg.rest.RESTCatalog`,
  `uri=http://lakekeeper.lakehouse.svc.cluster.local:8181/catalog`,
  `warehouse=paper-company`. The Spark catalog is named `paper_company` (SQL
  identifiers cannot contain hyphens); `CatalogConfig.table(ns, name)` builds
  `paper_company.<ns>.<table>`.
- **S3FileIO:** `io-impl=org.apache.iceberg.aws.s3.S3FileIO` with explicit
  `s3.endpoint`, `s3.path-style-access=true`, static keys, and
  `client.region=us-east-1`. MinIO has no instance-profile fallback, and without an
  endpoint S3FileIO resolves the `warehouse` bucket against AWS. `iceberg-spark-runtime`
  does not include S3FileIO or the AWS SDK, so `iceberg-aws-bundle` (shaded AWS SDK v2)
  is a required dependency; without it jobs fail with `NoClassDefFoundError`.
- **Local Hadoop catalog:** `CATALOG_MODE=local` switches `RiskAnalytics` to a
  filesystem catalog for `local[*]` runs and tests. No deployed manifest sets it.

The `SparkApplication` manifests also set `spark.sql.catalog.paper_company.*` in
`sparkConf`, so an ad-hoc `spark-sql` session in the same image gets identical wiring.

## BronzeIngest

One streaming query per topic, sharing a `SparkSession`. Each reads with
`startingOffsets=earliest`, triggers every 30 s, and appends to an Iceberg table
`PARTITIONED BY (days(occurred_at))` with `fanout-enabled=true` (no per-task sort by
partition needed).

`EnvelopeTransform.parseEnvelopes` makes every envelope field a column
(schema-on-write) and keeps `payload` as an opaque JSON string (schema-on-read). The
payload shape belongs to erp-core and evolves additively, and bronze must stay
replayable without a schema migration. `entity_id` (`order_id`, `invoice_id`,
`shipment_id`) is promoted as the dedupe key for every downstream layer. Envelopes
missing `event_id`, `event_type`, or the entity id are dropped.

**Checkpointing.** Offsets and commit state live under `CHECKPOINT_ROOT/<table>` on
the `bronze-ingest-checkpoints` PVC (2Gi, RWO). Iceberg's streaming sink records the
committed epoch, so a resubmitted driver resumes from the last offsets without
re-appending committed micro-batches. Duplicates produced upstream by the outbox
(at-least-once) still land in bronze and are resolved in silver.

## RiskAnalytics

1. **Silver materialization.** `SyntheticData` generates bronze-shaped rows with two
   events per entity (for example `CREATED` then a final status, one hour apart) and
   about 2% injected invoice outliers (5-15× the order total), with fixed seeds.
   `SilverMaterializer` keeps the latest row per entity: `row_number()` over
   `partitionBy(entity_id).orderBy(occurred_at desc, event_id desc)`; the `event_id`
   tie-break makes the result deterministic. Results go to `silver.*`.
2. **Join.** Invoices left-joined to orders and shipments on `order_id`. Left joins
   because an invoice can exist before its shipment, or reference a late order; it is
   still scored, with nulls on the missing side.
3. **`repartition(8, customer_id)`.** Every window below partitions by `customer_id`.
   The join output is partitioned by the join key (`order_id`) across
   `spark.sql.shuffle.partitions` (default 200). Hash-repartitioning on `customer_id` once puts each customer's rows
   in one partition before `WindowExec`, and fixes the partition count at 8 instead of
   200 near-empty tasks. With 4 executor cores that is two waves; production sizing is
   2-4× executor cores.
4. **Windowed z-score.** Per customer, ordered by invoice time,
   `rowsBetween(unboundedPreceding, -1)`: an expanding window over *prior* invoices
   only. Including the current row would let an outlier inflate its own mean and
   stddev and hide itself. `z = (amount - rolling_mean) / rolling_stddev` when the
   stddev exists and is positive (at least two prior invoices), else 0;
   `risk_score = |z|`; `is_anomalous = risk_score > 2.5`.
5. Writes `gold.risk_flags` (`createOrReplace`), queryable from Trino as
   `iceberg.gold.risk_flags`. The join + window stage is timed and logged.

### Measured

| Environment | Rows (orders/invoices/shipments) | Customers | Anomalies | Stage time |
|---|---|---|---|---|
| kind, 2 executors × 2 cores | 500,000 each | 2,000 | 8,760 | 3.18 s |
| `local[*]`, 18 cores | 500,000 each | 2,000 | 8,881 | 2.11 s |
| `local[*]`, 18 cores | 60,000 each | 500 | 1,295 | 0.91 s |

1.5 M bronze rows per run deduplicate to 500 k per entity type. An 8.3× increase in
rows costs 2.3× in time: at small scale fixed costs (codegen, scheduling) dominate,
then shuffle and sort take over. Anomaly counts differ slightly between environments
because seeded `rand()` output depends on how the input is partitioned.

## Metrics and traces

Both jobs are scraped and push OTLP. Each covers a different lifecycle.

**Scraped (Spark's native metrics).** The `SparkApplication`s enable the
`PrometheusServlet` sink and `spark.ui.prometheus.enabled`, and annotate the driver
pod with `prometheus.io/scrape`/`port: 4040`/`path: /metrics/prometheus/`. The trailing
slash avoids a 302. The lgtm collector discovers drivers by annotation and also
scrapes `/metrics/executors/prometheus`. `spark.metrics.namespace` (`bronze_ingest`,
`risk_analytics`) replaces the per-submission app id in metric names. With
`spark.sql.streaming.metricsEnabled`, each named query (`bronze_<table>`) reports
`metrics_bronze_ingest_driver_spark_streaming_bronze_orders_{inputRate_total,processingRate_total,latency}_Value`.
Executors report `metrics_executor_*` (heap, GC, tasks).

**Pushed (OTel Java SDK, `common/Telemetry.scala`).** When
`OTEL_EXPORTER_OTLP_ENDPOINT` is set, the SDK is autoconfigured from the standard
`OTEL_*` variables; otherwise the no-op API is used, so tests and local runs export
nothing. It defaults to `http/protobuf` because the jar ships the JDK HTTP sender,
not a gRPC one.

| Signal | Name | Attributes | Job |
|---|---|---|---|
| Gauge | `lakehouse.bronze.offsets_behind` | `topic` | Bronze |
| Histogram (s) | `lakehouse.job.duration` | `lakehouse.job.name`, `outcome` | Risk |
| Counter | `lakehouse.job.rows.written` | `lakehouse.job.name`, `table` | Risk |
| Counter | `lakehouse.risk.anomalies.flagged` | `lakehouse.job.name` | Risk |
| Spans | `risk-analytics` > `materialize silver`, `compute risk_flags` | | Risk |

`risk-analytics` lives for under a minute and its driver can exit between scrapes,
so its outcome is pushed and flushed in `Telemetry.shutdown` before `spark.stop()`.
`offsets_behind` comes from `SourceLagListener`, which reads the Kafka source's
`maxOffsetsBehindLatest` from each query's progress. Structured Streaming keeps
offsets in its checkpoint and commits no consumer group, so Redpanda's group-lag
metrics never cover this job. The attribute is `lakehouse.job.name` rather than
`job` because Prometheus overwrites a `job` label with the OTLP service identity.

## Configuration

| Variable | Job | Default | Purpose |
|---|---|---|---|
| `CATALOG_URI` | both | `http://lakekeeper.lakehouse.svc.cluster.local:8181/catalog` | Lakekeeper REST endpoint |
| `CATALOG_WAREHOUSE` | both | `paper-company` | Lakekeeper warehouse |
| `MINIO_ENDPOINT` | both | `http://minio.lakehouse.svc.cluster.local:9000` | S3FileIO endpoint |
| `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY` | both | empty | From `minio-credentials` Secret |
| `KAFKA_BROKERS` | Bronze | `redpanda.streaming.svc.cluster.local:9092` | Redpanda |
| `CHECKPOINT_ROOT` | Bronze | `/checkpoints/bronze-ingest` | Checkpoint PVC mount |
| `SYNTHETIC_ORDER_COUNT` | Risk | `60000` (k8s: `500000`) | Orders generated |
| `SYNTHETIC_CUSTOMER_COUNT` | Risk | `500` (k8s: `2000`) | Distinct customers |
| `CATALOG_MODE` | Risk | unset | `local` = Hadoop catalog |
| `LOCAL_WAREHOUSE_DIR` | Risk | `lakehouse-spark-local-warehouse` | Local catalog dir |
| `SPARK_MASTER` | Risk | `local[*]` | Only with `CATALOG_MODE=local` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | both | unset (k8s: `http://lgtm.observability.svc.cluster.local:4318`) | Enables OTLP export; other `OTEL_*` variables apply |

## Resources (`k8s/base/lakehouse-spark/`)

| Application | Driver | Executors |
|---|---|---|
| `bronze-ingest` | 1 core / 1536m | 2 × (1 core / 1536m) |
| `risk-analytics` | 1 core / 2048m | 2 × (2 cores / 2048m) |

Sized to fit a single kind node alongside the rest of the platform. `make
spark-simple` and `make spark-heavy` apply the two manifests.

## Build and test

```bash
sbt -batch test     # 15 tests, local[2] SparkSession, no Kafka or catalog
./build.sh          # sbt assembly + docker build -t paper-company/spark-jobs:dev
kind load docker-image paper-company/spark-jobs:dev --name <cluster>

CATALOG_MODE=local SYNTHETIC_ORDER_COUNT=500000 SYNTHETIC_CUSTOMER_COUNT=2000 \
  sbt "runMain com.papercompany.lakehouse.risk.RiskAnalytics"
```

Specs: `EnvelopeTransformSpec` (field promotion, malformed-envelope drops, optional
`trace_id`), `SilverMaterializerSpec` (latest-per-entity, `event_id` tie-break,
single-event passthrough), `RiskTransformSpec` (left-join with missing sides, outlier
flagged, first invoice not flagged), `BronzeIngestSpec` (idempotent DDL against a
local Iceberg catalog), `TelemetrySpec` (no-op without an endpoint, SDK with one).
The Kafka read path is exercised on the cluster, not in unit tests.

The fat jar (~259 MB) bundles Spark instead of marking it `provided`, so `sbt test`
and `sbt run` work without classpath plumbing; the jar is copied into
`/opt/spark/jars/` so no `--jars` flag is needed. Merge strategy in `build.sbt`
handles the usual `META-INF/services`, `module-info.class`, and `reference.conf`
conflicts.

## Production gaps

| Gap | Path to close |
|---|---|
| Silver is computed inside `RiskAnalytics` from synthetic data | Separate scheduled silver job (`MERGE INTO` from bronze), `RiskAnalytics` reads `silver.*` |
| Malformed envelopes are dropped silently | Route to `erp.dlq.v1` or a `bronze._rejects` table with the raw value |
| `risk-analytics` runs on demand | `ScheduledSparkApplication` with a cron schedule |
| Fixed 8 window partitions | Derive from executor cores, or rely on AQE coalescing |
| Fat jar bundles Spark | Mark Spark `provided` and wire `run`/`test` classpaths (~50 MB jar) |
| Static MinIO keys in env | Lakekeeper vended credentials (see lakehouse-catalog) |
| No compaction of streaming small files | Scheduled `rewrite_data_files` and `expire_snapshots` |
| Full recompute of `gold.risk_flags` each run | Incremental scoring over new silver snapshots, `MERGE INTO` gold |
