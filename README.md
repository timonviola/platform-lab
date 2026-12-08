# Paper Company Platform

From a hostile legacy ERP to governed AI agents, on Kubernetes.

This is a mono-repo that contains a toy enterpise data platform. The goal is to be able to
run everything on a developer workstation and experiment with various tools, design patterns
and solution architectures.

I am putting various iterations on different branches, but you can always check the main branch
for a summary.

---

These days, one of the hottest topics is - how do we integrate AI with existing tooling, legacy 
software and data. Ideally, the solution should be governed, auditable and centralized.
An LLM proxy solves parts of this, but essentially the solution still have to be zero-trust,
authentication gated and properly sand-boxed, so accidental or malicious entities are gracefully handled.

An LLM agent should be able to answer *"which customers have anomalous invoices this quarter,
and what is the status of order 452000040?"* without ever holding a database credential, without
being able to mutate anything it was not granted, and without the answer depending on whether a
Kafka broker happened to restart at the wrong moment. This repository is a complete, running
reference implementation of the platform that makes that possible.

```
 erp-core (Go)            event-backbone (Rust)        lakehouse (Spark · Iceberg · Lakekeeper · Trino)
┌────────────────┐       ┌──────────────────┐        ┌─────────────────────────────────────────────┐
│ OData · SOAP   │       │ outbox relay     │ Kafka  │ bronze-ingest   ──►  bronze.*               │
│ IDoc · batch   │──tx──►│ retry · DLQ      │───────►│ (Structured Streaming)                      │
│ lock window    │outbox │ schema registry  │Redpanda│ risk-analytics  ──►  silver.* ──► gold.*    │
└───────▲────────┘       └──────────────────┘        │ (join · repartition · windowed z-score)     │
        │                                            └──────────────────────┬──────────────────────┘
        │ OData                                                             │ Trino SQL
        │                    ┌──────────────────────────────────┐           │
        └────────────────────┤ mcp-gateway (Go, MCP)            ├───────────┘
                             │ JWT scopes · rate limits         │
                             │ SQL guardrails · audit log       │◄──── LLM agent
                             └──────────────────────────────────┘
```

Everything runs as Kubernetes workloads on a three-node `kind` cluster: Deployments, a Redpanda
StatefulSet, and two `SparkApplication`s managed by spark-operator. One `make` sequence builds it
from an empty machine.

## The problems, and how they are solved

![paper-architecture](docs/paper-architecture.png)

**Getting events out of a system - without data loss.** Writing to Postgres and then to
Kafka is a dual write; one of them eventually fails alone. `erp-core` writes an outbox row in the
same transaction as the business row, and a Rust relay publishes it and marks it only after the
broker acknowledges. The result is at-least-once delivery with zero divergence, at the cost of
mandatory consumer idempotency, which the envelope's `event_id` provides.
[ADR-0001](docs/adr/0001-transactional-outbox.md), [ADR-0002](docs/adr/0002-event-envelope-and-delivery-semantics.md)

**Absorbing legacy ugliness at the edge.** The ERP speaks OData-ish REST with one supported
filter, a hand-rolled SOAP endpoint with cryptic fault codes, IDoc flat files, and locks itself
for a nightly batch window (HTTP 423). None of that leaks past the first hop. Downstream sees one
canonical, versioned, schema-registered envelope partitioned by entity id.

**A lakehouse multiple engines can share safely.** Iceberg tables behind Lakekeeper's REST
catalog give Spark (writer) and Trino (reader) one source of truth for metadata, atomic commits
under concurrent writers, and a single place to attach authorization.
[ADR-0004](docs/adr/0004-iceberg-rest-catalog-and-query-engine.md)

**Two processing patterns, sized on purpose.** `bronze-ingest` is a long-running Structured
Streaming append with a checkpoint on a PVC. `risk-analytics` is shuffle-bound batch: a 3-way
join, an explicit `repartition(8, customer_id)` so the per-customer window functions run without
a second shuffle, and a rolling z-score computed over `rowsBetween(unboundedPreceding, -1)` so
an invoice is never scored against itself. Over 500,000 rows it flags 8,760 anomalies.

**Treating the model as an untrusted client.** Agents reach data only through an MCP server.
Each tool requires a JWT scope, each scope has its own token bucket, `query_lakehouse` admits one
`SELECT` with a capped `LIMIT` and a timeout, and every call (including denials) lands in an
append-only audit log. These controls do not depend on Trino, the prompt, or the model.
[ADR-0005](docs/adr/0005-mcp-gateway-as-sole-agent-ingress.md)

**One trace across an async hop, and the same for agents.** Every service exports OpenTelemetry
traces and metrics over OTLP. The W3C `traceparent` is committed into the outbox row with the
business write; the relay parents its Kafka publish span on it and forwards it in the record
headers. A single trace therefore shows the HTTP request, the commit, the time the row waited in
the outbox, and the broker write. On the read side, the agent emits GenAI semantic-convention spans
(`invoke_agent` → `chat` / `execute_tool`) and token-usage metrics. It passes context to the
gateway in MCP `_meta`, so one trace runs from the model call to the SQL query. Grafana
dashboards are provisioned from Git.
[ADR-0007](docs/adr/0007-opentelemetry-end-to-end.md)

**Proving failure claims instead of asserting them.** A chaos test deletes the only Redpanda
broker while an order is mid-publish. Measured: 22 s outage, one failed publish attempt, automatic
retry, the order present exactly once in `iceberg.bronze.orders`, zero process restarts.
[docs/chaos-redpanda-broker-loss.md](docs/chaos-redpanda-broker-loss.md)

## Components

| Component | Stack | Responsibility |
|---|---|---|
| [erp-core](erp-core/README.md) | Go, pgx, distroless | Legacy ERP simulator and system of record; transactional outbox |
| [event-backbone](event-backbone/README.md) | Rust, tokio, rdkafka, sqlx | Outbox relay: routing, partitioning, retry, DLQ, schema registration |
| [lakehouse-catalog](lakehouse-catalog/README.md) | Lakekeeper, MinIO, Trino | Iceberg REST catalog, object storage, interactive SQL |
| [lakehouse-spark](lakehouse-spark/README.md) | Scala, Spark 3.5, Iceberg 1.5 | Streaming ingest and batch risk analytics on spark-operator |
| [mcp-gateway](mcp-gateway/README.md) | Go, official MCP Go SDK | Scoped, rate-limited, audited agent access to ERP and lakehouse |
| [observability](k8s/base/observability/README.md) | OpenTelemetry, Grafana LGTM | OTLP collector, Prometheus, Tempo, provisioned dashboards; scrapes Redpanda, Trino, Spark |
| [e2e](e2e/README.md) | Go | End-to-end and chaos tests, demo walkthrough, and a GenAI-instrumented LLM agent |
| [docs/adr](docs/adr/README.md) | Go | Detailed architectural decision records documentation. (The most important part.)|

Language choices are deliberate and per-workload: [ADR-0003](docs/adr/0003-service-language-choices.md).

## Run it

Requires `docker`, `kind`, `kubectl`, `helm`, `go`, `cargo`, `sbt`. `make agent` also needs an
OpenAI-compatible model endpoint; by default a local [Ollama](https://ollama.com) with `qwen2.5:7b`.

```bash
make cluster-up      # 3-node kind cluster from kind-cluster.yaml
make bootstrap       # namespaces, spark-operator and Redpanda via Helm
make build-images    # Go/Rust images, Spark assembly jar
make load-images     # side-load into kind (no registry needed)
make deploy          # Kustomize bases in dependency order
make spark-simple    # start bronze-ingest (streaming)
make spark-heavy     # run risk-analytics (batch)
make demo            # walk one order through all three hops
make agent           # LLM agent over MCP (any OpenAI-compatible endpoint, Ollama by default)
make test            # end-to-end suite against the cluster
make test-chaos      # adds the broker-loss experiment
make observe         # port-forward Grafana/OTLP on clusters created before the port mappings
make cluster-down
```

Exposed on the host: mcp-gateway `:27331`, Trino `:28080`, Lakekeeper `:28181`, MinIO console
`:29001`, Grafana `:27300`, OTLP/HTTP `:27318`. `erp-core` is intentionally not exposed.

## Documentation

| Document | Contents |
|---|---|
| [architecture.md](docs/architecture.md) | Component, sequence, and Spark flow diagrams; failure behaviour; scaling path |
| [architecture.excalidraw](docs/architecture.excalidraw) | Editable component drawing (open in [excalidraw.com](https://excalidraw.com) or the VS Code Excalidraw extension) |
| [contracts.md](docs/contracts.md) | Envelope, topics, outbox DDL, topology, service addresses, table layout, MCP scopes |
| [adr/](docs/adr/README.md) | Seven architecture decision records with alternatives considered |
| [governance.md](docs/governance.md) | Catalog, network, and compute controls: model, current enforcement, path to production |
| [integration-findings.md](docs/integration-findings.md) | Nine defects that only appeared once the stack ran as a whole, and what each one teaches |
| [chaos-redpanda-broker-loss.md](docs/chaos-redpanda-broker-loss.md) | Hypothesis, method, timeline, and result of the broker-loss experiment |

## Production gaps

This is a reference deployment on a laptop-sized cluster. The gaps between it and production are
known, scoped, and documented with the concrete change that closes each one.

| Gap | Path to close |
|---|---|
| Lakekeeper runs unauthenticated; writer/reader roles are configuration, not enforcement | OIDC provider + OpenFGA role grants ([governance.md §1](docs/governance.md#1-lakekeeper-catalog)) |
| Static MinIO key held by Lakekeeper and Trino | Lakekeeper vended (STS) credentials, table-scoped and short-lived |
| No `NetworkPolicy`; namespaces are organisational only | Default-deny per namespace plus the allow-list in [contracts.md](docs/contracts.md#cluster-topology); a policy-enforcing CNI |
| Single Redpanda broker | 3 brokers, replication factor 3 |
| Gateway rate limits are in-process | Shared store (Redis) for multi-replica deployments |
| Development secrets in manifests | External Secrets / sealed-secrets backed by a KMS, with rotation |
| Telemetry backend is a single pod with ephemeral storage | Collector DaemonSet + gateway tier, tail-based sampling, durable Tempo/Mimir storage, SLO-based alerts |
| `risk-analytics` is run on demand | `ScheduledSparkApplication`; split silver materialisation into its own job |
