# Architecture

The platform turns writes in a legacy ERP into governed, queryable data that an LLM agent can use
safely. It does so in three hops, each with a single responsibility and an explicit contract:

1. **Capture.** ERP writes become canonical events, atomically, via a transactional outbox.
2. **Land.** Events stream into Iceberg tables behind a REST catalog, then get modelled into
   silver and gold layers by Spark.
3. **Serve.** Agents read ERP state and lakehouse data through an MCP gateway that enforces
   scopes, rate limits, SQL guardrails, and auditing.

Contracts for every seam are in [contracts.md](contracts.md); the decisions behind them are in
[adr/](adr/README.md).

## Component view: namespaces and workloads

An editable version of this view, including the agent and observability paths, is in
[architecture.excalidraw](architecture.excalidraw).

```mermaid
flowchart LR
    subgraph ERP["erp namespace"]
        core["erp-core (Go)\nOData / SOAP / IDoc / webhooks"]
        pg[("erp-postgres\n+ outbox_events table")]
        core -- "same DB transaction" --> pg
    end

    subgraph STREAM["streaming namespace"]
        eb["event-backbone (Rust)\noutbox poller"]
        rp[["redpanda-0 (StatefulSet)\nerp.orders.v1 / invoices.v1 /\nshipments.v1 / dlq.v1"]]
        eb --> rp
    end

    subgraph LAKE["lakehouse namespace"]
        lk["lakekeeper\n(Iceberg REST catalog)"]
        lkpg[("lakekeeper-postgres\nmetadata store")]
        minio[("minio\ns3://warehouse/paper-company")]
        bronze["bronze-ingest\n(SparkApplication, streaming)"]
        risk["risk-analytics\n(SparkApplication, batch)"]
        trino["trino-coordinator\n+ trino-worker"]
        lk --- lkpg
        lk <-- "S3 API" --> minio
        bronze -- "REST catalog writes" --> lk
        risk -- "REST catalog\nread silver / write gold" --> lk
        trino -- "REST catalog reads" --> lk
    end

    subgraph GW["gateway namespace"]
        mcp["mcp-gateway (Go)\nMCP SDK + JWT scopes"]
    end

    subgraph OPSNS["spark-operator namespace (cluster-scoped)"]
        op["spark-operator\nwatches SparkApplication CRDs in lakehouse"]
    end

    agent(["LLM agent / curl client"])

    pg -. "polled" .-> eb
    rp -- "Kafka consume" --> bronze
    core <-- "GET /odata/Orders?..." --> mcp
    trino <-- "Trino Statement API" --> mcp
    op -. "submits/manages driver+executor pods" .-> bronze
    op -. "submits/manages driver+executor pods" .-> risk
    agent -- "JWT bearer, scoped\n(via NodePort or port-forward)" --> mcp
```

Six namespaces, matching the topology in [contracts.md](contracts.md#cluster-topology): `erp`, `streaming`,
`lakehouse`, `gateway`, `observability`, and the cluster-scoped `spark-operator` (which watches
`SparkApplication` resources in `lakehouse` but isn't part of that namespace itself — it owns
no business data, only orchestrates driver/executor pods on request).

## Sequence view: one order, three hops

This is the flow `make demo` drives and `make test` asserts against the running cluster
(see [e2e/](../e2e/README.md)).

```mermaid
sequenceDiagram
    autonumber
    actor Agent as Agent / curl
    participant ERP as erp-core (Go, ns erp)
    participant EB as event-backbone (Rust, ns streaming)
    participant RP as Redpanda (erp.orders.v1, ns streaming)
    participant SP as bronze-ingest (Spark Structured Streaming, ns lakehouse)
    participant LK as Lakekeeper (Iceberg REST catalog)
    participant TR as Trino (ns lakehouse)
    participant MCP as mcp-gateway (ns gateway)

    Agent->>ERP: POST /orders {...}
    ERP->>ERP: INSERT order + INSERT outbox_events (1 tx, erp-postgres)
    ERP-->>Agent: 201 Created {order_id}

    Note over EB: Hop 1 - outbox to event mesh
    EB->>ERP: SELECT ... FROM outbox_events WHERE published_at IS NULL
    EB->>RP: publish canonical envelope (partition key = order_id)
    EB->>ERP: UPDATE outbox_events SET published_at = now()

    Note over SP,LK: Hop 2 - event mesh to lakehouse (continuous streaming query)
    SP->>RP: consume erp.orders.v1 (Kafka source, micro-batch)
    SP->>LK: append to bronze.orders via Iceberg REST catalog
    LK->>LK: writes Iceberg metadata/data to MinIO (s3://warehouse/paper-company)

    Note over TR,MCP: Hop 3 - lakehouse/ERP to agent, via gateway
    Agent->>MCP: call tool get_erp_order(order_id) [Bearer JWT, scope read:erp]
    MCP->>MCP: verify JWT scope + token-bucket rate limit
    MCP->>ERP: GET /odata/Orders?$filter=id eq '{order_id}'
    MCP-->>Agent: {"status":"ok","data":{...}} + 1 audit_log row

    Agent->>MCP: call tool query_lakehouse(sql) [Bearer JWT, scope read:lakehouse]
    MCP->>MCP: SELECT-only guard + LIMIT cap
    MCP->>TR: POST /v1/statement {sql}
    TR->>LK: resolve table metadata via REST catalog
    TR-->>MCP: rows (follows nextUri until FINISHED)
    MCP-->>Agent: {"status":"ok","data":{"rows":[...]}} + 1 audit_log row
```

## Spark processing flow (both patterns, in one picture)

```mermaid
flowchart TB
    subgraph SRC["Sources"]
        kafka[["Redpanda topics\nerp.orders/invoices/shipments.v1"]]
        silver[("silver.orders / silver.invoices /\nsilver.shipments (Iceberg)")]
    end

    subgraph SIMPLE["bronze-ingest - simple pattern\nStructured Streaming, long-running"]
        s1["read Kafka source"]
        s2["append-only write"]
        s1 --> s2
    end

    subgraph HEAVY["risk-analytics - compute-intensive pattern\nbatch, one-shot, restartPolicy: Never"]
        h1["read silver.* (3-way join)"]
        h2["repartition (8-way shuffle)"]
        h3["windowed per-customer\nz-score anomaly detection"]
        h4["write gold.risk_flags"]
        h1 --> h2 --> h3 --> h4
    end

    bronze_out[("bronze.orders / bronze.invoices /\nbronze.shipments (Iceberg)")]

    kafka --> s1
    s2 --> bronze_out
    silver --> h1

    operator["spark-operator\n(cluster-scoped, watches ns lakehouse)"]
    operator -. "1 driver + 2 executors\n(cores:1 mem:1536m each)" .-> SIMPLE
    operator -. "1 driver (cores:1 mem:2048m)\n+ 2 executors (cores:2 mem:2048m)" .-> HEAVY
```

`bronze-ingest` and `risk-analytics` are independent `SparkApplication` CRDs — bronze-ingest
never reads silver/gold, risk-analytics never touches bronze or Kafka directly. The resource
split above is what the manifests declare (rationale in
[governance.md §3](governance.md#3-spark-resource-governance)).

## Telemetry: one trace across sync and async hops

```mermaid
flowchart LR
    agent["paper-agent\ninvoke_agent → chat / execute_tool"]
    llm(["OpenAI-compatible LLM"])
    mcp["mcp-gateway\ntools/call span"]
    core["erp-core\nHTTP server span"]
    pg[("outbox_events\n.traceparent")]
    eb["event-backbone\npublish span (PRODUCER)"]
    rp[["Redpanda\nrecord header traceparent"]]
    lgtm["lgtm\nOTel Collector → Tempo / Prometheus → Grafana"]

    agent -- "gen_ai.* spans + token usage" --> llm
    agent -- "params._meta.traceparent" --> mcp
    mcp -- "traceparent header" --> core
    core -- "same tx" --> pg
    pg -. "polled, context restored" .-> eb
    eb --> rp
    agent & mcp & core & eb -. "OTLP/HTTP" .-> lgtm
    lgtm -. "Prometheus scrape" .-> rp
```

Context crosses every synchronous hop through standard W3C headers. The outbox is the one
asynchronous hop we own, so the context is stored in the row and restored by the relay. The
relay's span starts when it picks up the row. The gap between the HTTP span and the publish span
is the outbox latency. Spark consumes from Redpanda but is observed through its native metrics,
not traces. Rationale and trade-offs: [ADR-0007](adr/0007-opentelemetry-end-to-end.md).

## Failure behaviour

| Failure | Effect | Recovery |
|---|---|---|
| erp-postgres down | ERP writes fail fast; no events are produced because none were committed. | Relay resumes from `published_at IS NULL` when Postgres returns. |
| Redpanda broker lost | Relay publish fails and retries with backoff; if retries and the DLQ hand-off both fail, the row stays unpublished and is retried next poll cycle. Streaming consumer blocks. | Automatic. Measured: ~22 s outage, 0 lost events, 0 process restarts ([chaos-redpanda-broker-loss.md](chaos-redpanda-broker-loss.md)). |
| Relay crashes after ack, before marking published | Event is republished. | By design: consumers dedupe on `event_id`. |
| Unroutable or persistently failing event | Routed to `erp.dlq.v1` with error metadata so it cannot block the relay. | Inspect and replay (`replay_event`, `admin:replay`). |
| `bronze-ingest` driver restarts | Resumes from the Kafka offsets in its checkpoint PVC. | Automatic, `restartPolicy: Always`. |
| Lakekeeper down | Spark commits and Trino planning fail; existing tables are untouched. | Iceberg commits are atomic metadata swaps, so no partial snapshot is ever visible; the streaming job retries the micro-batch. |
| Agent misbehaves | Bounded by scope, rate limit, row cap, timeout; every attempt audited. | No recovery needed; nothing outside its grant was reachable. |

## Scaling path

| Pressure | First move |
|---|---|
| Outbox volume | `FOR UPDATE SKIP LOCKED` to run several relay replicas, then log-based CDC ([ADR-0001](adr/0001-transactional-outbox.md)). |
| Broker throughput / durability | 3 Redpanda brokers, replication factor 3, more partitions per topic. |
| Small files from streaming | Scheduled Iceberg `rewrite_data_files` and snapshot expiry. |
| Interactive query load | More Trino workers; materialised gold views for agent-hot queries. |
| Gateway replicas | Move rate-limit state to Redis; audit log to an append-only sink (Kafka topic or object storage). |
