# observability

A single `grafana/otel-lgtm:0.42.0` pod in namespace `observability`. It bundles an
OpenTelemetry Collector (otelcol-contrib 0.166), Prometheus 3.16, Tempo, Loki,
Pyroscope, and Grafana 13.3. Every service exports OTLP to it, and its collector
scrapes the third-party components that only expose Prometheus endpoints. Contract:
[docs/adr/0007](../../../docs/adr/0007-opentelemetry-end-to-end.md).

## Reaching it

| What | In cluster | From the host |
|---|---|---|
| Grafana | `lgtm.observability:3000` | http://localhost:27300 (NodePort 30300) |
| OTLP/gRPC | `lgtm.observability:4317` | not exposed |
| OTLP/HTTP | `lgtm.observability:4318` | http://localhost:27318 (NodePort 30318) |

Grafana allows anonymous access with the Admin role (`GF_AUTH_ANONYMOUS_*` in
`deployment.yaml`), so no login is needed. `admin`/`admin` also works. This is for a
local cluster only. Clusters created before the 27300/27318 mappings were added to
`kind-cluster.yaml` use `make observe`, which port-forwards the same two ports.

Dashboards are provisioned read-only from `dashboards/*.json` into the folder
**Paper Company**:

- **Platform: order flow** (`paper-order-flow`, the home dashboard): erp-core HTTP and
  orders, outbox writes, relay backlog and publish latency, Redpanda throughput and
  lag, Spark streaming rates, risk-analytics runs, Trino queries.
- **Agents & MCP gateway** (`paper-agents-mcp`): tool calls by tool and outcome,
  authz, rate-limit and guardrail rejects, GenAI token usage and latency, agent runs,
  and Tempo trace search.

Panels whose metrics have not been emitted yet (DLQ, retries, rate-limit rejects)
show "No data" instead of an error.

## Pushed vs scraped

| Source | Path | Prometheus names |
|---|---|---|
| erp-core, event-backbone, mcp-gateway, paper-agent, Spark jobs | OTLP push to `:4317`/`:4318` | Translated from OTel names, see below |
| Redpanda | Scraped from `:9644/public_metrics` | `redpanda_kafka_*`, `redpanda_*` |
| Trino coordinator | Scraped from `:8080/metrics` with `X-Trino-User` | `trino_execution_name_QueryManager_*`, `trino_memory_*` |
| Spark drivers | Scraped from `:4040/metrics/prometheus/` (PrometheusServlet) | `metrics_<namespace>_driver_*` |
| Spark executors | Scraped from the driver's `/metrics/executors/prometheus` | `metrics_executor_*` |

`otelcol-config.yaml` replaces the image's collector config. It keeps the image's
OTLP pipelines and adds a `prometheus/platform` receiver that uses Kubernetes pod
discovery (`rbac.yaml` grants `pods get/list/watch`). Pods are discovered rather
than listed as static targets because Spark driver pod names change on every
submission and Redpanda can be scaled. Redpanda and Trino are selected by their
labels, since neither chart annotates its pods. Anything else opts in with
`prometheus.io/scrape`, `prometheus.io/port` and `prometheus.io/path`. Trino's
endpoint exposes about 11k series, so a `metric_relabel_configs` keeps only
query-manager, memory-pool and failure-detector series, without the 5m/15m/all-time
windows.

Scraped series reach Prometheus through the collector's OTLP exporter, so they carry
`service_name=<scrape job>` and `k8s_pod_name`/`k8s_namespace_name`/`k8s_node_name`
labels, like pushed series.

**Name translation.** Prometheus' OTLP receiver uses
`UnderscoreEscapingWithSuffixes`:

- `.` becomes `_`.
- A unit suffix is appended for real units: `s` becomes `_seconds` and `By` becomes
  `_bytes`. Annotation units such as `{request}` add nothing.
- Monotonic sums get `_total`.
- Explicit-bucket histograms become `_bucket`/`_sum`/`_count`.

Examples: `outbox.publish.duration` (s) becomes `outbox_publish_duration_seconds_bucket`,
`outbox.events.published` becomes `outbox_events_published_total`, and
`gen_ai.client.token.usage` becomes `gen_ai_client_token_usage_bucket`. Resource
attributes `service.name`, `service.namespace` and `deployment.environment.name` are
promoted to labels, and `job` is set to `<service.namespace>/<service.name>`. A metric
attribute named `job` is overwritten, so instrumentation must not use it.

## Storage and sizing

All signals live in an `emptyDir` (`/data`, 5Gi limit). A pod restart or reschedule
discards every metric, trace, log and profile, and Grafana state not provisioned from
this directory. The Deployment uses `Recreate` because two replicas would split the
data. Requests are 250m/1Gi and limits 2 CPU/3Gi, which fits beside the rest of the
platform on a kind node.

## Production shape

| Here | Production |
|---|---|
| One pod runs collector and backends | Collector DaemonSet (node-local OTLP, kubelet/host metrics) plus a horizontally scaled gateway collector for tail sampling and routing |
| Prometheus, Tempo and Loki on `emptyDir` | Mimir, Tempo and Loki on object storage with retention per signal |
| Pod-discovery scrape inside the collector | Prometheus Operator `PodMonitor`/`ServiceMonitor`, or the target allocator, so scrapes are sharded |
| Anonymous Admin | SSO, viewer by default, dashboards from Git through provisioning only |
