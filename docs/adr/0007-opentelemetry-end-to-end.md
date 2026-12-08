# ADR-0007: OpenTelemetry end to end, including across the outbox and for agents

**Status:** Accepted

## Context

A single business action crosses five runtimes: an HTTP write in Go, a Postgres transaction, a
Rust relay polling that table, a Kafka topic, and a Spark streaming job. On the read side an
LLM agent calls an MCP gateway, which calls the ERP API and Trino. When an order is slow to
appear in the lakehouse, or an agent answer is wrong or expensive, the question is always
"where did the time or the tokens go?" Per-service logs cannot answer that, because the
interesting boundaries (the outbox table, Kafka, the model call) are asynchronous or
third-party.

The usual way context propagation breaks is an async hop. HTTP middleware carries
`traceparent` for free. A row written to a table and picked up seconds later by another
process does not.

## Decision

1. **OpenTelemetry SDKs in every service we own, OTLP over HTTP, configured only through the
   standard `OTEL_*` environment variables.** With no endpoint set, the providers are no-ops,
   so unit tests and standalone runs need no collector.
2. **The trace context is persisted with the event.** `outbox_events.traceparent` is written in
   the same transaction as the business row. The relay starts its `publish <topic>` producer
   span as a child of that context and injects `traceparent` into the Kafka record headers.
   One trace covers the HTTP request, the commit, the relay's publish (including the seconds
   the row sat in the outbox) and the broker write.
3. **Semantic conventions, not house names, wherever a convention exists:** HTTP and messaging
   semconv for services, MCP semconv for `tools/call` spans on the gateway (context taken from
   `params._meta.traceparent`), and GenAI semconv for the agent (`invoke_agent`, `chat`,
   `execute_tool`, `gen_ai.client.token.usage`). Dashboards and alerts written against those
   names work for any compliant agent framework, not just ours.
4. **Third-party components are scraped, not instrumented.** Redpanda, Trino and Spark expose
   Prometheus metrics; the collector scrapes them, so all signals land in one backend.
5. **Prompt and completion content is off by default.** It is opt-in through
   `OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT=true`, because prompts can carry ERP
   data and telemetry backends usually have weaker access control than the systems of record.
6. **Backend for the reference runtime: `grafana/otel-lgtm`**, a single pod with an OTel
   Collector, Prometheus, Tempo, Loki and Grafana, with dashboards provisioned from Git.

## Alternatives considered

| Option | Why not |
|---|---|
| Prometheus client libraries + `/metrics` per service | Metrics only; no traces, so the async hop stays invisible. Two instrumentation stacks to maintain. |
| Correlate by `event_id` in logs | Works for one hop at a time, gives no timing breakdown, and does not extend to the agent path. |
| A new trace per relay publish, linked rather than parented | Semantically cleaner for fan-out batches. Here each row is published exactly once to one topic, so parent-child gives the more useful single waterfall. Revisit if the relay starts batching rows into one message. |
| Vendor LLM-observability SDK for the agent | Locks the agent telemetry to one vendor and one framework. GenAI semconv is supported by the major backends. |
| Separate Collector, Prometheus, Tempo, Grafana deployments | The production shape, but five more things to run on a laptop cluster. The service-side contract (OTLP + env vars) is identical, so swapping backends is a manifest change. |

## Consequences

- The outbox schema carries one observability column. It is nullable, so writes without an
  active span still succeed.
- Metric labels stay low-cardinality on purpose: the MCP subject is a span attribute, never a
  metric label.
- Spark batch jobs are short-lived and can finish between scrapes; only the streaming driver is
  reliably scraped.
- Telemetry storage in the reference runtime is ephemeral (`emptyDir`). Production needs a
  collector tier (agent DaemonSet + gateway), durable Tempo/Prometheus storage, tail-based
  sampling and retention policy.
