# e2e

Live-cluster tests, a demo walkthrough and an LLM agent for the kind stack.
The tests and the demo drive the deployed services over the network and mock
nothing. Dependencies are limited to the MCP Go SDK and OpenTelemetry.

## Running

```
make deploy                                                    # stack up
kubectl -n erp port-forward svc/erp-core 28081:8080 &           # erp-core has no NodePort
make test                                                       # cd e2e && go test -count=1 ./...
make demo                                                       # cd e2e && go run ./cmd/demo
make agent                                                      # cd e2e && go run ./cmd/agent
```

| Variable          | Default                                  |
|-------------------|------------------------------------------|
| `ERP_CORE_URL`    | `http://localhost:28081` (port-forward)  |
| `MCP_GATEWAY_URL` | `http://localhost:27331` (NodePort)      |
| `MCP_JWT_SECRET`  | dev value of `gateway/mcp-jwt-secret`    |

Trino is reached only through mcp-gateway's `query_lakehouse` tool. Tokens
are minted locally as HS256 JWTs with the gateway's claim set (`sub`,
`scopes`, `iat`, `exp`).

Each service is fingerprinted before use (OData customer feed for erp-core,
exact `ok` body from `/healthz` for mcp-gateway). If a check fails, dependent
tests skip with the reason, so `make test` is safe on any cluster state.

## What each test proves

| Test | Claim |
|------|-------|
| `TestOrderCreationReturnsNewOrder` | erp-core accepts an order and returns it as `NEW` with a UUID id. |
| `TestOrderReachesIcebergBronze` | The order crosses outbox, event-backbone, Redpanda and bronze-ingest, and appears in `iceberg.bronze.orders` as `order.created` within 90 s. |
| `TestGetERPOrderToolMatchesERPCore` | `get_erp_order` returns the same id, vbeln and quantity that erp-core holds. |
| `TestRiskAnalyticsGoldTablePopulated` | The risk-analytics batch job has written 500,000 rows to `iceberg.gold.risk_flags`. |
| `TestQueryLakehouseRejectsNonSelect` | `query_lakehouse` refuses `DELETE` even with `read:lakehouse`. |
| `TestMissingScopeIsDenied` | A token without `read:lakehouse` gets 401/403. |
| `TestChaosRedpandaBrokerLoss` | An order written as `redpanda-0` is deleted still lands in bronze within 120 s. |

With `OTEL_EXPORTER_OTLP_ENDPOINT` set, `cmd/demo` exports one trace per run
(root span `demo`, service `e2e-demo`); its HTTP client propagates
`traceparent`, so erp-core and mcp-gateway spans join it.

## Chaos test

`TestChaosRedpandaBrokerLoss` deletes the `redpanda-0` pod (kube context
`kind-paper-company`) right after an order commits. The outbox row stays
pending until event-backbone's publish is acknowledged, so the event must
survive the outage. This is the at-least-once guarantee from
[docs/contracts.md](../docs/contracts.md). The full timeline is in
[docs/chaos-redpanda-broker-loss.md](../docs/chaos-redpanda-broker-loss.md).

It disrupts the cluster, so it is opt-in:

```
make test-chaos        # RUN_CHAOS_TESTS=1, requires kubectl
```

The StatefulSet recreates `redpanda-0`; wait for `2/2 Running` before running
other workloads.

## Agent

`cmd/agent` (service `paper-agent`) answers an operational question by letting
a chat model call mcp-gateway tools. It is the reference client for the
gateway: same JWT, same scopes, same audit trail as any other agent.

Loop: `tools/list` over MCP Streamable HTTP, convert each tool's input schema
to an OpenAI function definition, then alternate Chat Completions calls and
`tools/call` until the model answers without tool calls or `-max-steps` turns
pass. A refused call (`denied_scope`, guardrail `invalid_input`,
`rate_limited`) goes back to the model as the tool result; only model or
transport failures end the run. The transcript goes to stdout.

```
make agent                                    # default task: latest bronze order, ERP lookup, customer risk flags
go run ./cmd/agent -task "..."                # custom task
go run ./cmd/agent -list-tools                # MCP side only, no model needed
go run ./cmd/agent -scopes read:erp,read:lakehouse,admin:replay
```

| Variable | Default | Purpose |
|---|---|---|
| `LLM_BASE_URL` | `http://localhost:11434/v1` (Ollama) | any OpenAI-compatible Chat Completions endpoint |
| `LLM_MODEL` | `qwen2.5:7b` | smallest common Ollama model with dependable tool calling |
| `LLM_TEMPERATURE` | model default | sampling temperature; greedy decoding (0) tends to make small local models loop |
| `LLM_API_KEY` | unset | sent as `Authorization: Bearer` when set |
| `LLM_PROVIDER` | inferred from `LLM_BASE_URL` | `gen_ai.provider.name`; port 11434 is `ollama`, known API hosts map to their semconv value, anything else `openai` |
| `AGENT_SCOPES` | `read:erp,read:lakehouse` | token scopes; `admin:replay` is withheld so `replay_event` is refused unless granted |
| `MCP_GATEWAY_URL`, `MCP_JWT_SECRET` | as above | gateway endpoint (`/mcp` appended) and signing secret |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset (telemetry off) | `http://localhost:27318` for the kind mapping or `make observe` |
| `OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT` | `false` | `true` records prompts, completions, tool arguments and results |

Flags: `-max-steps 8`, `-chat-timeout 120s`, `-tool-timeout 30s`.

### Telemetry

Spans follow the OpenTelemetry GenAI and MCP conventions:

```
invoke_agent paper-agent          INTERNAL  gen_ai.operation.name=invoke_agent, gen_ai.agent.name,
│                                           gen_ai.conversation.id, gen_ai.provider.name,
│                                           gen_ai.request.model, gen_ai.usage.{input,output}_tokens (run totals)
├── tools/list                    CLIENT    mcp.method.name
├── chat <model>                  CLIENT    gen_ai.operation.name=chat, gen_ai.provider.name, gen_ai.request.model,
│                                           gen_ai.response.model, gen_ai.response.id, gen_ai.response.finish_reasons,
│                                           gen_ai.usage.input_tokens, gen_ai.usage.output_tokens,
│                                           server.address, server.port, error.type
└── execute_tool <tool>           INTERNAL  gen_ai.operation.name=execute_tool, gen_ai.tool.name,
    │                                       gen_ai.tool.call.id, gen_ai.tool.type=extension, error.type
    └── tools/call <tool>         CLIENT    mcp.method.name=tools/call, gen_ai.tool.name, mcp.session.id, error.type
        └── (mcp-gateway) tools/call <tool>   SERVER, parented via params._meta.traceparent
```

`error.type=tool_error` marks a call the gateway answered with `isError`
(refusals included); `timeout`, an HTTP status code or `_OTHER` mark
transport failures. With content capture on, `chat` spans also carry
`gen_ai.system_instructions`, `gen_ai.input.messages` and
`gen_ai.output.messages` (semconv JSON parts format), and `execute_tool`
spans carry `gen_ai.tool.call.arguments` and `gen_ai.tool.call.result`.

| Instrument | Unit | Attributes |
|---|---|---|
| `gen_ai.client.token.usage` | `{token}` | `gen_ai.token.type`, `gen_ai.operation.name`, `gen_ai.provider.name`, `gen_ai.request.model`, `gen_ai.response.model`, `server.address`, `server.port` |
| `gen_ai.client.operation.duration` | s | as above without `gen_ai.token.type`, plus `error.type` |
| `mcp.client.operation.duration` | s | `mcp.method.name`, `gen_ai.tool.name`, `error.type` |

Outbound HTTP (model and gateway) also emits `http.client.request.duration`.
The run prints its trace id when telemetry is on.

Viewing in Grafana (`http://localhost:27300`, Explore):

- Tempo: paste the printed trace id, or TraceQL
  `{resource.service.name="paper-agent" && name="invoke_agent paper-agent"}`.
- Prometheus: `sum by (gen_ai_token_type, gen_ai_request_model) (gen_ai_client_token_usage_sum)`,
  `histogram_quantile(0.95, sum by (le, gen_ai_tool_name) (rate(mcp_client_operation_duration_seconds_bucket[5m])))`.

### Tests

`internal/agent` runs the loop against an `httptest` Chat Completions server
and an in-memory MCP server (go-sdk `NewInMemoryTransports`). The tests check
message threading, the span tree and its attributes (`tracetest.SpanRecorder`),
the metrics (`sdkmetric.ManualReader`), that `_meta.traceparent` names the
`tools/call` span, that content is recorded only when enabled, and the step
budget. They need no cluster or model:

```
go test ./internal/...
```

### Trade-offs

| Choice | Consequence | Alternative |
|---|---|---|
| All gateway tools are offered to the model, regardless of granted scopes | the model may call a tool it cannot use and receive `denied_scope` | filter the tool list by the token's scopes before the first chat turn |
| No retries on model or MCP errors | one transient failure ends the run | bounded retry with backoff on 429/5xx |
| Content capture as span attributes | large prompts inflate span size | emit `gen_ai.client.inference.operation.details` log events instead |
| Default task depends on data in `iceberg.bronze.orders` | an empty lakehouse produces a short "nothing found" answer | `make demo` first, which writes an order end to end |
