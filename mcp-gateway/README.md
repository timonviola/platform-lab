# mcp-gateway

mcp-gateway is the only way for an LLM agent to reach company data. It is a Model Context
Protocol server: agents call tools over MCP, and each call passes the same chain of checks
(JWT scope, per-scope rate limit, input schema, tool-specific guardrails) and produces one
audit row. Behind it are [erp-core](../erp-core/) (OData) and Trino over the Iceberg
lakehouse. Neither is reachable from outside the cluster
([ADR-0005](../docs/adr/0005-mcp-gateway-as-sole-agent-ingress.md)).

```
agent ──MCP/HTTP──► mcp-gateway :7331 ──► erp-core  (erp ns, ClusterIP)
                      │  scope → rate limit → schema → guardrails → handler
                      │                             └──► Trino /v1/statement (lakehouse ns)
                      └──► audit_log (SQLite, one row per call)
```

## API surface

| Path | Auth | Purpose |
|---|---|---|
| `/mcp` | Bearer JWT | MCP Streamable HTTP transport (official Go SDK) |
| `POST /debug/tools/{tool}` | Bearer JWT | same dispatcher as `/mcp`, callable with curl |
| `GET /debug/audit/tail?n=20` | none | newest-first audit rows |
| `GET /healthz` | none | liveness/readiness |

| Tool | Scope | Behaviour |
|---|---|---|
| `get_erp_order(order_id)` | `read:erp` | `GET /odata/Orders?$format=json&$filter=id eq '<id>'`, returns `value[0]` (erp-core has no per-key route) |
| `query_lakehouse(sql)` | `read:lakehouse` | guardrailed read-only SQL through Trino |
| `list_batch_failures()` | `read:lakehouse` | `SELECT * FROM gold.batch_failures LIMIT <max>` |
| `get_schema(topic)` | `read:lakehouse` | reads `<MCP_SCHEMAS_DIR>/<topic>.json`; `status:"stub"` if absent |
| `replay_event(event_id)` | `admin:replay` | `POST {ERP_CORE_URL}/events/{id}/replay`; `logged_intent_only` on 404/405/unreachable |

Every result is `{"status", "data"|"error"}`. `status` is one of `ok`, `denied_scope`,
`rate_limited`, `invalid_input` or `error`, or `unauthorized` for a missing or invalid token.
The debug routes map these to HTTP 200, 403, 429, 400, 500 and 401. Over MCP, any status other
than `ok` sets `isError`.

## Design decisions

**Official MCP Go SDK.** `github.com/modelcontextprotocol/go-sdk` provides the Streamable HTTP
transport, so protocol compliance is the SDK's responsibility. The JWT is verified when a
session is created, and the session's tool handlers capture the verified claims. The
`/debug/tools` routes call the same `tools.Dispatcher.Execute`, so the two entry points cannot
drift apart.

**JWT scope model.** HS256 tokens carry `sub` and a `scopes` array. Each tool requires exactly
one scope:

| Scope | Tools | Budget per subject |
|---|---|---|
| `read:erp` | `get_erp_order` | 60/min |
| `read:lakehouse` | `query_lakehouse`, `list_batch_failures`, `get_schema` | 30/min |
| `write:erp` | reserved for gated write-back | 10/min |
| `admin:replay` | `replay_event` | 5/min |

**Per-scope token bucket.** `golang.org/x/time/rate` keeps one bucket per (subject, scope). It
starts full and refills continuously at budget/60 tokens per second, so short bursts are
allowed while the per-minute rate is still enforced. Scope is checked before the rate limit,
so a denied call does not use up budget. Calls with invalid arguments do use budget, because
the limit is applied before schema validation.

**Append-only audit log.** `Execute` writes exactly one row per call, including unknown tools,
denials and rate-limited calls. Each row records `ts`, `subject`, `tool`, `args_json`
(truncated to 2000 bytes), `status`, `result_size`, `latency_ms` and `error`. The code only
inserts and selects. If an audit write fails, the failure goes to stderr and the tool result
is unchanged. Storage is SQLite through `modernc.org/sqlite`, a pure-Go driver, with a
single connection so that writes are serialized.

**Independent SELECT-only/LIMIT guardrail in front of Trino.** `query_lakehouse` does not rely
on Trino permissions alone. Before any network call, the gateway:

1. rejects empty input and stacked statements (any `;` other than one trailing terminator);
2. requires `SELECT` or `WITH` as the first token;
3. rejects `INSERT UPDATE DELETE DROP ALTER CREATE TRUNCATE MERGE GRANT REVOKE EXEC EXECUTE
   CALL` as whole words anywhere in the query;
4. appends `LIMIT <MCP_LAKEHOUSE_MAX_ROWS>` if the query has none, or lowers a larger limit to
   that value;
5. bounds the whole Trino exchange with `MCP_LAKEHOUSE_QUERY_TIMEOUT_S`.

The checks are lexical, not a full parser. This keeps them small and easy to audit, at the
cost of the edge cases listed under production gaps.

**Trino statement protocol with `nextUri` paging.** The client sends `POST /v1/statement` with
the SQL as the body and `X-Trino-User: mcp-gateway`. It then follows `nextUri` with GET
requests until none is returned, collecting `columns` and `data`. A Trino `error` or a non-200
status ends the query. This avoids a JDBC-style driver dependency and keeps the poll loop
under the gateway's own context deadline. Tables must be fully qualified, e.g.
`iceberg.gold.risk_flags`.

**Signing secret from a Kubernetes Secret.** The secret is resolved in this order:
(1) `/etc/mcp-gateway/secret/jwt-secret`, mounted from Secret `gateway/mcp-jwt-secret`;
(2) the `MCP_JWT_SECRET_DEV_FALLBACK` environment variable; (3) the built-in
`dev-insecure-secret-change-me`. A file mount keeps the key out of the pod spec and the
process environment. Cases (2) and (3) log a `WARNING` at startup.
`issue-token` resolves the secret the same way, so its tokens verify against a gateway
configured identically.

**Distroless image.** Both binaries, `mcp-gateway` and `issue-token`, are built with
`CGO_ENABLED=0` on `golang:1.26-alpine` and copied into
`gcr.io/distroless/static-debian12:nonroot`.

## Telemetry

OpenTelemetry traces and metrics over OTLP/HTTP, configured only through the standard `OTEL_*`
variables. With `OTEL_EXPORTER_OTLP_ENDPOINT` unset the providers stay no-op. Providers are
flushed on SIGTERM.

| Signal | Name | Attributes |
|---|---|---|
| span | `tools/call <tool>` (server, MCP semconv) | `mcp.method.name`, `gen_ai.tool.name`, `gen_ai.operation.name=execute_tool`, `mcp.session.id`, `jsonrpc.request.id`, `enduser.id`, `error.type` |
| span | `<METHOD> <route>` inbound (otelhttp), e.g. `POST /mcp` | HTTP semconv |
| span | outbound client spans to erp-core and Trino (otelhttp transport) | HTTP semconv |
| metric | `mcp.server.operation.duration` (s) | `mcp.method.name`, `gen_ai.tool.name`, `error.type` |
| metric | `gateway.authz.denied` | `gen_ai.tool.name`, `scope` |
| metric | `gateway.ratelimit.rejected` | `scope` |
| metric | `gateway.guardrail.rejected` | `reason` = `empty`/`stacked_statements`/`not_select`/`disallowed_keyword` |
| metric | `http.server.request.duration`, `http.client.request.duration` (s) | HTTP semconv |

`error.type` is the dispatcher status (`denied_scope`, `rate_limited`, `invalid_input`,
`error`, `unauthorized`), a closed set. The token subject is recorded as `enduser.id` on spans
only; as a metric label it would be unbounded.

**Propagation.** A tool call's parent is `params._meta.traceparent` (MCP semconv), falling back
to the `traceparent` header of the POST that carried it. `_meta` wins because one Streamable
HTTP session multiplexes many calls, and only `_meta` identifies the agent span for this call.
The span inherited from the session's opening request is discarded, so an untraced call starts
a new trace instead of joining an unrelated one. Outbound calls inject `traceparent`, so
erp-core's request span, and the outbox row it writes, join the agent's trace.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `MCP_LISTEN_ADDR` | `:7331` | listen address |
| `ERP_CORE_URL` | `http://erp-core.erp.svc.cluster.local:8080` | erp-core base URL |
| `TRINO_URL` | `http://trino.lakehouse.svc.cluster.local:8080` | Trino coordinator |
| `MCP_AUDIT_DB_PATH` | `audit.db` (`/app/audit.db` in the image, `/data/audit.db` in k8s) | SQLite audit file |
| `MCP_LAKEHOUSE_MAX_ROWS` | `500` | injected or capped `LIMIT` |
| `MCP_LAKEHOUSE_QUERY_TIMEOUT_S` | `10` | deadline for the Trino poll loop |
| `MCP_SCHEMAS_DIR` | `../event-backbone/schemas` | JSON Schema directory for `get_schema` |
| `MCP_JWT_SECRET_DEV_FALLBACK` | unset | dev-only signing secret when no Secret file is mounted |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset (telemetry off) | OTLP/HTTP collector; other `OTEL_*` variables apply as per the SDK |

Outbound HTTP uses a shared client with a 30 s timeout. In Kubernetes
(`k8s/base/mcp-gateway`, namespace `gateway`), the Service is NodePort 30731, which
`kind-cluster.yaml` maps to `localhost:27331`.

## Running locally

```bash
export ERP_CORE_URL=http://localhost:8080 TRINO_URL=http://localhost:28080
export MCP_JWT_SECRET_DEV_FALLBACK=local-dev-secret
go run ./cmd/mcp-gateway &

TOKEN=$(go run ./cmd/issue-token --subject alice --scopes read:erp,read:lakehouse)
curl -s -X POST localhost:7331/debug/tools/query_lakehouse -H "Authorization: Bearer $TOKEN" \
  -d '{"sql":"SELECT count(*) AS n FROM iceberg.gold.risk_flags"}'     # LIMIT 500 appended
curl -s -X POST localhost:7331/debug/tools/query_lakehouse -H "Authorization: Bearer $TOKEN" \
  -d '{"sql":"DROP TABLE iceberg.gold.risk_flags"}'                     # 400 invalid_input
curl -s -X POST localhost:7331/debug/tools/replay_event -H "Authorization: Bearer $TOKEN" \
  -d '{"event_id":"evt-123"}'                                           # 403 denied_scope
curl -s "localhost:7331/debug/audit/tail?n=5"
```

MCP clients connect with `mcp.StreamableClientTransport{Endpoint: "http://localhost:7331/mcp"}`
and an `http.Client` whose transport sets `Authorization: Bearer <token>`.

## Testing

```bash
go test ./...
```

All tests are hermetic. erp-core and Trino are replaced by `httptest` servers, and the audit
log uses a temporary SQLite file. The tests cover:

- JWT round trip, wrong secret, expiry and scope checks;
- bucket capacity and isolation per subject and per scope;
- guardrails: non-SELECT, keywords in the middle of a query, stacked statements, `WITH`, and
  `LIMIT` injection and capping;
- `nextUri` aggregation and Trino error propagation;
- audit row-per-call and truncation;
- dispatcher-level behaviour across all of the above.

Cluster flows through the gateway are covered by [e2e/](../e2e/README.md).

## Production gaps

| Gap | Impact | Path to close |
|---|---|---|
| Shared HMAC secret, CLI-minted tokens, no revocation | a leaked token stays valid until `exp`; every verifier can also mint tokens | OIDC identity provider, RS256/ES256 with JWKS rotation, short TTLs |
| Token verified only at MCP session start | a session can outlive its token | re-verify on each call, or bind session lifetime to `exp` |
| Calls without a valid token are rejected before the dispatcher | failed authentication attempts leave no audit row | audit `unauthorized` outcomes with a hashed token fingerprint |
| `/debug/*` unauthenticated (audit tail) or duplicating `/mcp` | audit metadata readable by anyone who can reach the pod | disable in production builds or require an `admin:*` scope |
| In-memory rate limiter | resets on restart and is per replica | Redis/GCRA-backed limiter shared across replicas |
| Lexical SQL guardrail | a `LIMIT` in a subquery or comment suppresses the outer one; keywords inside string literals are rejected | parse with a SQL grammar and also enforce Trino resource groups and read-only catalog access |
| No retry on Trino 429/503 during `nextUri` polling | transient coordinator load fails the call | bounded retry with backoff, as the Trino protocol recommends |
| `list_batch_failures` targets an unqualified `gold.batch_failures` | no Spark job produces that table, and no catalog header is sent, so the tool errors | point it at `iceberg.gold.risk_flags` or produce the table |
| `replay_event` has no upstream API | only intent is recorded | replay endpoint on event-backbone reading from `erp.dlq.v1` |
| `get_schema` directory not mounted in-cluster | always returns `stub` in k8s | bake schemas into the image or serve them from the schema registry |
| SQLite audit log on `emptyDir` | lost when the pod is deleted or rescheduled; not tamper-evident | ship rows to an append-only sink (object storage with retention lock, or a SIEM) |
