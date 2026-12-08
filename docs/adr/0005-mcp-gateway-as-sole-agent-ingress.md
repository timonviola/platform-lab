# ADR-0005: MCP gateway as the only path from an agent to enterprise data

**Status:** Accepted

## Context

LLM agents need to read ERP state and analytical data, and occasionally trigger operational
actions such as replaying a dead-lettered event. Agent behaviour is non-deterministic and
prompt-injectable. Any safety property that depends on the model behaving correctly is not a
safety property.

## Decision

All agent access goes through `mcp-gateway`, a Model Context Protocol server. The gateway is the
policy enforcement point; the model is treated as an untrusted client.

| Control | Mechanism |
|---|---|
| Authentication | HS256 JWT; signing key mounted from a Kubernetes Secret. |
| Authorization | Each tool declares one required scope (`read:erp`, `read:lakehouse`, `write:erp`, `admin:replay`). Checked before execution. |
| Blast radius | Per-subject, per-scope token-bucket rate limits. |
| Query safety | `query_lakehouse` accepts one `SELECT`/`WITH` statement, rejects DDL/DML keywords, injects or caps `LIMIT`, and enforces a timeout. Implemented in the gateway, independent of Trino's own controls. |
| Accountability | One append-only audit row per call, including denials and rate-limit rejections. |
| Network | `erp-core` has no external exposure; only the gateway's Service is reachable from outside the cluster. |

## Alternatives considered

| Option | Why not |
|---|---|
| Bespoke REST API for agents | Works, but every agent framework needs a custom adapter. MCP gives tool discovery and typed schemas for free. |
| Direct database / Trino credentials for the agent | No per-tool scoping, no rate limits, no semantic audit trail. |
| Rely on Trino's access control alone | One layer, engine-specific, and does not cover the ERP path. Defence in depth means the gateway enforces its own rules even if Trino is misconfigured. |
| LLM Gateway/Proxy | Centralized proxy layer to define and enforce LLM and agent related quota, policy and capacity. For now out-of-scope, but a follow up work will integrate [AgentRouter](https://theagentrouter.ai/). |

## Consequences

- Adding an agent capability means adding a tool with a scope, a schema, and a rate-limit
  class: a reviewable change, not a credential grant.
- Rate-limit state is in memory. Correct for one replica; horizontal scaling needs a shared
  store (Redis) or consistent hashing on subject.
- The SQL guardrail is lexical, not a parser. It is deliberately conservative (rejects
  anything ambiguous); a production version would use Trino's own parser or an allow-list of
  views.
