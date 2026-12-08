# Architecture Decision Records

Format: Context, Decision, Alternatives considered, Consequences. Records are immutable once
accepted; a changed decision gets a new record that supersedes the old one.

| # | Decision | Status |
|---|---|---|
| [0001](0001-transactional-outbox.md) | Transactional outbox, not dual-write, for ERP change capture | Accepted |
| [0002](0002-event-envelope-and-delivery-semantics.md) | One canonical envelope, at-least-once delivery, per-entity ordering | Accepted |
| [0003](0003-service-language-choices.md) | Go for services, Rust for the outbox relay, Scala for Spark | Accepted |
| [0004](0004-iceberg-rest-catalog-and-query-engine.md) | Iceberg behind a REST catalog (Lakekeeper), Trino for interactive SQL | Accepted |
| [0005](0005-mcp-gateway-as-sole-agent-ingress.md) | MCP gateway as the only path from an agent to enterprise data | Accepted |
| [0006](0006-kind-and-kustomize.md) | `kind` + plain Kustomize as the reference runtime | Accepted |
| [0007](0007-opentelemetry-end-to-end.md) | OpenTelemetry end to end, including across the outbox and for agents | Accepted |
