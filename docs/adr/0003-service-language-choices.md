# ADR-0003: Programming languages; Go, Rust, Scala

**Status:** Accepted

## Context

The platform has three distinct workload shapes: request/response services that integrate with
legacy protocols, a long-running relay where correctness under failure is the entire job, and
distributed batch/stream processing. One language for all three optimizes for familiarity at the
cost of fit. Each additional language costs hiring breadth, CI surface, and on-call context.

## Decision

| Component | Language | Rationale |
|---|---|---|
| `erp-core` | Go | Strong `net/http` and `encoding/xml` stdlib for OData, SOAP, and IDoc handling; `pgx` gives explicit transaction control for the outbox; static binary on distroless. |
| `mcp-gateway` | Go | Official MCP Go SDK; mature JWT and rate-limiting primitives; same toolchain and idioms as `erp-core`. |
| `event-backbone` | Rust (tokio, rdkafka, sqlx) | The relay is where an unhandled error becomes data loss. `Result`-typed error paths make every failure mode explicit at compile time, the producer abstraction is a trait so retry/DLQ logic is unit-tested without a broker, and the steady-state footprint is a few MB. |
| `lakehouse-spark` | Scala on Spark 3.5 | Spark's native API; typed Datasets where it helps; no Py4J serialization boundary on the hot path. |

Glue (catalog bootstrap) is a shell script against Lakekeeper's REST API. It runs once per
deploy and does not justify a compiled artifact.

## Alternatives considered

| Option | Why not |
|---|---|
| Go everywhere, including the relay | Viable. Rust was chosen for the relay because its failure-handling surface is the system's correctness boundary, and the compiler enforces exhaustive handling. Revisit if the team cannot staff Rust on-call. |
| PySpark | Lower barrier, but adds a Python runtime to every executor and a serialization boundary for UDFs. |
| JVM for services (Spring) | Heavier images and startup for two small services with no JVM dependency. |
| Scala + ZIO | Strong correctness guaranties due to mature type system and functional-programming, but JVM and OCI footprint can become a problem on low-memory set-ups. |

## Consequences

- Three toolchains in CI (Go, Cargo, sbt). Each component builds independently from its own
  directory and Dockerfile; there is no cross-language build coupling.
- Contracts between components are wire formats (HTTP, Kafka JSON, Iceberg tables), never
  shared libraries, so language boundaries never leak.
