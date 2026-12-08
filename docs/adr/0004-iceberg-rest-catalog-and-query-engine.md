# ADR-0004: Iceberg behind a REST catalog (Lakekeeper), Trino for interactive SQL

**Status:** Accepted

## Context

The lakehouse has at least two writers (streaming ingest, batch analytics) and two readers
(Trino, and Spark itself). Table metadata must be safe under concurrent commits, engine-neutral,
and a natural place to attach access control. A file-based or engine-embedded catalog fails the
first and third requirements.

## Decision

- **Table format:** Apache Iceberg. Snapshot isolation with optimistic concurrency, hidden
  partitioning, schema evolution, and broad engine support.
- **Catalog:** Lakekeeper, an Apache-licensed Iceberg REST catalog with its own Postgres
  metadata store and a project/warehouse/namespace model backed by OpenFGA authorization.
  Every engine talks to it over the Iceberg REST spec; no engine holds catalog state.
- **Object storage:** MinIO, S3 API compatible, so the same configuration targets S3 in a
  cloud deployment.
- **Interactive query:** Trino with the Iceberg connector pointed at the same REST catalog.
- **Heavy compute:** Spark (ADR-0003).

## Alternatives considered

| Option | Why not |
|---|---|
| Delta Lake | Strong on Databricks, weaker multi-engine catalog story outside it. |
| Hive Metastore | Thrift-based, no first-class authorization model, operationally heavy. |
| Nessie | Git-like branching is compelling for data CI, but not required here; Lakekeeper's authz model maps more directly to the governance goals. |
| Polaris / Unity Catalog OSS | Viable REST catalogs. Lakekeeper chosen for a single small binary and OpenFGA-native fine-grained permissions. |

## Consequences

- Spark and Trino see identical tables with no metadata sync step.
- Governance has a single enforcement point. It is **not enforced yet** in this deployment (no
  OIDC provider); [governance.md](../governance.md) documents exactly what turns it on.
- Data files use static MinIO credentials today; Lakekeeper's vended-credential (STS) flow is
  the production path.
