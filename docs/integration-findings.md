# Integration findings

Every component in this repository had green unit tests before the stack was first deployed as
a whole. Nine defects surfaced anyway. None of them were logic bugs inside a component; all of
them lived at a seam: a build toolchain, a chart default, a namespace boundary, or an assumption
about another component's schema. This document records them because the pattern is the
lesson.

| # | Seam | Symptom | Root cause | Fix | Prevention |
|---|---|---|---|---|---|
| 1 | Rust toolchain | `event-backbone` image build fails | A transitive crate requires Cargo's `edition2024`; the pinned `rust:1.82` predates it | Track `rust:1-bookworm` | Renovate on base images; `cargo +stable` in CI |
| 2 | Native dependency | `rdkafka` link failure | `dynamic-linking` needs librdkafka ≥ 2.16; Debian bookworm ships 2.0.2 | Vendor and statically link librdkafka (cmake in build stage only) | Prefer vendored native deps in distroless-style images |
| 3 | Namespace boundary | `event-backbone` pod `CreateContainerConfigError` | Secret referenced from `streaming` existed only in `erp`; Secrets are namespace-scoped | Dedicated Secret in `streaming` | `kubeconform` + a policy check that every `secretKeyRef` resolves in-namespace |
| 4 | Storage config | Spark commit fails against MinIO | Iceberg `S3FileIO` had no endpoint, path-style flag, or credentials | Configure `s3.*` and `client.region` from env in `CatalogConfig` | Local integration test against MinIO in CI |
| 5 | Classpath | `NoClassDefFoundError: S3Exception` | AWS SDK v2 is not shipped in `iceberg-spark-runtime` | Add `iceberg-aws-bundle` | Run the assembled jar, not just `sbt test` |
| 6 | Chart default | Producer `Connection refused` on :9092 | Redpanda chart's internal Kafka listener defaults to 9093 | Pin `listeners.kafka.port: 9092` to match [contracts.md](contracts.md) | Conform deployments to contracts, never the reverse |
| 7 | Chart validation | Redpanda pod fails to start | `memory.container.min: 768Mi` < Redpanda memory + reserve | Raise to 1024Mi | `helm template` + dry-run in CI |
| 8 | Topic lifecycle | `UnknownTopicOrPartitionException` in `bronze-ingest` | The consumer started before any producer had written; topics did not exist | Idempotent `rpk topic create` Job | Topics are deployment artifacts |
| 9 | Cross-component schema | Relay fails to decode outbox rows | Relay assumed `id BIGINT` and `payload_json JSONB`; erp-core uses `TEXT` for both | Decode as `String`, parse JSON explicitly | Outbox DDL is now quoted verbatim in [contracts.md](contracts.md#transactional-outbox-erp-core--event-backbone) |

## Takeaways

- **Contracts must specify types, not just names.** Finding 9 happened because the outbox
  contract listed columns without types. Each side made a reasonable, incompatible guess.
- **Defaults are undocumented contracts.** Findings 6, 7 and 8 were all third-party defaults that
  disagreed with this system's assumptions. The fix in each case was to make the value explicit
  in the repository.
- **Unit-green is not system-green.** The end-to-end suite in [e2e/](../e2e/README.md) exists
  because none of these nine defects were catchable inside a single component.

## Verified end state

After the fixes, one order traced through every hop with identical data:

| Hop | Evidence |
|---|---|
| erp-core | `POST /orders` → `201`, order `ec72c993-…`, `vbeln=452000040` |
| outbox → Redpanda | relay log `published topic="erp.orders.v1" attempts=1`; `rpk topic consume` shows key = order id |
| Redpanda → Iceberg | `SELECT * FROM iceberg.bronze.orders` returns the event, payload byte-identical |
| gateway → ERP | `get_erp_order` returns the order (scope `read:erp`) |
| gateway → lakehouse | `query_lakehouse` returns the bronze row; `SELECT count(*) FROM iceberg.gold.risk_flags` = 500,000 |

`risk-analytics` processed 500,000 synthetic silver rows and flagged 8,760 anomalies.
