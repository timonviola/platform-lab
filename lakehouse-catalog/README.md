# lakehouse-catalog

The catalog and query layer of the lakehouse: **Lakekeeper** (Iceberg REST catalog,
written in Rust) on its own Postgres, **MinIO** as S3-compatible object storage, and
**Trino** with the Iceberg connector pointed at Lakekeeper. This directory holds the
bootstrap job image and script; the manifests live in `k8s/base/lakehouse-catalog/`.
Everything runs in the `lakehouse` namespace.

Writers are the Spark jobs in [`lakehouse-spark`](../lakehouse-spark/README.md).
Readers are Trino and, through Trino, `mcp-gateway`. Decision record:
[ADR 0004](../docs/adr/0004-iceberg-rest-catalog-and-query-engine.md); conventions are
frozen in [docs/contracts.md](../docs/contracts.md); governance in
[docs/governance.md](../docs/governance.md).

```
               lakehouse-bootstrap (Job: curl + jq)
                         │ warehouse + namespaces
                         ▼
 Trino  ◄──REST :8181──►  Lakekeeper  ◄──S3 :9000──►  MinIO (bucket: warehouse)
 coord + worker           │
                          ▼
                    lakekeeper-postgres (catalog metadata)
 Spark  ◄──REST──────────►┘   (Spark and Trino read/write data files in MinIO directly)
```

## Workloads

| Workload | Role | Image | Requests / limits |
|---|---|---|---|
| `lakekeeper-postgres` | Catalog metadata store, separate from erp-core's Postgres (2Gi PVC) | `postgres:16-alpine` | 100m/256Mi, 500m/512Mi |
| `lakekeeper-migrate` (Job) | `lakekeeper migrate` before `serve` can become healthy | `quay.io/lakekeeper/catalog:v0.15.1` | 100m/256Mi, 500m/512Mi |
| `lakekeeper` | Iceberg REST catalog + management API | `quay.io/lakekeeper/catalog:v0.15.1` | 200m/256Mi, 1/1Gi |
| `minio` | Object store, bucket `warehouse` (5Gi PVC) | `cgr.dev/chainguard/minio@sha256:7cba7a29…` | 100m/256Mi, 1/1Gi |
| `trino-coordinator`, `trino-worker` | Query engine, catalog `iceberg` | `trinodb/trino:476` | 250m/1Gi, 1/2Gi each |
| `lakehouse-bootstrap` (Job) | Creates bucket, warehouse, namespaces | `lakehouse-catalog-init:local` | 50m/64Mi, 250m/128Mi |

## Design decisions

### Lakekeeper as the Iceberg REST catalog

A REST catalog gives Spark and Trino one shared, multi-writer-safe source of table
metadata with atomic commits, behind a standard protocol. Lakekeeper is a single
stateless binary over Postgres, ships a project/warehouse/namespace model and a
management API, and has an authorization path (OIDC + OpenFGA) that can be enabled
later without changing clients. Alternatives: Hive Metastore
(JVM plus Thrift, no REST protocol) and Nessie (Git-like branching that this platform
does not need).

Conventions:

- One project (the default, `00000000-0000-0000-0000-000000000000`).
- One warehouse, `paper-company`, storage profile `s3-compat` at
  `s3://warehouse/paper-company` with path-style access and region `us-east-1`.
- Three namespaces: `bronze`, `silver`, `gold`.
- REST clients call `GET /catalog/v1/config?warehouse=paper-company` and use the
  returned `defaults.prefix` (the warehouse UUID) on every `/catalog/v1/{prefix}/...`
  call. The warehouse name is not a valid prefix: `/catalog/v1/paper-company/...`
  returns `400 WarehouseIdIsNotUUID`. Spark and Trino resolve this automatically from
  their `warehouse` setting.

### MinIO from Chainguard's rebuild, pinned by digest

MinIO Inc. no longer publishes community images to Docker Hub or anonymous quay.io.
`cgr.dev/chainguard/minio` is a maintained rebuild of the same AGPLv3 server. It only
publishes a rolling `latest` tag, so the server and `minio-client` images are pinned
by digest. Nothing else here depends on the MinIO version; any S3-compatible store
works.

### Trino on plain Deployments

One coordinator and one worker as plain Deployments (about 150 lines of YAML) instead
of the `trinodb/charts` Helm chart. At this size the chart's value mapping costs more
than it saves. JVM heap is `-Xmx2G`, `query.max-memory=2GB`,
`query.max-memory-per-node=1GB`. `node.environment` must match `[a-z0-9][_a-z0-9]*`,
hence `paper_company`. The `iceberg.properties` content moves unchanged into the
chart's `catalogs:` value when autoscaling, TLS, or LDAP are needed.

Catalog config (`k8s/base/lakehouse-catalog/trino-config.yaml`):

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://lakekeeper.lakehouse.svc.cluster.local:8181/catalog
iceberg.rest-catalog.warehouse=paper-company
iceberg.rest-catalog.security=NONE
iceberg.rest-catalog.vended-credentials-enabled=false
fs.native-s3.enabled=true
s3.endpoint=http://minio.lakehouse.svc.cluster.local:9000
s3.region=us-east-1
s3.path-style-access=true
s3.aws-access-key=${ENV:MINIO_ACCESS_KEY}
s3.aws-secret-key=${ENV:MINIO_SECRET_KEY}
```

The file name makes the catalog `iceberg`, so tables are `iceberg.<namespace>.<table>`,
for example `iceberg.gold.risk_flags`. Clients use the Statement API: `POST` raw SQL
to `http://trino.lakehouse.svc.cluster.local:8080/v1/statement` with
`X-Trino-User`, then follow `nextUri` until `stats.state` is `FINISHED` or `FAILED`.
Trino executes DDL/DML if asked, so `mcp-gateway` enforces SELECT-only, a row cap,
and a timeout (see docs/contracts.md).

### Static keys instead of STS-vended credentials

Lakekeeper can vend short-lived, table-scoped S3 credentials (`sts-enabled: true` plus
an STS endpoint), so engines never hold a long-lived key. That requires an
AWS-compatible `AssumeRole` endpoint, which community MinIO only offers when wired to
an external identity provider. This deployment sets `sts-enabled: false` and passes
the MinIO key pair, from the `minio-credentials` Secret, to Lakekeeper (warehouse
`storage-credential`) and Trino (`s3.aws-*`). This is the largest gap between this
deployment and a production one; it closes together with authorization below.

### Authorization: not enforced yet, and what turns it on

Lakekeeper runs unsecured: no `LAKEKEEPER__OPENID_PROVIDER_URI` is set. Without an
identity provider the catalog has no notion of a caller, and any client can read or
write any namespace with or without a bearer token (`/management/v1/whoami` returns
`401 GetMyUserWithoutToken`; namespace listing without a header returns 200). The
`lakehouse-writer` (Spark) and `lakehouse-reader` (Trino, mcp-gateway) roles in
docs/governance.md are therefore a convention, not an enforced boundary.

Enforcement needs two pieces, neither of which changes the table layout:

1. **OIDC.** Set `LAKEKEEPER__OPENID_PROVIDER_URI` and `LAKEKEEPER__OPENID_AUDIENCE`
   (Keycloak or an existing provider). Spark and Trino get client-credentials grants
   and send OAuth2 tokens instead of `Bearer dummy`; Trino switches to
   `iceberg.rest-catalog.security=OAUTH2`.
2. **OpenFGA.** Lakekeeper's authorizer backend. Create the roles with
   `POST /management/v1/role` and grant `lakehouse-writer` create/modify and
   `lakehouse-reader` select on the `paper-company` warehouse via
   `POST /management/v1/permissions/warehouse/{id}/assignments`, then assign each
   service principal.

## Bootstrap job

`bootstrap/bootstrap.sh` runs in a minimal Alpine image (`curl` + `jq`, see
`Dockerfile`). Init containers wait for Lakekeeper `/health` and MinIO
`/minio/health/ready`, then run `mc mb --ignore-existing local/warehouse` so the bucket
exists before Lakekeeper validates the storage profile. The script is idempotent:

| Step | First run | Re-run |
|---|---|---|
| `POST /management/v1/bootstrap` | `204` | `400 CatalogAlreadyBootstrapped` (not 409), treated as success |
| Warehouse | `POST /management/v1/warehouse` -> `201` | Found by name in `GET /management/v1/warehouse`, skipped |
| Prefix | `GET /catalog/v1/config?warehouse=…` -> `defaults.prefix` | same |
| Namespaces | `POST /catalog/v1/{prefix}/namespaces` -> `200` | `GET …/namespaces/{ns}` returns 200, skipped |

Any other status fails the job (`backoffLimit: 6`). Lakekeeper waits up to 60 × 2 s.

| Variable | Default |
|---|---|
| `LAKEKEEPER_URL` | `http://lakekeeper.lakehouse.svc.cluster.local:8181` |
| `MINIO_ENDPOINT` | `http://minio.lakehouse.svc.cluster.local:9000` |
| `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY` | required (from `minio-credentials`) |
| `WAREHOUSE_NAME` | `paper-company` |
| `WAREHOUSE_BUCKET` | `warehouse` |

## Build, deploy, verify

```sh
bash -n lakehouse-catalog/bootstrap/bootstrap.sh
docker build -t lakehouse-catalog-init:local lakehouse-catalog/
kind load docker-image lakehouse-catalog-init:local --name <cluster>

kubectl apply -f k8s/base/namespaces/namespaces.yaml
kubectl apply -k k8s/base/lakehouse-catalog
kubectl -n lakehouse get pods -w
```

Startup order: Postgres and MinIO, then `lakekeeper-migrate`, then Lakekeeper and
Trino, then `lakehouse-bootstrap`. Job specs are immutable, so re-running the jobs
means `kubectl -n lakehouse delete job lakehouse-bootstrap lakekeeper-migrate` first.

```sh
kubectl -n lakehouse port-forward svc/lakekeeper 8181:8181 &
WH_ID=$(curl -s "http://localhost:8181/catalog/v1/config?warehouse=paper-company" | jq -r .defaults.prefix)
curl -s "http://localhost:8181/catalog/v1/$WH_ID/namespaces" | jq .
# {"namespaces":[["bronze"],["silver"],["gold"]]}
```

`SHOW SCHEMAS FROM iceberg` in Trino returns `bronze, gold, information_schema,
silver, system`; a `CREATE TABLE` / `INSERT` / `SELECT` round trip exercises
Trino -> Lakekeeper -> MinIO end to end.

## Production gaps

| Gap | Path to close |
|---|---|
| No catalog authorization | OIDC provider + OpenFGA roles (above) |
| Static long-lived S3 keys in every engine | STS-capable object store, `sts-enabled: true`, vended credentials in Spark and Trino |
| Secrets in plaintext `stringData`, including `LAKEKEEPER__PG_ENCRYPTION_KEY` | External Secrets / SOPS / sealed-secrets; generate the encryption key once with a CSPRNG |
| Single-replica Postgres and MinIO on PVCs | Managed Postgres or an operator (CloudNativePG); distributed MinIO or cloud object storage |
| Plain HTTP everywhere | TLS on Lakekeeper, Trino, MinIO; mTLS via a mesh |
| One Trino worker, fixed size | Helm chart with worker autoscaling, resource groups per client |
| No table maintenance | Scheduled `expire_snapshots`, `remove_orphan_files`, compaction |
