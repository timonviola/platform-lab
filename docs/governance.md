# Governance

Three control surfaces: the data catalog, the cluster, and compute. For each, this document
states the model, what is enforced today, and the concrete change that closes the gap. Agent-facing
controls (scopes, rate limits, audit) are covered in
[ADR-0005](adr/0005-mcp-gateway-as-sole-agent-ingress.md) and are enforced.

| Surface | Model | Enforced today |
|---|---|---|
| Agent access | JWT scopes, rate limits, SQL guardrail, audit log | Yes |
| Catalog | Writer/reader principals per warehouse | No (Lakekeeper unauthenticated) |
| Object storage | Per-table vended credentials | No (static key) |
| Network | Default-deny per namespace, explicit allow-list | No (namespaces only) |
| Compute | Explicit driver/executor sizing per job | Yes |

## 1. Lakekeeper catalog

**Model.** One project, one warehouse `paper-company` on `s3://warehouse/paper-company`, three
namespaces `bronze`/`silver`/`gold`. Two principals:

| Principal | Used by | Permissions |
|---|---|---|
| `lakehouse-writer` | Spark jobs | create/modify on the warehouse |
| `lakehouse-reader` | Trino, transitively `query_lakehouse` | select on `silver`, `gold` |

**Status.** Lakekeeper runs without an OpenID provider, so its API does not authenticate callers:

```
$ curl http://localhost:28181/catalog/v1/<warehouse-id>/namespaces     # no Authorization header
{"namespaces":[["bronze"],["silver"],["gold"]]}                       # 200
$ curl http://localhost:28181/management/v1/role
{"roles":[]}
```

The writer/reader split is currently a configuration convention, not a boundary.

**Enabling enforcement** (no structural change to the platform):

1. Deploy an OIDC provider (e.g. Keycloak). Set `LAKEKEEPER__OPENID_PROVIDER_URI` and
   `LAKEKEEPER__OPENID_AUDIENCE`. Spark and Trino switch from `Bearer dummy` to OAuth2
   client-credentials tokens (`rest.auth.type=oauth2` in both engines).
2. Create the two roles via `POST /management/v1/role` and bind each service principal with
   `POST /management/v1/permissions/warehouse/{id}/assignments`. Lakekeeper evaluates these in
   OpenFGA on every catalog call.
3. Trino authenticates as `lakehouse-reader` only. Even if the gateway's SQL guardrail were
   bypassed, the catalog itself rejects any write coming through the agent path.

**Object storage.** Lakekeeper and Trino hold a static MinIO access key (`sts-enabled: false`).
The production path is Lakekeeper's vended credentials: the catalog issues short-lived,
table-scoped STS credentials at table-load time, so no engine ever holds a long-lived storage
key. This requires an STS endpoint in front of MinIO (or native AWS STS in the cloud).

## 2. Kubernetes namespace, RBAC, and network boundaries

**Model.** Five namespaces, one per domain (`erp`, `streaming`, `lakehouse`, `gateway`,
`spark-operator`), chosen as the unit for `Role` scoping and `NetworkPolicy`
([ADR-0006](adr/0006-kind-and-kustomize.md)). The intended allow-list is the traffic table in
[contracts.md](contracts.md#cluster-topology).

**Status.**

- No `NetworkPolicy` objects are deployed; pod-to-pod traffic is unrestricted cluster-wide.
- No custom RBAC. The only `ClusterRole` in play is spark-operator's chart default, required to
  manage driver and executor pods.
- Exposure is controlled structurally: only `mcp-gateway`, `trino-coordinator`, `lakekeeper`, and
  the MinIO console have `NodePort` Services. `erp-core` has none.

**Hardening pass.**

1. Default-deny ingress and egress `NetworkPolicy` per namespace, then one allow rule per row of
   the contracts traffic table (e.g. `gateway → erp-core:8080`, `gateway → trino:8080`,
   `streaming → erp-postgres:5432`). kind's default CNI (kindnet) does not enforce
   `NetworkPolicy`; this step also swaps in Calico or Cilium.
2. Namespaced `Role`/`RoleBinding`s so a deployer for `lakehouse` cannot read `erp` Secrets.
3. Remove the Trino and Lakekeeper NodePorts outside of local development; agents reach data
   only through the gateway.

## 3. Spark resource governance

Both `SparkApplication`s declare fixed driver and executor resources. There is no dynamic
allocation, so a job's footprint is known at submission time and cannot starve the cluster.

| Job | Driver | Executors | Lifecycle |
|---|---|---|---|
| `bronze-ingest` | 1 core / 1536Mi | 2 × (1 core / 1536Mi) | streaming, `restartPolicy: Always` |
| `risk-analytics` | 1 core / 2048Mi | 2 × (2 cores / 2048Mi) | batch, `restartPolicy: Never` |

- `risk-analytics` gets twice the executor cores because its plan is shuffle-bound: a 3-way join,
  `repartition(8, customer_id)`, and per-customer window functions over 500k rows.
  `bronze-ingest`'s micro-batches are small appends.
- `spark.sql.shuffle.partitions=8` matches the 4 executor cores at 2 tasks per core, avoiding
  both idle cores and scheduling overhead from the default 200 tiny partitions. Details in
  [lakehouse-spark/README.md](../lakehouse-spark/README.md).
- spark-operator translates the CRD's resource fields into pod requests equal to limits
  (Guaranteed QoS). A multi-tenant cluster would add a `ResourceQuota` on `lakehouse` and a
  dedicated node pool for executors.
