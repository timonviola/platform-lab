# ADR-0006: `kind` + plain Kustomize as the reference runtime

**Status:** Accepted

## Context

The system has eleven long-running workloads, two Spark applications managed by an operator, a
StatefulSet broker, and three Postgres instances. It must be reproducible from zero on one
machine, and the deployment model should be the one a platform team would run in production,
so that manifests, namespaces, and failure behaviour carry over.

## Decision

- **Runtime:** a three-node `kind` cluster from a checked-in `kind-cluster.yaml`.
- **Manifests:** one Kustomize base per component under `k8s/base/`, applied in dependency
  order by `make deploy`. Plain YAML, no templating.
- **Third-party software:** official Helm charts where they are the vendor's supported path
  (Redpanda, spark-operator), pinned through values files in the repo.
- **Isolation:** one namespace per domain (`erp`, `streaming`, `lakehouse`, `gateway`,
  `spark-operator`) as the unit for RBAC and NetworkPolicy.

## Alternatives considered

| Option | Why not |
|---|---|
| docker-compose | No operator pattern (spark-operator needs CRDs), no namespaces, no realistic pod-failure semantics for chaos testing. |
| Helm for first-party components | Templating adds indirection without value when there is exactly one environment. Kustomize overlays cover future environments without rewriting bases. |
| minikube / k3d | Equivalent for this purpose; `kind` is the de facto standard for CI-reproducible clusters. |

## Consequences

- `make cluster-up bootstrap build-images load-images deploy` rebuilds the full system from an
  empty machine.
- Images are side-loaded with `kind load`; there is no registry dependency.
- Promoting to a real cluster means adding an overlay (image registry, storage class, ingress,
  resource limits), not rewriting manifests.
- Namespace boundaries exist but are not yet network-enforced; see
  [governance.md §2](../governance.md#2-kubernetes-namespace-rbac-and-network-boundaries).
