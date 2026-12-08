#!/bin/sh
# bootstrap.sh - idempotent setup of the paper-company Lakekeeper warehouse
# and its bronze/silver/gold Iceberg namespaces.
#
# HTTP calls and response shapes target `quay.io/lakekeeper/catalog:v0.15.1`
# (see lakehouse-catalog/README.md "Bootstrap job").
#
# Requires: curl, jq (both present in the catalog-init image built from
# lakehouse-catalog/Dockerfile).
set -eu

LAKEKEEPER_URL="${LAKEKEEPER_URL:-http://lakekeeper.lakehouse.svc.cluster.local:8181}"
MINIO_ENDPOINT="${MINIO_ENDPOINT:-http://minio.lakehouse.svc.cluster.local:9000}"
MINIO_ACCESS_KEY="${MINIO_ACCESS_KEY:?MINIO_ACCESS_KEY is required}"
MINIO_SECRET_KEY="${MINIO_SECRET_KEY:?MINIO_SECRET_KEY is required}"
WAREHOUSE_NAME="${WAREHOUSE_NAME:-paper-company}"
WAREHOUSE_BUCKET="${WAREHOUSE_BUCKET:-warehouse}"
NAMESPACES="bronze silver gold"

echo "==> Waiting for Lakekeeper at ${LAKEKEEPER_URL} to report healthy..."
tries=0
until curl -sf "${LAKEKEEPER_URL}/health" >/dev/null 2>&1; do
  tries=$((tries + 1))
  if [ "$tries" -gt 60 ]; then
    echo "Lakekeeper never became healthy after 60 attempts, giving up." >&2
    exit 1
  fi
  sleep 2
done
echo "    Lakekeeper is healthy."

echo "==> Bootstrapping the Lakekeeper instance (sets the initial admin + default project)..."
# POST /management/v1/bootstrap is only meaningful the *first* time: on a
# fresh instance it returns 204. On an already-bootstrapped instance it
# returns 400 with error.type "CatalogAlreadyBootstrapped" (not 409;
# Lakekeeper uses 400 for this specific case).
# We treat both as success so this script is safely re-runnable.
bootstrap_code=$(curl -sS -o /tmp/bootstrap.json -w "%{http_code}" -X POST \
  "${LAKEKEEPER_URL}/management/v1/bootstrap" \
  -H "Content-Type: application/json" \
  -d '{"accept-terms-of-use": true}')
case "$bootstrap_code" in
  204) echo "    bootstrap: HTTP 204 (newly bootstrapped)" ;;
  400)
    if grep -q "CatalogAlreadyBootstrapped" /tmp/bootstrap.json; then
      echo "    bootstrap: HTTP 400 CatalogAlreadyBootstrapped (already bootstrapped, ok)"
    else
      echo "    bootstrap: unexpected HTTP 400 body" >&2
      cat /tmp/bootstrap.json >&2 || true
      exit 1
    fi
    ;;
  *)
    echo "    bootstrap: unexpected HTTP ${bootstrap_code}" >&2
    cat /tmp/bootstrap.json >&2 || true
    exit 1
    ;;
esac

echo "==> Checking whether warehouse '${WAREHOUSE_NAME}' already exists..."
existing_id=$(curl -sS "${LAKEKEEPER_URL}/management/v1/warehouse" | \
  jq -r --arg name "$WAREHOUSE_NAME" '.warehouses[]? | select(.name == $name) | .id' | head -n1)

if [ -n "${existing_id:-}" ]; then
  echo "    Warehouse '${WAREHOUSE_NAME}' already exists (id=${existing_id}), skipping creation."
  warehouse_id="$existing_id"
else
  echo "==> Creating warehouse '${WAREHOUSE_NAME}' backed by s3://${WAREHOUSE_BUCKET}/${WAREHOUSE_NAME} ..."
  # sts-enabled is false: Lakekeeper's STS/vended-credentials
  # flow needs the object store to expose an AWS-compatible AssumeRole
  # endpoint. Plain community MinIO does not expose that without an external
  # identity provider configured, so we hand Lakekeeper a static access
  # key/secret instead (same simplification Trino's iceberg.properties
  # makes - see README).
  create_payload=$(cat <<EOF
{
  "warehouse-name": "${WAREHOUSE_NAME}",
  "storage-profile": {
    "type": "s3",
    "bucket": "${WAREHOUSE_BUCKET}",
    "key-prefix": "${WAREHOUSE_NAME}",
    "endpoint": "${MINIO_ENDPOINT}",
    "region": "us-east-1",
    "path-style-access": true,
    "flavor": "s3-compat",
    "sts-enabled": false
  },
  "storage-credential": {
    "type": "s3",
    "credential-type": "access-key",
    "aws-access-key-id": "${MINIO_ACCESS_KEY}",
    "aws-secret-access-key": "${MINIO_SECRET_KEY}"
  }
}
EOF
)
  create_code=$(curl -sS -o /tmp/warehouse.json -w "%{http_code}" -X POST \
    "${LAKEKEEPER_URL}/management/v1/warehouse" \
    -H "Content-Type: application/json" \
    -d "$create_payload")
  if [ "$create_code" != "201" ]; then
    echo "    warehouse creation failed: HTTP ${create_code}" >&2
    cat /tmp/warehouse.json >&2 || true
    exit 1
  fi
  warehouse_id=$(jq -r '.id' /tmp/warehouse.json)
  echo "    Created warehouse id=${warehouse_id}"
fi

echo "==> Resolving the Iceberg REST catalog prefix for warehouse '${WAREHOUSE_NAME}'..."
# Per the Iceberg REST Catalog spec, clients are expected to call
# GET /v1/config?warehouse=<name> once and use the returned `defaults.prefix`
# (Lakekeeper's internal warehouse UUID) as the {prefix} path segment on every
# subsequent /v1/{prefix}/... call - the warehouse *name* itself is NOT a
# valid path prefix (posting to /catalog/v1/paper-company/... fails with
# 400 WarehouseIdIsNotUUID; the config-resolved UUID succeeds).
prefix=$(curl -sS "${LAKEKEEPER_URL}/catalog/v1/config?warehouse=${WAREHOUSE_NAME}" \
  -H "Authorization: Bearer dummy" | jq -r '.defaults.prefix')
if [ -z "$prefix" ] || [ "$prefix" = "null" ]; then
  echo "    could not resolve warehouse prefix for '${WAREHOUSE_NAME}'" >&2
  exit 1
fi
echo "    prefix (warehouse id) = ${prefix}"

for ns in $NAMESPACES; do
  echo "==> Ensuring namespace '${ns}' exists..."
  exists_code=$(curl -sS -o /dev/null -w "%{http_code}" \
    "${LAKEKEEPER_URL}/catalog/v1/${prefix}/namespaces/${ns}" \
    -H "Authorization: Bearer dummy")
  if [ "$exists_code" = "200" ]; then
    echo "    namespace '${ns}' already exists, skipping."
    continue
  fi
  ns_code=$(curl -sS -o /tmp/ns.json -w "%{http_code}" -X POST \
    "${LAKEKEEPER_URL}/catalog/v1/${prefix}/namespaces" \
    -H "Content-Type: application/json" -H "Authorization: Bearer dummy" \
    -d "{\"namespace\": [\"${ns}\"]}")
  if [ "$ns_code" != "200" ]; then
    echo "    namespace '${ns}' creation failed: HTTP ${ns_code}" >&2
    cat /tmp/ns.json >&2 || true
    exit 1
  fi
  echo "    created namespace '${ns}'."
done

echo "==> Final namespace listing for warehouse '${WAREHOUSE_NAME}':"
curl -sS "${LAKEKEEPER_URL}/catalog/v1/${prefix}/namespaces" -H "Authorization: Bearer dummy" | jq .

echo "==> Bootstrap complete."
