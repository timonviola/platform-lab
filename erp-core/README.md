# erp-core

erp-core is the paper-company system of record (customers, orders, invoices, shipments in
Postgres) and a simulator of a hostile legacy ERP. Its integration surface is OData-ish REST, a
hand-rolled SOAP service with cryptic status codes, IDoc flat files and a periodic batch lock
window. The rest of the platform has to absorb all of it.

Every state change commits together with an `outbox_events` row.
[event-backbone](../event-backbone/) polls that table and publishes to Redpanda. erp-core has
no external exposure: agents reach it only through [mcp-gateway](../mcp-gateway/)
([ADR-0005](../docs/adr/0005-mcp-gateway-as-sole-agent-ingress.md)).

## API surface

| Method & path | Purpose | Locked during batch window |
|---|---|---|
| `GET /health` | `{"status":"ok","batch_window_locked":bool}` | no |
| `GET /odata/{Customers\|Orders\|Invoices\|Shipments}` | OData-ish collection reads | no |
| `POST /soap/OrderService` | order status lookup by `<Vbeln>` | no |
| `POST /orders` | create order (`order.created`) | yes |
| `PATCH /orders/{id}` | change status (`order.updated`) | yes |
| `POST /invoices` | issue invoice (`invoice.issued`) | yes |
| `POST /invoices/{id}/pay` | mark paid (`invoice.paid`) | no |
| `POST /shipments` | dispatch (`shipment.dispatched`) | no |
| `POST /shipments/{id}/deliver` | mark delivered (`shipment.delivered`) | no |
| `POST /idoc/export` | write ORDERS05 files for orders not yet exported | no |
| `POST /idoc/import` | ingest `*.idoc` files from the inbound directory | no |

### OData

Collection reads only, no per-key route. Requires `$format=json`, supports `$top`, `$skip`
and a single `$filter=<field> eq '<value>'`. Results are ordered by `id`. Filter fields are
checked against a per-entity column whitelist, and the value is bound as a query parameter.
Errors come back as XML, not JSON:

| Code | HTTP | Meaning |
|---|---|---|
| `E4040` | 404 | unknown entity set |
| `E0001` | 406 | `$format=json` missing |
| `E0002` | 400 | `$top`/`$skip` not integers |
| `E0003` | 400 | `$filter` is not a single `<field> eq <value>` |
| `E0004` | 400 | unknown field in `$filter` |
| `E5000` | 500 | query failed |

### SOAP

There is no WSDL. The handler takes the first `<Vbeln>` element at any depth and in any
namespace. Responses are SOAP 1.1 envelopes (`text/xml`). Faults repeat the code in
`<detail><ns1:ErrorNumber>`.

| Code | HTTP | Meaning |
|---|---|---|
| `S0000` | 200 | success |
| `W4711` | 200 | warning inside a successful response: quantity > 10000 |
| `E0815` | 400 | malformed XML or unreadable body |
| `E4711` | 400 | no `<Vbeln>` in the request |
| `E1337` | 404 | no order with that `Vbeln` (also returned for any lookup failure) |

### Outbox contract

`outbox_events(id, aggregate_type, aggregate_id, event_type, payload_json, created_at,
published_at, traceparent)`. `aggregate_type` is `order`, `invoice` or `shipment`.
`traceparent` is the W3C trace context of the request that wrote the row, NULL when untraced
(see [Telemetry](#telemetry)). The table contract and
the canonical envelope are specified in [docs/contracts.md](../docs/contracts.md).

| `event_type` | `payload_json` |
|---|---|
| `order.created` | `order_id, vbeln, customer_id, status, material, quantity, unit_price, currency` |
| `order.updated` | `order_id, vbeln, status` (IDoc imports add `material, quantity`) |
| `invoice.issued` | `invoice_id, belnr, order_id, amount, currency, status` |
| `invoice.paid` | `invoice_id, belnr, order_id, amount, currency, status, paid_at` |
| `shipment.dispatched` | `shipment_id, tracking_no, order_id, carrier, status, dispatched_at` |
| `shipment.delivered` | `shipment_id, tracking_no, order_id, status, delivered_at` |

IDoc-imported orders emit `order.created` with `order_id, vbeln, status, material, quantity`
and no `customer_id`, since inbound IDocs carry no customer reference.

## Design decisions

**Outbox written in the same pgx transaction.** Every write handler opens a `pgx.Tx`, writes
the entity row, inserts the outbox row and commits once. An event is published if and only if
the state change committed, with no dual-write window. Cost: delivery is at-least-once and
delayed by event-backbone's poll interval. Rationale in
[ADR-0001](../docs/adr/0001-transactional-outbox.md).

**Webhook is a notification, not a delivery channel.** After commit, a goroutine POSTs the
envelope (without `trace_id`) to `WEBHOOK_URL` with a 3 s timeout; failures are logged and
dropped, and an unset URL just logs the envelope. Consumers that need every event read the outbox.

**Batch lock window returns 423.** Every `BATCH_INTERVAL_SECONDS` a goroutine sets an atomic
flag, exports pending IDocs, then clears it. Meanwhile order and invoice-issuing writes fail
with `423 Locked` (`"System locked: midnight batch window in progress"`). A nightly lock on a
2-minute cadence keeps client retry paths exercised; the lock lasts only as long as the export.

**SAP-style mnemonics.** Columns and IDoc fields use `VBELN` (order), `BELNR` (invoice),
`KUNNR` (customer), `MATNR`, `MENGE`, `NETPR`, so downstream consumers must map legacy names
exactly as they would against a production ERP.

**IDoc flat files.** An `EDI_DC40` control record plus `E2EDK01`/`E2EDK02`/`E2EDP01`
segments, pipe-delimited `KEY=value` instead of fixed-width: the segment vocabulary survives,
parsing stays trivial. Exports leave an `.exported_<VBELN>` marker. Imports upsert by `VBELN`
with the outbox row in the same transaction, then rename to `.processed` (`.rejected` without
a `VBELN`).

**Deterministic, messy seed data.** An empty database is seeded (PRNG seed 42) with 20
customers and 40 orders plus invoices and shipments: missing cities, USD among EUR, ~15% of
orders without an invoice, quantity-12000 orders that trip `W4711`. Seeded `VBELN`s start at
451000000, API-created ones at 452000000.

**Postgres only, distroless image.** dev, test and cluster share one engine, because the outbox
depends on its transaction semantics. The image is a static `CGO_ENABLED=0` binary on
`gcr.io/distroless/static-debian12:nonroot` (no shell or package manager; IDoc directories
owned by `nonroot`).

## Telemetry

OpenTelemetry traces and metrics over OTLP/HTTP, configured only through the standard `OTEL_*`
variables. With `OTEL_EXPORTER_OTLP_ENDPOINT` unset the providers stay no-op, so local runs and
tests need no collector. Providers are flushed on SIGTERM.

| Signal | Name | Attributes |
|---|---|---|
| span | `<METHOD> <route pattern>` (otelhttp), e.g. `PATCH /orders/{id}` | HTTP semconv, `http.route` |
| span | one per SQL statement (otelpgx), child of the request span | `db.*` |
| span | `batch idoc_export`, root span per batch run | |
| metric | `http.server.request.duration` (s) | `http.route`, method, status |
| metric | `erp.orders.created` | none |
| metric | `erp.outbox.events.written` | `event_type` |
| metric | `erp.batch.runs` | `batch.job`, `outcome` = `ok`/`locked`/`error` |

Span names and `http.route` use the `ServeMux` pattern, never the raw path, so IDs do not
explode cardinality. Counters increment after commit, so rolled-back writes are not counted.

**Propagation across the outbox.** The relay is asynchronous, so trace context cannot ride on
a call stack. `outbox.Write` stores the `traceparent` of the span in its context (the inbound
HTTP request, itself parented on any `traceparent` header the caller sent) in the same
transaction as the business row. event-backbone reads the column and parents its `publish`
span on it, so one trace spans caller -> erp-core -> Kafka. The migration adds the column with
`ADD COLUMN IF NOT EXISTS`, so existing databases upgrade in place.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `DATABASE_URL` | `postgres://erp:erp@localhost:5432/erp_core?sslmode=disable` | Postgres DSN; schema is migrated on startup (`CREATE TABLE IF NOT EXISTS`) |
| `PORT` | `8080` | HTTP listen port |
| `WEBHOOK_URL` | unset | webhook target; unset means log only |
| `BATCH_INTERVAL_SECONDS` | `120` | batch window cadence; must be positive |
| `IDOC_OUTBOUND_DIR` | `./idoc_outbound` (`/app/idoc_outbound` in the image) | export directory |
| `IDOC_INBOUND_DIR` | `./idoc_inbound` (`/app/idoc_inbound` in the image) | import directory |
| `TEST_DATABASE_URL` | falls back to `DATABASE_URL`, then `localhost:55432` | tests only |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset (telemetry off) | OTLP/HTTP collector; other `OTEL_*` variables apply as per the SDK |

The ConfigMap's `BATCH_LOCK_SECONDS` is not read: the lock is held exactly as long as the
export runs. The server uses 10 s read/write timeouts and drains for 5 s on SIGTERM.

## Running locally

```bash
docker run -d --name erp-core-pg -p 5432:5432 \
  -e POSTGRES_USER=erp -e POSTGRES_PASSWORD=erp -e POSTGRES_DB=erp_core postgres:16-alpine
go run ./cmd/erp-core

curl "localhost:8080/odata/Orders"                                  # E0001 XML error
curl "localhost:8080/odata/Orders?\$format=json&\$filter=status%20eq%20'NEW'&\$top=5"
curl -X POST localhost:8080/soap/OrderService -d '<Req><Vbeln>451000000</Vbeln></Req>'
curl -X POST localhost:8080/orders -H 'Content-Type: application/json' \
  -d '{"customer_id":"<id>","material":"A4-80G-WHT","quantity":100,"unit_price":3.5}'
```

Simulate an inbound batch by dropping this into `idoc_inbound/` and calling `POST /idoc/import`:

```
EDI_DC40|IDOCTYP=ORDERS05|MESTYP=ORDERS|DOCNUM=9999999999
E2EDK01|VBELN=999000001|CURCY=EUR|BSART=OR
E2EDK02|QUALF=001|VBELN=999000001|STATUS=CONFIRMED
E2EDP01|POSEX=000010|MATNR=A4-80G-WHT|MENGE=250|NETPR=3.10
```

In the cluster, `make build-images load-images deploy` builds `erp-core:dev` and applies
`k8s/base/erp-core` (namespace `erp`, `ClusterIP` only, single-replica Postgres on a PVC).

## Testing

```bash
go test ./...                                            # DB tests skip if no Postgres
TEST_DATABASE_URL="postgres://erp:erp@localhost:55432/erp_core?sslmode=disable" go test ./...
```

Unit tests cover the OData error paths and the SOAP `<Vbeln>` scan (including malformed XML).
DB-backed tests (`internal/odata`, `internal/api`) cover filtering/pagination, outbox atomicity,
no outbox row on a failed write, and the `invoice.paid` payload; they truncate their tables and
skip when Postgres is unreachable. Cluster-level flows live in [e2e/](../e2e/README.md).

## Production gaps

| Gap | Impact | Path to close |
|---|---|---|
| `VBELN`/`BELNR` derived from `count(*)` | concurrent creates can collide on the unique key and return 500 | Postgres sequences |
| Lock checked only at request start | a write that begins just before the window can commit during it | take an advisory lock shared with the batch job |
| Lock covers create/update order and issue invoice only | pay, dispatch and deliver proceed during the window | apply the guard as middleware on all write routes |
| Webhook POST carries no trace context | webhook consumers start a new trace | send the stored `traceparent` as a header and set the envelope `trace_id` |
| IDoc export state lives in marker files | status changes after the first export are never re-exported, and state is lost with the volume | track export state in a table keyed by `VBELN` plus a version |
| Demo DB credentials in plain manifests | not suitable for shared clusters | Secret or external secret store, TLS (`sslmode=verify-full`) |
| Single-replica Postgres Deployment | no HA, and a node loss means downtime | operator-managed Postgres (e.g. CloudNativePG) with streaming replicas |
| No authentication on the HTTP API | relies on `ClusterIP` and the gateway as the only ingress | NetworkPolicy plus mTLS or service tokens |
