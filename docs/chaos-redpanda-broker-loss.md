# Chaos experiment: Redpanda broker loss during publish

## Hypothesis

Killing the only Redpanda broker while an order is being published causes a bounded availability
gap but **no event loss and no process restarts**: the relay retries until the broker returns,
the outbox row stays pending until acknowledged ([ADR-0001](adr/0001-transactional-outbox.md)),
and the streaming consumer resumes from its checkpointed offsets.

## Method

Run against the `kind-paper-company` cluster with the full stack deployed. Automated as
`TestChaosRedpandaBrokerLoss` in [e2e/](../e2e/README.md) (`make test-chaos`).

1. Create an order via erp-core (`POST /orders`) and, in the same instant, run
   `kubectl -n streaming delete pod redpanda-0 --now`. This races the relay's publish against
   the outage.
2. Observe `redpanda-0` pod phase every 3 s and tail `event-backbone` logs.
3. After recovery, query `iceberg.bronze.orders` through Trino for the racing order.

## Observed timeline

| t (s) | Event |
|---|---|
| 0.0 | `redpanda-0` deleted |
| 3.1 | Pod recreated, init containers running. Relay producer: `BrokerTransportFailure: Connection refused` |
| 10.1 | Relay: `AllBrokersDown (1/1 brokers are down)` |
| 11.2 | Relay: `publish attempt failed attempt=1 topic="erp.orders.v1" error=MessageTimedOut` |
| 13.0 | Broker container ready (`1/2`) |
| 14.1 | Relay: `published topic="erp.orders.v1" attempts=2` |
| 22.0 | Pod fully ready (`2/2`) |

## Result

| Check | Outcome |
|---|---|
| Broker unavailability | ~22 s |
| Publish delay for the racing event | ~14 s (one failed attempt, then success) |
| Racing order present in `iceberg.bronze.orders` | Yes, exactly once |
| `event-backbone` restarts | 0 |
| `bronze-ingest-driver` restarts | 0 |

The hypothesis holds. The Spark Kafka source blocked and retried like any Kafka client and
resumed without intervention.

## Follow-ups

- **Outage longer than the retry budget.** Three attempts with a 10 s producer timeout cover
  ~30 s. Beyond that, the relay attempts a DLQ hand-off; when that also fails (the broker is
  down, after all), the row is left unpublished and retried on the next poll cycle rather than
  dropped. Worth a second experiment that holds the broker down for 2 minutes.
- **Single broker.** With three brokers and replication factor 3, the same experiment should
  show no publish failure at all, only a leader election. That is the production topology.
- **erp-postgres loss.** Expected behaviour: ERP writes fail fast, the relay pauses, nothing is
  lost because nothing was committed. Not yet run.
