//! `event-backbone` poller binary: long-lived process (Kubernetes Deployment, not a
//! Job) that polls erp-core's `outbox_events` table and publishes canonical events to
//! Redpanda/Kafka. See `README.md` for the full architecture writeup.

use event_backbone::poller::{
    process_row, should_mark_published, OutboxRow, ProcessOutcome, DEFAULT_MAX_RETRIES,
};
use event_backbone::producer::Producer;
use event_backbone::rdkafka_producer::RdKafkaProducer;
use event_backbone::schema_registry::SchemaRegistryClient;
use event_backbone::telemetry::{self, metrics};
use serde_json::Value;
use sqlx::postgres::PgPoolOptions;
use sqlx::Row;
use std::sync::Arc;
use std::time::{Duration, Instant};

const SCHEMAS: &[(&str, &str)] = &[
    (
        "erp.orders.v1-value",
        include_str!("../schemas/erp.orders.v1.json"),
    ),
    (
        "erp.invoices.v1-value",
        include_str!("../schemas/erp.invoices.v1.json"),
    ),
    (
        "erp.shipments.v1-value",
        include_str!("../schemas/erp.shipments.v1.json"),
    ),
    (
        "erp.dlq.v1-value",
        include_str!("../schemas/erp.dlq.v1.json"),
    ),
];

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let telemetry = telemetry::init()?;

    let database_url = std::env::var("DATABASE_URL").unwrap_or_else(|_| {
        "postgres://erp:erp@erp-postgres.erp.svc.cluster.local:5432/erp".into()
    });
    let bootstrap_servers = std::env::var("KAFKA_BOOTSTRAP_SERVERS")
        .unwrap_or_else(|_| "redpanda.streaming.svc.cluster.local:9092".into());
    let poll_interval_secs: u64 = std::env::var("POLL_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2);
    let batch_limit: i64 = std::env::var("POLL_BATCH_LIMIT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100);

    tracing::info!(
        database = %redact_credentials(&database_url),
        bootstrap_servers,
        "starting event-backbone poller"
    );

    // Best-effort schema registration (Confluent-API-compatible against
    // Redpanda's embedded registry). Never blocks startup on failure.
    let registry = SchemaRegistryClient::from_env();
    for (subject, schema) in SCHEMAS {
        registry.register_schema(subject, schema).await;
    }

    let producer: Arc<dyn Producer> = Arc::new(RdKafkaProducer::new(&bootstrap_servers)?);
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url)
        .await?;

    // The signal is only observed between cycles, so a batch in flight finishes and
    // marks its rows instead of being cut off after publish (which would republish).
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    let mut interval = tokio::time::interval(Duration::from_secs(poll_interval_secs));
    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            _ = interval.tick() => {}
        }
        let started = Instant::now();
        if let Err(e) = poll_once(&pool, &producer, batch_limit).await {
            tracing::error!(error = %e, "poll cycle failed, will retry next tick");
        }
        metrics()
            .poll_duration
            .record(started.elapsed().as_secs_f64(), &[]);
        if let Err(e) = record_backlog(&pool).await {
            tracing::warn!(error = %e, "outbox backlog query failed");
        }
    }

    tracing::info!("shutdown signal received, flushing telemetry");
    tokio::task::spawn_blocking(move || telemetry.shutdown()).await?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler installs");
        tokio::select! {
            _ = ctrl_c => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = ctrl_c.await;
    }
}

/// Refreshes the backlog gauges: unpublished row count and the age of the oldest
/// one. A single aggregate over the pending rows, run once per poll cycle.
async fn record_backlog(pool: &sqlx::PgPool) -> anyhow::Result<()> {
    let row = sqlx::query(
        "SELECT count(*) AS pending, \
         COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::float8 AS oldest_age \
         FROM outbox_events WHERE published_at IS NULL",
    )
    .fetch_one(pool)
    .await?;
    let pending: i64 = row.try_get("pending")?;
    let oldest_age: f64 = row.try_get("oldest_age")?;
    let m = metrics();
    m.pending.record(pending.max(0) as u64, &[]);
    m.oldest_pending_age.record(oldest_age.max(0.0), &[]);
    Ok(())
}

async fn poll_once(
    pool: &sqlx::PgPool,
    producer: &Arc<dyn Producer>,
    batch_limit: i64,
) -> anyhow::Result<()> {
    let rows = sqlx::query(
        "SELECT id, event_type, payload_json, traceparent FROM outbox_events \
         WHERE published_at IS NULL ORDER BY created_at LIMIT $1",
    )
    .bind(batch_limit)
    .fetch_all(pool)
    .await?;

    for row in rows {
        // erp-core's outbox_events.id/payload_json are both TEXT (UUID string
        // and a JSON string respectively, see erp-core/internal/db/db.go),
        // not bigint/JSONB; decoding them as i64/JSONB fails in sqlx with
        // "mismatched types". Read both as TEXT and parse the JSON payload
        // here; `id` is still carried as a generic JSON Value in OutboxRow
        // per the schema-tolerant contract in poller.rs.
        let id: String = row.try_get("id")?;
        let event_type: String = row.try_get("event_type")?;
        let payload_json_text: String = row.try_get("payload_json")?;
        let payload_json: Value = serde_json::from_str(&payload_json_text)?;
        let traceparent: Option<String> = row.try_get("traceparent")?;

        let outbox_row = OutboxRow {
            id: Value::from(id.clone()),
            event_type,
            payload_json,
            traceparent,
        };
        let outcome = process_row(producer, &outbox_row, DEFAULT_MAX_RETRIES).await;
        match &outcome {
            ProcessOutcome::Published { topic, attempts } => {
                tracing::info!(id = %id, topic, attempts, "published");
            }
            ProcessOutcome::DeadLettered { attempts } => {
                tracing::warn!(id = %id, attempts, "dead-lettered");
            }
            ProcessOutcome::DeadLetterPublishFailed => {
                tracing::error!(id = %id, "CRITICAL: both primary and DLQ publish failed");
            }
        }

        // A double failure means the broker is unavailable: leave the row pending and
        // stop this batch, since later rows may belong to the same entity and must not
        // overtake it. The next poll cycle retries from this row. Poison messages still
        // resolve via a successful DLQ hand-off, so one bad row cannot wedge the relay.
        if !should_mark_published(&outcome) {
            tracing::error!(id = %id, "broker unavailable, leaving row pending and ending batch");
            break;
        }
        sqlx::query("UPDATE outbox_events SET published_at = now() WHERE id = $1")
            .bind(id)
            .execute(pool)
            .await?;
    }
    Ok(())
}

/// Drops the userinfo part of a connection URL so credentials never reach logs
/// or exported spans.
fn redact_credentials(url: &str) -> String {
    match (url.find("://"), url.rfind('@')) {
        (Some(scheme_end), Some(at)) if at > scheme_end => {
            format!("{}://***@{}", &url[..scheme_end], &url[at + 1..])
        }
        _ => url.to_string(),
    }
}

#[cfg(test)]
mod redact_tests {
    use super::redact_credentials;

    #[test]
    fn strips_user_and_password() {
        assert_eq!(
            redact_credentials("postgres://erp:secret@db:5432/erp"),
            "postgres://***@db:5432/erp"
        );
        assert_eq!(redact_credentials("postgres://db/erp"), "postgres://db/erp");
    }
}
