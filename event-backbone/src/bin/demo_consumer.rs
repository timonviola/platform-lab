//! Demo consumer: reads one topic, dedupes by `event_id` using an in-memory
//! `HashSet`, logs each new envelope. Doubles as a manual test/demo harness and as
//! the reference for consumer-side deduplication.
//!
//! ```bash
//! cargo run --bin demo-consumer -- erp.orders.v1
//! ```
//!
//! Consumer-side idempotency guidance: an in-memory set is fine for this
//! single-process demo; a production consumer should persist seen `event_id`s (a
//! dedupe table with a TTL, or an idempotent upsert keyed by `event_id`) since
//! in-memory state doesn't survive a restart.

use event_backbone::envelope::Envelope;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::Message;
use std::collections::HashSet;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().init();

    let topic = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "erp.orders.v1".to_string());
    let bootstrap_servers = std::env::var("KAFKA_BOOTSTRAP_SERVERS")
        .unwrap_or_else(|_| "redpanda.streaming.svc.cluster.local:9092".into());
    let group_id = std::env::var("CONSUMER_GROUP_ID")
        .unwrap_or_else(|_| "event-backbone-demo-consumer".into());

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap_servers)
        .set("group.id", &group_id)
        .set("auto.offset.reset", "earliest")
        .create()?;
    consumer.subscribe(&[topic.as_str()])?;

    let mut seen = HashSet::new();
    tracing::info!(topic, "demo consumer listening (Ctrl-C to stop)");
    loop {
        match consumer.recv().await {
            Ok(msg) => {
                let Some(payload) = msg.payload() else {
                    continue;
                };
                match serde_json::from_slice::<Envelope>(payload) {
                    Ok(envelope) => {
                        if seen.insert(envelope.event_id) {
                            tracing::info!(event_id = %envelope.event_id, event_type = %envelope.event_type, "new event");
                        } else {
                            tracing::info!(event_id = %envelope.event_id, "duplicate event_id, skipping (dedupe)");
                        }
                    }
                    Err(e) => tracing::warn!(error = %e, "failed to parse envelope, skipping"),
                }
            }
            Err(e) => tracing::error!(error = %e, "kafka recv error"),
        }
    }
}
