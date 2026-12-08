//! Outbox poller: Postgres `outbox_events` -> canonical envelope -> Kafka, with
//! retry/backoff and DLQ routing on exhaustion.
//!
//! **At-least-once delivery, explicitly**: publish-then-mark is two separate steps,
//! not one transaction spanning Kafka and Postgres. If the process crashes (or the
//! `UPDATE` fails/doesn't commit) *after* a successful Kafka publish but *before*
//! `published_at` is persisted, that row is still `NULL` on the next poll and gets
//! **republished** — a duplicate on the topic. This is an explicit trade-off:
//! dual-writing to two systems atomically needs 2PC or Kafka transactions
//! coordinated with the Postgres commit, which is out of scope here. Consumers must dedupe on
//! `event_id` (see `demo_consumer.rs`).

use crate::dlq::DlqMessage;
use crate::envelope::{event_id_for_outbox_row, Envelope};
use crate::producer::{Producer, PublishError};
use crate::routing::{partition_key, topic_for_event_type, TOPIC_DLQ};
use crate::telemetry::{extract_traceparent, inject_headers, metrics};
use chrono::Utc;
use opentelemetry::trace::TraceContextExt;
use opentelemetry::KeyValue;
use serde_json::Value;
use std::sync::Arc;
use std::time::Instant;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use uuid::Uuid;

/// Default max publish attempts per row before falling back to the DLQ, with linear
/// backoff between attempts.
pub const DEFAULT_MAX_RETRIES: u32 = 3;
/// Linear backoff base: attempt `n` waits `n * BACKOFF_BASE`.
pub const BACKOFF_BASE: std::time::Duration = std::time::Duration::from_millis(200);

/// A row read from `outbox_events`. `id` is kept as a generic JSON value since the
/// outbox's primary key type (serial/bigint/uuid) is erp-core's choice and this
/// poller is schema-tolerant about it (see module docs on the contract
/// boundary with erp-core).
#[derive(Debug, Clone)]
pub struct OutboxRow {
    pub id: Value,
    pub event_type: String,
    pub payload_json: Value,
    /// W3C traceparent of the erp-core span that wrote the row; `None` when the
    /// write happened outside a trace.
    pub traceparent: Option<String>,
}

/// Outcome of processing a single outbox row, for logging/testing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessOutcome {
    /// Published to the row's home topic on the Nth attempt.
    Published { topic: String, attempts: u32 },
    /// Unroutable `event_type` or retries exhausted; routed to the DLQ instead.
    DeadLettered { attempts: u32 },
    /// Home-topic publish AND the DLQ publish both failed, which indicates the broker
    /// is unavailable rather than a poison message. The row must stay pending so the
    /// next poll cycle retries it (see [`should_mark_published`]).
    DeadLetterPublishFailed,
}

/// Whether the caller may set `published_at` for a row with this outcome. Only true
/// once the event is durably on a topic (home topic or DLQ); a double failure leaves
/// the row pending so a broker outage never drops events.
pub fn should_mark_published(outcome: &ProcessOutcome) -> bool {
    match outcome {
        ProcessOutcome::Published { .. } | ProcessOutcome::DeadLettered { .. } => true,
        ProcessOutcome::DeadLetterPublishFailed => false,
    }
}

/// Processes one outbox row end-to-end against `producer`: resolve topic, build the
/// envelope, publish with retries, falling back to the DLQ on exhaustion or an
/// unroutable `event_type`. Pure with respect to Postgres — the caller is responsible
/// for marking `published_at` based on the returned outcome (see
/// [`should_mark_published`]).
///
/// Runs inside a PRODUCER span `publish <topic>` whose parent is the row's stored
/// `traceparent`, so the erp-core request and the Kafka publish share one trace.
/// The span's context goes out as Kafka headers on both the topic and the DLQ
/// record, and its trace id becomes the envelope `trace_id`.
pub async fn process_row(
    producer: &Arc<dyn Producer>,
    row: &OutboxRow,
    max_retries: u32,
) -> ProcessOutcome {
    let route = topic_for_event_type(&row.event_type);
    let destination = *route.as_ref().unwrap_or(&TOPIC_DLQ);
    let event_id = event_id_for_outbox_row(&row.id);

    let parent_cx = extract_traceparent(row.traceparent.as_deref());
    let span = tracing::info_span!(
        "publish",
        otel.name = %format!("publish {destination}"),
        otel.kind = "producer",
        otel.status_code = tracing::field::Empty,
        "messaging.system" = "kafka",
        "messaging.destination.name" = destination,
        "messaging.operation.type" = "publish",
        "messaging.message.id" = %event_id,
        "outbox.event_type" = %row.event_type,
        "error.type" = tracing::field::Empty,
    );
    // Errors only mean no OpenTelemetry layer is installed; the parent context is
    // then forwarded unchanged below.
    let _ = span.set_parent(parent_cx.clone());
    let span_cx = span.context();
    let trace_cx = if span_cx.span().span_context().is_valid() {
        span_cx
    } else {
        parent_cx
    };
    let headers = inject_headers(&trace_cx);

    let mut envelope = Envelope::new(row.event_type.clone(), row.payload_json.clone());
    envelope.event_id = event_id;
    let trace_span_cx = trace_cx.span().span_context().clone();
    if trace_span_cx.is_valid() {
        // A W3C trace id and a UUID are both 128 bits; the UUID form keeps the
        // envelope schema (`format: uuid`) while its hex digits match the trace id.
        envelope.trace_id = Uuid::from_bytes(trace_span_cx.trace_id().to_bytes());
    }

    publish_with_fallback(producer, row, route, &envelope, &headers, max_retries)
        .instrument(span)
        .await
}

async fn publish_with_fallback(
    producer: &Arc<dyn Producer>,
    row: &OutboxRow,
    route: Result<&'static str, crate::routing::UnroutableEventType>,
    envelope: &Envelope,
    headers: &[(String, String)],
    max_retries: u32,
) -> ProcessOutcome {
    let envelope_json = serde_json::to_vec(envelope).expect("envelope always serializes");
    let m = metrics();

    match route {
        Ok(topic) => {
            let key = partition_key(
                &row.event_type,
                &row.payload_json,
                &envelope.event_id.to_string(),
            );
            let mut last_err: Option<PublishError> = None;
            for attempt in 1..=max_retries {
                if attempt > 1 {
                    m.retries.add(1, &[KeyValue::new("topic", topic)]);
                }
                match timed_publish(producer, topic, &key, &envelope_json, headers).await {
                    Ok(_) => {
                        m.published.add(1, &[KeyValue::new("topic", topic)]);
                        return ProcessOutcome::Published {
                            topic: topic.to_string(),
                            attempts: attempt,
                        };
                    }
                    Err(e) => {
                        tracing::warn!(attempt, topic, error = %e, "publish attempt failed");
                        last_err = Some(e);
                        if attempt < max_retries {
                            tokio::time::sleep(BACKOFF_BASE * attempt).await;
                        }
                    }
                }
            }
            dead_letter(
                producer,
                row,
                topic,
                envelope,
                headers,
                last_err,
                max_retries,
                "retries_exhausted",
            )
            .await
        }
        Err(unroutable) => {
            tracing::warn!(error = %unroutable, "unroutable event_type, routing straight to DLQ");
            dead_letter(
                producer,
                row,
                "unknown",
                envelope,
                headers,
                None,
                0,
                "unroutable_event_type",
            )
            .await
        }
    }
}

async fn timed_publish(
    producer: &Arc<dyn Producer>,
    topic: &str,
    key: &str,
    payload: &[u8],
    headers: &[(String, String)],
) -> Result<i32, PublishError> {
    let started = Instant::now();
    let result = producer.publish(topic, key, payload, headers).await;
    let outcome = if result.is_ok() { "ok" } else { "error" };
    metrics().publish_duration.record(
        started.elapsed().as_secs_f64(),
        &[
            KeyValue::new("topic", topic.to_string()),
            KeyValue::new("outcome", outcome),
        ],
    );
    result
}

#[allow(clippy::too_many_arguments)]
async fn dead_letter(
    producer: &Arc<dyn Producer>,
    row: &OutboxRow,
    original_topic: &str,
    envelope: &Envelope,
    headers: &[(String, String)],
    last_err: Option<PublishError>,
    attempts: u32,
    reason: &'static str,
) -> ProcessOutcome {
    let dlq = DlqMessage {
        error_message: last_err
            .map(|e| e.0)
            .unwrap_or_else(|| "no topic mapping for event_type".to_string()),
        original_topic: original_topic.to_string(),
        failed_at: Utc::now(),
        retry_count: attempts,
        outbox_event_id: row.id.clone(),
        original_event_type: Some(row.event_type.clone()),
        original_envelope: serde_json::to_value(envelope).ok(),
    };
    let dlq_json = serde_json::to_vec(&dlq).expect("dlq message always serializes");
    match timed_publish(
        producer,
        TOPIC_DLQ,
        &envelope.event_id.to_string(),
        &dlq_json,
        headers,
    )
    .await
    {
        Ok(_) => {
            metrics()
                .dead_lettered
                .add(1, &[KeyValue::new("reason", reason)]);
            mark_span_failed(reason);
            ProcessOutcome::DeadLettered { attempts }
        }
        Err(e) => {
            metrics().broker_unavailable.add(1, &[]);
            mark_span_failed("broker_unavailable");
            tracing::error!(error = %e, outbox_id = ?row.id, "CRITICAL: DLQ publish also failed, row left pending for retry");
            ProcessOutcome::DeadLetterPublishFailed
        }
    }
}

fn mark_span_failed(error_type: &'static str) {
    let span = tracing::Span::current();
    span.record("error.type", error_type);
    span.record("otel.status_code", "error");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::producer::fake::FakeProducer;
    use serde_json::json;

    fn row(event_type: &str, payload: Value) -> OutboxRow {
        OutboxRow {
            id: json!(1),
            event_type: event_type.to_string(),
            payload_json: payload,
            traceparent: None,
        }
    }

    #[tokio::test]
    async fn publishes_order_event_to_orders_topic_on_first_attempt() {
        let producer: Arc<dyn Producer> = Arc::new(FakeProducer::new());
        let outcome = process_row(
            &producer,
            &row("order.created", json!({"order_id": "o-1"})),
            3,
        )
        .await;
        assert_eq!(
            outcome,
            ProcessOutcome::Published {
                topic: "erp.orders.v1".to_string(),
                attempts: 1
            }
        );
    }

    #[tokio::test]
    async fn republishing_a_row_reuses_its_event_id() {
        let producer = Arc::new(FakeProducer::new());
        let dyn_producer: Arc<dyn Producer> = producer.clone();
        let outbox_id = "9a114a58-0c25-4f51-b849-58fd6b404b70";
        let r = OutboxRow {
            id: json!(outbox_id),
            event_type: "order.created".to_string(),
            payload_json: json!({"order_id": "o-1"}),
            traceparent: None,
        };
        process_row(&dyn_producer, &r, 3).await;
        process_row(&dyn_producer, &r, 3).await;
        let ids: Vec<String> = producer
            .sent_messages()
            .iter()
            .map(|m| {
                serde_json::from_slice::<Value>(&m.payload).unwrap()["event_id"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        assert_eq!(ids, vec![outbox_id.to_string(), outbox_id.to_string()]);
    }

    #[tokio::test]
    async fn unroutable_event_type_goes_straight_to_dlq() {
        let fake = Arc::new(FakeProducer::new());
        let producer: Arc<dyn Producer> = fake.clone();
        let outcome = process_row(&producer, &row("customer.created", json!({})), 3).await;
        assert!(matches!(outcome, ProcessOutcome::DeadLettered { .. }));
        let sent = fake.sent_messages();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].topic, "erp.dlq.v1");
    }

    #[tokio::test]
    async fn exhausted_retries_route_to_dlq_with_retry_count() {
        let fake = Arc::new(FakeProducer::new());
        fake.always_fail("erp.orders.v1");
        let producer: Arc<dyn Producer> = fake.clone();
        let outcome = process_row(
            &producer,
            &row("order.created", json!({"order_id": "o-9"})),
            3,
        )
        .await;
        assert_eq!(outcome, ProcessOutcome::DeadLettered { attempts: 3 });
        let sent = fake.sent_messages();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].topic, "erp.dlq.v1");
        let dlq: DlqMessage = serde_json::from_slice(&sent[0].payload).unwrap();
        assert_eq!(dlq.retry_count, 3);
        assert_eq!(dlq.original_topic, "erp.orders.v1");
        assert_eq!(dlq.original_event_type.as_deref(), Some("order.created"));
    }

    #[tokio::test]
    async fn dlq_publish_failure_is_reported_distinctly() {
        let fake = Arc::new(FakeProducer::new());
        fake.always_fail("erp.orders.v1");
        fake.always_fail("erp.dlq.v1");
        let producer: Arc<dyn Producer> = fake.clone();
        let outcome = process_row(
            &producer,
            &row("order.created", json!({"order_id": "o-9"})),
            1,
        )
        .await;
        assert_eq!(outcome, ProcessOutcome::DeadLetterPublishFailed);
    }

    #[test]
    fn only_durable_outcomes_mark_the_row_published() {
        assert!(should_mark_published(&ProcessOutcome::Published {
            topic: "erp.orders.v1".to_string(),
            attempts: 1,
        }));
        assert!(should_mark_published(&ProcessOutcome::DeadLettered {
            attempts: 3
        }));
        assert!(!should_mark_published(
            &ProcessOutcome::DeadLetterPublishFailed
        ));
    }

    const PARENT_TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
    const PARENT_SPAN_ID: &str = "00f067aa0ba902b7";

    fn traced_row(traceparent: Option<&str>) -> OutboxRow {
        OutboxRow {
            id: json!("9a114a58-0c25-4f51-b849-58fd6b404b70"),
            event_type: "order.created".to_string(),
            payload_json: json!({"order_id": "o-1"}),
            traceparent: traceparent.map(str::to_string),
        }
    }

    /// Installs a thread-local subscriber with the OpenTelemetry layer backed by an
    /// in-memory exporter. `#[tokio::test]` runs on the current thread, so every
    /// span the test creates goes through it.
    fn otel_subscriber() -> (
        tracing::subscriber::DefaultGuard,
        opentelemetry_sdk::trace::SdkTracerProvider,
        opentelemetry_sdk::trace::InMemorySpanExporter,
    ) {
        use opentelemetry::trace::TracerProvider;
        use tracing_subscriber::layer::SubscriberExt;

        let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
        let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        (
            tracing::subscriber::set_default(subscriber),
            provider,
            exporter,
        )
    }

    fn envelope_trace_id(m: &crate::producer::fake::PublishedMessage) -> String {
        let v: Value = serde_json::from_slice(&m.payload).unwrap();
        v["trace_id"].as_str().unwrap().replace('-', "")
    }

    #[tokio::test]
    async fn publish_span_continues_the_rows_trace_into_kafka_headers() {
        let (_guard, provider, exporter) = otel_subscriber();
        let fake = Arc::new(FakeProducer::new());
        let producer: Arc<dyn Producer> = fake.clone();
        let tp = format!("00-{PARENT_TRACE_ID}-{PARENT_SPAN_ID}-01");

        process_row(&producer, &traced_row(Some(&tp)), 3).await;
        provider.force_flush().unwrap();

        let sent = fake.sent_messages();
        let header = sent[0].header("traceparent").expect("traceparent header");
        let parts: Vec<&str> = header.split('-').collect();
        assert_eq!(parts[1], PARENT_TRACE_ID);
        assert_ne!(
            parts[2], PARENT_SPAN_ID,
            "header must carry the publish span"
        );
        assert_eq!(envelope_trace_id(&sent[0]), PARENT_TRACE_ID);

        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len(), 1);
        let span = &spans[0];
        assert_eq!(span.name, "publish erp.orders.v1");
        assert_eq!(span.span_kind, opentelemetry::trace::SpanKind::Producer);
        assert_eq!(span.parent_span_id.to_string(), PARENT_SPAN_ID);
        assert_eq!(span.span_context.span_id().to_string(), parts[2]);
        let attr = |k: &str| {
            span.attributes
                .iter()
                .find(|kv| kv.key.as_str() == k)
                .map(|kv| kv.value.to_string())
        };
        assert_eq!(attr("messaging.system").as_deref(), Some("kafka"));
        assert_eq!(
            attr("messaging.destination.name").as_deref(),
            Some("erp.orders.v1")
        );
        assert_eq!(
            attr("messaging.message.id").as_deref(),
            Some("9a114a58-0c25-4f51-b849-58fd6b404b70")
        );
    }

    #[tokio::test]
    async fn row_without_traceparent_publishes_with_a_fresh_trace() {
        let (_guard, provider, exporter) = otel_subscriber();
        let fake = Arc::new(FakeProducer::new());
        let producer: Arc<dyn Producer> = fake.clone();

        let outcome = process_row(&producer, &traced_row(None), 3).await;
        provider.force_flush().unwrap();

        assert!(matches!(outcome, ProcessOutcome::Published { .. }));
        let sent = fake.sent_messages();
        let header = sent[0].header("traceparent").expect("traceparent header");
        let trace_id = header.split('-').nth(1).unwrap();
        assert_ne!(trace_id, "0".repeat(32));
        assert_eq!(envelope_trace_id(&sent[0]), trace_id);
        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].span_context.trace_id().to_string(), trace_id);
        assert_eq!(
            spans[0].parent_span_id,
            opentelemetry::trace::SpanId::INVALID
        );
    }

    #[tokio::test]
    async fn without_telemetry_the_rows_traceparent_is_forwarded() {
        let fake = Arc::new(FakeProducer::new());
        let producer: Arc<dyn Producer> = fake.clone();
        let tp = format!("00-{PARENT_TRACE_ID}-{PARENT_SPAN_ID}-01");

        process_row(&producer, &traced_row(Some(&tp)), 3).await;

        let sent = fake.sent_messages();
        assert_eq!(sent[0].header("traceparent"), Some(tp.as_str()));
        assert_eq!(envelope_trace_id(&sent[0]), PARENT_TRACE_ID);
    }

    #[tokio::test]
    async fn dlq_record_carries_the_trace_headers() {
        let (_guard, _provider, _exporter) = otel_subscriber();
        let fake = Arc::new(FakeProducer::new());
        let producer: Arc<dyn Producer> = fake.clone();
        let tp = format!("00-{PARENT_TRACE_ID}-{PARENT_SPAN_ID}-01");
        let mut r = traced_row(Some(&tp));
        r.event_type = "customer.created".to_string();

        process_row(&producer, &r, 3).await;

        let sent = fake.sent_messages();
        assert_eq!(sent[0].topic, "erp.dlq.v1");
        let header = sent[0].header("traceparent").unwrap();
        assert_eq!(header.split('-').nth(1), Some(PARENT_TRACE_ID));
    }

    #[tokio::test]
    async fn partition_key_uses_entity_id_for_publish() {
        let fake = Arc::new(FakeProducer::new());
        let producer: Arc<dyn Producer> = fake.clone();
        process_row(
            &producer,
            &row("invoice.issued", json!({"invoice_id": "inv-7"})),
            3,
        )
        .await;
        let sent = fake.sent_messages();
        assert_eq!(sent[0].key, "inv-7");
    }
}
