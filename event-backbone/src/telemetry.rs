//! OpenTelemetry wiring: provider setup from the standard `OTEL_*` environment,
//! relay metric instruments, and W3C trace-context propagation across the outbox.
//!
//! Without `OTEL_EXPORTER_OTLP_ENDPOINT` no provider is installed: the global
//! tracer and meter stay no-op and only the fmt log layer runs, so tests and local
//! runs need no collector.

use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter};
use opentelemetry::propagation::TextMapPropagator;
use opentelemetry::trace::TraceContextExt;
use opentelemetry::{global, Context};
use opentelemetry_sdk::metrics::SdkMeterProvider;
use opentelemetry_sdk::propagation::{BaggagePropagator, TraceContextPropagator};
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_sdk::Resource;
use std::collections::HashMap;
use std::sync::OnceLock;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

pub const SERVICE_NAME: &str = "event-backbone";
const INSTRUMENTATION_SCOPE: &str = "event-backbone";

/// Kafka header names carrying the W3C trace context.
pub const TRACEPARENT: &str = "traceparent";
pub const TRACESTATE: &str = "tracestate";

/// Owns the SDK providers so `shutdown` can flush the last span batch and metric
/// export before the process exits. Empty when telemetry is disabled.
#[derive(Default)]
pub struct Telemetry {
    tracer_provider: Option<SdkTracerProvider>,
    meter_provider: Option<SdkMeterProvider>,
}

/// Installs the tracing subscriber and, when an OTLP endpoint is configured, the
/// OTLP/HTTP trace and metric pipelines.
///
/// One global `EnvFilter` gates both the fmt and the OpenTelemetry layer:
/// per-layer filters on the OpenTelemetry layer dropped the publish span in the
/// relay binary. `RUST_LOG` therefore also decides which spans are exported; it
/// defaults to `info` so the publish spans are on unless explicitly filtered out.
pub fn init() -> anyhow::Result<Telemetry> {
    let filter = tracing_subscriber::EnvFilter::builder()
        .with_default_directive(tracing::level_filters::LevelFilter::INFO.into())
        .from_env_lossy();
    let fmt_layer = tracing_subscriber::fmt::layer();

    let endpoint_set = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .map(|v| !v.trim().is_empty())
        .unwrap_or(false);
    if !endpoint_set {
        tracing_subscriber::registry()
            .with(filter)
            .with(fmt_layer)
            .init();
        return Ok(Telemetry::default());
    }

    // The exporters' own HTTP stack must not produce spans, or every export would
    // generate telemetry for the next one.
    let mut filter = filter;
    for directive in ["hyper=warn", "hyper_util=warn", "h2=warn", "reqwest=warn"] {
        filter = filter.add_directive(directive.parse()?);
    }

    global::set_text_map_propagator(opentelemetry::propagation::TextMapCompositePropagator::new(
        vec![
            Box::new(TraceContextPropagator::new()),
            Box::new(BaggagePropagator::new()),
        ],
    ));

    // The default resource reads OTEL_SERVICE_NAME and OTEL_RESOURCE_ATTRIBUTES;
    // the service name is only defaulted when the environment does not set one.
    let mut resource = Resource::builder();
    if std::env::var("OTEL_SERVICE_NAME").is_err() {
        resource = resource.with_service_name(SERVICE_NAME);
    }
    let resource = resource.build();

    // The OTLP exporters read the endpoint, headers and timeout from OTEL_* env and
    // run on the SDK's own background threads (blocking reqwest client), so export
    // never competes with the poll loop on the tokio runtime.
    let span_exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .build()?;
    let tracer_provider = SdkTracerProvider::builder()
        .with_batch_exporter(span_exporter)
        .with_resource(resource.clone())
        .build();

    // PeriodicReader honours OTEL_METRIC_EXPORT_INTERVAL.
    let metric_exporter = opentelemetry_otlp::MetricExporter::builder()
        .with_http()
        .build()?;
    let meter_provider = SdkMeterProvider::builder()
        .with_periodic_exporter(metric_exporter)
        .with_resource(resource)
        .build();

    global::set_tracer_provider(tracer_provider.clone());
    global::set_meter_provider(meter_provider.clone());

    let otel_layer = tracing_opentelemetry::layer().with_tracer(
        opentelemetry::trace::TracerProvider::tracer(&tracer_provider, INSTRUMENTATION_SCOPE),
    );
    tracing_subscriber::registry()
        .with(filter)
        .with(fmt_layer)
        .with(otel_layer)
        .init();

    Ok(Telemetry {
        tracer_provider: Some(tracer_provider),
        meter_provider: Some(meter_provider),
    })
}

impl Telemetry {
    /// Flushes and shuts down both providers. Blocks on the exporters' final HTTP
    /// round trip, so call it off the async runtime (`spawn_blocking`).
    pub fn shutdown(self) {
        if let Some(tp) = self.tracer_provider {
            if let Err(e) = tp.shutdown() {
                eprintln!("tracer provider shutdown failed: {e}");
            }
        }
        if let Some(mp) = self.meter_provider {
            if let Err(e) = mp.shutdown() {
                eprintln!("meter provider shutdown failed: {e}");
            }
        }
    }
}

/// Relay metric instruments, created on first use from the global meter. `init`
/// runs before the first poll, so the instruments bind to the real provider when
/// one is configured and stay no-op otherwise.
/// Bucket boundaries in seconds (OTel semconv duration buckets). The SDK default
/// boundaries assume milliseconds and would put every publish in the first bucket.
const DURATION_BUCKETS_S: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0,
];

pub struct RelayMetrics {
    pub published: Counter<u64>,
    pub dead_lettered: Counter<u64>,
    pub retries: Counter<u64>,
    pub publish_duration: Histogram<f64>,
    pub poll_duration: Histogram<f64>,
    pub pending: Gauge<u64>,
    pub oldest_pending_age: Gauge<f64>,
    pub broker_unavailable: Counter<u64>,
}

impl RelayMetrics {
    fn new(meter: &Meter) -> Self {
        Self {
            published: meter
                .u64_counter("outbox.events.published")
                .with_description("Outbox events published to their home topic")
                .build(),
            dead_lettered: meter
                .u64_counter("outbox.events.dead_lettered")
                .with_description("Outbox events routed to the DLQ")
                .build(),
            retries: meter
                .u64_counter("outbox.publish.retries")
                .with_description("Publish attempts retried after a broker error")
                .build(),
            publish_duration: meter
                .f64_histogram("outbox.publish.duration")
                .with_unit("s")
                .with_description("Duration of a single Kafka produce call")
                .with_boundaries(DURATION_BUCKETS_S.to_vec())
                .build(),
            poll_duration: meter
                .f64_histogram("outbox.poll.duration")
                .with_unit("s")
                .with_description("Duration of one poll cycle (select, publish, mark)")
                .with_boundaries(DURATION_BUCKETS_S.to_vec())
                .build(),
            pending: meter
                .u64_gauge("outbox.events.pending")
                .with_description("Outbox rows with published_at IS NULL")
                .build(),
            oldest_pending_age: meter
                .f64_gauge("outbox.oldest_pending.age")
                .with_unit("s")
                .with_description("Age of the oldest unpublished outbox row")
                .build(),
            broker_unavailable: meter
                .u64_counter("outbox.broker_unavailable")
                .with_description("Rows left pending because topic and DLQ publish both failed")
                .build(),
        }
    }
}

pub fn metrics() -> &'static RelayMetrics {
    static METRICS: OnceLock<RelayMetrics> = OnceLock::new();
    METRICS.get_or_init(|| RelayMetrics::new(&global::meter(INSTRUMENTATION_SCOPE)))
}

/// Parent context from an outbox row's `traceparent` column. NULL, empty or
/// malformed values yield an empty context, so the publish span starts a new trace.
pub fn extract_traceparent(traceparent: Option<&str>) -> Context {
    let mut carrier = HashMap::new();
    if let Some(tp) = traceparent.map(str::trim).filter(|tp| !tp.is_empty()) {
        carrier.insert(TRACEPARENT.to_string(), tp.to_string());
    }
    TraceContextPropagator::new().extract(&carrier)
}

/// W3C trace-context headers for `cx`, ready to attach to a Kafka record. Empty when
/// `cx` carries no valid span context.
pub fn inject_headers(cx: &Context) -> Vec<(String, String)> {
    if !cx.span().span_context().is_valid() {
        return Vec::new();
    }
    let mut carrier: HashMap<String, String> = HashMap::new();
    TraceContextPropagator::new().inject_context(cx, &mut carrier);
    let mut headers: Vec<(String, String)> = carrier
        .into_iter()
        .filter(|(k, v)| k != TRACESTATE || !v.is_empty())
        .collect();
    headers.sort();
    headers
}
