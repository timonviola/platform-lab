//! Canonical event envelope, per `docs/contracts.md`.
//!
//! The envelope shape is frozen and owned by event-backbone. The `payload` field is
//! owned by erp-core's `outbox_events.payload_json` column and is passed through almost
//! verbatim (see `routing.rs` for the one field event-backbone reads out of it: the
//! `<prefix>_id` used as the Kafka partition key).

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Envelope/schema version. Breaking changes bump this and the topic suffix (`.v2`).
pub const ENVELOPE_VERSION: u32 = 1;

/// Fixed `source` value for every envelope produced by this poller.
pub const SOURCE: &str = "erp-core";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Envelope {
    /// Delivery-level idempotency key. Derived deterministically from the outbox
    /// row id by the relay (see [`event_id_for_outbox_row`]), so a republished row
    /// carries the same `event_id` and consumers can dedupe on it.
    pub event_id: Uuid,
    /// Dotted event name, e.g. `order.created`, `invoice.issued`, `shipment.dispatched`.
    pub event_type: String,
    /// Envelope/schema version, always `1` for this version of the contract.
    pub version: u32,
    /// Publish-time timestamp (UTC).
    pub occurred_at: DateTime<Utc>,
    /// Correlates a business flow across hops. The relay sets it to the W3C trace
    /// id of the publish span (same 128 bits, UUID notation), so stripping the
    /// hyphens gives the trace to look up in Tempo. Without an active trace it is
    /// reused from `payload.trace_id` if present, otherwise freshly generated.
    pub trace_id: Uuid,
    /// Always `"erp-core"` for events produced by this poller.
    pub source: String,
    /// event_type-specific body, owned by erp-core, passed through near-verbatim.
    pub payload: serde_json::Value,
}

/// Namespace for UUIDv5 event ids derived from non-UUID outbox primary keys.
const OUTBOX_EVENT_ID_NAMESPACE: Uuid = Uuid::from_u128(0x6f1c_2b7e_9a43_4d0e_b5a1_3c8e_02d4_7f91);

/// Maps an outbox row id to a stable `event_id`: the id itself when it is a UUID
/// (erp-core's case), otherwise a UUIDv5 of its JSON representation. Every
/// publish of the same row therefore yields the same `event_id`.
pub fn event_id_for_outbox_row(row_id: &serde_json::Value) -> Uuid {
    if let Some(parsed) = row_id.as_str().and_then(|s| Uuid::parse_str(s).ok()) {
        return parsed;
    }
    Uuid::new_v5(&OUTBOX_EVENT_ID_NAMESPACE, row_id.to_string().as_bytes())
}

impl Envelope {
    /// Builds a canonical envelope from a raw outbox row's `event_type` and
    /// `payload_json`. Generates a random `event_id` (the relay overrides it with
    /// [`event_id_for_outbox_row`]); reuses `payload_json.trace_id`
    /// if present (and a valid UUID string), otherwise generates a fresh `trace_id`.
    pub fn new(event_type: impl Into<String>, payload: serde_json::Value) -> Self {
        let trace_id = payload
            .get("trace_id")
            .and_then(|v| v.as_str())
            .and_then(|s| Uuid::parse_str(s).ok())
            .unwrap_or_else(Uuid::new_v4);

        Self {
            event_id: Uuid::new_v4(),
            event_type: event_type.into(),
            version: ENVELOPE_VERSION,
            occurred_at: Utc::now(),
            trace_id,
            source: SOURCE.to_string(),
            payload,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum EnvelopeError {
    #[error("envelope payload is missing required field `{0}`")]
    MissingField(String),
}

/// Validates the loose structural rules this demo enforces beyond JSON Schema:
/// `event_type` must be non-empty, `version` must equal [`ENVELOPE_VERSION`], and
/// `source` must equal [`SOURCE`]. The deep per-topic payload shape is intentionally
/// NOT validated here (schema-tolerant by design — see module docs).
pub fn validate(envelope: &Envelope) -> Result<(), EnvelopeError> {
    if envelope.event_type.is_empty() {
        return Err(EnvelopeError::MissingField("event_type".into()));
    }
    if envelope.version != ENVELOPE_VERSION {
        return Err(EnvelopeError::MissingField("version".into()));
    }
    if envelope.source != SOURCE {
        return Err(EnvelopeError::MissingField("source".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn new_generates_fresh_event_id_and_trace_id_when_absent() {
        let env = Envelope::new("order.created", json!({"order_id": "o-1"}));
        assert_eq!(env.version, ENVELOPE_VERSION);
        assert_eq!(env.source, SOURCE);
        assert_eq!(env.event_type, "order.created");
        // trace_id is freshly generated, i.e. a valid non-nil UUID.
        assert_ne!(env.trace_id, Uuid::nil());
    }

    #[test]
    fn new_reuses_trace_id_from_payload_when_present() {
        let tid = Uuid::new_v4();
        let env = Envelope::new(
            "order.created",
            json!({"order_id": "o-1", "trace_id": tid.to_string()}),
        );
        assert_eq!(env.trace_id, tid);
    }

    #[test]
    fn two_envelopes_for_same_payload_get_distinct_event_ids() {
        let payload = json!({"order_id": "o-1"});
        let a = Envelope::new("order.created", payload.clone());
        let b = Envelope::new("order.created", payload);
        assert_ne!(a.event_id, b.event_id);
    }

    #[test]
    fn validate_rejects_empty_event_type() {
        let mut env = Envelope::new("order.created", json!({}));
        env.event_type = String::new();
        assert!(validate(&env).is_err());
    }

    #[test]
    fn validate_accepts_well_formed_envelope() {
        let env = Envelope::new("invoice.issued", json!({"invoice_id": "i-1"}));
        assert!(validate(&env).is_ok());
    }

    #[test]
    fn serializes_with_expected_field_names() {
        let env = Envelope::new("order.created", json!({"order_id": "o-1"}));
        let v = serde_json::to_value(&env).unwrap();
        for field in [
            "event_id",
            "event_type",
            "version",
            "occurred_at",
            "trace_id",
            "source",
            "payload",
        ] {
            assert!(v.get(field).is_some(), "missing field {field}");
        }
    }
}
