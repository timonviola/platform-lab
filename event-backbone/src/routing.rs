//! `event_type` -> Kafka topic routing, and partition-key derivation.
//!
//! Splits `event_type` on the first `.` and looks up the prefix in a small table. An
//! unknown prefix is non-retryable and routed straight to the DLQ by the poller
//! (retrying a routing decision that will never change is pointless).

use serde_json::Value;

pub const TOPIC_ORDERS: &str = "erp.orders.v1";
pub const TOPIC_INVOICES: &str = "erp.invoices.v1";
pub const TOPIC_SHIPMENTS: &str = "erp.shipments.v1";
pub const TOPIC_DLQ: &str = "erp.dlq.v1";

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("no topic mapping for event_type prefix `{0}`")]
pub struct UnroutableEventType(pub String);

/// Resolves the destination topic for a given `event_type`, e.g. `order.created` ->
/// `erp.orders.v1`. Returns [`UnroutableEventType`] for any prefix not in the table
/// (the DLQ topic itself is a destination-only sink, never a routing target).
pub fn topic_for_event_type(event_type: &str) -> Result<&'static str, UnroutableEventType> {
    let prefix = event_type.split('.').next().unwrap_or(event_type);
    match prefix {
        "order" => Ok(TOPIC_ORDERS),
        "invoice" => Ok(TOPIC_INVOICES),
        "shipment" => Ok(TOPIC_SHIPMENTS),
        _ => Err(UnroutableEventType(prefix.to_string())),
    }
}

/// Partition key = the entity id field named `<prefix>_id` inside the payload
/// (`order_id`, `invoice_id`, `shipment_id`), per contracts.md — preserves per-entity
/// ordering on each topic. Falls back to the event_id string if the payload doesn't
/// carry the expected id field (schema-tolerant: erp-core's payload shape isn't
/// strictly enforced), so publishing never hard-fails on a missing partition key.
pub fn partition_key(event_type: &str, payload: &Value, fallback: &str) -> String {
    let prefix = event_type.split('.').next().unwrap_or(event_type);
    let field = format!("{prefix}_id");
    payload
        .get(&field)
        .and_then(|v| {
            v.as_str()
                .map(|s| s.to_string())
                .or_else(|| Some(v.to_string()))
        })
        .unwrap_or_else(|| fallback.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn routes_known_prefixes() {
        assert_eq!(topic_for_event_type("order.created").unwrap(), TOPIC_ORDERS);
        assert_eq!(topic_for_event_type("order.updated").unwrap(), TOPIC_ORDERS);
        assert_eq!(
            topic_for_event_type("invoice.issued").unwrap(),
            TOPIC_INVOICES
        );
        assert_eq!(
            topic_for_event_type("invoice.paid").unwrap(),
            TOPIC_INVOICES
        );
        assert_eq!(
            topic_for_event_type("shipment.dispatched").unwrap(),
            TOPIC_SHIPMENTS
        );
        assert_eq!(
            topic_for_event_type("shipment.delivered").unwrap(),
            TOPIC_SHIPMENTS
        );
    }

    #[test]
    fn unknown_prefix_is_unroutable() {
        let err = topic_for_event_type("customer.created").unwrap_err();
        assert_eq!(err, UnroutableEventType("customer".to_string()));
    }

    #[test]
    fn partition_key_reads_prefixed_id_field() {
        let payload = json!({"order_id": "ord-42", "status": "created"});
        assert_eq!(
            partition_key("order.created", &payload, "fallback"),
            "ord-42"
        );
    }

    #[test]
    fn partition_key_falls_back_when_id_field_missing() {
        let payload = json!({"status": "created"});
        assert_eq!(
            partition_key("order.created", &payload, "fallback-id"),
            "fallback-id"
        );
    }
}
