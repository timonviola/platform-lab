//! Schema-evolution demo: builds two `order.created` envelopes — one with the
//! original payload shape, one with a new OPTIONAL `priority` field added (already
//! reflected as optional in `schemas/erp.orders.v1.json`) — and runs both through a
//! frozen "old consumer" function that was never updated to know about `priority`.
//! It processes both identically, proving additive-only evolution is backward
//! compatible, per `docs/contracts.md`:
//! "Additive-only schema evolution... within version 1. Breaking changes bump
//! `version` and get a new topic suffix."
//!
//! ```bash
//! cargo run --bin schema-evolution-demo
//! ```

use event_backbone::envelope::Envelope;
use serde::Deserialize;
use serde_json::json;

/// The "old consumer" shape: a struct frozen at the ORIGINAL field set, before
/// `priority` existed. Because `serde` ignores unknown fields by default, deserializing
/// a NEW-shape payload into this old struct silently drops `priority` and still
/// succeeds — the heart of the additive-only-evolution guarantee.
#[derive(Debug, Deserialize)]
struct OldOrderPayload {
    order_id: String,
    customer_id: String,
    status: String,
    total_amount: f64,
}

/// Frozen "old consumer" logic: never touches `priority`, works identically whether
/// or not the field is present.
fn old_consumer_handle(envelope: &Envelope) -> String {
    let payload: OldOrderPayload = serde_json::from_value(envelope.payload.clone())
        .expect("old consumer can still parse the payload");
    format!(
        "order {} for customer {} is {} (total {})",
        payload.order_id, payload.customer_id, payload.status, payload.total_amount
    )
}

fn main() {
    tracing_subscriber::fmt().init();

    let original = Envelope::new(
        "order.created",
        json!({
            "order_id": "ord-100",
            "customer_id": "cust-1",
            "status": "created",
            "total_amount": 199.99,
            "currency": "EUR",
        }),
    );

    let evolved = Envelope::new(
        "order.created",
        json!({
            "order_id": "ord-101",
            "customer_id": "cust-2",
            "status": "created",
            "total_amount": 299.99,
            "currency": "EUR",
            "priority": "high", // NEW optional field, additive-only
        }),
    );

    let old_result = old_consumer_handle(&original);
    let new_result = old_consumer_handle(&evolved);

    println!("old consumer on ORIGINAL payload -> {old_result}");
    println!("old consumer on EVOLVED payload  -> {new_result}");
    println!(
        "\nBoth processed successfully with the same frozen struct/logic: the old \
         consumer never needed to know `priority` was added. This is what additive-only \
         schema evolution within version 1 buys us (see docs/contracts.md)."
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn old_consumer_handles_original_payload() {
        let env = Envelope::new(
            "order.created",
            json!({"order_id": "o-1", "customer_id": "c-1", "status": "created", "total_amount": 10.0}),
        );
        assert_eq!(
            old_consumer_handle(&env),
            "order o-1 for customer c-1 is created (total 10)"
        );
    }

    #[test]
    fn old_consumer_handles_evolved_payload_with_new_optional_field_identically() {
        let env = Envelope::new(
            "order.created",
            json!({
                "order_id": "o-1", "customer_id": "c-1", "status": "created",
                "total_amount": 10.0, "priority": "high"
            }),
        );
        // Same output shape/logic as the no-priority case: the extra field is simply
        // ignored by the frozen old-consumer struct.
        assert_eq!(
            old_consumer_handle(&env),
            "order o-1 for customer c-1 is created (total 10)"
        );
    }
}
