//! Dead-letter message shape, per `schemas/erp.dlq.v1.json` / `docs/contracts.md`.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DlqMessage {
    pub error_message: String,
    pub original_topic: String,
    pub failed_at: DateTime<Utc>,
    pub retry_count: u32,
    pub outbox_event_id: Value,
    pub original_event_type: Option<String>,
    /// Best-effort copy of the envelope that failed to publish, if one could be built.
    pub original_envelope: Option<Value>,
}
