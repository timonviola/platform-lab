//! Best-effort Confluent-API-compatible schema registration against Redpanda's
//! embedded schema registry.
//!
//! Redpanda's schema registry speaks the Confluent Schema Registry REST API
//! (`POST /subjects/{subject}/versions`), so no separate registry deployment is
//! needed (see `docs/contracts.md`). Registration is best-effort (logs a warning and
//! continues on failure) rather than a hard startup dependency: on a kind cluster the
//! Redpanda pod may not be ready when the poller starts, and the binding contract is
//! the envelope/topic shape, which the poller enforces itself. Producer-side schema
//! enforcement is listed as a production gap in the README.

use serde_json::json;

#[derive(Debug, Clone)]
pub struct SchemaRegistryClient {
    base_url: String,
    http: reqwest::Client,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistrationOutcome {
    Registered,
    Failed,
}

impl SchemaRegistryClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            http: reqwest::Client::new(),
        }
    }

    /// Reads `SCHEMA_REGISTRY_URL` if set, else defaults to the in-cluster DNS name
    /// documented in `docs/contracts.md`.
    pub fn from_env() -> Self {
        let url = std::env::var("SCHEMA_REGISTRY_URL")
            .unwrap_or_else(|_| "http://redpanda.streaming.svc.cluster.local:8081".to_string());
        Self::new(url)
    }

    /// POSTs `schema_json` (a JSON Schema document, stringified) as the schema for
    /// `subject` (conventionally `<topic>-value`). Logs and returns
    /// [`RegistrationOutcome::Failed`] on any network/HTTP error instead of returning
    /// an `Err` — registration is intentionally non-fatal to startup.
    pub async fn register_schema(&self, subject: &str, schema_json: &str) -> RegistrationOutcome {
        let url = format!(
            "{}/subjects/{subject}/versions",
            self.base_url.trim_end_matches('/')
        );
        let body = json!({ "schemaType": "JSON", "schema": schema_json });
        match self.http.post(&url).json(&body).send().await {
            Ok(resp) if resp.status().is_success() => {
                tracing::info!(subject, "schema registered");
                RegistrationOutcome::Registered
            }
            Ok(resp) => {
                tracing::warn!(
                    subject,
                    status = %resp.status(),
                    "schema registration rejected by registry (best-effort, continuing)"
                );
                RegistrationOutcome::Failed
            }
            Err(e) => {
                tracing::warn!(subject, error = %e, "schema registration call failed (best-effort, continuing)");
                RegistrationOutcome::Failed
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn failed_registration_against_unreachable_host_does_not_panic() {
        // Port 0 / an invalid host is a stand-in for "no live registry in this test
        // run" — asserts the best-effort contract: no panic, no Err, just an outcome.
        let client = SchemaRegistryClient::new("http://127.0.0.1:1".to_string());
        let outcome = client.register_schema("erp.orders.v1-value", "{}").await;
        assert_eq!(outcome, RegistrationOutcome::Failed);
    }
}
