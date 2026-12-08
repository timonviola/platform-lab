//! Producer abstraction. The `rdkafka`-backed implementation lives in
//! `rdkafka_producer.rs`; unit tests and the poller's own test suite use an in-memory
//! fake (see `tests/` and the `#[cfg(test)]` module below) so no live broker is needed.

use async_trait::async_trait;

#[derive(Debug, thiserror::Error)]
#[error("kafka publish failed: {0}")]
pub struct PublishError(pub String);

/// Minimal producer surface the poller depends on. Kept intentionally small so a fake
/// in-memory implementation is trivial to write for tests.
#[async_trait]
pub trait Producer: Send + Sync {
    /// Publishes `payload` (already-serialized JSON bytes) to `topic`, keyed by
    /// `key` for partitioning, with `headers` as Kafka record headers (W3C
    /// `traceparent`/`tracestate`). Returns the partition the message landed on, on
    /// success.
    async fn publish(
        &self,
        topic: &str,
        key: &str,
        payload: &[u8],
        headers: &[(String, String)],
    ) -> Result<i32, PublishError>;
}

#[cfg(test)]
pub mod fake {
    use super::*;
    use std::sync::Mutex;

    #[derive(Debug, Clone)]
    pub struct PublishedMessage {
        pub topic: String,
        pub key: String,
        pub payload: Vec<u8>,
        pub headers: Vec<(String, String)>,
    }

    impl PublishedMessage {
        pub fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.as_str())
        }
    }

    /// In-memory fake producer. `fail_topics` lets tests force publish failures for a
    /// specific topic (to exercise retry/DLQ behavior) for the first `fail_n` calls to
    /// that topic, then succeeds.
    #[derive(Default)]
    pub struct FakeProducer {
        pub sent: Mutex<Vec<PublishedMessage>>,
        pub fail_always_topics: Mutex<Vec<String>>,
    }

    impl FakeProducer {
        pub fn new() -> Self {
            Self::default()
        }

        pub fn always_fail(&self, topic: &str) {
            self.fail_always_topics
                .lock()
                .unwrap()
                .push(topic.to_string());
        }

        pub fn sent_messages(&self) -> Vec<PublishedMessage> {
            self.sent.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl Producer for FakeProducer {
        async fn publish(
            &self,
            topic: &str,
            key: &str,
            payload: &[u8],
            headers: &[(String, String)],
        ) -> Result<i32, PublishError> {
            if self
                .fail_always_topics
                .lock()
                .unwrap()
                .iter()
                .any(|t| t == topic)
            {
                return Err(PublishError(format!("simulated failure for topic {topic}")));
            }
            self.sent.lock().unwrap().push(PublishedMessage {
                topic: topic.to_string(),
                key: key.to_string(),
                payload: payload.to_vec(),
                headers: headers.to_vec(),
            });
            Ok(0)
        }
    }
}
