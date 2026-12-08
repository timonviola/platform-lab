//! `rdkafka`-backed producer implementation. Thin adapter over
//! `rdkafka::producer::FutureProducer` satisfying the [`crate::producer::Producer`]
//! trait so the poller doesn't depend on `rdkafka` types directly.

use crate::producer::{Producer, PublishError};
use async_trait::async_trait;
use rdkafka::config::ClientConfig;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use std::time::Duration;

pub struct RdKafkaProducer {
    inner: FutureProducer,
}

impl RdKafkaProducer {
    pub fn new(bootstrap_servers: &str) -> Result<Self, rdkafka::error::KafkaError> {
        let inner: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("message.timeout.ms", "10000")
            .create()?;
        Ok(Self { inner })
    }
}

#[async_trait]
impl Producer for RdKafkaProducer {
    async fn publish(
        &self,
        topic: &str,
        key: &str,
        payload: &[u8],
        headers: &[(String, String)],
    ) -> Result<i32, PublishError> {
        let mut record = FutureRecord::to(topic).key(key).payload(payload);
        if !headers.is_empty() {
            let owned = headers.iter().fold(
                OwnedHeaders::new_with_capacity(headers.len()),
                |h, (k, v)| {
                    h.insert(Header {
                        key: k,
                        value: Some(v.as_bytes()),
                    })
                },
            );
            record = record.headers(owned);
        }
        match self
            .inner
            .send(record, Timeout::After(Duration::from_secs(10)))
            .await
        {
            Ok((_partition, _offset)) => Ok(_partition),
            Err((e, _msg)) => Err(PublishError(e.to_string())),
        }
    }
}
