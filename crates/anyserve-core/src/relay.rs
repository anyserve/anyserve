//! Bounded event-relay primitives used by future Gateway adapters.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use crate::runtime::api::ExecutionEvent;
use prost::Message;
use serde_json;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelayReadError {
    CursorExpired { oldest: u64 },
}

pub trait EventRelay: Send + Sync {
    fn publish(&self, key: &str, event: ExecutionEvent);
    fn read_after(
        &self,
        key: &str,
        after_sequence: u64,
    ) -> Result<Vec<ExecutionEvent>, RelayReadError>;
}

#[derive(Default)]
pub struct NoopRelay;

impl EventRelay for NoopRelay {
    fn publish(&self, _key: &str, _event: ExecutionEvent) {}

    fn read_after(
        &self,
        _key: &str,
        _after_sequence: u64,
    ) -> Result<Vec<ExecutionEvent>, RelayReadError> {
        Ok(Vec::new())
    }
}

/// Redis Streams adapter. It is intentionally async and remains an optional
/// integration layer around the synchronous `EventRelay` contract.
pub struct RedisRelay {
    client: redis::Client,
    prefix: String,
    max_events_per_key: usize,
}

/// NATS Core publisher. Persistent replay remains a JetStream/Gateway policy
/// layered above this publisher, so a broker outage stays soft-state only.
pub struct NatsRelay {
    client: async_nats::Client,
    subject_prefix: String,
}

/// JetStream-backed NATS adapter. The stream is bounded per subject so a
/// relay outage or slow consumer cannot become an unbounded scheduler queue.
pub struct NatsJetStreamRelay {
    context: async_nats::jetstream::Context,
    subject_prefix: String,
}

impl NatsJetStreamRelay {
    pub async fn connect(
        url: &str,
        stream_name: impl Into<String>,
        subject_prefix: impl Into<String>,
        max_events_per_subject: i64,
    ) -> anyhow::Result<Self> {
        let client = async_nats::connect(url).await?;
        let context = async_nats::jetstream::new(client);
        let stream_name = stream_name.into();
        let subject_prefix = subject_prefix.into();
        context
            .create_stream(async_nats::jetstream::stream::Config {
                name: stream_name,
                subjects: vec![format!("{}.event.>", subject_prefix)],
                max_messages_per_subject: max_events_per_subject.max(1),
                ..Default::default()
            })
            .await?;
        Ok(Self {
            context,
            subject_prefix,
        })
    }

    pub async fn publish(&self, key: &str, event: &ExecutionEvent) -> anyhow::Result<()> {
        let subject = format!("{}.event.{}", self.subject_prefix, key);
        let payload = serde_json::to_vec(event)?;
        self.context.publish(subject, payload.into()).await?.await?;
        Ok(())
    }
}

impl NatsRelay {
    pub async fn connect(url: &str, subject_prefix: impl Into<String>) -> anyhow::Result<Self> {
        Ok(Self {
            client: async_nats::connect(url).await?,
            subject_prefix: subject_prefix.into(),
        })
    }

    pub async fn publish(&self, key: &str, event: &ExecutionEvent) -> anyhow::Result<()> {
        let subject = format!("{}.event.{}", self.subject_prefix, key);
        let payload = serde_json::to_vec(event)?;
        self.client.publish(subject, payload.into()).await?;
        Ok(())
    }

    pub async fn flush(&self) -> anyhow::Result<()> {
        self.client.flush().await?;
        Ok(())
    }
}

impl RedisRelay {
    pub fn open(
        url: &str,
        prefix: impl Into<String>,
        max_events_per_key: usize,
    ) -> redis::RedisResult<Self> {
        Ok(Self {
            client: redis::Client::open(url)?,
            prefix: prefix.into(),
            max_events_per_key: max_events_per_key.max(1),
        })
    }

    fn stream_key(&self, key: &str) -> String {
        format!("{}:{key}", self.prefix)
    }

    fn lock_key(&self, key: &str) -> String {
        format!("{}:lock:{key}", self.prefix)
    }

    pub async fn try_acquire_lock(
        &self,
        key: &str,
        ttl_ms: u64,
    ) -> redis::RedisResult<Option<String>> {
        let token = uuid::Uuid::new_v4().to_string();
        let mut connection = self.client.get_multiplexed_async_connection().await?;
        let result: Option<String> = redis::cmd("SET")
            .arg(self.lock_key(key))
            .arg(&token)
            .arg("NX")
            .arg("PX")
            .arg(ttl_ms)
            .query_async(&mut connection)
            .await?;
        Ok(result.map(|_| token))
    }

    pub async fn release_lock(&self, key: &str, token: &str) -> redis::RedisResult<()> {
        let mut connection = self.client.get_multiplexed_async_connection().await?;
        redis::cmd("EVAL")
            .arg("if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end")
            .arg(1)
            .arg(self.lock_key(key))
            .arg(token)
            .query_async::<i64>(&mut connection)
            .await?;
        Ok(())
    }

    pub async fn publish(&self, key: &str, event: &ExecutionEvent) -> redis::RedisResult<()> {
        let mut connection = self.client.get_multiplexed_async_connection().await?;
        let payload = serde_json::to_vec(event).map_err(|error| {
            redis::RedisError::from((
                redis::ErrorKind::UnexpectedReturnType,
                "serialize Anyserve event",
                error.to_string(),
            ))
        })?;
        redis::cmd("XADD")
            .arg(self.stream_key(key))
            .arg("MAXLEN")
            .arg("~")
            .arg(self.max_events_per_key)
            .arg("*")
            .arg("sequence")
            .arg(event.sequence)
            .arg("payload")
            .arg(payload)
            .query_async::<()>(&mut connection)
            .await
    }

    pub async fn publish_proto(
        &self,
        key: &str,
        event: &anyserve_proto::v2::ExecutionEvent,
    ) -> redis::RedisResult<()> {
        let mut connection = self.client.get_multiplexed_async_connection().await?;
        redis::cmd("XADD")
            .arg(self.stream_key(key))
            .arg("MAXLEN")
            .arg("~")
            .arg(self.max_events_per_key)
            .arg("*")
            .arg("sequence")
            .arg(event.sequence)
            .arg("payload")
            .arg(event.encode_to_vec())
            .query_async::<()>(&mut connection)
            .await
    }

    pub async fn read_proto_after(
        &self,
        key: &str,
        after_sequence: u64,
    ) -> redis::RedisResult<Result<Vec<anyserve_proto::v2::ExecutionEvent>, RelayReadError>> {
        let mut connection = self.client.get_multiplexed_async_connection().await?;
        let entries: Vec<(String, Vec<(String, redis::Value)>)> = redis::cmd("XRANGE")
            .arg(self.stream_key(key))
            .arg("-")
            .arg("+")
            .query_async(&mut connection)
            .await?;
        let mut events = Vec::new();
        for (_id, fields) in entries {
            let mut sequence = None;
            let mut payload = None;
            for (field, value) in fields {
                if field == "sequence" {
                    sequence = redis::from_redis_value::<u64>(value).ok();
                } else if field == "payload" {
                    payload = redis::from_redis_value::<Vec<u8>>(value).ok();
                }
            }
            if let (Some(sequence), Some(payload)) = (sequence, payload)
                && sequence > after_sequence
            {
                events.push(
                    anyserve_proto::v2::ExecutionEvent::decode(payload.as_slice()).map_err(
                        |error| {
                            redis::RedisError::from((
                                redis::ErrorKind::UnexpectedReturnType,
                                "invalid protobuf event payload",
                                error.to_string(),
                            ))
                        },
                    )?,
                );
            }
        }
        if after_sequence > 0
            && events
                .first()
                .is_some_and(|event| event.sequence > after_sequence.saturating_add(1))
        {
            return Ok(Err(RelayReadError::CursorExpired {
                oldest: events[0].sequence,
            }));
        }
        Ok(Ok(events))
    }

    pub async fn read_after(
        &self,
        key: &str,
        after_sequence: u64,
    ) -> redis::RedisResult<Result<Vec<ExecutionEvent>, RelayReadError>> {
        let mut connection = self.client.get_multiplexed_async_connection().await?;
        let entries: Vec<(String, Vec<(String, redis::Value)>)> = redis::cmd("XRANGE")
            .arg(self.stream_key(key))
            .arg("-")
            .arg("+")
            .query_async(&mut connection)
            .await?;
        let mut events: Vec<ExecutionEvent> = Vec::new();
        for (_id, fields) in entries {
            let mut sequence = None;
            let mut payload = None;
            for (field, value) in fields {
                if field == "sequence" {
                    sequence = redis::from_redis_value::<u64>(value).ok();
                } else if field == "payload" {
                    payload = redis::from_redis_value::<Vec<u8>>(value).ok();
                }
            }
            if let (Some(sequence), Some(payload)) = (sequence, payload) {
                if sequence > after_sequence {
                    events.push(serde_json::from_slice(payload.as_slice()).map_err(|error| {
                        redis::RedisError::from((
                            redis::ErrorKind::UnexpectedReturnType,
                            "invalid Anyserve event payload",
                            error.to_string(),
                        ))
                    })?);
                }
            }
        }
        if after_sequence > 0
            && events
                .first()
                .is_some_and(|event| event.sequence > after_sequence.saturating_add(1))
        {
            return Ok(Err(RelayReadError::CursorExpired {
                oldest: events[0].sequence,
            }));
        }
        Ok(Ok(events))
    }
}

#[derive(Clone)]
pub struct InMemoryRelay {
    inner: Arc<Mutex<RelayState>>,
    max_events_per_key: usize,
}

#[derive(Default)]
struct RelayState {
    streams: HashMap<String, VecDeque<ExecutionEvent>>,
}

impl InMemoryRelay {
    pub fn new(max_events_per_key: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(RelayState::default())),
            max_events_per_key: max_events_per_key.max(1),
        }
    }
}

impl EventRelay for InMemoryRelay {
    fn publish(&self, key: &str, event: ExecutionEvent) {
        let mut state = self.inner.lock().expect("relay state poisoned");
        let stream = state.streams.entry(key.to_owned()).or_default();
        stream.push_back(event);
        while stream.len() > self.max_events_per_key {
            stream.pop_front();
        }
    }

    fn read_after(
        &self,
        key: &str,
        after_sequence: u64,
    ) -> Result<Vec<ExecutionEvent>, RelayReadError> {
        let state = self.inner.lock().expect("relay state poisoned");
        let Some(stream) = state.streams.get(key) else {
            return Ok(Vec::new());
        };
        let Some(first) = stream.front() else {
            return Ok(Vec::new());
        };
        if after_sequence > 0 && after_sequence.saturating_add(1) < first.sequence {
            return Err(RelayReadError::CursorExpired {
                oldest: first.sequence,
            });
        }
        Ok(stream
            .iter()
            .filter(|event| event.sequence > after_sequence)
            .cloned()
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::api::{EventKind, ExecutionEvent};

    fn event(sequence: u64) -> ExecutionEvent {
        ExecutionEvent {
            job_id: "job".into(),
            sequence,
            attempt_id: Some("attempt".into()),
            at_ms: sequence,
            kind: EventKind::Accepted,
        }
    }

    #[test]
    fn bounded_relay_reports_cursor_expiry_without_silent_gaps() {
        let relay = InMemoryRelay::new(2);
        relay.publish("job", event(1));
        relay.publish("job", event(2));
        relay.publish("job", event(3));
        relay.publish("job", event(4));
        assert_eq!(relay.read_after("job", 0).unwrap()[0].sequence, 3);
        assert_eq!(
            relay.read_after("job", 1),
            Err(RelayReadError::CursorExpired { oldest: 3 })
        );
        assert_eq!(relay.read_after("job", 3).unwrap()[0].sequence, 4);
    }

    #[test]
    fn noop_relay_is_a_safe_default() {
        let relay = NoopRelay;
        relay.publish("job", event(1));
        assert!(relay.read_after("job", 0).unwrap().is_empty());
    }

    #[tokio::test]
    #[ignore = "requires ANYSERVE_TEST_REDIS_URL"]
    async fn redis_stream_adapter_round_trips_bounded_events() {
        let url = std::env::var("ANYSERVE_TEST_REDIS_URL").unwrap();
        let relay = RedisRelay::open(&url, "anyserve-test", 4).unwrap();
        relay.publish("job", &event(1)).await.unwrap();
        relay.publish("job", &event(2)).await.unwrap();
        let events = relay.read_after("job", 0).await.unwrap().unwrap();
        assert!(events.iter().any(|event| event.sequence == 2));
        let first = relay.try_acquire_lock("job", 10_000).await.unwrap();
        assert!(first.is_some());
        let second = relay.try_acquire_lock("job", 10_000).await.unwrap();
        assert!(second.is_none());
        relay
            .release_lock("job", first.as_deref().unwrap())
            .await
            .unwrap();
        assert!(
            relay
                .try_acquire_lock("job", 10_000)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    #[ignore = "requires ANYSERVE_TEST_NATS_URL"]
    async fn nats_jetstream_adapter_confirms_publish() {
        let url = std::env::var("ANYSERVE_TEST_NATS_URL").unwrap();
        let relay = NatsJetStreamRelay::connect(url.as_str(), "ANYTEST", "anyserve", 16)
            .await
            .unwrap();
        relay.publish("job", &event(1)).await.unwrap();
    }
}
