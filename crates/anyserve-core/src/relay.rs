//! Bounded event-relay primitives and Redis/NATS adapters for Gateway watch fanout.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::sync::Arc;

use ahash::AHashMap;
use parking_lot::Mutex;
use prost::Message;

use crate::runtime::api::ExecutionEvent;

const DEFAULT_MAX_STREAM_KEYS: usize = 4096;

struct BoundedCache<V> {
    entries: AHashMap<String, V>,
    order: VecDeque<String>,
    max_keys: usize,
}

impl<V> BoundedCache<V> {
    fn new(max_keys: usize) -> Self {
        Self {
            entries: AHashMap::new(),
            order: VecDeque::new(),
            max_keys: max_keys.max(1),
        }
    }

    fn get(&self, key: &str) -> Option<&V> {
        self.entries.get(key)
    }

    fn evict_if_full(&mut self) {
        while self.entries.len() >= self.max_keys {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }

    fn insert(&mut self, key: String, value: V) {
        if let Some(existing) = self.entries.get_mut(&key) {
            *existing = value;
            return;
        }
        self.evict_if_full();
        self.order.push_back(key.clone());
        self.entries.insert(key, value);
    }

    fn get_or_insert_default(&mut self, key: &str) -> &mut V
    where
        V: Default,
    {
        if !self.entries.contains_key(key) {
            self.evict_if_full();
            let owned = key.to_owned();
            self.order.push_back(owned.clone());
            self.entries.insert(owned, V::default());
        }
        self.entries.get_mut(key).expect("key inserted above")
    }
}

fn xrange_start_bound(last_id: Option<&str>) -> Cow<'_, str> {
    match last_id.map(str::trim) {
        Some(id) if !id.is_empty() && id != "0-0" => Cow::Owned(format!("({id}")),
        _ => Cow::Borrowed("-"),
    }
}

fn is_redis_connection_error(err: &redis::RedisError) -> bool {
    err.is_connection_dropped() || err.is_io_error() || err.is_connection_refusal()
}

fn decode_error(label: &'static str, error: impl ToString) -> redis::RedisError {
    redis::RedisError::from((
        redis::ErrorKind::UnexpectedReturnType,
        label,
        error.to_string(),
    ))
}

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

/// Async Redis Streams relay used by [`crate::gateway_service::GatewayService`].
pub struct RedisRelay {
    client: redis::Client,
    connection: tokio::sync::Mutex<(u64, Option<redis::aio::MultiplexedConnection>)>,
    prefix: String,
    max_events_per_key: usize,
    cursors: Mutex<BoundedCache<(u64, String)>>,
}

/// NATS Core publisher. Persistent replay remains a JetStream/Gateway policy
/// layered above this publisher, so a broker outage stays soft-state only.
pub struct NatsRelay {
    client: async_nats::Client,
    subject_prefix: String,
}

/// JetStream-backed NATS adapter bounded per subject so a relay outage or slow
/// consumer cannot become an unbounded scheduler queue.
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
        let context = async_nats::jetstream::new(async_nats::connect(url).await?);
        let subject_prefix = subject_prefix.into();
        context
            .create_stream(async_nats::jetstream::stream::Config {
                name: stream_name.into(),
                subjects: vec![format!("{subject_prefix}.event.>")],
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
        let subject = format!("{}.event.{key}", self.subject_prefix);
        self.context
            .publish(subject, serde_json::to_vec(event)?.into())
            .await?
            .await?;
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
        let subject = format!("{}.event.{key}", self.subject_prefix);
        self.client
            .publish(subject, serde_json::to_vec(event)?.into())
            .await?;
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
            connection: tokio::sync::Mutex::new((0, None)),
            prefix: prefix.into(),
            max_events_per_key: max_events_per_key.max(1),
            cursors: Mutex::new(BoundedCache::new(DEFAULT_MAX_STREAM_KEYS)),
        })
    }

    fn stream_key(&self, key: &str) -> String {
        format!("{}:{key}", self.prefix)
    }

    fn lock_key(&self, key: &str) -> String {
        format!("{}:lock:{key}", self.prefix)
    }

    async fn get_connection(&self) -> redis::RedisResult<(u64, redis::aio::MultiplexedConnection)> {
        let mut guard = self.connection.lock().await;
        if let Some(conn) = guard.1.as_ref() {
            return Ok((guard.0, conn.clone()));
        }
        let conn = self.client.get_multiplexed_async_connection().await?;
        guard.0 = guard.0.wrapping_add(1);
        guard.1 = Some(conn.clone());
        Ok((guard.0, conn))
    }

    async fn invalidate_connection(&self, generation: u64) {
        let mut guard = self.connection.lock().await;
        if guard.0 == generation {
            guard.1 = None;
        }
    }

    async fn query<T: redis::FromRedisValue>(&self, cmd: &redis::Cmd) -> redis::RedisResult<T> {
        let (generation, mut conn) = self.get_connection().await?;
        match cmd.query_async(&mut conn).await {
            Ok(value) => Ok(value),
            Err(err) if is_redis_connection_error(&err) => {
                self.invalidate_connection(generation).await;
                let (fresh_gen, mut fresh_conn) = self.get_connection().await?;
                let retry = cmd.query_async(&mut fresh_conn).await;
                if retry.as_ref().is_err_and(is_redis_connection_error) {
                    self.invalidate_connection(fresh_gen).await;
                }
                retry
            }
            Err(err) => Err(err),
        }
    }

    pub async fn try_acquire_lock(
        &self,
        key: &str,
        ttl_ms: u64,
    ) -> redis::RedisResult<Option<String>> {
        let token = uuid::Uuid::new_v4().to_string();
        let mut cmd = redis::cmd("SET");
        cmd.arg(self.lock_key(key))
            .arg(&token)
            .arg("NX")
            .arg("PX")
            .arg(ttl_ms);
        let result: Option<String> = self.query(&cmd).await?;
        Ok(result.map(|_| token))
    }

    pub async fn release_lock(&self, key: &str, token: &str) -> redis::RedisResult<()> {
        let mut cmd = redis::cmd("EVAL");
        cmd.arg("if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end")
            .arg(1)
            .arg(self.lock_key(key))
            .arg(token);
        let _: i64 = self.query(&cmd).await?;
        Ok(())
    }

    async fn publish_raw(
        &self,
        key: &str,
        sequence: u64,
        payload: &[u8],
    ) -> redis::RedisResult<()> {
        let mut cmd = redis::cmd("XADD");
        cmd.arg(self.stream_key(key))
            .arg("MAXLEN")
            .arg("~")
            .arg(self.max_events_per_key)
            .arg("*")
            .arg("sequence")
            .arg(sequence)
            .arg("payload")
            .arg(payload);
        self.query(&cmd).await
    }

    pub async fn publish(&self, key: &str, event: &ExecutionEvent) -> redis::RedisResult<()> {
        let payload = serde_json::to_vec(event)
            .map_err(|err| decode_error("failed to serialize Anyserve event", err))?;
        self.publish_raw(key, event.sequence, &payload).await
    }

    pub async fn publish_proto(
        &self,
        key: &str,
        event: &anyserve_proto::v2::ExecutionEvent,
    ) -> redis::RedisResult<()> {
        self.publish_raw(key, event.sequence, &event.encode_to_vec())
            .await
    }

    async fn read_after_with<T>(
        &self,
        key: &str,
        after_sequence: u64,
        decode: impl Fn(&[u8]) -> redis::RedisResult<T>,
    ) -> redis::RedisResult<Result<Vec<T>, RelayReadError>> {
        let stream_key = self.stream_key(key);
        let cached_id = (after_sequence > 0)
            .then(|| {
                self.cursors
                    .lock()
                    .get(&stream_key)
                    .filter(|(seq, _)| *seq == after_sequence)
                    .map(|(_, id)| id.clone())
            })
            .flatten();
        let start = xrange_start_bound(cached_id.as_deref());
        let mut cmd = redis::cmd("XRANGE");
        cmd.arg(&stream_key).arg(start.as_ref()).arg("+");
        let entries: Vec<(String, Vec<(String, redis::Value)>)> = self.query(&cmd).await?;

        let mut events = Vec::new();
        let mut first_sequence = None;
        let mut last_seen = None;
        for (id, fields) in entries {
            let (mut sequence, mut payload) = (None, None);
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
                first_sequence.get_or_insert(sequence);
                last_seen = Some((sequence, id));
                events.push(decode(payload.as_slice())?);
            }
        }
        if after_sequence > 0
            && let Some(oldest) = first_sequence
            && oldest > after_sequence.saturating_add(1)
        {
            return Ok(Err(RelayReadError::CursorExpired { oldest }));
        }
        if let Some(cursor) = last_seen {
            self.cursors.lock().insert(stream_key, cursor);
        }
        Ok(Ok(events))
    }

    pub async fn read_proto_after(
        &self,
        key: &str,
        after_sequence: u64,
    ) -> redis::RedisResult<Result<Vec<anyserve_proto::v2::ExecutionEvent>, RelayReadError>> {
        self.read_after_with(key, after_sequence, |payload| {
            anyserve_proto::v2::ExecutionEvent::decode(payload)
                .map_err(|err| decode_error("invalid protobuf event payload", err))
        })
        .await
    }

    pub async fn read_after(
        &self,
        key: &str,
        after_sequence: u64,
    ) -> redis::RedisResult<Result<Vec<ExecutionEvent>, RelayReadError>> {
        self.read_after_with(key, after_sequence, |payload| {
            serde_json::from_slice(payload)
                .map_err(|err| decode_error("invalid Anyserve event payload", err))
        })
        .await
    }
}

#[derive(Clone)]
pub struct InMemoryRelay {
    inner: Arc<Mutex<BoundedCache<VecDeque<ExecutionEvent>>>>,
    max_events_per_key: usize,
}

impl InMemoryRelay {
    pub fn new(max_events_per_key: usize) -> Self {
        Self::with_max_keys(max_events_per_key, DEFAULT_MAX_STREAM_KEYS)
    }

    pub fn with_max_keys(max_events_per_key: usize, max_keys: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(BoundedCache::new(max_keys))),
            max_events_per_key: max_events_per_key.max(1),
        }
    }
}

impl EventRelay for InMemoryRelay {
    fn publish(&self, key: &str, event: ExecutionEvent) {
        let mut state = self.inner.lock();
        let stream = state.get_or_insert_default(key);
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
        let state = self.inner.lock();
        let Some(stream) = state.get(key) else {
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
    use crate::runtime::api::EventKind;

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
    fn in_memory_noop_xrange_and_cache_eviction() {
        let relay = InMemoryRelay::new(2);
        for seq in 1..=4 {
            relay.publish("job", event(seq));
        }
        assert_eq!(relay.read_after("job", 0).unwrap()[0].sequence, 3);
        assert_eq!(
            relay.read_after("job", 1),
            Err(RelayReadError::CursorExpired { oldest: 3 })
        );
        assert_eq!(relay.read_after("job", 3).unwrap()[0].sequence, 4);

        let bounded = InMemoryRelay::with_max_keys(2, 2);
        bounded.publish("j1", event(1));
        bounded.publish("j2", event(1));
        bounded.publish("j1", event(2));
        bounded.publish("j3", event(1));
        assert!(bounded.read_after("j1", 0).unwrap().is_empty());
        assert_eq!(bounded.read_after("j2", 0).unwrap().len(), 1);
        assert_eq!(bounded.read_after("j3", 0).unwrap().len(), 1);

        NoopRelay.publish("job", event(1));
        assert!(NoopRelay.read_after("job", 0).unwrap().is_empty());

        assert_eq!(xrange_start_bound(None), "-");
        assert_eq!(xrange_start_bound(Some("0-0")), "-");
        assert_eq!(xrange_start_bound(Some(" 42-1 ")), "(42-1");
    }

    #[tokio::test]
    #[ignore = "requires ANYSERVE_TEST_REDIS_URL"]
    async fn redis_stream_adapter_round_trips_bounded_events() {
        let url = std::env::var("ANYSERVE_TEST_REDIS_URL").unwrap();
        let relay = RedisRelay::open(&url, "anyserve-test", 4).unwrap();
        relay.publish("job", &event(1)).await.unwrap();
        relay.publish("job", &event(2)).await.unwrap();
        let events = relay.read_after("job", 0).await.unwrap().unwrap();
        assert!(events.iter().any(|e| e.sequence == 2));
        let first = relay.try_acquire_lock("job", 10_000).await.unwrap();
        assert!(first.is_some());
        assert!(
            relay
                .try_acquire_lock("job", 10_000)
                .await
                .unwrap()
                .is_none()
        );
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
