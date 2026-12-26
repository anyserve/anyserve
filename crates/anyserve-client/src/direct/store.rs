use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use sha2::{Digest as _, Sha256};
use subtle::ConstantTimeEq as _;

use super::DirectError;

const MAX_OUTPUT_FILE_ENTRIES: usize = 1024;

type TokenDigest = [u8; 32];

fn token_digest(token: &str) -> TokenDigest {
    Sha256::digest(token.as_bytes()).into()
}

pub(crate) fn generate_token() -> String {
    // 128-bit OS CSPRNG capability token (32 lowercase hex chars).
    uuid::Uuid::new_v4().simple().to_string()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EntryKind {
    Input,
    Output,
}

#[derive(Clone)]
pub(crate) enum StoredPayload {
    Bytes(Bytes),
    File { path: Arc<PathBuf>, size: u64 },
}

impl StoredPayload {
    pub(crate) fn len(&self) -> u64 {
        match self {
            Self::Bytes(b) => b.len() as u64,
            Self::File { size, .. } => *size,
        }
    }

    fn memory_bytes(&self) -> usize {
        match self {
            Self::Bytes(b) => b.len(),
            Self::File { .. } => 0,
        }
    }
}

struct StoredEntry {
    token: String,
    payload: StoredPayload,
    fetches: u32,
    max_fetches: Option<u32>,
    in_flight: u32,
    expires_at: Instant,
}

struct StoreInner {
    inputs: HashMap<TokenDigest, StoredEntry>,
    outputs: HashMap<TokenDigest, StoredEntry>,
    output_order: VecDeque<TokenDigest>,
    output_bytes: usize,
    output_file_count: usize,
    output_cache_max_bytes: usize,
    max_concurrent_fetches_per_token: u32,
}

impl StoreInner {
    fn purge_expired(&mut self, now: Instant) {
        self.inputs.retain(|_, entry| entry.expires_at > now);
        let mut removed_bytes = 0usize;
        let mut removed_files = 0usize;
        self.outputs.retain(|_, entry| {
            if entry.expires_at <= now {
                removed_bytes += entry.payload.memory_bytes();
                if matches!(entry.payload, StoredPayload::File { .. }) {
                    removed_files += 1;
                }
                false
            } else {
                true
            }
        });
        self.output_bytes = self.output_bytes.saturating_sub(removed_bytes);
        self.output_file_count = self.output_file_count.saturating_sub(removed_files);
        self.compact_output_order();
    }

    fn compact_output_order(&mut self) {
        if self.outputs.is_empty() {
            self.output_order.clear();
            return;
        }
        while self
            .output_order
            .front()
            .is_some_and(|key| !self.outputs.contains_key(key))
        {
            self.output_order.pop_front();
        }
        if self.output_order.len() > self.outputs.len().saturating_mul(2) + 16 {
            self.output_order
                .retain(|key| self.outputs.contains_key(key));
        }
    }

    fn evict_oldest_output(&mut self) -> bool {
        while let Some(oldest_key) = self.output_order.pop_front() {
            if let Some(entry) = self.outputs.remove(&oldest_key) {
                self.output_bytes = self
                    .output_bytes
                    .saturating_sub(entry.payload.memory_bytes());
                if matches!(entry.payload, StoredPayload::File { .. }) {
                    self.output_file_count = self.output_file_count.saturating_sub(1);
                }
                return true;
            }
        }
        false
    }
}

fn checkout_from(
    map: &mut HashMap<TokenDigest, StoredEntry>,
    digest: &TokenDigest,
    token: &str,
    now: Instant,
    max_conc: u32,
    tracked_bytes: Option<&mut usize>,
    tracked_files: Option<&mut usize>,
) -> Option<Result<StoredPayload, DirectError>> {
    let entry = map.get_mut(digest)?;
    if entry.expires_at <= now {
        let mem = entry.payload.memory_bytes();
        let is_file = matches!(entry.payload, StoredPayload::File { .. });
        map.remove(digest);
        if let Some(bytes) = tracked_bytes {
            *bytes = bytes.saturating_sub(mem);
        }
        if is_file && let Some(files) = tracked_files {
            *files = files.saturating_sub(1);
        }
        return Some(Err(DirectError::NotFoundOrExpired));
    }
    if !bool::from(entry.token.as_bytes().ct_eq(token.as_bytes())) {
        return Some(Err(DirectError::NotFoundOrExpired));
    }
    if let Some(max) = entry.max_fetches
        && entry.fetches >= max
    {
        return Some(Err(DirectError::FetchLimitExceeded));
    }
    if entry.in_flight >= max_conc {
        return Some(Err(DirectError::ConcurrencyLimitExceeded));
    }
    if entry.max_fetches.is_some() {
        entry.fetches += 1;
    }
    entry.in_flight += 1;
    Some(Ok(entry.payload.clone()))
}

/// Thread-safe, bounded object store shared by a [`super::DirectEndpoint`].
///
/// - Input entries are multi-fetchable across retries up to `max_fetches` and
///   revoked immediately when their [`InputLeaseGuard`] drops or TTL expires.
/// - Output entries live in a bounded FIFO cache evicted on capacity overflow,
///   TTL expiration, or immediately upon peer `ACK`.
#[derive(Clone)]
pub struct DirectObjectStore {
    inner: Arc<Mutex<StoreInner>>,
}

impl DirectObjectStore {
    pub fn new(output_cache_max_bytes: usize, max_concurrent_fetches_per_token: u32) -> Self {
        Self {
            inner: Arc::new(Mutex::new(StoreInner {
                inputs: HashMap::new(),
                outputs: HashMap::new(),
                output_order: VecDeque::new(),
                output_bytes: 0,
                output_file_count: 0,
                output_cache_max_bytes,
                max_concurrent_fetches_per_token: max_concurrent_fetches_per_token.max(1),
            })),
        }
    }

    /// Stages an in-memory input object and returns `(token, InputLeaseGuard)`.
    /// Dropping the guard immediately revokes the token.
    pub fn stage_input(
        &self,
        data: Bytes,
        max_fetches: u32,
        ttl: Duration,
    ) -> (String, InputLeaseGuard) {
        self.stage_input_payload(StoredPayload::Bytes(data), max_fetches, ttl)
    }

    /// Stages a file-backed input object (streamed from disk without buffering
    /// the full payload in RAM) and returns `(token, InputLeaseGuard)`.
    pub fn stage_input_file(
        &self,
        path: PathBuf,
        size: u64,
        max_fetches: u32,
        ttl: Duration,
    ) -> (String, InputLeaseGuard) {
        self.stage_input_payload(
            StoredPayload::File {
                path: Arc::new(path),
                size,
            },
            max_fetches,
            ttl,
        )
    }

    fn stage_input_payload(
        &self,
        payload: StoredPayload,
        max_fetches: u32,
        ttl: Duration,
    ) -> (String, InputLeaseGuard) {
        let token = generate_token();
        let digest = token_digest(&token);
        let now = Instant::now();
        let mut st = self.inner.lock().expect("direct store poisoned");
        st.purge_expired(now);
        st.inputs.insert(
            digest,
            StoredEntry {
                token: token.clone(),
                payload,
                fetches: 0,
                max_fetches: Some(max_fetches.max(1)),
                in_flight: 0,
                expires_at: now + ttl,
            },
        );
        let guard = InputLeaseGuard {
            store: self.clone(),
            digest: Some(digest),
        };
        (token, guard)
    }

    /// Stages an in-memory worker output object into the post-finish bounded cache,
    /// evicting expired and oldest entries as needed to stay within
    /// `output_cache_max_bytes`.
    pub fn stage_output(&self, data: Bytes, ttl: Duration) -> Result<String, DirectError> {
        let len = data.len();
        let now = Instant::now();
        let mut st = self.inner.lock().expect("direct store poisoned");
        st.purge_expired(now);
        if len > st.output_cache_max_bytes {
            return Err(DirectError::OutputCacheExceeded {
                size: len,
                limit: st.output_cache_max_bytes,
            });
        }
        while st.output_bytes.saturating_add(len) > st.output_cache_max_bytes {
            if !st.evict_oldest_output() {
                break;
            }
        }
        let token = generate_token();
        let digest = token_digest(&token);
        st.output_bytes += len;
        st.outputs.insert(
            digest,
            StoredEntry {
                token: token.clone(),
                payload: StoredPayload::Bytes(data),
                fetches: 0,
                max_fetches: None,
                in_flight: 0,
                expires_at: now + ttl,
            },
        );
        st.output_order.push_back(digest);
        Ok(token)
    }

    /// Stages a file-backed worker output object into the post-finish bounded
    /// cache (bounded by entry count and TTL; zero RAM payload overhead).
    pub fn stage_output_file(
        &self,
        path: PathBuf,
        size: u64,
        ttl: Duration,
    ) -> Result<String, DirectError> {
        let now = Instant::now();
        let mut st = self.inner.lock().expect("direct store poisoned");
        st.purge_expired(now);
        while st.output_file_count >= MAX_OUTPUT_FILE_ENTRIES {
            if !st.evict_oldest_output() {
                break;
            }
        }
        let token = generate_token();
        let digest = token_digest(&token);
        st.output_file_count += 1;
        st.outputs.insert(
            digest,
            StoredEntry {
                token: token.clone(),
                payload: StoredPayload::File {
                    path: Arc::new(path),
                    size,
                },
                fetches: 0,
                max_fetches: None,
                in_flight: 0,
                expires_at: now + ttl,
            },
        );
        st.output_order.push_back(digest);
        Ok(token)
    }

    /// Checks out an input or output object by capability token using a uniform
    /// digest key + constant-time token comparison.
    pub(crate) fn checkout(&self, token: &str) -> Result<CheckedOutObject, DirectError> {
        let digest = token_digest(token);
        let now = Instant::now();
        let mut st = self.inner.lock().expect("direct store poisoned");
        let max_conc = st.max_concurrent_fetches_per_token;

        if let Some(res) = checkout_from(&mut st.inputs, &digest, token, now, max_conc, None, None)
        {
            return res.map(|payload| CheckedOutObject {
                store: self.clone(),
                digest,
                kind: EntryKind::Input,
                payload,
            });
        }

        let StoreInner {
            outputs,
            output_bytes,
            output_file_count,
            ..
        } = &mut *st;
        if let Some(res) = checkout_from(
            outputs,
            &digest,
            token,
            now,
            max_conc,
            Some(output_bytes),
            Some(output_file_count),
        ) {
            return res.map(|payload| CheckedOutObject {
                store: self.clone(),
                digest,
                kind: EntryKind::Output,
                payload,
            });
        }

        Err(DirectError::NotFoundOrExpired)
    }

    /// Evicts a post-finish output entry early once the client acknowledges
    /// verified receipt (`1 B ACK`).
    pub(crate) fn ack_output(&self, digest: TokenDigest) -> bool {
        let mut st = self.inner.lock().expect("direct store poisoned");
        if let Some(entry) = st.outputs.remove(&digest) {
            st.output_bytes = st.output_bytes.saturating_sub(entry.payload.memory_bytes());
            if matches!(entry.payload, StoredPayload::File { .. }) {
                st.output_file_count = st.output_file_count.saturating_sub(1);
            }
            st.compact_output_order();
            true
        } else {
            false
        }
    }

    /// Removes expired entries and returns `(input_count, output_count, output_bytes)`.
    pub fn stats(&self) -> (usize, usize, usize) {
        let mut st = self.inner.lock().expect("direct store poisoned");
        st.purge_expired(Instant::now());
        (st.inputs.len(), st.outputs.len(), st.output_bytes)
    }

    fn revoke_input(&self, digest: TokenDigest) {
        let mut st = self.inner.lock().expect("direct store poisoned");
        st.inputs.remove(&digest);
    }

    fn release_in_flight(&self, digest: TokenDigest, kind: EntryKind) {
        let mut st = self.inner.lock().expect("direct store poisoned");
        let map = match kind {
            EntryKind::Input => &mut st.inputs,
            EntryKind::Output => &mut st.outputs,
        };
        if let Some(entry) = map.get_mut(&digest) {
            entry.in_flight = entry.in_flight.saturating_sub(1);
        }
    }
}

/// RAII lease revoking a staged input token when dropped (on terminal event,
/// cancellation, or client stream disconnect).
pub struct InputLeaseGuard {
    store: DirectObjectStore,
    digest: Option<TokenDigest>,
}

impl InputLeaseGuard {
    pub fn revoke_now(&mut self) {
        if let Some(digest) = self.digest.take() {
            self.store.revoke_input(digest);
        }
    }
}

impl Drop for InputLeaseGuard {
    fn drop(&mut self) {
        self.revoke_now();
    }
}

pub(crate) struct CheckedOutObject {
    store: DirectObjectStore,
    pub(crate) digest: TokenDigest,
    pub(crate) kind: EntryKind,
    pub(crate) payload: StoredPayload,
}

impl Drop for CheckedOutObject {
    fn drop(&mut self) {
        self.store.release_in_flight(self.digest, self.kind);
    }
}
