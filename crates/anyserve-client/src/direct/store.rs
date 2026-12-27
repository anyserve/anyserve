use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;

use super::{DirectError, TokenDigest, generate_token, token_digest};

const MAX_OUTPUT_FILE_ENTRIES: usize = 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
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

    fn is_file(&self) -> bool {
        matches!(self, Self::File { .. })
    }
}

struct StoredEntry {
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
    fn account_removed_output(&mut self, payload: &StoredPayload) {
        self.output_bytes = self.output_bytes.saturating_sub(payload.memory_bytes());
        if payload.is_file() {
            self.output_file_count = self.output_file_count.saturating_sub(1);
        }
    }

    fn purge_expired(&mut self, now: Instant) {
        self.inputs.retain(|_, e| e.expires_at > now);
        let (mut removed_bytes, mut removed_files) = (0usize, 0usize);
        self.outputs.retain(|_, e| {
            if e.expires_at <= now {
                removed_bytes += e.payload.memory_bytes();
                removed_files += usize::from(e.payload.is_file());
                false
            } else {
                true
            }
        });
        self.output_bytes = self.output_bytes.saturating_sub(removed_bytes);
        self.output_file_count = self.output_file_count.saturating_sub(removed_files);
        self.compact_order();
    }

    fn compact_order(&mut self) {
        if self.outputs.is_empty() {
            self.output_order.clear();
            return;
        }
        while self
            .output_order
            .front()
            .is_some_and(|k| !self.outputs.contains_key(k))
        {
            self.output_order.pop_front();
        }
        if self.output_order.len() > self.outputs.len().saturating_mul(2) + 16 {
            self.output_order.retain(|k| self.outputs.contains_key(k));
        }
    }

    fn evict_oldest_output(&mut self) -> bool {
        while let Some(oldest) = self.output_order.pop_front() {
            if let Some(entry) = self.outputs.remove(&oldest) {
                self.account_removed_output(&entry.payload);
                return true;
            }
        }
        false
    }
}

fn checkout_from(
    map: &mut HashMap<TokenDigest, StoredEntry>,
    digest: &TokenDigest,
    now: Instant,
    max_conc: u32,
) -> Option<Result<StoredPayload, (DirectError, Option<StoredPayload>)>> {
    let entry = map.get_mut(digest)?;
    if entry.expires_at <= now {
        let removed = map.remove(digest).map(|e| e.payload);
        return Some(Err((DirectError::NotFoundOrExpired, removed)));
    }
    if entry.max_fetches.is_some_and(|m| entry.fetches >= m) {
        return Some(Err((DirectError::FetchLimitExceeded, None)));
    }
    if entry.in_flight >= max_conc {
        return Some(Err((DirectError::ConcurrencyLimitExceeded, None)));
    }
    if entry.max_fetches.is_some() {
        entry.fetches += 1;
    }
    entry.in_flight += 1;
    Some(Ok(entry.payload.clone()))
}

/// Thread-safe, bounded object store shared by a [`super::DirectEndpoint`].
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

    pub fn stage_input(
        &self,
        data: Bytes,
        max_fetches: u32,
        ttl: Duration,
    ) -> (String, InputLeaseGuard) {
        self.stage_input_payload(StoredPayload::Bytes(data), max_fetches, ttl)
    }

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
                payload,
                fetches: 0,
                max_fetches: Some(max_fetches.max(1)),
                in_flight: 0,
                expires_at: now + ttl,
            },
        );
        (
            token,
            InputLeaseGuard {
                store: self.clone(),
                digest: Some(digest),
            },
        )
    }

    pub fn stage_output(&self, data: Bytes, ttl: Duration) -> Result<String, DirectError> {
        self.stage_output_payload(StoredPayload::Bytes(data), ttl)
    }

    pub fn stage_output_file(
        &self,
        path: PathBuf,
        size: u64,
        ttl: Duration,
    ) -> Result<String, DirectError> {
        self.stage_output_payload(
            StoredPayload::File {
                path: Arc::new(path),
                size,
            },
            ttl,
        )
    }

    fn stage_output_payload(
        &self,
        payload: StoredPayload,
        ttl: Duration,
    ) -> Result<String, DirectError> {
        let (mem, is_file) = (payload.memory_bytes(), payload.is_file());
        let now = Instant::now();
        let mut st = self.inner.lock().expect("direct store poisoned");
        st.purge_expired(now);
        if mem > st.output_cache_max_bytes {
            return Err(DirectError::OutputCacheExceeded {
                size: mem,
                limit: st.output_cache_max_bytes,
            });
        }
        while ((mem > 0 && st.output_bytes.saturating_add(mem) > st.output_cache_max_bytes)
            || (is_file && st.output_file_count >= MAX_OUTPUT_FILE_ENTRIES))
            && st.evict_oldest_output()
        {}
        let token = generate_token();
        let digest = token_digest(&token);
        st.output_bytes += mem;
        st.output_file_count += usize::from(is_file);
        st.outputs.insert(
            digest,
            StoredEntry {
                payload,
                fetches: 0,
                max_fetches: None,
                in_flight: 0,
                expires_at: now + ttl,
            },
        );
        st.output_order.push_back(digest);
        Ok(token)
    }

    pub(crate) fn checkout(&self, token: &str) -> Result<CheckedOutObject, DirectError> {
        let digest = token_digest(token);
        let now = Instant::now();
        let mut st = self.inner.lock().expect("direct store poisoned");
        let max_conc = st.max_concurrent_fetches_per_token;

        if let Some(res) = checkout_from(&mut st.inputs, &digest, now, max_conc) {
            return res
                .map(|payload| CheckedOutObject {
                    store: self.clone(),
                    digest,
                    kind: EntryKind::Input,
                    payload,
                })
                .map_err(|(err, _)| err);
        }
        if let Some(res) = checkout_from(&mut st.outputs, &digest, now, max_conc) {
            return match res {
                Ok(payload) => Ok(CheckedOutObject {
                    store: self.clone(),
                    digest,
                    kind: EntryKind::Output,
                    payload,
                }),
                Err((err, removed)) => {
                    if let Some(p) = removed {
                        st.account_removed_output(&p);
                    }
                    Err(err)
                }
            };
        }
        Err(DirectError::NotFoundOrExpired)
    }

    pub(crate) fn ack_output(&self, digest: TokenDigest) -> bool {
        let mut st = self.inner.lock().expect("direct store poisoned");
        if let Some(entry) = st.outputs.remove(&digest) {
            st.account_removed_output(&entry.payload);
            st.compact_order();
            true
        } else {
            false
        }
    }

    pub fn stats(&self) -> (usize, usize, usize) {
        let mut st = self.inner.lock().expect("direct store poisoned");
        st.purge_expired(Instant::now());
        (st.inputs.len(), st.outputs.len(), st.output_bytes)
    }

    fn release_in_flight(&self, digest: TokenDigest, kind: EntryKind) {
        let mut st = self.inner.lock().expect("direct store poisoned");
        let map = match kind {
            EntryKind::Input => &mut st.inputs,
            EntryKind::Output => &mut st.outputs,
        };
        if let Some(e) = map.get_mut(&digest) {
            e.in_flight = e.in_flight.saturating_sub(1);
        }
    }
}

/// RAII lease revoking a staged input token on drop.
pub struct InputLeaseGuard {
    store: DirectObjectStore,
    digest: Option<TokenDigest>,
}

impl InputLeaseGuard {
    pub fn revoke_now(&mut self) {
        if let Some(digest) = self.digest.take() {
            self.store
                .inner
                .lock()
                .expect("direct store poisoned")
                .inputs
                .remove(&digest);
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
    pub digest: TokenDigest,
    pub kind: EntryKind,
    pub payload: StoredPayload,
}

impl Drop for CheckedOutObject {
    fn drop(&mut self) {
        self.store.release_in_flight(self.digest, self.kind);
    }
}
