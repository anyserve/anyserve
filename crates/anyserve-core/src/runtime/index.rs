//! Read indexes maintained alongside job transitions under the runtime lock.
//!
//! O(1) per-state, per-namespace, and per-interface counts are always updated
//! in place. The B-tree pagination/scan/oldest-queued structures are built
//! lazily on the first query that needs them and decay back to empty after
//! `INDEX_IDLE_TTL_MS` without B-tree reads, so steady-state invoke/submit
//! traffic pays zero B-tree CPU and zero B-tree RAM.

use std::borrow::Borrow;
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::ops::{Bound, ControlFlow};
use std::sync::Arc;

use ahash::AHashMap;

use super::api::{InterfaceStats, JobState};
use super::state::{Job, Released};

const INDEX_IDLE_TTL_MS: u64 = 5_000;
const INDEX_DECAY_CHECK_INTERVAL: u32 = 1_024;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct IndexedKey<T>(T, Arc<str>);

trait IndexedKeyRef<T> {
    fn as_pair(&self) -> (T, &str);
}

impl<T: Copy> IndexedKeyRef<T> for IndexedKey<T> {
    fn as_pair(&self) -> (T, &str) {
        (self.0, &self.1)
    }
}

impl<T: Copy> IndexedKeyRef<T> for (T, &str) {
    fn as_pair(&self) -> (T, &str) {
        *self
    }
}

impl<'a, T: Copy + 'a> Borrow<dyn IndexedKeyRef<T> + 'a> for IndexedKey<T> {
    fn borrow(&self) -> &(dyn IndexedKeyRef<T> + 'a) {
        self
    }
}

impl<T: PartialEq> PartialEq for dyn IndexedKeyRef<T> + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.as_pair() == other.as_pair()
    }
}

impl<T: Eq> Eq for dyn IndexedKeyRef<T> + '_ {}

impl<T: Ord> PartialOrd for dyn IndexedKeyRef<T> + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T: Ord> Ord for dyn IndexedKeyRef<T> + '_ {
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_pair().cmp(&other.as_pair())
    }
}

type OrderKey = IndexedKey<Reverse<u64>>;
type TimeIdKey = IndexedKey<u64>;
type OrderKeyLookup<'a> = dyn IndexedKeyRef<Reverse<u64>> + 'a;
type TimeIdKeyLookup<'a> = dyn IndexedKeyRef<u64> + 'a;

type ByState = [BTreeSet<OrderKey>; 5];
type Position = (JobState, u64, u64);

/// Cleared lazy B-trees moved into `Released` so deallocation happens outside
/// `Inner::state`.
#[derive(Default)]
pub(crate) struct DroppedIndexTrees {
    created: Vec<BTreeMap<TimeIdKey, Arc<str>>>,
    by_state: Vec<ByState>,
    queued_since: Vec<BTreeSet<TimeIdKey>>,
}

impl DroppedIndexTrees {
    fn is_empty(&self) -> bool {
        self.created.is_empty() && self.by_state.is_empty() && self.queued_since.is_empty()
    }
}

const STATES: [JobState; 5] = [
    JobState::Queued,
    JobState::Running,
    JobState::Succeeded,
    JobState::Failed,
    JobState::Cancelled,
];

fn slot(state: JobState) -> usize {
    match state {
        JobState::Queued => 0,
        JobState::Running => 1,
        JobState::Succeeded => 2,
        JobState::Failed => 3,
        JobState::Cancelled => 4,
    }
}

#[derive(Default)]
struct InterfaceIndex {
    /// Always-maintained O(1) job counts per `JobState`.
    counts: [usize; 5],
    /// Populated only while `JobIndex::index_active` is `true`.
    jobs: ByState,
    queued_since: BTreeSet<TimeIdKey>,
}

#[derive(Default)]
struct NamespaceIndex {
    counts: [usize; 5],
    interfaces: AHashMap<String, InterfaceIndex>,
    /// Keyed by `(created_at_ms, raw_job_id)` -> `scoped_job_id`.
    /// Populated only while `JobIndex::index_active` is `true`.
    created: BTreeMap<TimeIdKey, Arc<str>>,
}

#[derive(Default)]
pub(crate) struct JobIndex {
    namespaces: AHashMap<String, NamespaceIndex>,
    /// Maintained only when at least one `prefix_overrides` entry configures
    /// `max_total_pending_jobs`; deployments without it pay zero map/alloc cost.
    track_pending_namespaces: bool,
    /// Unfinished (queued + running) counts for namespaces with `pending > 0`,
    /// ordered lexicographically so prefix aggregate lookups run in
    /// `O(log N_active + K_active)` instead of scanning jobs or terminal namespaces.
    pending_namespaces: BTreeMap<String, usize>,
    counts: [usize; 5],
    /// Whether B-tree pagination/scan/oldest-queued structures are materialized.
    index_active: bool,
    last_index_read_ms: u64,
    mutations_since_check: u32,
}

impl JobIndex {
    pub(crate) fn with_pending_namespace_tracking(enabled: bool) -> Self {
        Self {
            track_pending_namespaces: enabled,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(crate) fn tracks_pending_namespaces(&self) -> bool {
        self.track_pending_namespaces
    }

    #[cfg(test)]
    pub(crate) fn pending_namespaces_is_empty(&self) -> bool {
        self.pending_namespaces.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn is_index_active(&self) -> bool {
        self.index_active
    }

    #[cfg(test)]
    pub(crate) fn unfinished_ids(&self) -> impl Iterator<Item = &str> + Clone {
        debug_assert!(self.index_active);
        self.namespaces
            .values()
            .flat_map(|ns| ns.interfaces.values())
            .flat_map(|iface| iface.jobs[0].iter().chain(iface.jobs[1].iter()))
            .map(|IndexedKey(_, id)| id.as_ref())
    }

    #[cfg(test)]
    pub(crate) fn namespace_count(&self) -> usize {
        self.namespaces.len()
    }

    pub(crate) fn position(job: &Job) -> Position {
        (job.state(), job.updated_at_ms, job.queued_since_ms)
    }

    /// Populates the lazy B-trees in one pass over `jobs` if they are not
    /// currently materialized, and refreshes the idle-decay timestamp.
    pub(crate) fn ensure_built(&mut self, jobs: &AHashMap<Arc<str>, Job>, now: u64) {
        self.last_index_read_ms = now;
        self.mutations_since_check = 0;
        if self.index_active {
            return;
        }
        for job in jobs.values() {
            let state = slot(job.state());
            let ns = self
                .namespaces
                .get_mut(&job.namespace)
                .expect("namespace tracked in counts");
            ns.created.insert(
                IndexedKey(job.created_at_ms, Arc::clone(&job.raw_id)),
                Arc::clone(&job.id),
            );
            let iface = ns
                .interfaces
                .get_mut(&job.meta.demand.interface)
                .expect("interface tracked in counts");
            iface.jobs[state].insert(IndexedKey(Reverse(job.updated_at_ms), Arc::clone(&job.id)));
            if job.state() == JobState::Queued {
                iface
                    .queued_since
                    .insert(IndexedKey(job.queued_since_ms, Arc::clone(&job.id)));
            }
        }
        self.index_active = true;
    }

    fn maybe_decay(&mut self, released: &mut Released) {
        if !self.index_active {
            return;
        }
        self.mutations_since_check += 1;
        if self.mutations_since_check < INDEX_DECAY_CHECK_INTERVAL {
            return;
        }
        self.mutations_since_check = 0;
        if crate::now_ms().saturating_sub(self.last_index_read_ms) > INDEX_IDLE_TTL_MS {
            self.clear_trees(released);
        }
    }

    fn clear_trees(&mut self, released: &mut Released) {
        let mut dropped = DroppedIndexTrees::default();
        for ns in self.namespaces.values_mut() {
            if !ns.created.is_empty() {
                dropped.created.push(std::mem::take(&mut ns.created));
            }
            for iface in ns.interfaces.values_mut() {
                if iface.jobs.iter().any(|set| !set.is_empty()) {
                    dropped.by_state.push(std::mem::take(&mut iface.jobs));
                }
                if !iface.queued_since.is_empty() {
                    dropped
                        .queued_since
                        .push(std::mem::take(&mut iface.queued_since));
                }
            }
        }
        if !dropped.is_empty() {
            released.index_trees.push(dropped);
        }
        self.index_active = false;
    }

    fn sync_pending_namespace(&mut self, namespace: &str, pending: usize) {
        if pending == 0 {
            self.pending_namespaces.remove(namespace);
        } else if let Some(count) = self.pending_namespaces.get_mut(namespace) {
            *count = pending;
        } else {
            self.pending_namespaces
                .insert(namespace.to_string(), pending);
        }
    }

    pub(crate) fn insert(&mut self, job: &Job, released: &mut Released) {
        self.maybe_decay(released);
        let state = slot(job.state());
        self.counts[state] += 1;
        let active = self.index_active;
        let pending = {
            let ns = if let Some(ns) = self.namespaces.get_mut(&job.namespace) {
                ns
            } else {
                self.namespaces.entry(job.namespace.clone()).or_default()
            };
            ns.counts[state] += 1;
            if active {
                ns.created.insert(
                    IndexedKey(job.created_at_ms, Arc::clone(&job.raw_id)),
                    Arc::clone(&job.id),
                );
            }
            let iface_name = &job.meta.demand.interface;
            let ns_iface = if let Some(iface) = ns.interfaces.get_mut(iface_name) {
                iface
            } else {
                ns.interfaces.entry(iface_name.clone()).or_default()
            };
            ns_iface.counts[state] += 1;
            if active {
                ns_iface.jobs[state]
                    .insert(IndexedKey(Reverse(job.updated_at_ms), Arc::clone(&job.id)));
                if state == 0 {
                    ns_iface
                        .queued_since
                        .insert(IndexedKey(job.queued_since_ms, Arc::clone(&job.id)));
                }
            }
            ns.counts[0] + ns.counts[1]
        };
        if self.track_pending_namespaces && state <= 1 {
            self.sync_pending_namespace(&job.namespace, pending);
        }
    }

    /// Moves a job whose public state or ordering timestamp changed. Skips
    /// B-tree updates when the lazy index is inactive and skips
    /// `pending_namespaces` updates when the job stays unfinished (e.g.
    /// `Queued -> Running`) or stays terminal.
    pub(crate) fn move_position(&mut self, job: &Job, previous: Position, released: &mut Released) {
        self.maybe_decay(released);
        let (previous_state, prev_updated_at_ms, prev_queued_since_ms) = previous;
        let prev_slot = slot(previous_state);
        let next_state = job.state();
        let next_slot = slot(next_state);
        let active = self.index_active;
        if !active && prev_slot == next_slot {
            return;
        }
        if prev_slot != next_slot {
            self.counts[prev_slot] = self.counts[prev_slot].saturating_sub(1);
            self.counts[next_slot] += 1;
        }
        let pending = {
            let Some(ns) = self.namespaces.get_mut(&job.namespace) else {
                return;
            };
            if prev_slot != next_slot {
                ns.counts[prev_slot] = ns.counts[prev_slot].saturating_sub(1);
                ns.counts[next_slot] += 1;
            }
            if let Some(ns_iface) = ns.interfaces.get_mut(&job.meta.demand.interface) {
                if prev_slot != next_slot {
                    ns_iface.counts[prev_slot] = ns_iface.counts[prev_slot].saturating_sub(1);
                    ns_iface.counts[next_slot] += 1;
                }
                if active {
                    if prev_slot != next_slot || prev_updated_at_ms != job.updated_at_ms {
                        let old_key = (Reverse(prev_updated_at_ms), job.id.as_ref());
                        ns_iface.jobs[prev_slot].remove(&old_key as &OrderKeyLookup<'_>);
                        ns_iface.jobs[next_slot]
                            .insert(IndexedKey(Reverse(job.updated_at_ms), Arc::clone(&job.id)));
                    }
                    let was_queued = prev_slot == 0;
                    let is_queued = next_slot == 0;
                    if was_queued != is_queued
                        || (was_queued && prev_queued_since_ms != job.queued_since_ms)
                    {
                        if was_queued {
                            let old_q = (prev_queued_since_ms, job.id.as_ref());
                            ns_iface.queued_since.remove(&old_q as &TimeIdKeyLookup<'_>);
                        }
                        if is_queued {
                            ns_iface
                                .queued_since
                                .insert(IndexedKey(job.queued_since_ms, Arc::clone(&job.id)));
                        }
                    }
                }
            }
            ns.counts[0] + ns.counts[1]
        };
        if self.track_pending_namespaces && (prev_slot <= 1) != (next_slot <= 1) {
            self.sync_pending_namespace(&job.namespace, pending);
        }
    }

    pub(crate) fn remove(&mut self, job: &Job, prune: bool, released: &mut Released) {
        self.maybe_decay(released);
        let state = slot(job.state());
        self.counts[state] = self.counts[state].saturating_sub(1);
        let active = self.index_active;
        let name = &job.meta.demand.interface;
        let (prune_ns, pending) = {
            let Some(ns) = self.namespaces.get_mut(&job.namespace) else {
                return;
            };
            ns.counts[state] = ns.counts[state].saturating_sub(1);
            if active {
                let created_key = (job.created_at_ms, job.raw_id.as_ref());
                ns.created.remove(&created_key as &TimeIdKeyLookup<'_>);
            }
            if let Some(ns_iface) = ns.interfaces.get_mut(name) {
                ns_iface.counts[state] = ns_iface.counts[state].saturating_sub(1);
                if active {
                    let order_key = (Reverse(job.updated_at_ms), job.id.as_ref());
                    ns_iface.jobs[state].remove(&order_key as &OrderKeyLookup<'_>);
                    if state == 0 {
                        let q_key = (job.queued_since_ms, job.id.as_ref());
                        ns_iface.queued_since.remove(&q_key as &TimeIdKeyLookup<'_>);
                    }
                }
                if prune && ns_iface.counts == [0; 5] {
                    ns.interfaces.remove(name);
                }
            }
            (prune && ns.counts == [0; 5], ns.counts[0] + ns.counts[1])
        };
        if self.track_pending_namespaces && state <= 1 {
            self.sync_pending_namespace(&job.namespace, pending);
        }
        if prune_ns {
            self.namespaces.remove(&job.namespace);
        }
    }

    pub(crate) fn scan(
        &self,
        namespace: Option<&str>,
        from_ms: u64,
        to_ms: u64,
        before: Option<(u64, String)>,
        limit: usize,
    ) -> Vec<&str> {
        use std::ops::Bound::{Excluded, Included};
        debug_assert!(self.index_active);
        if limit == 0 || self.namespaces.is_empty() {
            return Vec::new();
        }
        let lower = (from_ms, "");
        let (upper_ts, upper_id) = match &before {
            Some((ts, id)) => (*ts, id.as_str()),
            None => (to_ms, ""),
        };
        let upper = (upper_ts, upper_id);
        if upper <= lower {
            return Vec::new();
        }
        let lower_ref: &TimeIdKeyLookup<'_> = &lower;
        let upper_ref: &TimeIdKeyLookup<'_> = &upper;
        if let Some(ns) = namespace {
            return match self.namespaces.get(ns) {
                Some(index) => index
                    .created
                    .range::<TimeIdKeyLookup<'_>, _>((Included(lower_ref), Excluded(upper_ref)))
                    .rev()
                    .take(limit)
                    .map(|(_, scoped)| scoped.as_ref())
                    .collect(),
                None => Vec::new(),
            };
        }
        if self.namespaces.len() == 1
            && let Some((ns_name, index)) = self.namespaces.iter().next()
            && ns_name == crate::auth::DEFAULT_NAMESPACE
        {
            return index
                .created
                .range::<TimeIdKeyLookup<'_>, _>((Included(lower_ref), Excluded(upper_ref)))
                .rev()
                .take(limit)
                .map(|(_, scoped)| scoped.as_ref())
                .collect();
        }
        let range_upper = if upper_ts < to_ms {
            (upper_ts.saturating_add(1), "")
        } else {
            (to_ms, "")
        };
        let range_upper_ref: &TimeIdKeyLookup<'_> = &range_upper;
        let mut items: Vec<(u64, &str)> = Vec::new();
        for index in self.namespaces.values() {
            let mut taken = 0usize;
            for (IndexedKey(ts, _raw), scoped) in index
                .created
                .range::<TimeIdKeyLookup<'_>, _>((Included(lower_ref), Excluded(range_upper_ref)))
                .rev()
            {
                if (*ts, scoped.as_ref()) >= (upper_ts, upper_id) {
                    continue;
                }
                items.push((*ts, scoped.as_ref()));
                taken += 1;
                if taken >= limit && *ts < upper_ts {
                    break;
                }
            }
        }
        items.sort_by(|a, b| b.cmp(a));
        items.truncate(limit);
        items.into_iter().map(|(_, id)| id).collect()
    }

    fn select_sets(
        &self,
        filter_states: &[JobState],
        namespace: Option<&str>,
        interface: Option<&str>,
    ) -> Vec<&BTreeSet<OrderKey>> {
        debug_assert!(self.index_active);
        let mut selected: Vec<&BTreeSet<OrderKey>> = Vec::new();
        fn collect_states<'a>(
            selected: &mut Vec<&'a BTreeSet<OrderKey>>,
            filter_states: &[JobState],
            jobs: &'a ByState,
        ) {
            for (state, set) in STATES.iter().zip(jobs) {
                if !set.is_empty() && (filter_states.is_empty() || filter_states.contains(state)) {
                    selected.push(set);
                }
            }
        }
        match (namespace, interface) {
            (Some(ns), Some(name)) => {
                if let Some(iface) = self.namespaces.get(ns).and_then(|i| i.interfaces.get(name)) {
                    collect_states(&mut selected, filter_states, &iface.jobs);
                }
            }
            (Some(ns), None) => {
                if let Some(index) = self.namespaces.get(ns) {
                    for iface in index.interfaces.values() {
                        collect_states(&mut selected, filter_states, &iface.jobs);
                    }
                }
            }
            (None, Some(name)) => {
                for index in self.namespaces.values() {
                    if let Some(iface) = index.interfaces.get(name) {
                        collect_states(&mut selected, filter_states, &iface.jobs);
                    }
                }
            }
            (None, None) => {
                for index in self.namespaces.values() {
                    for iface in index.interfaces.values() {
                        collect_states(&mut selected, filter_states, &iface.jobs);
                    }
                }
            }
        }
        selected
    }

    fn walk_sets<'a>(
        selected: &[&'a BTreeSet<OrderKey>],
        mut visit: impl FnMut(&'a str) -> ControlFlow<()>,
    ) {
        if selected.is_empty() {
            return;
        }
        if selected.len() == 1 {
            for IndexedKey(_, id) in selected[0] {
                if visit(id.as_ref()).is_break() {
                    break;
                }
            }
            return;
        }
        if selected.len() <= 8 {
            let mut cursors: Vec<_> = selected.iter().map(|jobs| jobs.iter().peekable()).collect();
            while let Some((next, _)) = cursors
                .iter_mut()
                .enumerate()
                .filter_map(|(i, cursor)| cursor.peek().map(|key| (i, *key)))
                .min_by(|(_, a), (_, b)| a.cmp(b))
            {
                if let Some(IndexedKey(_, id)) = cursors[next].next()
                    && visit(id.as_ref()).is_break()
                {
                    break;
                }
            }
            return;
        }
        let mut iters: Vec<_> = selected.iter().map(|jobs| jobs.iter()).collect();
        let mut heap: BinaryHeap<Reverse<(&OrderKey, usize)>> =
            BinaryHeap::with_capacity(iters.len());
        for (idx, iter) in iters.iter_mut().enumerate() {
            if let Some(key) = iter.next() {
                heap.push(Reverse((key, idx)));
            }
        }
        while let Some(Reverse((key, idx))) = heap.pop() {
            if visit(key.1.as_ref()).is_break() {
                break;
            }
            if let Some(next_key) = iters[idx].next() {
                heap.push(Reverse((next_key, idx)));
            }
        }
    }

    pub(crate) fn visit_ordered<'a>(
        &'a self,
        states: &[JobState],
        namespace: Option<&str>,
        interface: Option<&str>,
        mut visit: impl FnMut(&'a str),
    ) {
        let selected = self.select_sets(states, namespace, interface);
        Self::walk_sets(&selected, |id| {
            visit(id);
            ControlFlow::Continue(())
        });
    }

    pub(crate) fn visit_created_range<'a>(
        &'a self,
        namespace: Option<&str>,
        from_ms: Option<u64>,
        to_ms: Option<u64>,
        mut visit: impl FnMut(&'a str),
    ) {
        debug_assert!(self.index_active);
        if let (Some(f), Some(t)) = (from_ms, to_ms)
            && f >= t
        {
            return;
        }
        if self.namespaces.is_empty() {
            return;
        }
        let lower_pair = from_ms.map(|f| (f, ""));
        let upper_pair = to_ms.map(|t| (t, ""));
        let lower: Bound<&TimeIdKeyLookup<'_>> = match &lower_pair {
            Some(pair) => Bound::Included(pair as &TimeIdKeyLookup<'_>),
            None => Bound::Unbounded,
        };
        let upper: Bound<&TimeIdKeyLookup<'_>> = match &upper_pair {
            Some(pair) => Bound::Excluded(pair as &TimeIdKeyLookup<'_>),
            None => Bound::Unbounded,
        };
        if let Some(ns) = namespace {
            if let Some(index) = self.namespaces.get(ns) {
                for (_, scoped) in index
                    .created
                    .range::<TimeIdKeyLookup<'_>, _>((lower, upper))
                {
                    visit(scoped.as_ref());
                }
            }
            return;
        }
        for index in self.namespaces.values() {
            for (_, scoped) in index
                .created
                .range::<TimeIdKeyLookup<'_>, _>((lower, upper))
            {
                visit(scoped.as_ref());
            }
        }
    }

    /// Merge sorted state indexes across selected namespace/interface sets.
    pub(crate) fn page(
        &self,
        states: &[JobState],
        namespace: Option<&str>,
        interface: Option<&str>,
        offset: usize,
        limit: usize,
    ) -> (Vec<&str>, usize) {
        let selected = self.select_sets(states, namespace, interface);
        if selected.is_empty() {
            return (Vec::new(), 0);
        }
        let total = selected.iter().map(|jobs| jobs.len()).sum();
        if offset >= total || limit == 0 {
            return (Vec::new(), total);
        }
        if selected.len() == 1 {
            return (
                selected[0]
                    .iter()
                    .skip(offset)
                    .take(limit)
                    .map(|IndexedKey(_, id)| id.as_ref())
                    .collect(),
                total,
            );
        }
        let take = limit.min(total - offset);
        let mut out = Vec::with_capacity(take);
        let mut skipped = 0usize;
        Self::walk_sets(&selected, |id| {
            if skipped < offset {
                skipped += 1;
                ControlFlow::Continue(())
            } else {
                out.push(id);
                if out.len() >= take {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            }
        });
        (out, total)
    }

    pub(crate) fn counts(&self) -> [usize; 5] {
        self.counts
    }

    pub(crate) fn namespace_queued_count(&self, namespace: &str) -> usize {
        self.namespaces.get(namespace).map_or(0, |ns| ns.counts[0])
    }

    pub(crate) fn namespace_pending_count(&self, namespace: &str) -> usize {
        self.namespaces
            .get(namespace)
            .map_or(0, |ns| ns.counts[0] + ns.counts[1])
    }

    /// Counts unfinished (queued + running) jobs across all namespaces matching
    /// `prefix` via the active-namespace `BTreeMap` range (populated only when
    /// a `prefix_overrides` rule sets `max_total_pending_jobs`).
    /// Complexity: `O(log N_active + K_active)`, where `N_active` is the number
    /// of namespaces with `>= 1` unfinished job and `K_active` is the matching
    /// subset (independent of total job count and retained terminal namespaces).
    pub(crate) fn prefix_pending_count(&self, prefix: &str) -> usize {
        debug_assert!(self.track_pending_namespaces);
        self.pending_namespaces
            .range::<str, _>((Bound::Included(prefix), Bound::Unbounded))
            .take_while(|(ns, _)| ns.starts_with(prefix))
            .map(|(_, count)| *count)
            .sum()
    }

    pub(crate) fn interfaces(&self, now: u64) -> BTreeMap<String, InterfaceStats> {
        debug_assert!(self.index_active || self.counts[0] == 0);
        let mut merged: BTreeMap<String, InterfaceStats> = BTreeMap::new();
        for ns in self.namespaces.values() {
            Self::merge_namespace_interfaces(ns, now, self.index_active, &mut merged);
        }
        merged
    }

    pub(crate) fn namespace_snapshot(
        &self,
        namespace: &str,
        now: u64,
    ) -> ([usize; 5], BTreeMap<String, InterfaceStats>) {
        let Some(ns) = self.namespaces.get(namespace) else {
            return ([0; 5], BTreeMap::new());
        };
        debug_assert!(self.index_active || ns.counts[0] == 0);
        let mut interfaces = BTreeMap::new();
        Self::merge_namespace_interfaces(ns, now, self.index_active, &mut interfaces);
        (ns.counts, interfaces)
    }

    fn merge_namespace_interfaces(
        ns: &NamespaceIndex,
        now: u64,
        index_active: bool,
        merged: &mut BTreeMap<String, InterfaceStats>,
    ) {
        for (name, index) in &ns.interfaces {
            let oldest = if index.counts[0] > 0 && index_active {
                index
                    .queued_since
                    .first()
                    .map(|IndexedKey(since, _)| now.saturating_sub(*since))
                    .unwrap_or(0)
            } else {
                0
            };
            let entry = merged.entry(name.clone()).or_default();
            entry.queued += index.counts[0];
            entry.running += index.counts[1];
            entry.oldest_queued_age_ms = entry.oldest_queued_age_ms.max(oldest);
        }
    }
}

#[cfg(test)]
pub(crate) fn assert_matches_jobs(st: &mut super::state::State) {
    let now = crate::now_ms();
    let mut expected_counts = [0; 5];
    let mut expected_interfaces: BTreeMap<String, InterfaceStats> = BTreeMap::new();
    for job in st.jobs.values() {
        expected_counts[slot(job.state())] += 1;
        let entry = expected_interfaces
            .entry(job.meta.demand.interface.clone())
            .or_default();
        match job.state() {
            JobState::Queued => {
                entry.queued += 1;
                entry.oldest_queued_age_ms = entry
                    .oldest_queued_age_ms
                    .max(now.saturating_sub(job.queued_since_ms));
            }
            JobState::Running => entry.running += 1,
            _ => {}
        }
    }
    assert_eq!(st.job_index.counts(), expected_counts);
    if st.job_index.tracks_pending_namespaces() {
        let mut expected_pending_namespaces: BTreeMap<String, usize> = BTreeMap::new();
        for job in st.jobs.values() {
            if !job.is_terminal() {
                *expected_pending_namespaces
                    .entry(job.namespace.clone())
                    .or_default() += 1;
            }
        }
        assert_eq!(st.job_index.pending_namespaces, expected_pending_namespaces);
    } else {
        assert!(st.job_index.pending_namespaces.is_empty());
    }

    st.ensure_job_index(now);
    assert_eq!(
        st.job_index.unfinished_ids().collect::<BTreeSet<_>>(),
        st.jobs
            .values()
            .filter(|job| !job.is_terminal())
            .map(|job| job.id.as_ref())
            .collect()
    );
    assert_eq!(
        st.job_index
            .namespaces
            .values()
            .flat_map(|ns| ns
                .created
                .iter()
                .map(|(IndexedKey(ts, _), id)| (*ts, id.as_ref().to_string())))
            .collect::<BTreeSet<_>>(),
        st.jobs
            .values()
            .map(|job| (job.created_at_ms, job.id.to_string()))
            .collect()
    );
    assert_eq!(st.job_index.interfaces(now), expected_interfaces);
    let interfaces = [None, Some("missing".to_string())]
        .into_iter()
        .chain(expected_interfaces.keys().cloned().map(Some));
    for interface in interfaces {
        for states in [
            Vec::new(),
            STATES.to_vec(),
            vec![JobState::Queued],
            vec![JobState::Running, JobState::Cancelled, JobState::Running],
        ] {
            let iface_ref = interface.as_deref();
            let mut expected: Vec<_> = st
                .jobs
                .values()
                .filter(|job| {
                    iface_ref.is_none_or(|name| name == job.meta.demand.interface)
                        && (states.is_empty() || states.contains(&job.state()))
                })
                .collect();
            expected.sort_by_key(|job| (Reverse(job.updated_at_ms), &job.id));
            for offset in [0, 1, 7, usize::MAX] {
                let (actual, total) = st.job_index.page(&states, None, iface_ref, offset, 3);
                assert_eq!(total, expected.len());
                assert_eq!(
                    actual,
                    expected
                        .iter()
                        .skip(offset)
                        .take(3)
                        .map(|job| job.id.as_ref())
                        .collect::<Vec<_>>()
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::Runtime;
    use super::super::api::{Durability, JobSpec, RuntimeConfig, SubmitRequest};
    use super::super::state::{Phase, TerminalPlan};
    use super::*;

    #[tokio::test]
    async fn indexes_follow_admission_cancellation_eviction_and_equal_timestamps() {
        let runtime = Runtime::start(RuntimeConfig {
            max_terminal_jobs: 3,
            ..Default::default()
        })
        .await
        .unwrap();
        let mut ids = Vec::new();
        for i in 0..40 {
            let mut spec = JobSpec::default();
            spec.demand.interface = format!("interface-{}", i % 3);
            spec.policy.durability = Some(Durability::Ephemeral);
            let id = format!("job-{i:03}");
            runtime
                .submit(SubmitRequest {
                    job_id: Some(id.clone()),
                    spec,
                    ..Default::default()
                })
                .await
                .unwrap();
            // Ensure the secondary sort and oldest-queue tracking are exercised.
            runtime.inner.lock().update_job(&id, |job| {
                job.updated_at_ms = 5;
                job.queued_since_ms = i % 4;
            });
            ids.push(id);
        }
        assert_matches_jobs(&mut runtime.inner.lock());
        {
            let mut st = runtime.inner.lock();
            for previous in [
                Phase::Accepting,
                Phase::Queued,
                Phase::Starting,
                Phase::Assigned,
                Phase::Running,
            ] {
                st.update_job(&ids[0], |job| job.phase = previous.clone());
                assert_matches_jobs(&mut st);
                let mut plan = TerminalPlan::new(JobState::Succeeded, None);
                *plan.previous = previous;
                st.update_job(&ids[0], |job| {
                    job.phase = Phase::Terminating(Box::new(plan))
                });
                assert_matches_jobs(&mut st);
            }
            st.update_job(&ids[0], |job| job.phase = Phase::Queued);
        }
        for id in ids {
            runtime.cancel(&id, "test".into()).await.unwrap();
            assert_matches_jobs(&mut runtime.inner.lock());
        }
        assert_eq!(runtime.stats().cancelled, 3);
        assert_eq!(runtime.stats().queued, 0);
    }

    #[tokio::test]
    async fn multi_namespace_scan_and_many_namespace_paging_preserve_global_order() {
        let runtime = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let mut expected_scan = Vec::new();
        for ns_idx in 0..10 {
            let ns = format!("tenant-{ns_idx}");
            for j in 0..4 {
                let mut spec = JobSpec::default();
                spec.demand.interface = "demo".into();
                spec.policy.durability = Some(Durability::Ephemeral);
                let id = format!("job-{j}");
                runtime
                    .submit(SubmitRequest {
                        namespace: Some(ns.clone()),
                        job_id: Some(id.clone()),
                        spec,
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                let ts = (ns_idx * 10 + j + 1) as u64;
                let scoped = super::super::identity::encode_scoped_id(&ns, &id);
                let mut st = runtime.inner.lock();
                let st = &mut *st;
                if let Some(job) = st.jobs.get_mut(scoped.as_str()) {
                    let pos = JobIndex::position(job);
                    job.created_at_ms = ts;
                    job.updated_at_ms = ts * 2;
                    st.job_index.move_position(job, pos, &mut st.released);
                }
                expected_scan.push((ts, scoped));
            }
        }
        expected_scan.sort_by(|a, b| b.cmp(a));
        let mut st = runtime.inner.lock();
        st.ensure_job_index(crate::now_ms());
        // Global scan across 10 namespaces with small limit must not drop newer namespaces.
        let page1 = st.job_index.scan(None, 0, 1_000, None, 3);
        assert_eq!(
            page1,
            expected_scan[..3]
                .iter()
                .map(|(_, id)| id.as_str())
                .collect::<Vec<_>>()
        );
        let cursor = expected_scan[2].clone();
        let page2 = st.job_index.scan(None, 0, 1_000, Some(cursor), 5);
        assert_eq!(
            page2,
            expected_scan[3..8]
                .iter()
                .map(|(_, id)| id.as_str())
                .collect::<Vec<_>>()
        );
        // BinaryHeap merge (>8 selected sets) matches full sorted order across pages.
        let mut paged = Vec::new();
        for offset in (0..40).step_by(7) {
            let (ids, total) = st.job_index.page(&[], None, None, offset, 7);
            assert_eq!(total, 40);
            paged.extend(ids.into_iter().map(str::to_string));
        }
        assert_eq!(
            paged,
            expected_scan
                .into_iter()
                .map(|(_, id)| id)
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn pending_namespace_index_tracks_only_when_prefix_aggregate_configured() {
        use super::super::api::{NamespaceQuotaOverride, TenantQuotas};

        let runtime = Runtime::start(RuntimeConfig {
            max_terminal_jobs: 2,
            tenant_quotas: TenantQuotas {
                prefix_overrides: vec![NamespaceQuotaOverride {
                    prefix: "guest-".into(),
                    max_total_pending_jobs: Some(10),
                    ..Default::default()
                }],
                ..Default::default()
            },
            ..Default::default()
        })
        .await
        .unwrap();

        assert!(runtime.inner.lock().job_index.tracks_pending_namespaces());
        let mut ids = Vec::new();
        for (ns, raw) in [
            ("guest-a", "j1"),
            ("guest-a", "j2"),
            ("guest-b", "j3"),
            ("gh-1", "j4"),
        ] {
            let mut spec = JobSpec::default();
            spec.demand.interface = "demo".into();
            spec.policy.durability = Some(Durability::Ephemeral);
            runtime
                .submit(SubmitRequest {
                    namespace: Some(ns.into()),
                    job_id: Some(raw.into()),
                    spec,
                    ..Default::default()
                })
                .await
                .unwrap();
            ids.push((
                ns.to_string(),
                raw.to_string(),
                super::super::identity::encode_scoped_id(ns, raw),
            ));
        }
        {
            let mut st = runtime.inner.lock();
            assert_matches_jobs(&mut st);
            assert_eq!(st.job_index.prefix_pending_count("guest-"), 3);
            assert_eq!(st.job_index.prefix_pending_count("gh-"), 1);

            // Walk through every unfinished phase transition (Queued <-> Running) via move_position.
            for phase in [
                Phase::Starting,
                Phase::Assigned,
                Phase::Running,
                Phase::Queued,
                Phase::Running,
            ] {
                st.update_job(&ids[2].2, |job| {
                    job.phase = phase;
                    job.updated_at_ms += 1;
                });
                assert_matches_jobs(&mut st);
                assert_eq!(st.job_index.prefix_pending_count("guest-"), 3);
            }
            let mut plan = TerminalPlan::new(JobState::Succeeded, None);
            *plan.previous = Phase::Running;
            st.update_job(&ids[2].2, |job| {
                job.phase = Phase::Terminating(Box::new(plan));
            });
            assert_matches_jobs(&mut st);
            assert_eq!(st.job_index.prefix_pending_count("guest-"), 3);
            st.update_job(&ids[2].2, |job| {
                job.phase = Phase::Queued;
            });
            assert_matches_jobs(&mut st);
        }

        // Cancelling every job drains pending_namespaces completely to empty.
        for (ns, raw, _) in &ids {
            runtime.cancel_in(ns, raw, "done".into()).await.unwrap();
            assert_matches_jobs(&mut runtime.inner.lock());
        }
        let st = runtime.inner.lock();
        assert_eq!(st.job_index.prefix_pending_count("guest-"), 0);
        assert!(st.job_index.pending_namespaces_is_empty());
    }

    #[tokio::test]
    async fn lazy_index_stays_inactive_on_steady_state_builds_on_query_and_decays_after_idle() {
        let runtime = Runtime::start(RuntimeConfig {
            max_terminal_jobs: 8,
            ..Default::default()
        })
        .await
        .unwrap();

        // Submit and cancel jobs without any B-tree query: index stays inactive.
        for i in 0..10 {
            let mut spec = JobSpec::default();
            spec.demand.interface = "lazy.v1".into();
            spec.policy.durability = Some(Durability::Ephemeral);
            let id = format!("lazy-{i}");
            runtime
                .submit(SubmitRequest {
                    job_id: Some(id.clone()),
                    spec,
                    ..Default::default()
                })
                .await
                .unwrap();
            runtime.cancel(&id, "done".into()).await.unwrap();
        }
        // stats() with 0 queued jobs must NOT materialize the B-trees.
        let stats = runtime.stats();
        assert_eq!((stats.queued, stats.cancelled), (0, 8));
        assert_eq!(stats.interfaces["lazy.v1"].queued, 0);
        assert!(!runtime.inner.lock().job_index.is_index_active());

        // list_jobs() materializes the B-trees on demand and returns exact results.
        let listed = runtime
            .list_jobs(super::super::api::JobFilter::default())
            .await
            .unwrap();
        assert_eq!(listed.jobs.len(), 8);
        assert!(runtime.inner.lock().job_index.is_index_active());

        // Simulate >5s idle and 1,024 mutations: B-trees decay back to inactive.
        {
            let mut st = runtime.inner.lock();
            st.job_index.last_index_read_ms = 0;
            st.job_index.mutations_since_check = INDEX_DECAY_CHECK_INTERVAL - 1;
        }
        let mut spec = JobSpec::default();
        spec.demand.interface = "lazy.v1".into();
        spec.policy.durability = Some(Durability::Ephemeral);
        runtime
            .submit(SubmitRequest {
                job_id: Some("trigger-decay".into()),
                spec,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!runtime.inner.lock().job_index.is_index_active());
        assert_eq!(runtime.inner.lock().job_index.counts()[0], 1);
        assert_matches_jobs(&mut runtime.inner.lock());
    }
}
