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

#[derive(Default)]
pub(crate) struct DroppedIndexTrees {
    created: Vec<BTreeMap<TimeIdKey, Arc<str>>>,
    by_state: Vec<ByState>,
    queued_since: Vec<BTreeSet<TimeIdKey>>,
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
    counts: [usize; 5],
    jobs: ByState,
    queued_since: BTreeSet<TimeIdKey>,
}

#[derive(Default)]
struct NamespaceIndex {
    counts: [usize; 5],
    interfaces: AHashMap<String, InterfaceIndex>,
    created: BTreeMap<TimeIdKey, Arc<str>>,
}

#[derive(Default)]
pub(crate) struct JobIndex {
    namespaces: AHashMap<String, NamespaceIndex>,
    track_pending_namespaces: bool,
    pending_namespaces: BTreeMap<String, usize>,
    counts: [usize; 5],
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

    pub(crate) fn position(job: &Job) -> Position {
        (job.state(), job.updated_at_ms, job.queued_since_ms)
    }

    pub(crate) fn ensure_built(&mut self, jobs: &AHashMap<Arc<str>, Job>, now: u64) {
        self.last_index_read_ms = now;
        self.mutations_since_check = 0;
        if self.index_active {
            return;
        }
        for job in jobs.values() {
            let s = slot(job.state());
            let ns = self
                .namespaces
                .get_mut(job.namespace.as_ref())
                .expect("namespace tracked");
            ns.created.insert(
                IndexedKey(job.created_at_ms, Arc::clone(&job.raw_id)),
                Arc::clone(&job.id),
            );
            let iface = ns
                .interfaces
                .get_mut(&job.meta.demand.interface)
                .expect("interface tracked");
            iface.jobs[s].insert(IndexedKey(Reverse(job.updated_at_ms), Arc::clone(&job.id)));
            if s == 0 {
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
            if !dropped.created.is_empty()
                || !dropped.by_state.is_empty()
                || !dropped.queued_since.is_empty()
            {
                released.index_trees.push(dropped);
            }
            self.index_active = false;
        }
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
        let s = slot(job.state());
        self.counts[s] += 1;
        let active = self.index_active;
        let pending = {
            let ns = match self.namespaces.get_mut(job.namespace.as_ref()) {
                Some(ns) => ns,
                None => self
                    .namespaces
                    .entry(job.namespace.as_ref().to_owned())
                    .or_default(),
            };
            ns.counts[s] += 1;
            if active {
                ns.created.insert(
                    IndexedKey(job.created_at_ms, Arc::clone(&job.raw_id)),
                    Arc::clone(&job.id),
                );
            }
            let iface_name = &job.meta.demand.interface;
            let iface = match ns.interfaces.get_mut(iface_name) {
                Some(i) => i,
                None => ns.interfaces.entry(iface_name.clone()).or_default(),
            };
            iface.counts[s] += 1;
            if active {
                iface.jobs[s].insert(IndexedKey(Reverse(job.updated_at_ms), Arc::clone(&job.id)));
                if s == 0 {
                    iface
                        .queued_since
                        .insert(IndexedKey(job.queued_since_ms, Arc::clone(&job.id)));
                }
            }
            ns.counts[0] + ns.counts[1]
        };
        if self.track_pending_namespaces && s <= 1 {
            self.sync_pending_namespace(&job.namespace, pending);
        }
    }

    pub(crate) fn move_position(&mut self, job: &Job, previous: Position, released: &mut Released) {
        self.maybe_decay(released);
        let (prev_state, prev_updated, prev_queued) = previous;
        let (prev_slot, next_slot) = (slot(prev_state), slot(job.state()));
        let active = self.index_active;
        if !active && prev_slot == next_slot {
            return;
        }
        if prev_slot != next_slot {
            self.counts[prev_slot] = self.counts[prev_slot].saturating_sub(1);
            self.counts[next_slot] += 1;
        }
        let pending = {
            let Some(ns) = self.namespaces.get_mut(job.namespace.as_ref()) else {
                return;
            };
            if prev_slot != next_slot {
                ns.counts[prev_slot] = ns.counts[prev_slot].saturating_sub(1);
                ns.counts[next_slot] += 1;
            }
            if let Some(iface) = ns.interfaces.get_mut(&job.meta.demand.interface) {
                if prev_slot != next_slot {
                    iface.counts[prev_slot] = iface.counts[prev_slot].saturating_sub(1);
                    iface.counts[next_slot] += 1;
                }
                if active {
                    if prev_slot != next_slot || prev_updated != job.updated_at_ms {
                        let old = (Reverse(prev_updated), job.id.as_ref());
                        iface.jobs[prev_slot].remove(&old as &OrderKeyLookup<'_>);
                        iface.jobs[next_slot]
                            .insert(IndexedKey(Reverse(job.updated_at_ms), Arc::clone(&job.id)));
                    }
                    let (was_q, is_q) = (prev_slot == 0, next_slot == 0);
                    if was_q != is_q || (was_q && prev_queued != job.queued_since_ms) {
                        if was_q {
                            let old_q = (prev_queued, job.id.as_ref());
                            iface.queued_since.remove(&old_q as &TimeIdKeyLookup<'_>);
                        }
                        if is_q {
                            iface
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
        let s = slot(job.state());
        self.counts[s] = self.counts[s].saturating_sub(1);
        let active = self.index_active;
        let name = &job.meta.demand.interface;
        let (prune_ns, pending) = {
            let Some(ns) = self.namespaces.get_mut(job.namespace.as_ref()) else {
                return;
            };
            ns.counts[s] = ns.counts[s].saturating_sub(1);
            if active {
                let ck = (job.created_at_ms, job.raw_id.as_ref());
                ns.created.remove(&ck as &TimeIdKeyLookup<'_>);
            }
            if let Some(iface) = ns.interfaces.get_mut(name) {
                iface.counts[s] = iface.counts[s].saturating_sub(1);
                if active {
                    let ok = (Reverse(job.updated_at_ms), job.id.as_ref());
                    iface.jobs[s].remove(&ok as &OrderKeyLookup<'_>);
                    if s == 0 {
                        let qk = (job.queued_since_ms, job.id.as_ref());
                        iface.queued_since.remove(&qk as &TimeIdKeyLookup<'_>);
                    }
                }
                if prune && iface.counts == [0; 5] {
                    ns.interfaces.remove(name);
                }
            }
            (prune && ns.counts == [0; 5], ns.counts[0] + ns.counts[1])
        };
        if self.track_pending_namespaces && s <= 1 {
            self.sync_pending_namespace(&job.namespace, pending);
        }
        if prune_ns {
            self.namespaces.remove(job.namespace.as_ref());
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
        use Bound::{Excluded, Included};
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
        let (lower_ref, upper_ref): (&TimeIdKeyLookup<'_>, &TimeIdKeyLookup<'_>) = (&lower, &upper);
        let single_ns = match namespace {
            Some(ns) => Some(self.namespaces.get(ns)),
            None if self.namespaces.len() == 1 => self
                .namespaces
                .iter()
                .next()
                .filter(|(k, _)| k.as_str() == crate::auth::DEFAULT_NAMESPACE)
                .map(|(_, v)| Some(v)),
            None => None,
        };
        if let Some(opt_idx) = single_ns {
            return opt_idx.map_or_else(Vec::new, |idx| {
                idx.created
                    .range::<TimeIdKeyLookup<'_>, _>((Included(lower_ref), Excluded(upper_ref)))
                    .rev()
                    .take(limit)
                    .map(|(_, scoped)| scoped.as_ref())
                    .collect()
            });
        }
        let range_upper = (
            if upper_ts < to_ms {
                upper_ts.saturating_add(1)
            } else {
                to_ms
            },
            "",
        );
        let range_upper_ref: &TimeIdKeyLookup<'_> = &range_upper;
        let mut items: Vec<(u64, &str)> = Vec::new();
        for index in self.namespaces.values() {
            let mut taken = 0usize;
            for (IndexedKey(ts, _), scoped) in index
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
        let mut selected = Vec::new();
        fn collect<'a>(
            selected: &mut Vec<&'a BTreeSet<OrderKey>>,
            filter_states: &[JobState],
            by_state: &'a ByState,
        ) {
            for (state, set) in STATES.iter().zip(by_state) {
                if !set.is_empty() && (filter_states.is_empty() || filter_states.contains(state)) {
                    selected.push(set);
                }
            }
        }
        let ns_iter: Box<dyn Iterator<Item = &NamespaceIndex> + '_> = match namespace {
            Some(ns) => Box::new(self.namespaces.get(ns).into_iter()),
            None => Box::new(self.namespaces.values()),
        };
        for ns_idx in ns_iter {
            match interface {
                Some(name) => {
                    if let Some(iface) = ns_idx.interfaces.get(name) {
                        collect(&mut selected, filter_states, &iface.jobs);
                    }
                }
                None => {
                    for iface in ns_idx.interfaces.values() {
                        collect(&mut selected, filter_states, &iface.jobs);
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
            let mut cursors: Vec<_> = selected.iter().map(|s| s.iter().peekable()).collect();
            while let Some((next, _)) = cursors
                .iter_mut()
                .enumerate()
                .filter_map(|(i, c)| c.peek().map(|k| (i, *k)))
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
        let mut iters: Vec<_> = selected.iter().map(|s| s.iter()).collect();
        let mut heap: BinaryHeap<Reverse<(&OrderKey, usize)>> =
            BinaryHeap::with_capacity(iters.len());
        for (idx, iter) in iters.iter_mut().enumerate() {
            if let Some(k) = iter.next() {
                heap.push(Reverse((k, idx)));
            }
        }
        while let Some(Reverse((key, idx))) = heap.pop() {
            if visit(key.1.as_ref()).is_break() {
                break;
            }
            if let Some(next) = iters[idx].next() {
                heap.push(Reverse((next, idx)));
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
        let lower_pair = from_ms.map(|f| (f, ""));
        let upper_pair = to_ms.map(|t| (t, ""));
        let lower: Bound<&TimeIdKeyLookup<'_>> =
            lower_pair.as_ref().map_or(Bound::Unbounded, |p| {
                Bound::Included(p as &TimeIdKeyLookup<'_>)
            });
        let upper: Bound<&TimeIdKeyLookup<'_>> =
            upper_pair.as_ref().map_or(Bound::Unbounded, |p| {
                Bound::Excluded(p as &TimeIdKeyLookup<'_>)
            });
        let visit_ns = |idx: &'a NamespaceIndex, visit: &mut dyn FnMut(&'a str)| {
            for (_, scoped) in idx.created.range::<TimeIdKeyLookup<'_>, _>((lower, upper)) {
                visit(scoped.as_ref());
            }
        };
        match namespace {
            Some(ns) => {
                if let Some(idx) = self.namespaces.get(ns) {
                    visit_ns(idx, &mut visit);
                }
            }
            None => {
                for idx in self.namespaces.values() {
                    visit_ns(idx, &mut visit);
                }
            }
        }
    }

    pub(crate) fn page(
        &self,
        states: &[JobState],
        namespace: Option<&str>,
        interface: Option<&str>,
        offset: usize,
        limit: usize,
    ) -> (Vec<&str>, usize) {
        let selected = self.select_sets(states, namespace, interface);
        let total: usize = selected.iter().map(|s| s.len()).sum();
        if selected.is_empty() || offset >= total || limit == 0 {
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
        let mut merged = BTreeMap::new();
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
                    .map_or(0, |IndexedKey(since, _)| now.saturating_sub(*since))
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
mod tests {
    use super::super::Runtime;
    use super::super::api::{Durability, JobSpec, RuntimeConfig, SubmitRequest};
    use super::*;

    #[tokio::test]
    async fn lazy_index_tracks_counts_paging_and_prefix_pending() {
        let mut cfg = RuntimeConfig::default();
        cfg.tenant_quotas
            .prefix_overrides
            .push(super::super::api::NamespaceQuotaOverride {
                prefix: "gh-".into(),
                max_total_pending_jobs: Some(2),
                ..Default::default()
            });
        let rt = Runtime::start(cfg).await.unwrap();
        let make_req = |ns: &str, id: &str| {
            let mut spec = JobSpec::default();
            spec.demand.interface = "demo".into();
            spec.policy.durability = Some(Durability::Ephemeral);
            SubmitRequest {
                namespace: Some(ns.into()),
                job_id: Some(id.into()),
                spec,
                ..Default::default()
            }
        };
        rt.submit(make_req("gh-1", "a")).await.unwrap();
        rt.submit(make_req("gh-2", "b")).await.unwrap();
        assert!(rt.submit(make_req("gh-3", "c")).await.is_err());

        let page = rt
            .list_jobs(super::super::api::JobFilter {
                states: vec![JobState::Queued],
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page.jobs.len(), 2);
        rt.shutdown().await;
    }
}
