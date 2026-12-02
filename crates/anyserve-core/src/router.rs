//! Namespace-to-runtime routing for a sharded control plane.

use std::sync::Arc;

use anyhow::{Result, bail};
use arc_swap::ArcSwap;

use crate::runtime::Runtime;
use crate::runtime::api::{Health, JournalHealth, RuntimeSnapshot, RuntimeStats, WorkerStats};
use crate::sharding::{MAX_SHARD_COUNT, shard_of};

#[derive(Clone)]
pub struct RuntimeRouter {
    runtimes: Arc<ArcSwap<Vec<Runtime>>>,
    shard_count: u32,
}

impl RuntimeRouter {
    pub fn single(runtime: Runtime) -> Self {
        Self {
            runtimes: Arc::new(ArcSwap::from_pointee(vec![runtime])),
            shard_count: 1,
        }
    }

    pub fn new(runtimes: Vec<Runtime>, shard_count: u32) -> Result<Self> {
        if runtimes.is_empty() {
            bail!("runtime router requires at least one runtime");
        }
        if shard_count == 0 || shard_count > MAX_SHARD_COUNT {
            bail!("runtime router shard_count must be between 1 and {MAX_SHARD_COUNT}");
        }
        if runtimes.len() != 1 && runtimes.len() != shard_count as usize {
            bail!(
                "runtime router needs one runtime or one runtime per shard, got {} for {shard_count}",
                runtimes.len()
            );
        }
        Ok(Self {
            runtimes: Arc::new(ArcSwap::from_pointee(runtimes)),
            shard_count,
        })
    }

    pub fn shard_count(&self) -> u32 {
        self.shard_count
    }

    pub fn runtimes(&self) -> Arc<Vec<Runtime>> {
        self.runtimes.load_full()
    }

    pub fn runtime_for_namespace(&self, namespace: &str) -> Runtime {
        let runtimes = self.runtimes.load();
        let index = if runtimes.len() == 1 {
            0
        } else {
            shard_of(namespace, self.shard_count) as usize
        };
        runtimes[index].clone()
    }

    pub fn runtime_for_shard(&self, shard_id: u32) -> Option<Runtime> {
        if shard_id >= self.shard_count {
            return None;
        }
        let runtimes = self.runtimes.load();
        if runtimes.len() == 1 {
            Some(runtimes[0].clone())
        } else {
            runtimes.get(shard_id as usize).cloned()
        }
    }

    pub fn replace_shard(&self, shard_id: u32, runtime: Runtime) -> Result<()> {
        if shard_id >= self.shard_count {
            bail!(
                "shard id {shard_id} is outside router shard count {}",
                self.shard_count
            );
        }
        self.runtimes.rcu(|current| {
            if current.len() == 1 {
                if shard_id != 0 {
                    return current.clone();
                }
                return Arc::new(vec![runtime.clone()]);
            }
            let mut next = current.as_ref().clone();
            next[shard_id as usize] = runtime.clone();
            Arc::new(next)
        });
        if self.runtimes.load().len() == 1 && shard_id != 0 {
            bail!("single-runtime router can only replace shard zero");
        }
        Ok(())
    }

    pub async fn shutdown(&self) {
        for runtime in self.runtimes.load().iter() {
            runtime.shutdown().await;
        }
    }

    pub fn begin_drain(&self) {
        for runtime in self.runtimes.load().iter() {
            runtime.begin_drain();
        }
    }

    pub fn all_leases_lost(&self) -> bool {
        self.runtimes
            .load()
            .iter()
            .all(|runtime| runtime.lease_lost())
    }

    pub fn any_ready_leader(&self) -> bool {
        self.runtimes
            .load()
            .iter()
            .any(|runtime| runtime.is_leader_active() && runtime.health().ready)
    }

    pub fn snapshot(&self) -> RuntimeSnapshot {
        let runtimes = self.runtimes.load_full();
        let mut snapshots = runtimes.iter().map(Runtime::snapshot);
        let Some(first) = snapshots.next() else {
            return RuntimeSnapshot {
                health: Health {
                    live: false,
                    ready: false,
                    journal: JournalHealth::Disabled,
                },
                stats: RuntimeStats::default(),
                workers: WorkerStats::default(),
            };
        };
        let mut result = first;
        for mut snapshot in snapshots {
            result.health.live |= snapshot.health.live;
            result.health.ready |= snapshot.health.ready;
            if matches!(snapshot.health.journal, JournalHealth::Unavailable(_)) {
                result.health.journal = snapshot.health.journal;
            } else if matches!(result.health.journal, JournalHealth::Disabled)
                && matches!(snapshot.health.journal, JournalHealth::Healthy)
            {
                result.health.journal = JournalHealth::Healthy;
            }
            result.stats.generation = result.stats.generation.max(snapshot.stats.generation);
            result.stats.queued += snapshot.stats.queued;
            result.stats.running += snapshot.stats.running;
            result.stats.succeeded += snapshot.stats.succeeded;
            result.stats.failed += snapshot.stats.failed;
            result.stats.cancelled += snapshot.stats.cancelled;
            result.stats.retained_jobs += snapshot.stats.retained_jobs;
            result.stats.sessions += snapshot.stats.sessions;
            result.stats.input_bytes += snapshot.stats.input_bytes;
            result.stats.result_bytes += snapshot.stats.result_bytes;
            result.stats.event_bytes += snapshot.stats.event_bytes;
            result.stats.jobs_submitted_total += snapshot.stats.jobs_submitted_total;
            result.stats.jobs_succeeded_total += snapshot.stats.jobs_succeeded_total;
            result.stats.jobs_failed_total += snapshot.stats.jobs_failed_total;
            result.stats.jobs_cancelled_total += snapshot.stats.jobs_cancelled_total;
            result.stats.attempts_started_total += snapshot.stats.attempts_started_total;
            let journal = snapshot.stats.journal.take();
            match (result.stats.journal.as_mut(), journal) {
                (Some(left), Some(right)) => {
                    left.pending_ops += right.pending_ops;
                    left.committed_batches += right.committed_batches;
                    left.committed_ops += right.committed_ops;
                    left.last_batch_size = left.last_batch_size.max(right.last_batch_size);
                    left.last_commit_micros = left.last_commit_micros.max(right.last_commit_micros);
                }
                (None, Some(right)) => result.stats.journal = Some(right),
                _ => {}
            }
            for (name, stats) in snapshot.stats.interfaces {
                let entry = result.stats.interfaces.entry(name).or_default();
                entry.queued += stats.queued;
                entry.running += stats.running;
                entry.oldest_queued_age_ms =
                    entry.oldest_queued_age_ms.max(stats.oldest_queued_age_ms);
                entry.sessions += stats.sessions;
                entry.free_slots += stats.free_slots;
                entry.offline_workers += stats.offline_workers;
                entry.last_seen_at_ms = entry.last_seen_at_ms.max(stats.last_seen_at_ms);
            }
            for (name, stats) in snapshot.stats.pools {
                let entry = result.stats.pools.entry(name).or_default();
                entry.sessions += stats.sessions;
                entry.free_slots += stats.free_slots;
                entry.active_leases += stats.active_leases;
                entry.desired_additional_slots += stats.desired_additional_slots;
            }
            result.workers.total += snapshot.workers.total;
            result.workers.healthy += snapshot.workers.healthy;
            result.workers.draining += snapshot.workers.draining;
            result.workers.active_leases += snapshot.workers.active_leases;
            result.workers.offline += snapshot.workers.offline;
            for (key, value) in snapshot.workers.total_capacity {
                *result.workers.total_capacity.entry(key).or_default() += value;
            }
            result.workers.last_seen_at_ms = result
                .workers
                .last_seen_at_ms
                .max(snapshot.workers.last_seen_at_ms);
        }
        result
    }

    pub async fn wait_for_any_lease_loss(&self) {
        let mut waits = futures::stream::FuturesUnordered::new();
        let runtimes = self.runtimes.load_full();
        for runtime in runtimes.iter().cloned() {
            waits.push(async move {
                runtime.wait_for_lease_loss().await;
            });
        }
        let _ = futures::StreamExt::next(&mut waits).await;
    }
}

impl From<Runtime> for RuntimeRouter {
    fn from(runtime: Runtime) -> Self {
        Self::single(runtime)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::api::RuntimeConfig;

    #[tokio::test]
    async fn routes_namespaces_to_the_matching_runtime() {
        let runtimes = vec![
            Runtime::start(RuntimeConfig::default()).await.unwrap(),
            Runtime::start(RuntimeConfig::default()).await.unwrap(),
        ];
        let router = RuntimeRouter::new(runtimes.clone(), 2).unwrap();
        let namespace = (0..100)
            .map(|index| format!("tenant-{index}"))
            .find(|namespace| shard_of(namespace, 2) == 1)
            .unwrap();
        assert!(std::ptr::eq(
            router.runtime_for_namespace(&namespace).config(),
            runtimes[1].config()
        ));
        router.shutdown().await;
    }
}
