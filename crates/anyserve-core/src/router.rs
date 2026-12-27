//! Namespace-to-runtime routing for a sharded control plane.

use std::sync::Arc;

use anyhow::{Result, bail};
use arc_swap::ArcSwap;

use crate::runtime::Runtime;
use crate::runtime::api::{Health, JournalHealth, RuntimeSnapshot, RuntimeStats, WorkerStats};
use crate::sharding::{MAX_SHARD_COUNT, shard_of};

#[derive(Clone)]
enum RouterInner {
    Single(Runtime),
    Sharded {
        runtimes: Arc<ArcSwap<Vec<Runtime>>>,
        shard_count: u32,
    },
}

#[derive(Clone)]
pub struct RuntimeRouter {
    inner: RouterInner,
}

impl RuntimeRouter {
    pub fn single(runtime: Runtime) -> Self {
        Self {
            inner: RouterInner::Single(runtime),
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
            inner: RouterInner::Sharded {
                runtimes: Arc::new(ArcSwap::from_pointee(runtimes)),
                shard_count,
            },
        })
    }

    pub fn shard_count(&self) -> u32 {
        match &self.inner {
            RouterInner::Single(_) => 1,
            RouterInner::Sharded { shard_count, .. } => *shard_count,
        }
    }

    /// Returns shard zero's current runtime.
    pub fn primary(&self) -> Runtime {
        match &self.inner {
            RouterInner::Single(rt) => rt.clone(),
            RouterInner::Sharded { runtimes, .. } => runtimes.load()[0].clone(),
        }
    }

    pub fn runtimes(&self) -> Arc<Vec<Runtime>> {
        match &self.inner {
            RouterInner::Single(rt) => Arc::new(vec![rt.clone()]),
            RouterInner::Sharded { runtimes, .. } => runtimes.load_full(),
        }
    }

    pub fn runtime_for_namespace(&self, namespace: &str) -> Runtime {
        match &self.inner {
            RouterInner::Single(rt) => rt.clone(),
            RouterInner::Sharded {
                runtimes,
                shard_count,
            } => {
                let list = runtimes.load();
                let idx = if list.len() == 1 {
                    0
                } else {
                    shard_of(namespace, *shard_count) as usize
                };
                list[idx].clone()
            }
        }
    }

    pub fn runtime_for_shard(&self, shard_id: u32) -> Option<Runtime> {
        match &self.inner {
            RouterInner::Single(rt) => (shard_id == 0).then(|| rt.clone()),
            RouterInner::Sharded {
                runtimes,
                shard_count,
            } => {
                if shard_id >= *shard_count {
                    return None;
                }
                let list = runtimes.load();
                list.get(if list.len() == 1 {
                    0
                } else {
                    shard_id as usize
                })
                .cloned()
            }
        }
    }

    pub fn replace_shard(&self, shard_id: u32, runtime: Runtime) -> Result<()> {
        let RouterInner::Sharded {
            runtimes,
            shard_count,
        } = &self.inner
        else {
            bail!("single-runtime router does not support shard replacement");
        };
        if shard_id >= *shard_count {
            bail!("shard id {shard_id} is outside router shard count {shard_count}");
        }
        if runtimes.load().len() == 1 && shard_id != 0 {
            bail!("single-runtime router can only replace shard zero");
        }
        runtimes.rcu(|current| {
            let mut next = current.as_ref().clone();
            let idx = if next.len() == 1 {
                0
            } else {
                shard_id as usize
            };
            next[idx] = runtime.clone();
            Arc::new(next)
        });
        Ok(())
    }

    pub async fn shutdown(&self) {
        match &self.inner {
            RouterInner::Single(rt) => rt.shutdown().await,
            RouterInner::Sharded { runtimes, .. } => {
                for rt in runtimes.load().iter() {
                    rt.shutdown().await;
                }
            }
        }
    }

    pub fn begin_drain(&self) {
        match &self.inner {
            RouterInner::Single(rt) => rt.begin_drain(),
            RouterInner::Sharded { runtimes, .. } => {
                for rt in runtimes.load().iter() {
                    rt.begin_drain();
                }
            }
        }
    }

    pub fn all_leases_lost(&self) -> bool {
        match &self.inner {
            RouterInner::Single(rt) => rt.lease_lost(),
            RouterInner::Sharded { runtimes, .. } => {
                runtimes.load().iter().all(Runtime::lease_lost)
            }
        }
    }

    pub fn any_ready_leader(&self) -> bool {
        match &self.inner {
            RouterInner::Single(rt) => rt.is_leader_active() && rt.health().ready,
            RouterInner::Sharded { runtimes, .. } => runtimes
                .load()
                .iter()
                .any(|rt| rt.is_leader_active() && rt.health().ready),
        }
    }

    pub fn snapshot(&self) -> RuntimeSnapshot {
        match &self.inner {
            RouterInner::Single(rt) => rt.snapshot(),
            RouterInner::Sharded { runtimes, .. } => {
                let list = runtimes.load_full();
                let mut snapshots = list.iter().map(Runtime::snapshot);
                let Some(mut result) = snapshots.next() else {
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
                for snapshot in snapshots {
                    result.merge(&snapshot);
                }
                result
            }
        }
    }

    pub async fn wait_for_any_lease_loss(&self) {
        match &self.inner {
            RouterInner::Single(rt) => rt.wait_for_lease_loss().await,
            RouterInner::Sharded { runtimes, .. } => {
                let list = runtimes.load_full();
                let mut waits = futures::stream::FuturesUnordered::new();
                for rt in list.iter() {
                    waits.push(rt.wait_for_lease_loss());
                }
                let _ = futures::StreamExt::next(&mut waits).await;
            }
        }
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
    async fn routes_namespaces_and_replaces_shards() {
        let rt0 = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let rt1 = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let single = RuntimeRouter::single(rt0.clone());
        assert!(std::ptr::eq(
            single.runtime_for_namespace("any").config(),
            rt0.config()
        ));
        assert!(single.runtime_for_shard(1).is_none());

        let router = RuntimeRouter::new(vec![rt0.clone(), rt1.clone()], 2).unwrap();
        let ns = (0..100)
            .map(|i| format!("tenant-{i}"))
            .find(|ns| shard_of(ns, 2) == 1)
            .unwrap();
        assert!(std::ptr::eq(
            router.runtime_for_namespace(&ns).config(),
            rt1.config()
        ));
        let one_of_two = RuntimeRouter::new(vec![rt0.clone()], 2).unwrap();
        assert!(one_of_two.replace_shard(1, rt1.clone()).is_err());
        one_of_two.replace_shard(0, rt1.clone()).unwrap();
        assert!(std::ptr::eq(one_of_two.primary().config(), rt1.config()));
        router.shutdown().await;
    }
}
