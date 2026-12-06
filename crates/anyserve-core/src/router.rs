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
            RouterInner::Single(runtime) => runtime.clone(),
            RouterInner::Sharded { runtimes, .. } => runtimes.load()[0].clone(),
        }
    }

    pub fn runtimes(&self) -> Arc<Vec<Runtime>> {
        match &self.inner {
            RouterInner::Single(runtime) => Arc::new(vec![runtime.clone()]),
            RouterInner::Sharded { runtimes, .. } => runtimes.load_full(),
        }
    }

    pub fn runtime_for_namespace(&self, namespace: &str) -> Runtime {
        match &self.inner {
            RouterInner::Single(runtime) => runtime.clone(),
            RouterInner::Sharded {
                runtimes,
                shard_count,
            } => {
                let runtimes = runtimes.load();
                let index = if runtimes.len() == 1 {
                    0
                } else {
                    shard_of(namespace, *shard_count) as usize
                };
                runtimes[index].clone()
            }
        }
    }

    pub fn runtime_for_shard(&self, shard_id: u32) -> Option<Runtime> {
        match &self.inner {
            RouterInner::Single(runtime) => (shard_id == 0).then(|| runtime.clone()),
            RouterInner::Sharded {
                runtimes,
                shard_count,
            } => {
                if shard_id >= *shard_count {
                    return None;
                }
                let runtimes = runtimes.load();
                if runtimes.len() == 1 {
                    Some(runtimes[0].clone())
                } else {
                    runtimes.get(shard_id as usize).cloned()
                }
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
            if current.len() == 1 {
                return Arc::new(vec![runtime.clone()]);
            }
            let mut next = current.as_ref().clone();
            next[shard_id as usize] = runtime.clone();
            Arc::new(next)
        });
        Ok(())
    }

    pub async fn shutdown(&self) {
        match &self.inner {
            RouterInner::Single(runtime) => runtime.shutdown().await,
            RouterInner::Sharded { runtimes, .. } => {
                for runtime in runtimes.load().iter() {
                    runtime.shutdown().await;
                }
            }
        }
    }

    pub fn begin_drain(&self) {
        match &self.inner {
            RouterInner::Single(runtime) => runtime.begin_drain(),
            RouterInner::Sharded { runtimes, .. } => {
                for runtime in runtimes.load().iter() {
                    runtime.begin_drain();
                }
            }
        }
    }

    pub fn all_leases_lost(&self) -> bool {
        match &self.inner {
            RouterInner::Single(runtime) => runtime.lease_lost(),
            RouterInner::Sharded { runtimes, .. } => {
                runtimes.load().iter().all(Runtime::lease_lost)
            }
        }
    }

    pub fn any_ready_leader(&self) -> bool {
        match &self.inner {
            RouterInner::Single(runtime) => runtime.is_leader_active() && runtime.health().ready,
            RouterInner::Sharded { runtimes, .. } => runtimes
                .load()
                .iter()
                .any(|runtime| runtime.is_leader_active() && runtime.health().ready),
        }
    }

    pub fn snapshot(&self) -> RuntimeSnapshot {
        match &self.inner {
            RouterInner::Single(runtime) => runtime.snapshot(),
            RouterInner::Sharded { runtimes, .. } => {
                let runtimes = runtimes.load_full();
                let mut snapshots = runtimes.iter().map(Runtime::snapshot);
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
            RouterInner::Single(runtime) => runtime.wait_for_lease_loss().await,
            RouterInner::Sharded { runtimes, .. } => {
                let runtimes = runtimes.load_full();
                let mut waits = futures::stream::FuturesUnordered::new();
                for runtime in runtimes.iter() {
                    waits.push(runtime.wait_for_lease_loss());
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
        assert!(std::ptr::eq(
            router.primary().config(),
            runtimes[0].config()
        ));
        router.shutdown().await;
    }

    #[tokio::test]
    async fn single_router_fast_path_and_replace_shard_validation() {
        let rt0 = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let single = RuntimeRouter::single(rt0.clone());
        assert_eq!(single.shard_count(), 1);
        assert!(std::ptr::eq(single.primary().config(), rt0.config()));
        assert!(std::ptr::eq(
            single.runtime_for_namespace("any-ns").config(),
            rt0.config()
        ));
        assert!(single.runtime_for_shard(1).is_none());

        let rt1 = Runtime::start(RuntimeConfig::default()).await.unwrap();
        let one_of_two = RuntimeRouter::new(vec![rt0.clone()], 2).unwrap();
        assert!(one_of_two.replace_shard(1, rt1.clone()).is_err());
        one_of_two.replace_shard(0, rt1.clone()).unwrap();
        assert!(std::ptr::eq(one_of_two.primary().config(), rt1.config()));

        rt0.shutdown().await;
        rt1.shutdown().await;
    }
}
