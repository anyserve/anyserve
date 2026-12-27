//! Job queries, stacked time histograms, and metadata pagination scans.

use std::borrow::Cow;
use std::cmp::Reverse;

use super::api::{
    JobHistogram, JobHistogramBucket, JobPage, JobQuery, JobQueryResult, JobScan, JobState,
};
use super::identity::encode_scoped_id;
use super::{DEFAULT_PAGE_SIZE, Runtime, state, view_from_stored};
use crate::error::RuntimeError;
use crate::now_ms;

impl Runtime {
    /// Pages across creation-time indexes without OFFSET walks or payload reads.
    pub async fn scan_job_metadata(&self, scan: JobScan) -> Result<JobPage, RuntimeError> {
        self.ensure_active_leader()?;
        if scan.from_ms >= scan.to_ms
            || scan.to_ms > i64::MAX as u64
            || scan.to_ms - scan.from_ms > 31 * 24 * 60 * 60 * 1000
        {
            return Err(RuntimeError::invalid(
                "choose a time range of at most 31 days",
            ));
        }
        let limit = scan.limit.clamp(1, 250);
        let max_id_len = self.inner.config.limits.max_identifier_bytes as usize
            + if scan.namespace.is_some() { 0 } else { 70 };
        let before: Option<(u64, String)> = scan
            .cursor
            .as_deref()
            .map(|value| {
                if value.len() > 2048 {
                    return Err(RuntimeError::invalid("invalid metadata cursor"));
                }
                let cursor: (u64, String) = serde_json::from_str(value)
                    .map_err(|_| RuntimeError::invalid("invalid metadata cursor"))?;
                if cursor.0 < scan.from_ms
                    || cursor.0 >= scan.to_ms
                    || cursor.1.is_empty()
                    || cursor.1.len() > max_id_len
                {
                    return Err(RuntimeError::invalid(
                        "metadata cursor is outside the time range",
                    ));
                }
                Ok(cursor)
            })
            .transpose()?;
        let mut jobs = if scan.archived {
            let journal = self
                .inner
                .journal
                .as_ref()
                .ok_or_else(|| RuntimeError::invalid("durable history requires a journal"))?;
            journal
                .scan_jobs(
                    scan.from_ms,
                    scan.to_ms,
                    before,
                    scan.namespace.as_deref(),
                    limit + 1,
                )
                .await
                .map_err(|e| RuntimeError::unavailable(format!("read history: {e:#}")))?
                .into_iter()
                .map(|job| view_from_stored(job, false))
                .collect::<Vec<_>>()
        } else {
            let mut st = self.inner.lock();
            st.ensure_job_index(now_ms());
            st.job_index
                .scan(
                    scan.namespace.as_deref(),
                    scan.from_ms,
                    scan.to_ms,
                    before,
                    limit + 1,
                )
                .into_iter()
                .map(|id| st.jobs[id].view(false))
                .collect()
        };
        let has_more = jobs.len() > limit;
        jobs.truncate(limit);
        let next_page_token = has_more.then(|| {
            let job = jobs.last().expect("has_more implies non-empty");
            let id = if scan.namespace.is_some() {
                Cow::Borrowed(job.job_id.as_str())
            } else {
                Cow::Owned(encode_scoped_id(&job.namespace, &job.job_id))
            };
            serde_json::to_string(&(job.created_at_ms, id.as_ref())).expect("cursor json")
        });
        Ok(JobPage {
            jobs,
            next_page_token,
        })
    }

    /// Queries retained jobs with optional search, worker, time-window filters, and histogram.
    pub fn query_jobs(&self, query: JobQuery) -> Result<JobQueryResult, RuntimeError> {
        self.ensure_active_leader()?;
        if let (Some(from), Some(to)) = (query.from_ms, query.to_ms)
            && from >= to
        {
            return Err(RuntimeError::invalid("from_ms must be less than to_ms"));
        }
        let offset = match query.page_token.as_deref().filter(|t| !t.is_empty()) {
            Some(token) => token
                .parse::<usize>()
                .map_err(|_| RuntimeError::invalid("invalid page_token"))?,
            None => 0,
        };
        let limit = if query.limit == 0 {
            DEFAULT_PAGE_SIZE
        } else {
            query.limit
        };
        let needle = query
            .search
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_lowercase);
        let worker_filter = query
            .worker_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let has_extra = worker_filter.is_some()
            || needle.is_some()
            || query.from_ms.is_some()
            || query.to_ms.is_some();

        let mut guard = self.inner.lock();
        guard.ensure_job_index(now_ms());
        let st = &*guard;
        if !has_extra && query.histogram_buckets == 0 {
            let (ids, total) = st.job_index.page(
                &query.states,
                query.namespace.as_deref(),
                query.interface.as_deref(),
                offset,
                limit,
            );
            let next_offset = offset.saturating_add(limit);
            return Ok(JobQueryResult {
                jobs: ids.into_iter().map(|id| st.jobs[id].view(false)).collect(),
                total,
                next_page_token: (next_offset < total).then(|| next_offset.to_string()),
                histogram: None,
            });
        }

        let need_samples = query.histogram_buckets > 0;
        let mut samples = Vec::new();
        let (total, page_views) = if query.from_ms.is_some() || query.to_ms.is_some() {
            let mut matched: Vec<(Reverse<u64>, &str)> = Vec::new();
            st.job_index.visit_created_range(
                query.namespace.as_deref(),
                query.from_ms,
                query.to_ms,
                |id| {
                    let job = &st.jobs[id];
                    if matches_job(job, &query, worker_filter, needle.as_deref()) {
                        matched.push((Reverse(job.updated_at_ms), id));
                        if need_samples {
                            samples.push((job.created_at_ms, job.state()));
                        }
                    }
                },
            );
            matched.sort_unstable();
            let total = matched.len();
            let views = matched
                .into_iter()
                .skip(offset)
                .take(limit)
                .map(|(_, id)| st.jobs[id].view(false))
                .collect();
            (total, views)
        } else {
            let mut total = 0usize;
            let mut page_ids = Vec::new();
            st.job_index.visit_ordered(
                &query.states,
                query.namespace.as_deref(),
                query.interface.as_deref(),
                |id| {
                    let job = &st.jobs[id];
                    if matches_job(job, &query, worker_filter, needle.as_deref()) {
                        if total >= offset && page_ids.len() < limit {
                            page_ids.push(id);
                        }
                        if need_samples {
                            samples.push((job.created_at_ms, job.state()));
                        }
                        total += 1;
                    }
                },
            );
            (
                total,
                page_ids
                    .into_iter()
                    .map(|id| st.jobs[id].view(false))
                    .collect(),
            )
        };
        drop(guard);

        let next_offset = offset.saturating_add(limit);
        Ok(JobQueryResult {
            jobs: page_views,
            total,
            next_page_token: (next_offset < total).then(|| next_offset.to_string()),
            histogram: build_histogram(
                query.from_ms,
                query.to_ms,
                query.histogram_buckets,
                &samples,
            ),
        })
    }
}

fn matches_job(
    job: &state::Job,
    query: &JobQuery,
    worker_filter: Option<&str>,
    needle_lower: Option<&str>,
) -> bool {
    if (!query.states.is_empty() && !query.states.contains(&job.state()))
        || query
            .interface
            .as_deref()
            .is_some_and(|i| job.meta.demand.interface != i)
        || query
            .namespace
            .as_deref()
            .is_some_and(|ns| job.namespace.as_ref() != ns)
        || query.from_ms.is_some_and(|f| job.created_at_ms < f)
        || query.to_ms.is_some_and(|t| job.created_at_ms >= t)
        || worker_filter.is_some_and(|w| job.current_worker_id() != Some(w))
    {
        return false;
    }
    if let Some(needle) = needle_lower {
        let hit = contains_ignore_case(&job.raw_id, needle)
            || contains_ignore_case(&job.meta.demand.interface, needle)
            || contains_ignore_case(&job.namespace, needle)
            || job
                .current_worker_id()
                .is_some_and(|w| contains_ignore_case(w, needle))
            || job.error.as_ref().is_some_and(|e| {
                contains_ignore_case(&e.code, needle) || contains_ignore_case(&e.message, needle)
            })
            || job
                .meta
                .metadata
                .iter()
                .any(|(k, v)| contains_ignore_case(k, needle) || contains_ignore_case(v, needle));
        if !hit {
            return false;
        }
    }
    true
}

fn contains_ignore_case(haystack: &str, needle_lower: &str) -> bool {
    if haystack.is_ascii() && needle_lower.is_ascii() {
        let (h, n) = (haystack.as_bytes(), needle_lower.as_bytes());
        return n.is_empty()
            || (h.len() >= n.len()
                && h.windows(n.len())
                    .any(|w| w.iter().zip(n).all(|(a, b)| a.to_ascii_lowercase() == *b)));
    }
    haystack.to_lowercase().contains(needle_lower)
}

fn build_histogram(
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    buckets_requested: usize,
    samples: &[(u64, JobState)],
) -> Option<JobHistogram> {
    if buckets_requested == 0 {
        return None;
    }
    let (mut min_ts, mut max_ts) = (u64::MAX, 0u64);
    for &(ts, _) in samples {
        min_ts = min_ts.min(ts);
        max_ts = max_ts.max(ts);
    }
    let (start_ms, raw_end_ms) = match (from_ms, to_ms) {
        (Some(f), Some(t)) => (f, t.max(f.saturating_add(1))),
        (Some(f), None) => (
            f,
            if samples.is_empty() { now_ms() } else { max_ts }
                .max(f)
                .saturating_add(1),
        ),
        (None, Some(t)) => {
            if samples.is_empty() {
                return None;
            }
            (min_ts.min(t.saturating_sub(1)), t.max(1))
        }
        (None, None) => {
            if samples.is_empty() {
                return None;
            }
            (min_ts, max_ts.saturating_add(1))
        }
    };
    let num = buckets_requested.clamp(8, 96);
    let b = num as u128;
    let total_span = raw_end_ms.saturating_sub(start_ms).max(num as u64);
    let end_ms = start_ms.saturating_add(total_span);
    let span = u128::from(total_span);
    let bound = |i: usize| start_ms.saturating_add(((i as u128 * span) / b) as u64);
    let mut buckets: Vec<JobHistogramBucket> = (0..num)
        .map(|i| JobHistogramBucket {
            start_ms: bound(i),
            end_ms: bound(i + 1),
            ..Default::default()
        })
        .collect();
    for &(ts, state) in samples {
        if ts < start_ms || ts >= end_ms {
            continue;
        }
        let idx = ((((u128::from(ts - start_ms) + 1) * b) - 1) / span) as usize;
        let bucket = &mut buckets[idx.min(num - 1)];
        match state {
            JobState::Queued | JobState::Running => bucket.active += 1,
            JobState::Succeeded => bucket.succeeded += 1,
            JobState::Failed => bucket.failed += 1,
            JobState::Cancelled => bucket.cancelled += 1,
        }
    }
    Some(JobHistogram {
        start_ms,
        end_ms,
        bucket_ms: (total_span / num as u64).max(1),
        buckets,
    })
}

#[cfg(test)]
mod tests {
    use super::super::api::{Durability, JobSpec, JournalConfig, RuntimeConfig, SubmitRequest};
    use super::*;

    #[tokio::test]
    async fn multi_namespace_metadata_scan_paginates_live_and_archived() {
        let dir = std::env::temp_dir().join(format!("anyserve-scan-{}", uuid::Uuid::new_v4()));
        let runtime = Runtime::start(RuntimeConfig {
            journal: Some(JournalConfig::new(dir.join("journal.sqlite"))),
            ..Default::default()
        })
        .await
        .unwrap();
        let from_ms = now_ms().saturating_sub(1000);
        let mut expected = Vec::new();
        for ns in ["default", "alpha", "beta"] {
            for i in 0..2 {
                let mut spec = JobSpec::default();
                spec.demand.interface = "demo".into();
                spec.policy.durability = Some(Durability::Durable);
                let job = runtime
                    .submit(SubmitRequest {
                        namespace: Some(ns.into()),
                        job_id: Some(format!("job-{i}")),
                        spec,
                        ..Default::default()
                    })
                    .await
                    .unwrap()
                    .job;
                runtime
                    .cancel_in(ns, &job.job_id, "done".into())
                    .await
                    .unwrap();
                expected.push((ns.to_string(), job.job_id));
            }
        }
        let to_ms = now_ms() + 1000;
        expected.sort();
        for archived in [false, true] {
            if archived {
                let mut st = runtime.inner.lock();
                runtime.inner.evict_terminal_locked(&mut st, u64::MAX);
            }
            let (mut cursor, mut got) = (None, Vec::new());
            loop {
                let page = runtime
                    .scan_job_metadata(JobScan {
                        archived,
                        from_ms,
                        to_ms,
                        limit: 2,
                        cursor,
                        namespace: None,
                    })
                    .await
                    .unwrap();
                got.extend(page.jobs.into_iter().map(|j| (j.namespace, j.job_id)));
                cursor = page.next_page_token;
                if cursor.is_none() {
                    break;
                }
            }
            got.sort();
            assert_eq!(got, expected);
        }
        runtime.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
