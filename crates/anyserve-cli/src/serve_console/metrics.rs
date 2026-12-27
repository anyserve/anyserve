//! Prometheus metrics rendering for the shared Runtime.

use std::collections::BTreeMap;
use std::fmt::{Display, Write};

use anyserve_core::auth::AuthPolicy;
use anyserve_core::now_ms;
use anyserve_core::router::RuntimeRouter;
use anyserve_core::runtime::api::{InterfaceStats, PoolStats};

const MAX_METRIC_SERIES: usize = 100;
const OTHER_LABEL: &str = "_other";

#[cfg(feature = "direct")]
use crate::p2p_relay::P2pRelayMetricsSnapshot;

pub(super) fn render(
    router: &RuntimeRouter,
    auth: &AuthPolicy,
    revocation_sync_ok: Option<bool>,
    #[cfg(feature = "direct")] p2p_relay: Option<P2pRelayMetricsSnapshot>,
) -> String {
    let snap = router.snapshot();
    let (health, stats) = (snap.health, snap.stats);
    let primary = router.primary();
    let config = primary.config();
    let mut out = String::with_capacity(4096);

    scalar(
        &mut out,
        "anyserve_runtime_ready",
        "gauge",
        "Whether the runtime accepts new work.",
        u8::from(health.ready),
    );
    labeled(
        &mut out,
        "anyserve_jobs",
        "gauge",
        "Jobs currently retained in memory, by state.",
        "state",
        &[
            ("queued", stats.queued),
            ("running", stats.running),
            ("succeeded", stats.succeeded),
            ("failed", stats.failed),
            ("cancelled", stats.cancelled),
        ],
    );
    scalar(
        &mut out,
        "anyserve_jobs_submitted_total",
        "counter",
        "Total jobs admitted since this Runtime started.",
        stats.jobs_submitted_total,
    );
    labeled(
        &mut out,
        "anyserve_jobs_completed_total",
        "counter",
        "Total jobs completed since this Runtime started, by terminal state.",
        "state",
        &[
            ("succeeded", stats.jobs_succeeded_total),
            ("failed", stats.jobs_failed_total),
            ("cancelled", stats.jobs_cancelled_total),
        ],
    );
    scalar(
        &mut out,
        "anyserve_attempts_started_total",
        "counter",
        "Total execution attempts assigned since this Runtime started.",
        stats.attempts_started_total,
    );
    scalar(
        &mut out,
        "anyserve_auth_rejections_total",
        "counter",
        "Total authentication/authorization rejections.",
        auth.auth_rejections_total(),
    );

    if let Some(ok) = revocation_sync_ok.or_else(|| auth.revocation_last_sync_at_ms().map(|_| true))
    {
        scalar(
            &mut out,
            "anyserve_auth_revocation_sync_ok",
            "gauge",
            "Whether the last auth revocation sync succeeded (1 = ok, 0 = failing or unsynced).",
            u8::from(ok),
        );
    }
    if let Some(last_ms) = auth.revocation_last_sync_at_ms() {
        scalar(
            &mut out,
            "anyserve_auth_revocation_last_sync_age_seconds",
            "gauge",
            "Seconds since the last successful revocation sync.",
            now_ms().saturating_sub(last_ms) as f64 / 1000.0,
        );
    }

    scalar(
        &mut out,
        "anyserve_live_workers",
        "gauge",
        "Connected, non-draining workers.",
        snap.workers.healthy,
    );
    scalar(
        &mut out,
        "anyserve_offline_workers",
        "gauge",
        "Registered workers currently offline (retained in worker registry).",
        snap.workers.offline,
    );
    scalar(
        &mut out,
        "anyserve_sessions",
        "gauge",
        "Retained worker sessions, including reconnect grace.",
        stats.sessions,
    );
    scalar(
        &mut out,
        "anyserve_active_leases",
        "gauge",
        "Active worker leases, including reconnect grace.",
        snap.workers.active_leases,
    );

    labeled(
        &mut out,
        "anyserve_budget_bytes",
        "gauge",
        "Bytes currently reserved in each shared Runtime budget.",
        "budget",
        &[
            ("input", stats.input_bytes),
            ("result", stats.result_bytes),
            ("event", stats.event_bytes),
        ],
    );
    labeled(
        &mut out,
        "anyserve_budget_limit_bytes",
        "gauge",
        "Configured byte limit for each shared Runtime budget.",
        "budget",
        &[
            ("input", config.max_pending_bytes),
            ("result", config.max_result_bytes),
            ("event", config.max_event_bytes),
        ],
    );

    if !stats.interfaces.is_empty() {
        write_interface_families(&mut out, &stats.interfaces);
    }
    if !stats.pools.is_empty() {
        write_pool_families(&mut out, &stats.pools);
    }
    if let Some(j) = stats.journal {
        scalar(
            &mut out,
            "anyserve_journal_pending_ops",
            "gauge",
            "Outstanding journal operations.",
            j.pending_ops,
        );
        scalar(
            &mut out,
            "anyserve_journal_committed_ops_total",
            "counter",
            "Journal operations committed since this Runtime started.",
            j.committed_ops,
        );
        scalar(
            &mut out,
            "anyserve_journal_committed_batches_total",
            "counter",
            "Journal transaction batches committed since this Runtime started.",
            j.committed_batches,
        );
        scalar(
            &mut out,
            "anyserve_journal_last_batch_size",
            "gauge",
            "Number of operations in the last committed journal batch.",
            j.last_batch_size,
        );
        scalar(
            &mut out,
            "anyserve_journal_last_commit_duration_seconds",
            "gauge",
            "Duration in seconds of the last committed journal batch.",
            j.last_commit_micros as f64 / 1_000_000.0,
        );
    }
    #[cfg(feature = "direct")]
    if let Some(r) = p2p_relay {
        for (name, kind, help, val) in [
            (
                "anyserve_p2p_relay_clients",
                "gauge",
                "Currently connected iroh P2P relay clients.",
                r.active_clients as u64,
            ),
            (
                "anyserve_p2p_relay_max_clients",
                "gauge",
                "Configured maximum concurrent iroh P2P relay clients.",
                r.max_clients as u64,
            ),
            (
                "anyserve_p2p_relay_accepts_total",
                "counter",
                "Total iroh P2P relay client connections accepted.",
                r.accepts,
            ),
            (
                "anyserve_p2p_relay_disconnects_total",
                "counter",
                "Total iroh P2P relay client connections disconnected.",
                r.disconnects,
            ),
            (
                "anyserve_p2p_relay_bytes_sent_total",
                "counter",
                "Total bytes forwarded to clients by the embedded iroh P2P relay.",
                r.bytes_sent,
            ),
            (
                "anyserve_p2p_relay_bytes_recv_total",
                "counter",
                "Total bytes received from clients by the embedded iroh P2P relay.",
                r.bytes_recv,
            ),
            (
                "anyserve_p2p_relay_packets_sent_total",
                "counter",
                "Total datagram frames sent by the embedded iroh P2P relay.",
                r.send_packets_sent,
            ),
            (
                "anyserve_p2p_relay_packets_recv_total",
                "counter",
                "Total datagram frames received by the embedded iroh P2P relay.",
                r.send_packets_recv,
            ),
            (
                "anyserve_p2p_relay_packets_dropped_total",
                "counter",
                "Total datagram frames dropped by the embedded iroh P2P relay.",
                r.send_packets_dropped,
            ),
        ] {
            scalar(&mut out, name, kind, help, val);
        }
    }
    out
}

fn header(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}

fn scalar(out: &mut String, name: &str, kind: &str, help: &str, val: impl Display) {
    header(out, name, kind, help);
    let _ = writeln!(out, "{name} {val}");
}

fn labeled<V: Display>(
    out: &mut String,
    name: &str,
    kind: &str,
    help: &str,
    label: &str,
    rows: &[(&str, V)],
) {
    header(out, name, kind, help);
    for (k, v) in rows {
        let _ = writeln!(out, "{name}{{{label}=\"{k}\"}} {v}");
    }
}

type CappedSeries<'a, K, V> = (Option<Vec<(&'a K, &'a V)>>, Option<V>);

fn cap_series<K, V: Default>(
    map: &BTreeMap<K, V>,
    is_other: impl Fn(&K) -> bool,
    merge: impl Fn(&mut V, &V),
) -> CappedSeries<'_, K, V> {
    if map.len() <= MAX_METRIC_SERIES {
        return (None, None);
    }
    let mut explicit = Vec::with_capacity(MAX_METRIC_SERIES);
    let mut other: Option<V> = None;
    for (k, v) in map {
        if !is_other(k) && explicit.len() < MAX_METRIC_SERIES {
            explicit.push((k, v));
        } else {
            merge(other.get_or_insert_with(V::default), v);
        }
    }
    (Some(explicit), other)
}

fn write_interface_families(out: &mut String, interfaces: &BTreeMap<String, InterfaceStats>) {
    let (capped, other) = cap_series(
        interfaces,
        |n| n == OTHER_LABEL,
        |acc, c| {
            acc.queued += c.queued;
            acc.running += c.running;
            acc.sessions += c.sessions;
            acc.free_slots += c.free_slots;
            acc.oldest_queued_age_ms = acc.oldest_queued_age_ms.max(c.oldest_queued_age_ms);
        },
    );
    fn for_each_iface(
        out: &mut String,
        interfaces: &BTreeMap<String, InterfaceStats>,
        capped: Option<&[(&String, &InterfaceStats)]>,
        other: Option<&InterfaceStats>,
        mut f: impl FnMut(&mut String, &str, &InterfaceStats),
    ) {
        match capped {
            Some(list) => {
                for &(k, v) in list {
                    f(out, k, v);
                }
            }
            None => {
                for (k, v) in interfaces {
                    f(out, k, v);
                }
            }
        }
        if let Some(o) = other {
            f(out, OTHER_LABEL, o);
        }
    }

    header(
        out,
        "anyserve_interface_jobs",
        "gauge",
        "Queued or running jobs retained per interface.",
    );
    for_each_iface(
        out,
        interfaces,
        capped.as_deref(),
        other.as_ref(),
        |out, iface, s| {
            for (state, count) in [("queued", s.queued), ("running", s.running)] {
                out.push_str("anyserve_interface_jobs{interface=\"");
                write_escaped(out, iface);
                let _ = writeln!(out, "\",state=\"{state}\"}} {count}");
            }
        },
    );

    for (name, help, fmt) in [
        (
            "anyserve_interface_oldest_queue_age_seconds",
            "Age in seconds of the oldest queued job per interface.",
            (|out: &mut String, s: &InterfaceStats| {
                let _ = writeln!(out, "\"}} {}", s.oldest_queued_age_ms as f64 / 1000.0);
            }) as fn(&mut String, &InterfaceStats),
        ),
        (
            "anyserve_interface_sessions",
            "Retained sessions, including reconnect grace.",
            |out, s| {
                let _ = writeln!(out, "\"}} {}", s.sessions);
            },
        ),
        (
            "anyserve_interface_free_slots",
            "Available execution slots per interface after credits and concurrency limits.",
            |out, s| {
                let _ = writeln!(out, "\"}} {}", s.free_slots);
            },
        ),
    ] {
        header(out, name, "gauge", help);
        for_each_iface(
            out,
            interfaces,
            capped.as_deref(),
            other.as_ref(),
            |out, iface, s| {
                out.push_str(name);
                out.push_str("{interface=\"");
                write_escaped(out, iface);
                fmt(out, s);
            },
        );
    }
}

fn write_pool_families(out: &mut String, pools: &BTreeMap<(String, String, String), PoolStats>) {
    let (capped, other) = cap_series(
        pools,
        |(ns, i, p)| ns == OTHER_LABEL && i == OTHER_LABEL && p == OTHER_LABEL,
        |acc, c| {
            acc.sessions += c.sessions;
            acc.free_slots += c.free_slots;
            acc.active_leases += c.active_leases;
            acc.desired_additional_slots += c.desired_additional_slots;
        },
    );
    for (name, help, field) in [
        (
            "anyserve_pool_sessions",
            "Retained worker sessions per namespace, interface, and pool.",
            (|s: &PoolStats| s.sessions as u64) as fn(&PoolStats) -> u64,
        ),
        (
            "anyserve_pool_free_slots",
            "Available execution slots per namespace, interface, and pool.",
            |s| s.free_slots,
        ),
        (
            "anyserve_pool_active_leases",
            "Active execution leases per namespace, interface, and pool.",
            |s| s.active_leases as u64,
        ),
        (
            "anyserve_pool_desired_additional_slots",
            "Additional worker slots needed for queued demand per pool.",
            |s| s.desired_additional_slots as u64,
        ),
    ] {
        header(out, name, "gauge", help);
        let emit = |out: &mut String, ns: &str, iface: &str, pool: &str, s: &PoolStats| {
            out.push_str(name);
            out.push_str("{namespace=\"");
            write_escaped(out, ns);
            out.push_str("\",interface=\"");
            write_escaped(out, iface);
            out.push_str("\",pool=\"");
            write_escaped(out, pool);
            let _ = writeln!(out, "\"}} {}", field(s));
        };
        match &capped {
            Some(list) => {
                for &((ns, i, p), s) in list {
                    emit(out, ns, i, p, s);
                }
            }
            None => {
                for ((ns, i, p), s) in pools {
                    emit(out, ns, i, p, s);
                }
            }
        }
        if let Some(ref o) = other {
            emit(out, OTHER_LABEL, OTHER_LABEL, OTHER_LABEL, o);
        }
    }
}

fn write_escaped(out: &mut String, value: &str) {
    let mut last = 0;
    for (idx, ch) in value.char_indices() {
        let rep = match ch {
            '\\' => "\\\\",
            '\n' => "\\n",
            '"' => "\\\"",
            _ => continue,
        };
        out.push_str(&value[last..idx]);
        out.push_str(rep);
        last = idx + ch.len_utf8();
    }
    out.push_str(&value[last..]);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn series_capping_avoids_other_collision_and_folds_overflow() {
        let mut ifaces = BTreeMap::from([(
            OTHER_LABEL.to_owned(),
            InterfaceStats {
                queued: 7,
                ..Default::default()
            },
        )]);
        for i in 0..105 {
            ifaces.insert(
                format!("iface.{i:03}"),
                InterfaceStats {
                    queued: 1,
                    ..Default::default()
                },
            );
        }
        let mut out = String::new();
        write_interface_families(&mut out, &ifaces);
        let other_lines: Vec<_> = out
            .lines()
            .filter(|l| {
                l.starts_with("anyserve_interface_jobs{interface=\"_other\",state=\"queued\"} ")
            })
            .collect();
        assert_eq!(
            other_lines,
            vec!["anyserve_interface_jobs{interface=\"_other\",state=\"queued\"} 12"]
        );
        assert_eq!(
            out.lines()
                .filter(|l| l.starts_with("anyserve_interface_free_slots{"))
                .count(),
            MAX_METRIC_SERIES + 1
        );

        let mut pools = BTreeMap::from([(
            (OTHER_LABEL.into(), OTHER_LABEL.into(), OTHER_LABEL.into()),
            PoolStats {
                sessions: 4,
                ..Default::default()
            },
        )]);
        for i in 0..103 {
            pools.insert(
                ("default".into(), format!("i.{i:03}"), "p".into()),
                PoolStats {
                    sessions: 1,
                    ..Default::default()
                },
            );
        }
        let mut pout = String::new();
        write_pool_families(&mut pout, &pools);
        assert!(pout.contains(
            "anyserve_pool_sessions{namespace=\"_other\",interface=\"_other\",pool=\"_other\"} 7\n"
        ));
        assert_eq!(
            pout.lines()
                .filter(|l| l.starts_with("anyserve_pool_sessions{"))
                .count(),
            MAX_METRIC_SERIES + 1
        );
    }
}
