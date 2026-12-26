//! Prometheus snapshots of the shared Runtime, independent of client ingress.

use std::collections::BTreeMap;
use std::fmt::Write;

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
    let snapshot = router.snapshot();
    let health = snapshot.health;
    let stats = snapshot.stats;
    let primary = router.primary();
    let config = primary.config();
    let live_workers = snapshot.workers.healthy;
    let active_leases = snapshot.workers.active_leases;

    let mut out = String::with_capacity(2048);

    write_header(
        &mut out,
        "anyserve_runtime_ready",
        "gauge",
        "Whether the runtime accepts new work.",
    );
    let _ = writeln!(out, "anyserve_runtime_ready {}", u8::from(health.ready));

    write_header(
        &mut out,
        "anyserve_jobs",
        "gauge",
        "Jobs currently retained in memory, by state.",
    );
    for (state, count) in [
        ("queued", stats.queued),
        ("running", stats.running),
        ("succeeded", stats.succeeded),
        ("failed", stats.failed),
        ("cancelled", stats.cancelled),
    ] {
        let _ = writeln!(out, "anyserve_jobs{{state=\"{state}\"}} {count}");
    }

    write_header(
        &mut out,
        "anyserve_jobs_submitted_total",
        "counter",
        "Total jobs admitted since this Runtime started.",
    );
    let _ = writeln!(
        out,
        "anyserve_jobs_submitted_total {}",
        stats.jobs_submitted_total
    );

    write_header(
        &mut out,
        "anyserve_jobs_completed_total",
        "counter",
        "Total jobs completed since this Runtime started, by terminal state.",
    );
    for (state, count) in [
        ("succeeded", stats.jobs_succeeded_total),
        ("failed", stats.jobs_failed_total),
        ("cancelled", stats.jobs_cancelled_total),
    ] {
        let _ = writeln!(
            out,
            "anyserve_jobs_completed_total{{state=\"{state}\"}} {count}"
        );
    }

    write_header(
        &mut out,
        "anyserve_attempts_started_total",
        "counter",
        "Total execution attempts assigned since this Runtime started.",
    );
    let _ = writeln!(
        out,
        "anyserve_attempts_started_total {}",
        stats.attempts_started_total
    );

    write_header(
        &mut out,
        "anyserve_auth_rejections_total",
        "counter",
        "Total authentication/authorization rejections.",
    );
    let _ = writeln!(
        out,
        "anyserve_auth_rejections_total {}",
        auth.auth_rejections_total()
    );

    let sync_ok = revocation_sync_ok.or_else(|| auth.revocation_last_sync_at_ms().map(|_| true));
    if let Some(ok) = sync_ok {
        write_header(
            &mut out,
            "anyserve_auth_revocation_sync_ok",
            "gauge",
            "Whether the last auth revocation sync succeeded (1 = ok, 0 = failing or unsynced).",
        );
        let _ = writeln!(out, "anyserve_auth_revocation_sync_ok {}", u8::from(ok));
    }
    if let Some(last_sync_ms) = auth.revocation_last_sync_at_ms() {
        write_header(
            &mut out,
            "anyserve_auth_revocation_last_sync_age_seconds",
            "gauge",
            "Seconds since the last successful revocation sync.",
        );
        let age_secs = now_ms().saturating_sub(last_sync_ms) as f64 / 1000.0;
        let _ = writeln!(
            out,
            "anyserve_auth_revocation_last_sync_age_seconds {age_secs}"
        );
    }

    write_header(
        &mut out,
        "anyserve_live_workers",
        "gauge",
        "Connected, non-draining workers.",
    );
    let _ = writeln!(out, "anyserve_live_workers {live_workers}");

    write_header(
        &mut out,
        "anyserve_offline_workers",
        "gauge",
        "Registered workers currently offline (retained in worker registry).",
    );
    let _ = writeln!(out, "anyserve_offline_workers {}", snapshot.workers.offline);

    write_header(
        &mut out,
        "anyserve_sessions",
        "gauge",
        "Retained worker sessions, including reconnect grace.",
    );
    let _ = writeln!(out, "anyserve_sessions {}", stats.sessions);

    write_header(
        &mut out,
        "anyserve_active_leases",
        "gauge",
        "Active worker leases, including reconnect grace.",
    );
    let _ = writeln!(out, "anyserve_active_leases {active_leases}");

    let budgets = [
        ("input", stats.input_bytes, config.max_pending_bytes),
        ("result", stats.result_bytes, config.max_result_bytes),
        ("event", stats.event_bytes, config.max_event_bytes),
    ];
    write_header(
        &mut out,
        "anyserve_budget_bytes",
        "gauge",
        "Bytes currently reserved in each shared Runtime budget.",
    );
    for (budget, used, _) in budgets {
        let _ = writeln!(out, "anyserve_budget_bytes{{budget=\"{budget}\"}} {used}");
    }
    write_header(
        &mut out,
        "anyserve_budget_limit_bytes",
        "gauge",
        "Configured byte limit for each shared Runtime budget.",
    );
    for (budget, _, limit) in budgets {
        let _ = writeln!(
            out,
            "anyserve_budget_limit_bytes{{budget=\"{budget}\"}} {limit}"
        );
    }

    if !stats.interfaces.is_empty() {
        write_interface_families(&mut out, &stats.interfaces);
    }
    if !stats.pools.is_empty() {
        write_pool_families(&mut out, &stats.pools);
    }
    if let Some(journal) = stats.journal {
        write_header(
            &mut out,
            "anyserve_journal_pending_ops",
            "gauge",
            "Outstanding journal operations.",
        );
        let _ = writeln!(out, "anyserve_journal_pending_ops {}", journal.pending_ops);

        write_header(
            &mut out,
            "anyserve_journal_committed_ops_total",
            "counter",
            "Journal operations committed since this Runtime started.",
        );
        let _ = writeln!(
            out,
            "anyserve_journal_committed_ops_total {}",
            journal.committed_ops
        );

        write_header(
            &mut out,
            "anyserve_journal_committed_batches_total",
            "counter",
            "Journal transaction batches committed since this Runtime started.",
        );
        let _ = writeln!(
            out,
            "anyserve_journal_committed_batches_total {}",
            journal.committed_batches
        );

        write_header(
            &mut out,
            "anyserve_journal_last_batch_size",
            "gauge",
            "Number of operations in the last committed journal batch.",
        );
        let _ = writeln!(
            out,
            "anyserve_journal_last_batch_size {}",
            journal.last_batch_size
        );

        write_header(
            &mut out,
            "anyserve_journal_last_commit_duration_seconds",
            "gauge",
            "Duration in seconds of the last committed journal batch.",
        );
        let _ = writeln!(
            out,
            "anyserve_journal_last_commit_duration_seconds {}",
            journal.last_commit_micros as f64 / 1_000_000.0
        );
    }
    #[cfg(feature = "direct")]
    if let Some(relay) = p2p_relay {
        write_header(
            &mut out,
            "anyserve_p2p_relay_clients",
            "gauge",
            "Currently connected iroh P2P relay clients.",
        );
        let _ = writeln!(out, "anyserve_p2p_relay_clients {}", relay.active_clients);

        write_header(
            &mut out,
            "anyserve_p2p_relay_max_clients",
            "gauge",
            "Configured maximum concurrent iroh P2P relay clients.",
        );
        let _ = writeln!(out, "anyserve_p2p_relay_max_clients {}", relay.max_clients);

        write_header(
            &mut out,
            "anyserve_p2p_relay_accepts_total",
            "counter",
            "Total iroh P2P relay client connections accepted.",
        );
        let _ = writeln!(out, "anyserve_p2p_relay_accepts_total {}", relay.accepts);

        write_header(
            &mut out,
            "anyserve_p2p_relay_disconnects_total",
            "counter",
            "Total iroh P2P relay client connections disconnected.",
        );
        let _ = writeln!(
            out,
            "anyserve_p2p_relay_disconnects_total {}",
            relay.disconnects
        );

        write_header(
            &mut out,
            "anyserve_p2p_relay_bytes_sent_total",
            "counter",
            "Total bytes forwarded to clients by the embedded iroh P2P relay.",
        );
        let _ = writeln!(
            out,
            "anyserve_p2p_relay_bytes_sent_total {}",
            relay.bytes_sent
        );

        write_header(
            &mut out,
            "anyserve_p2p_relay_bytes_recv_total",
            "counter",
            "Total bytes received from clients by the embedded iroh P2P relay.",
        );
        let _ = writeln!(
            out,
            "anyserve_p2p_relay_bytes_recv_total {}",
            relay.bytes_recv
        );

        write_header(
            &mut out,
            "anyserve_p2p_relay_packets_sent_total",
            "counter",
            "Total datagram frames sent by the embedded iroh P2P relay.",
        );
        let _ = writeln!(
            out,
            "anyserve_p2p_relay_packets_sent_total {}",
            relay.send_packets_sent
        );

        write_header(
            &mut out,
            "anyserve_p2p_relay_packets_recv_total",
            "counter",
            "Total datagram frames received by the embedded iroh P2P relay.",
        );
        let _ = writeln!(
            out,
            "anyserve_p2p_relay_packets_recv_total {}",
            relay.send_packets_recv
        );

        write_header(
            &mut out,
            "anyserve_p2p_relay_packets_dropped_total",
            "counter",
            "Total datagram frames dropped by the embedded iroh P2P relay.",
        );
        let _ = writeln!(
            out,
            "anyserve_p2p_relay_packets_dropped_total {}",
            relay.send_packets_dropped
        );
    }
    out
}

fn write_header(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
}

fn cap_series<K, V: Default>(
    map: &BTreeMap<K, V>,
    is_other: impl Fn(&K) -> bool,
    merge: impl Fn(&mut V, &V),
) -> (Vec<(&K, &V)>, Option<V>) {
    if map.len() <= MAX_METRIC_SERIES {
        return (map.iter().collect(), None);
    }
    let mut explicit = Vec::with_capacity(MAX_METRIC_SERIES);
    let mut other: Option<V> = None;
    for (key, value) in map {
        if !is_other(key) && explicit.len() < MAX_METRIC_SERIES {
            explicit.push((key, value));
        } else {
            merge(other.get_or_insert_with(V::default), value);
        }
    }
    (explicit, other)
}

fn write_interface_family<T: std::fmt::Display>(
    out: &mut String,
    name: &str,
    help: &str,
    explicit: &[(&String, &InterfaceStats)],
    other: Option<&InterfaceStats>,
    value: impl Fn(&InterfaceStats) -> T,
) {
    write_header(out, name, "gauge", help);
    let mut emit = |iface: &str, stats: &InterfaceStats| {
        out.push_str(name);
        out.push_str("{interface=\"");
        write_escaped(out, iface);
        let _ = writeln!(out, "\"}} {}", value(stats));
    };
    for (iface, stats) in explicit {
        emit(iface, stats);
    }
    if let Some(stats) = other {
        emit(OTHER_LABEL, stats);
    }
}

fn write_interface_families(out: &mut String, interfaces: &BTreeMap<String, InterfaceStats>) {
    let (explicit, other) = cap_series(
        interfaces,
        |name| name == OTHER_LABEL,
        |acc, current| {
            acc.queued += current.queued;
            acc.running += current.running;
            acc.sessions += current.sessions;
            acc.free_slots += current.free_slots;
            acc.oldest_queued_age_ms = acc.oldest_queued_age_ms.max(current.oldest_queued_age_ms);
        },
    );

    write_header(
        out,
        "anyserve_interface_jobs",
        "gauge",
        "Queued or running jobs retained per interface.",
    );
    let mut emit_jobs = |iface: &str, current: &InterfaceStats| {
        for (state, count) in [("queued", current.queued), ("running", current.running)] {
            out.push_str("anyserve_interface_jobs{interface=\"");
            write_escaped(out, iface);
            let _ = writeln!(out, "\",state=\"{state}\"}} {count}");
        }
    };
    for (iface, current) in &explicit {
        emit_jobs(iface, current);
    }
    if let Some(ref other_stats) = other {
        emit_jobs(OTHER_LABEL, other_stats);
    }

    write_interface_family(
        out,
        "anyserve_interface_oldest_queue_age_seconds",
        "Age in seconds of the oldest queued job per interface.",
        &explicit,
        other.as_ref(),
        |s| s.oldest_queued_age_ms as f64 / 1000.0,
    );
    write_interface_family(
        out,
        "anyserve_interface_sessions",
        "Retained sessions, including reconnect grace.",
        &explicit,
        other.as_ref(),
        |s| s.sessions,
    );
    write_interface_family(
        out,
        "anyserve_interface_free_slots",
        "Available execution slots per interface after credits and concurrency limits.",
        &explicit,
        other.as_ref(),
        |s| s.free_slots,
    );
}

fn write_pool_family<T: std::fmt::Display>(
    out: &mut String,
    name: &str,
    help: &str,
    explicit: &[(&(String, String, String), &PoolStats)],
    other: Option<&PoolStats>,
    value: impl Fn(&PoolStats) -> T,
) {
    write_header(out, name, "gauge", help);
    let mut emit = |ns: &str, iface: &str, pool: &str, stats: &PoolStats| {
        out.push_str(name);
        out.push_str("{namespace=\"");
        write_escaped(out, ns);
        out.push_str("\",interface=\"");
        write_escaped(out, iface);
        out.push_str("\",pool=\"");
        write_escaped(out, pool);
        let _ = writeln!(out, "\"}} {}", value(stats));
    };
    for ((ns, iface, pool), stats) in explicit {
        emit(ns, iface, pool, stats);
    }
    if let Some(stats) = other {
        emit(OTHER_LABEL, OTHER_LABEL, OTHER_LABEL, stats);
    }
}

fn write_pool_families(out: &mut String, pools: &BTreeMap<(String, String, String), PoolStats>) {
    let (explicit, other) = cap_series(
        pools,
        |(ns, iface, pool)| ns == OTHER_LABEL && iface == OTHER_LABEL && pool == OTHER_LABEL,
        |acc, current| {
            acc.sessions += current.sessions;
            acc.free_slots += current.free_slots;
            acc.active_leases += current.active_leases;
            acc.desired_additional_slots += current.desired_additional_slots;
        },
    );

    write_pool_family(
        out,
        "anyserve_pool_sessions",
        "Retained worker sessions per namespace, interface, and pool.",
        &explicit,
        other.as_ref(),
        |s| s.sessions,
    );
    write_pool_family(
        out,
        "anyserve_pool_free_slots",
        "Available execution slots per namespace, interface, and pool.",
        &explicit,
        other.as_ref(),
        |s| s.free_slots,
    );
    write_pool_family(
        out,
        "anyserve_pool_active_leases",
        "Active execution leases per namespace, interface, and pool.",
        &explicit,
        other.as_ref(),
        |s| s.active_leases,
    );
    write_pool_family(
        out,
        "anyserve_pool_desired_additional_slots",
        "Additional worker slots needed for queued demand per pool.",
        &explicit,
        other.as_ref(),
        |s| s.desired_additional_slots,
    );
}

fn write_escaped(out: &mut String, value: &str) {
    let mut last = 0;
    for (idx, ch) in value.char_indices() {
        let replacement = match ch {
            '\\' => "\\\\",
            '\n' => "\\n",
            '"' => "\\\"",
            _ => continue,
        };
        out.push_str(&value[last..idx]);
        out.push_str(replacement);
        last = idx + ch.len_utf8();
    }
    out.push_str(&value[last..]);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cap_interfaces_avoids_other_collision_and_folds_overflow() {
        let mut map = BTreeMap::new();
        map.insert(
            OTHER_LABEL.to_owned(),
            InterfaceStats {
                queued: 7,
                running: 1,
                oldest_queued_age_ms: 500,
                sessions: 2,
                free_slots: 3,
                ..Default::default()
            },
        );
        for i in 0..105 {
            map.insert(
                format!("iface.{i:03}"),
                InterfaceStats {
                    queued: 1,
                    running: 0,
                    oldest_queued_age_ms: i as u64,
                    sessions: 0,
                    free_slots: 0,
                    ..Default::default()
                },
            );
        }
        let mut out = String::new();
        write_interface_families(&mut out, &map);

        let other_queued_lines: Vec<&str> = out
            .lines()
            .filter(|l| {
                l.starts_with("anyserve_interface_jobs{interface=\"_other\",state=\"queued\"} ")
            })
            .collect();
        assert_eq!(
            other_queued_lines,
            vec!["anyserve_interface_jobs{interface=\"_other\",state=\"queued\"} 12"]
        );
        let series_count = out
            .lines()
            .filter(|l| l.starts_with("anyserve_interface_free_slots{"))
            .count();
        assert_eq!(series_count, MAX_METRIC_SERIES + 1);
    }

    #[test]
    fn cap_pools_avoids_other_collision_and_folds_overflow() {
        let mut map = BTreeMap::new();
        map.insert(
            (
                OTHER_LABEL.to_owned(),
                OTHER_LABEL.to_owned(),
                OTHER_LABEL.to_owned(),
            ),
            PoolStats {
                sessions: 4,
                free_slots: 5,
                active_leases: 2,
                desired_additional_slots: 1,
            },
        );
        for i in 0..103 {
            map.insert(
                ("default".into(), format!("iface.{i:03}"), "pool".into()),
                PoolStats {
                    sessions: 1,
                    free_slots: 1,
                    active_leases: 0,
                    desired_additional_slots: 1,
                },
            );
        }
        let mut out = String::new();
        write_pool_families(&mut out, &map);

        let other_lines: Vec<&str> = out
            .lines()
            .filter(|l| {
                l.starts_with(
                    "anyserve_pool_sessions{namespace=\"_other\",interface=\"_other\",pool=\"_other\"} ",
                )
            })
            .collect();
        assert_eq!(
            other_lines,
            vec![
                "anyserve_pool_sessions{namespace=\"_other\",interface=\"_other\",pool=\"_other\"} 7"
            ]
        );
        let series_count = out
            .lines()
            .filter(|l| l.starts_with("anyserve_pool_sessions{"))
            .count();
        assert_eq!(series_count, MAX_METRIC_SERIES + 1);
    }
}
