# High-Availability and Distributed Architecture Guide

This document explains how AnyServe's PostgreSQL single-leader and multi-shard high availability works, what failure modes it defends against, how it compares with other open-source HA paradigms (PostgreSQL `SKIP LOCKED`, Redis or Valkey, Raft, and sharded multi-leader), and when to adopt each topology.

<p align="center">
  <img src="https://github.com/anyserve/anyserve/releases/download/media-v0.8/ha-sharding-3d.webp" alt="AnyServe 3D multi-shard HA architecture with stateless gateway, shard leaders, optional watch relay, and PostgreSQL v6 lease fencing" width="100%" />
</p>

---

## 1. How AnyServe's Fenced PostgreSQL HA Works

AnyServe keeps scheduling entirely in memory inside one active **Leader** replica per virtual shard (`S = 1` for single-leader HA, `S = 16` or `64` for multi-shard clusters) while persisting durable jobs, worker registrations, and cluster-wide live settings to PostgreSQL (schema v6: `cluster_config`, `cluster_nodes`, `scheduler_lease`, `jobs`, `objects`, `workers`, `cluster_settings`).

### Core Safety Invariants

1. **Monotonic Fencing Token (`scheduler_lease.generation`)**
   - Every leadership acquisition atomically increments `generation` inside a `SELECT ... FOR UPDATE` transaction on `scheduler_lease(id = 1)`.
   - Every durable write batch (`BATCH_WRITE_SQL`), retention purge (`PURGE_BATCH_SQL`), and cluster settings update (`SAVE_CLUSTER_SETTINGS_SQL`) runs as a **single implicit-transaction SQL statement** gated by:
     ```sql
     WITH lease AS (
         SELECT 1 FROM scheduler_lease
         WHERE id = 1 AND holder_id = $1 AND generation = $2 AND expires_at > clock_timestamp()
         FOR KEY SHARE
     )
     ```
   - **Zero renewal starvation:** In PostgreSQL's row-lock matrix, `FOR KEY SHARE` conflicts with `FOR UPDATE` (standby takeover waits for in-flight writes to commit, and new writes see the bumped `generation` via `EvalPlanQual`), while `FOR KEY SHARE` does **not** conflict with `FOR NO KEY UPDATE` (the leader's `UPDATE scheduler_lease SET expires_at = ...` renewal). Heavy writes or purges can never starve the leader's own lease renewal.

2. **Local Monotonic Lease Deadline + Clock-Skew Safety Margin**
   - Relying solely on remote database checks leaves a split-brain window for in-memory operations (ephemeral jobs, worker dispatch, active streams) if the leader freezes (CPU stall, VM pause, network blackhole).
   - Both PostgreSQL and Cloudflare journals subtract a clock-skew safety margin (`clamp(lease_duration / 10, 50ms, 1000ms)`) from local validity and publish a lock-free monotonic `LeaseDeadline` checked synchronously on `ensure_active_leader()`, `dispatch_locked()`, `on_attempt_started()`, `session_message()`, `push_frame_live()`, `finish_attempt_with_duration()`, and `health()`.
   - If the local monotonic deadline elapses, the node synchronously self-fences before serving another RPC, clears active leases, and immediately aborts open `Watch`/`Invoke` streams with `UNAVAILABLE` so callers reconnect to the new leader without hanging.

3. **Atomic Snapshot Recovery Without Recovery Livelock**
   - Lease renewal starts **before** `load_recovery()` runs, so recovering a large queue never hits lease-expiry livelock.
   - `load_recovery()` executes inside a single `REPEATABLE READ READ ONLY` transaction so active jobs, inline objects, terminal history, worker registrations, and `cluster_settings` come from one consistent PostgreSQL snapshot.

4. **PostgreSQL Primary Failover Readiness (Patroni / CNPG / RDS Multi-AZ)**
   - Pool connections run `SELECT pg_is_in_recovery()` in `after_connect` so connections never pin to a read-only replica.
   - Transient failover SQLSTATEs (`25006 read_only_sql_transaction`, `57P01/02/03`, `55P03`, `57014`, `40001`, `08*`) close poisoned read-only connections and verify exact op identity (`spec_hash`, `attempt_id`, `winning_lease_id`, `result_digest` under an active lease check) with bounded retry instead of 256× batch splitting or false-positive commit verification.
   - Graceful `SIGTERM` calls `runtime.begin_drain()` *before* closing listeners—flipping `/readyz` and gRPC health immediately, delivering `Drain` frames to connected workers, flushing queued writes, and relinquishing `scheduler_lease` so a warm standby promotes within ~100–300ms.
   - On `lease_lost`, shutdown skips remote relinquishment and bounds pool teardown so a blackholed DB socket cannot wedge the process into a zombie state.

5. **Shared Cluster State & Client Resilience**
   - `cluster_settings` persists `/api/settings` overrides across leader failovers.
   - `scheduler_lease.advertise_endpoint` (populated from `ANYSERVE_ADVERTISE_ENDPOINT` or `console.public_endpoint`) lets standbys attach `X-Anyserve-Role: standby`, `X-Anyserve-Leader: <url>`, and `Retry-After: 1` on `/readyz` and `/leaderz`, and lets `anyserve doctor` validate multi-replica HA clusters cleanly.
   - `ExecutionClient` supports bounded jittered failover retries (`ANYSERVE_FAILOVER_TIMEOUT_MS` / `with_failover_timeout`) for both single-LB and multi-endpoint topologies, `AttemptClient` rotates across peer endpoints so durable receipt replay survives failover, and Python `ExecutionClient.result()` retries `UNAVAILABLE` transparently.

---

## 2. Comparing Open-Source HA Architectures (and Why Not Replace PG with Redis)

When designing distributed HA for a control plane, there are five well-established paradigms in open-source systems:

| Paradigm | Representative Systems | Core Mechanism | Fit for AnyServe |
|---|---|---|---|
| **1. Fenced Single-Leader + Shared RDBMS (Current AnyServe)** | AnyServe, Ray GCS (HA), Vault Active/Standby | Single in-memory scheduler + DB lease with monotonic fencing token; warm standbys gated by `/readyz` | **Best default.** Sub-ms scheduling, atomic capacity/spillover/per-key concurrency, native duplex streaming (`Invoke`/`Watch`/`Attempt`), RPO=0 for durable jobs, zero extra broker ops. |
| **2. Stateless Active-Active + PG Queue (`SKIP LOCKED`)** | Hatchet V1, River, Oban, Graphile Worker | Every API node claims rows from PG via `FOR UPDATE SKIP LOCKED` + `LISTEN/NOTIFY` | **Poor fit for AnyServe's streaming & scheduling hot path.** Turns 0.1ms in-memory matching into 5–20ms DB round-trips; PG `LISTEN/NOTIFY` has an 8 KiB cap and drops messages on disconnect, so multi-MB duplex `Invoke`/`Attempt` streams cannot cross nodes. |
| **3. Redis / Valkey as Primary Queue & Lock Store** | BullMQ, Asynq, Celery, Sidekiq | In-memory Redis Streams/Lists + Lua scripts; Redis Sentinel or Cluster for HA | **Unsafe as sole durable source of truth.** Redis master-replica replication is asynchronous (RPO > 0 on failover); Redlock lacks monotonic fencing tokens (Kleppmann critique); RAM ceiling constrains multi-MB payloads and long retention. |
| **4. Dual-Store Hybrid: PostgreSQL (Truth) + Redis/Valkey or NATS (Event/Stream Relay)** | Prefect 3 (`prefect-redis` + PG), scalable WebSocket hubs | PG owns durable state; Redis Streams/PubSub or NATS relays live events/frames across stateless ingress gateways | **Viable Phase 2 extension** *strictly as an optional ingress/fan-out relay* when single-node TCP/WebSocket fan-out (>50k concurrent clients) or multi-AZ read scaling becomes the bottleneck—never replacing PG as the fenced source of truth. |
| **5. Embedded Raft Consensus or Sharded Multi-Leader** | Nomad, etcd, NATS JetStream (Raft); Temporal (History Shards + Ring) | 3/5-node Raft quorum, or consistent-hash partitioning (`shard_id`) with one leader per shard | **Raft:** High operational cost (quorum, snapshots, membership changes) vs. managed PG.<br>**PG Sharded Multi-Leader:** **Best Phase 3 scale-out path**—partition `scheduler_lease` by `shard_id` (e.g., `hash(namespace)`), keeping sub-ms in-memory scheduling per shard while scaling horizontally across N leaders. |

### Key Takeaways on Introducing Redis / Valkey

- **Do NOT replace PostgreSQL with Redis for durable job state or leader fencing.** Redis failover can lose acknowledged writes (asynchronous replication) and provides no storage-enforced fencing token equivalent to PostgreSQL's single-statement `WITH lease AS (... FOR KEY SHARE)` CTE.
- **When Redis/Valkey (or NATS) *does* add real value:** If a deployment grows past what one leader's network interface can fan out (tens of thousands of simultaneous `Watch` / Console subscribers or multi-region edge ingress), stateless gateway nodes can terminate TLS/WebSocket connections and relay ephemeral `Watch`/`Invoke` frames over Redis Streams or NATS while keeping PostgreSQL as the sole fenced durable truth.

---

## 3. Operational Limitations & Known Trade-offs

Even with hardened PostgreSQL fencing, single-leader Active-Passive HA has explicit trade-offs operators should plan around:

1. **In-flight ephemeral jobs & streams reset on leader failover:** Ephemeral `Invoke`/`Execute` jobs and active `Watch` streams live in the leader's memory and receive `UNAVAILABLE` on failover (clients reconnect/retry; durable jobs recover automatically if `max_attempts >= 2`).
2. **In-flight durable attempts restart on failover:** Active leases are not replicated per-frame; when a leader crashes, recovered durable jobs are re-queued on the new leader (`attempt_count` increments). Only already-committed terminal outcomes support idempotent receipt replay (`AttemptLink::Replay`).
3. **Failover blackout window:** Graceful shutdown (`SIGTERM`) hands off leadership in ~100–300ms; hard crash (`SIGKILL`) requires `lease_duration_ms` (default 5s) + `poll_interval_ms` (100ms) + LB readiness check interval. Set `ANYSERVE_FAILOVER_TIMEOUT_MS=8000` (or `>= lease_duration_ms + 3000`) on clients behind a single LoadBalancer or multi-endpoint list to absorb crash failover smoothly.
4. **PostgreSQL itself must be HA:** AnyServe delegates database HA to PostgreSQL (CloudNativePG, Patroni, AWS RDS Multi-AZ, or managed HA Postgres). A single un-replicated Postgres instance remains a single point of failure.

---

## 4. Architecture Evolution Status

- **Phase 1 (Implemented):** Hardened fenced PostgreSQL single-leader HA (`FOR KEY SHARE` and `FOR UPDATE`, local monotonic `LeaseDeadline`, atomic `REPEATABLE READ` recovery with concurrent renewal, `pg_is_in_recovery()` failover protection, `cluster_settings` and `advertise_endpoint`, non-deadlocking Kubernetes `Deployment` Helm chart, local `deploy/ha` Compose stack, and jittered client and attempt failover).
- **Phase 2 (Implemented in `v0.8.0`):** Stateless `anyserve gateway` nodes forwarding requests and coalescing `Watch` streams, with optional Redis or NATS live event fan-out (`--relay-redis-url`) while PostgreSQL remains the authoritative fenced journal.
- **Phase 3 (Implemented in `v0.8.0`):** Multi-shard horizontal scale-out by `namespace` (`shard_id = xxhash3_64(namespace) % S`, schema v6 `scheduler_lease` keyed by `shard_id`), incremental minimal-churn shard rebalancing, and offline resharding via `anyserve db reshard`. See [distributed-sharding-design.md](distributed-sharding-design.md) for the full engineering contract.
