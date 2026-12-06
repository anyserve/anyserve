# Changelog

All notable changes to AnyServe are documented in this file.

## v0.8.0 (2026-12-06)

### Performance and memory

- Cut `S2` streaming control-plane RSS by 82.4% (423.4 MiB to 74.7 MiB) by compacting `LogEntry` from 176 B to 72 B, freeing `JobLog` `VecDeque` capacity to 0 bytes after terminal compaction, replacing `Arc<Notify>` with inline `Waker` slots, batching `ByteBudget` credits, and coalescing cumulative `AttemptDown::Ack` frames.
- Increased `S1` high-concurrency buffered throughput (`C=64`) by 56.3% (10,809 to 16,896 req/s) and cut `S1-c16` max tail latency by 93.8% (98.3 ms to 6.1 ms) by moving thread-local UUIDv4 generation, causal `Timers`, `pb::Assign` construction and channel sends, and follower wakeups outside global `Inner::state`, splitting `JobMeta` from `JobPayload`, and materializing `JobIndex` B-trees lazily.
- Increased `S3` durable throughput (`PRAGMA synchronous = FULL`) by 74.1% (675 to 1,175 req/s), cut p50 by 39.6% (22.49 to 13.58 ms), and cut p99 by 64.7% (48.03 to 16.96 ms) by coalescing `Accept` and first `AttemptStart` when an idle worker is ready (3 fsyncs to 2), moving SQLite commits onto a dedicated `libsqlite3-sys` prepared-statement thread with microsecond `Condvar` wave coalescing, and moving `PASSIVE` WAL checkpoints off the commit path.
- Added zero-copy WebSocket protobuf decoding, batched outbound WebSocket flushing, zero-copy direct transfer receives, O(1) direct store eviction, and persistent HTTP/2 `ChannelPool` forwarding across standby leaders and gateway peers.

### High availability, sharding, and persistence

- Added sharded multi-leader control planes, stateless `anyserve gateway`, `anyserve db` shard management commands, PostgreSQL v6 sharded schema, and Redis and NATS watch relays.
- Hardened PostgreSQL v5 leader lease fencing with local monotonic lease deadlines, `FOR KEY SHARE` and `FOR UPDATE` lock-mode separation, failover recovery, and cluster settings persistence across leader transitions.
- Persisted the worker registry across SQLite, PostgreSQL, and Cloudflare Durable Objects, and surfaced offline workers, interface status cues, and the **Forget** action in the embedded Console.
- Fixed Helm PostgreSQL HA rollout deadlocks with stateless Deployments, headless Services, and optional PDBs, and added a runnable Docker Compose HA stack in `deploy/ha/` (Helm chart bumped to `0.3.0`).
- Added graceful drain ordering, leader discovery headers, multi-replica HA `anyserve doctor` checks, and bounded jittered failover retries across Rust and Python clients.

### Architecture, soundness, and bug fixes

- Unified leader lease renewal (`ActiveTermSlot`), group-commit batching (`JournalQueue`), and PostgreSQL v5 and v6 SQL generation across journal backends, fixing two Cloudflare lease-fencing and worker-dedup drift bugs.
- Centralized HTTP and WebSocket wire constants and status code maps in `anyserve-proto::wire`.
- Removed `unsafe MaybeUninit` from session selection via O(1) reservoir P2C sampling, and encoded `libsqlite3-sys` `SQLITE_STATIC` borrow lifetimes, `Rc<RawDb>` drop ordering, and `StepRow` preconditions into Rust types.
- Fixed stale shard-0 `AppState.runtime` in Console handlers, 2-peer gateway round-robin failover, rebalance epoch millisecond conversion, multi-shard revocation disconnects, dead client failover jitter, WebSocket inbound starvation, and scoped-ID error leaks.
- Added `anyserve.universe` connector guides (OpenAI, vLLM, Ollama, Triton, YOLO, SmolVLA, ComfyUI, ROS 2) and repository verification guidelines in [AGENTS.md](AGENTS.md).

## v0.7.0 (2026-11-28)

- Added the live runtime **Settings** page (`/settings`) and `/api/settings` endpoint in the embedded Console.
- Added SHA-256 verified installers (`install.sh` and `install.ps1`), `scripts/bump-version.py`, Linux ARM64 glibc 2.28 release binaries with Ubuntu 22.04 smoke tests, and multi-arch Docker images.
- Added the Astro Starlight documentation site ([anyserve.github.io/anyserve](https://anyserve.github.io/anyserve/)).
- Optimized Rust control-plane streaming locks and SQLite group commit, Cloudflare DO native scheduler and SQLite billing, and Console Arrow IPC serialization.
- Added path-filtered CI workflows with fast push and PR gates plus scheduled full-matrix runs.

## v0.6.0 (2026-11-28)

- Published initial prebuilt multi-platform CLI archives, Python `anyserve-runtime` wheels on PyPI, embedded React Console with DuckDB-WASM Explore, and Cloudflare Durable Objects deployment support.
