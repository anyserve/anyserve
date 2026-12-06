# AnyServe control-plane benchmarks

This document records the measured `v0.8.0` control-plane benchmark results, compares `v0.8.0` (`0ad45ef`) against `v0.7.0`-era main (`6f2af91`), names the active limiter for each workload, and provides commands to reproduce every number.

<p align="center">
  <img src="docs/assets/benchmarks-v0.8.svg" alt="AnyServe v0.8.0 five-round alternating A/B benchmark summary across S1 invoke-buffered, S2 invoke-stream, and S3 submit-durable workloads" width="100%" />
</p>

## Test environment

All measurements ran on a single host using release binaries built with `cargo build --release --locked -p anyserve -p anyserve-bench`.

- **CPU**: Intel Xeon Platinum 8259CL at 2.50 GHz (16 logical CPUs, full affinity `0..15`).
- **OS and toolchain**: Linux 6.14 (`x86_64`, glibc 2.39), `rustc 1.92.0`.
- **Control plane**: Production default Tokio thread pool (`TOKIO_WORKER_THREADS` unset, 16 threads), fresh SQLite WAL journal per case with `full_sync = true` (`PRAGMA synchronous = FULL`), auth disabled, `[console] enabled = false`.
- **Load roles**: `max(4, concurrency / 8)` worker processes (2 Tokio threads per process, concurrency 16 per worker) and 1 client process (4 Tokio threads, `min(concurrency, 8)` independent HTTP/2 channels).
- **Sampling protocol**: 5 alternating A/B rounds (`6f2af91` then `0ad45ef` per case), 10 seconds measurement window after 3 seconds warmup per run. CPU profiles ran in a separate sampled pass (`bench/load/run.sh --profile`) and are excluded from reported latency and throughput numbers.

## Five-round alternating A/B results (`6f2af91` vs `0ad45ef`)

Every cell shows the median across 5 runs followed by the `min..max` range. Both sides completed every run with `0` errors.

| Workload | Metric | `6f2af91` median (range) | `v0.8.0` (`0ad45ef`) median (range) | Delta |
|---|---|---:|---:|---:|
| `S1-c16` invoke-buffered | req/s | 10,332.9 (10,305.6..10,364.8) | 11,985.8 (11,972.5..12,062.9) | +16.0% |
| `S1-c16` | p50 ms | 1.49 (1.48..1.49) | 1.28 (1.28..1.29) | -13.8% |
| `S1-c16` | p99 ms | 2.72 (2.68..2.77) | 2.32 (2.31..2.35) | -14.4% |
| `S1-c16` | max ms | 98.27 (60.87..102.65) | 6.07 (4.98..16.86) | -93.8% |
| `S1-c16` | CP CPU % | 633.2 (628.9..635.3) | 603.6 (600.4..605.0) | -4.7% |
| `S1-c16` | CP RSS MiB | 93.22 (92.65..93.26) | 72.46 (71.92..72.75) | -22.3% |
| `S1-c16` | requests (5 rounds) | 516,899 | 600,102 | +16.1% |
| `S1-c64` invoke-buffered | req/s | 10,809.4 (10,635.6..10,892.6) | 16,895.8 (16,782.3..16,952.9) | +56.3% |
| `S1-c64` | p50 ms | 5.80 (5.76..5.90) | 3.69 (3.68..3.71) | -36.4% |
| `S1-c64` | p99 ms | 9.97 (9.88..10.22) | 6.47 (6.41..6.58) | -35.1% |
| `S1-c64` | max ms | 26.85 (16.88..29.18) | 19.11 (13.80..30.16) | -28.8% |
| `S1-c64` | CP CPU % | 494.2 (487.7..498.7) | 642.9 (633.1..646.2) | +30.1% |
| `S1-c64` | CP RSS MiB | 98.19 (97.62..98.70) | 76.71 (76.61..77.35) | -21.9% |
| `S1-c64` | requests (5 rounds) | 540,222 | 844,215 | +56.3% |
| `S2-c16` invoke-stream (64 x 1 KiB) | req/s | 5,847.6 (5,692.0..5,921.6) | 6,837.7 (6,817.2..6,927.2) | +16.9% |
| `S2-c16` | p50 ms | 2.65 (2.62..2.70) | 2.26 (2.23..2.26) | -14.6% |
| `S2-c16` | p99 ms | 4.65 (4.52..5.06) | 4.03 (3.93..4.08) | -13.2% |
| `S2-c16` | max ms | 19.85 (19.11..22.86) | 18.85 (18.57..20.26) | -5.0% |
| `S2-c16` | CP CPU % | 723.0 (702.2..730.0) | 659.8 (658.5..671.4) | -8.7% |
| `S2-c16` | CP RSS MiB | 423.36 (422.27..436.77) | 74.69 (74.41..74.89) | -82.4% |
| `S2-c16` | requests (5 rounds) | 291,847 | 343,339 | +17.6% |
| `S3-c16` submit-durable (`full_sync = true`) | req/s | 675.0 (671.9..683.0) | 1,175.2 (1,138.8..1,302.8) | +74.1% |
| `S3-c16` | p50 ms | 22.49 (22.36..22.61) | 13.58 (12.94..13.96) | -39.6% |
| `S3-c16` | p99 ms | 48.03 (46.97..49.56) | 16.96 (16.17..23.60) | -64.7% |
| `S3-c16` | max ms | 66.10 (57.59..69.77) | 23.75 (19.58..31.64) | -64.1% |
| `S3-c16` | CP CPU % | 92.8 (92.3..93.1) | 106.8 (105.9..117.2) | +15.1% |
| `S3-c16` | CP RSS MiB | 82.58 (81.12..83.06) | 73.22 (72.43..73.60) | -11.3% |
| `S3-c16` | requests (5 rounds) | 33,896 | 59,738 | +76.2% |

## What changed and what limits each workload now

- **`S1` invoke-buffered (`+56.3%` at `C=64`, `-93.8%` max spike at `C=16`)**: Before `v0.8.0`, global `Inner::state` spent ~64% of one logical core inside critical sections, capping `C=64` near 10.8k req/s while periodic 1-second timer heap compactions caused 98 ms spikes. Moving thread-local UUIDv4 generation, causal `Timers`, `pb::Assign` serialization and channel sends, and follower wakeups outside `Inner::state`, splitting `JobMeta` from `JobPayload`, and materializing `JobIndex` B-trees lazily removed `Inner::state` from the top-10 CPU profile. `S1-c64` now uses ~13.9 of 16 logical CPUs total (control plane 644%, workers 527%, client 220%) and is bound by HTTP/2 and gRPC framing (`H2Stream` 43.3%, `tonic::serve_connection` 30.2%, `h2::Connection` 25.0%).
- **`S2` invoke-stream (`-82.4%` CP RSS, `+16.9%` req/s, `-8.7%` CP CPU)**: Before `v0.8.0`, `JobLog::compact_locked` kept 128-slot `VecDeque<(ExecutionEvent, usize)>` buffers (~22.5 KiB per retained terminal job across 10,000 jobs) and `worker_service::receive_uploads` sent 64 separate `AttemptDown::Ack` frames per request. Compacting `LogEntry` from 176 B to 72 B, moving the retained `Finished` entry inline while freeing `VecDeque` capacity to `0` bytes, replacing `Arc<Notify>` with inline `Waker` slots, batching `ByteBudget` credits, and coalescing cumulative `Ack` frames cut control-plane RSS from 423.4 MiB to 74.7 MiB. `S2-c16` is now bound by HTTP/2 streaming framing and piping (`H2Stream` 36.3%, `PipeToSendStream` 23.3%, `receive_uploads` 20.7%).
- **`S3` submit-durable (`+74.1%` req/s, `-39.6%` p50, `-64.7%` p99)**: Before `v0.8.0`, each durable job waited on 3 serial WAL fsyncs (`Accept`, `AttemptStart`, `Terminal`), paid Tokio's 1 ms timer-wheel granularity on every `500 us` coalesce sleep, crossed `sqlx-sqlite` channels ~27 times per batch, and hit 48 to 66 ms stalls during synchronous `wal_autocheckpoint = 4000` checkpoints. Coalescing `Accept` and first `AttemptStart` into one atomic SQLite insert when an idle worker is available (3 fsyncs to 2), moving writes to a dedicated `libsqlite3-sys` prepared-statement thread with microsecond `Condvar` wave coalescing, and running `PASSIVE` WAL checkpoints asynchronously off the commit path pushed mean batch size to `15.96 / 16`. `S3-c16` is now bound by 2 serial WAL `synchronous = FULL` `fdatasync` commits plus `sqlite3VdbeExec` (26.1% of CP CPU), near the ~12.9 ms raw disk `fdatasync` plus loopback RTT floor measured on the same volume.

## Methodology notes and caveats

- **Combined client and server runs**: In the A/B comparison above, each side ran its own `anyserve` server and `anyserve-bench` client and worker binaries (`anyserve-bench` links `anyserve-client`). The delta reflects end-to-end improvements across both control plane and SDK.
- **Headless vs active Console**: `bench/load/run.sh` runs with `[console] enabled = false`, so lazy `JobIndex` B-trees remain inactive during steady-state invoke traffic. When the embedded Console polls `/api/jobs` every 0.8 to 2.0 seconds, `JobIndex` stays active and removes the lazy-index portion of `S1` gains. Measure active-console overhead separately with `bench/load/console.py`.
- **Overlapping `max ms` ranges**: `req/s`, `p50`, `p99`, and `CP RSS` ranges separated cleanly across all four workloads. Single-request `max ms` ranges overlapped on `S1-c64` (`16.88..29.18` vs `13.80..30.16`) and `S2-c16` (`19.11..22.86` vs `18.57..20.26`).

## Reproduce these benchmarks

Run the unprofiled baseline matrix:

```bash
./bench/load/run.sh --cases S1-c16,S1-c64,S2-c16,S3-c16 --duration 10s --warmup 3s --repeat 2
```

Capture separate CPU flamegraphs and `stats.json` counters:

```bash
./bench/load/run.sh --profile --duration 10s --warmup 3s
```

Measure control-plane behavior with active Console operators polling concurrently:

```bash
python3 bench/load/console.py --out bench/load/results/console-local --cases cold,S3-console --concurrency 16 --operators 2 --duration 10 --warmup 3 --repeat 1
```
