# AnyServe

Call the GPU under your desk from anywhere. AnyServe is a self-hosted outbound execution and scheduling control plane packaged as a single Rust binary. Clients and workers both dial out over HTTP/2 gRPC or WebSocket (`wss://`) with zero open inbound ports. The control plane handles placement, streaming backpressure, cancellation, retries, and optional durable recovery, while workers keep all model and application code.

**[Documentation](https://anyserve.github.io/anyserve/)** | **[Live Demo](https://anyserve.arcosx.org)** | **[Architecture](https://anyserve.github.io/anyserve/guides/architecture/)** | **[Benchmarks](BENCHMARKS.md)** | **[Security](SECURITY.md)** | **[Changelog](CHANGELOG.md)** | **[Releases](https://github.com/anyserve/anyserve/releases)**

<p align="center">
  <a href="https://anyserve.github.io/anyserve/#product-tour">
    <img src="https://github.com/anyserve/anyserve/releases/download/media-v0.8/anyserve-launch.webp" alt="AnyServe product tour showing a store assistant, product recommendations, a creative workflow, vehicle detection, robotics and multi-cloud GPU routing" width="100%" />
  </a>
</p>

**[Watch the product tour · 1:48](https://anyserve.github.io/anyserve/#product-tour)** · [Download in 4K](https://github.com/anyserve/anyserve/releases/download/media-v0.8/anyserve-launch-4k.mp4)

See how one team could use its GPUs for eight applications, from answering product questions to processing invoices. Watch a multi-cloud routing simulation, then follow three real local calls in the Web Console.

## Architecture

<p align="center">
  <img src="https://github.com/anyserve/anyserve/releases/download/media-v0.8/architecture-3d.webp" alt="AnyServe 3D outbound-only architecture connecting clients and NAT-behind GPU, Mac, and robot workers to a single Rust control plane and pluggable durable journal" width="100%" />
</p>

Workers dial out only, so home GPUs, office Macs, edge robots, and cloud spot instances share one control plane without port forwarding or VPN meshes. Try the interactive 3D architecture scenes (live worker disconnect failover, `Invoke` vs `Submit`, and PostgreSQL v6 sharded HA) in the [Architecture guide](https://anyserve.github.io/anyserve/guides/architecture/).

## How AnyServe compares

Use this table to see where AnyServe fits alongside networking tunnels, cluster schedulers, hosted GPU clouds, and workflow engines.

| Tool | Inbound ports on workers | Capability and VRAM placement | Duplex streaming and backpressure | Bring your own GPUs behind NAT | Single binary with UI |
|---|---|---|---|---|---|
| **AnyServe** | None (outbound gRPC or WSS) | Yes (pools, spillover, sticky affinity) | Yes (credit flow control, drop cancels) | Yes (home GPU, Mac, Jetson, cloud spot) | Yes (embedded React Console) |
| Tailscale + Ollama or vLLM | Private mesh only | No (raw HTTP endpoints) | Depends on app | Yes | No |
| Ray Serve | Cluster ports required | Yes | Partial | Difficult across NAT | No (multi-process cluster) |
| Modal or RunPod Serverless | Managed cloud | Yes | Yes | No (vendor GPUs only) | Cloud UI only |
| Temporal or Restate | Outbound or HTTP workers | General workflows, not GPU pools | Not duplex binary streaming | Yes | Yes (Restate) |

## Install

Install the single binary on macOS, Linux, or Windows, and install the Python SDK if you write Python workers or clients.

```bash
# macOS and Linux (x86_64 and arm64, glibc 2.28+): installs ~/.local/bin/anyserve with SHA-256 verification
curl -fsSL https://anyserve.github.io/anyserve/install.sh | sh

# Windows (PowerShell x86_64)
irm https://anyserve.github.io/anyserve/install.ps1 | iex

# Python SDK (Python 3.10 or newer)
pip install anyserve-runtime
```

You can also run the container image with `docker run --rm -p 50052:50052 -p 3001:3001 ghcr.io/anyserve/anyserve:v0.8.0 serve --grpc-host 0.0.0.0 --console-listen 0.0.0.0:3001 --auto-token`. To build from source, install Rust ([rust-toolchain.toml](rust-toolchain.toml)) and `protoc`, then run `cargo build --locked -p anyserve`.

## Quick start

These three commands start a control plane, connect an outbound Python worker without cloning this repository, and run an end-to-end invocation.

1. Start the control plane with the embedded Web Console and generated tokens.

   ```bash
   anyserve serve --console-listen 127.0.0.1:3001 --auto-token
   ```

   The server prints one `worker` token and one `client` token.

2. Start an outbound echo worker in a second terminal using the printed `worker` token.

   ```bash
   ANYSERVE_TOKEN="<worker-token>" python3 -c 'from anyserve import serve, worker
   @worker(interface="demo.echo.v1", max_active_leases=4)
   def echo(payload: bytes) -> bytes:
       return payload
   serve(echo)'
   ```

3. Invoke the worker in a third terminal using the printed `client` token.

   ```bash
   ANYSERVE_TOKEN="<client-token>" anyserve invoke demo.echo.v1 --input "hello AnyServe"
   ```

   The command prints `hello AnyServe`. Open `http://127.0.0.1:3001` to view the live worker, the execution trace waterfall, DuckDB-WASM SQL explore, and live runtime **Settings** at `/settings`.

To expose port `3001` over `wss://` without a server or domain, run `cloudflared tunnel --url http://127.0.0.1:3001`. See [Quick Tunnel](docs/deployment.md#zero-vps-quick-tunnel) for details. Pass `--ephemeral` to disable SQLite persistence, or pass `--config examples/server.toml` to load a declarative configuration file. The full echo script lives at [examples/python/worker.py](examples/python/worker.py).

## Embedded Web Console

Release binaries and the official container image embed the React Console with zero external database or Grafana stack required.

| Live Fleet & Journal Overview | Durable Trace Waterfall & Payloads | In-Browser DuckDB-WASM SQL Explore |
|---|---|---|
| ![Console Overview](https://github.com/anyserve/anyserve/releases/download/media-v0.8/console-overview.png) | ![Console Trace Waterfall](https://github.com/anyserve/anyserve/releases/download/media-v0.8/console-waterfall.png) | ![Console DuckDB-WASM Explore](https://github.com/anyserve/anyserve/releases/download/media-v0.8/console-explore.png) |

## Wrap any local HTTP model in 9 lines

AnyServe core never hosts weights or forces a fixed schema. Workers wrap any local server you already run, such as FastAPI, vLLM, Ollama, or Triton HTTP ([examples/python/local_model_worker.py](examples/python/local_model_worker.py)).

```python
import os, urllib.request
from anyserve import serve, worker

MODEL_URL = os.environ.get("MODEL_URL", "http://127.0.0.1:8000/predict")

@worker(interface=os.environ.get("ANYSERVE_INTERFACE", "demo.local_model.v1"), max_active_leases=4)
def predict(payload: bytes) -> bytes:
    req = urllib.request.Request(MODEL_URL, data=payload, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        return resp.read()

serve(predict)
```

Ready-made connectors for OpenAI-compatible servers (vLLM, Ollama, local HTTP proxy), Triton, YOLO, SmolVLA, ComfyUI custom nodes, and ROS 2 perception and VLA nodes live in [anyserve.universe](https://github.com/anyserve/anyserve.universe). Read the integration walkthroughs in [Examples](docs/examples.md) or on the [documentation site](https://anyserve.github.io/anyserve/examples/overview/).

## Benchmarks

<p align="center">
  <img src="docs/assets/benchmarks-v0.8.svg" alt="AnyServe v0.8.0 five-round alternating A/B benchmark chart showing +56.3% invoke throughput, -82.4% streaming RSS, +74.1% durable SQLite FULL throughput, and -93.8% tail spike reduction" width="100%" />
</p>

Measured on `v0.8.0` (`0ad45ef`) on a 16-vCPU Intel Xeon Platinum 8259CL host running Linux 6.14 (`rustc 1.92.0`, SQLite WAL with `PRAGMA synchronous = FULL`, headless control plane, 5 alternating runs, 0 errors across 1,847,394 completed requests).

| Scenario | Concurrency | Median req/s | Median p50 | Median p99 | Control-plane RSS | Active limiter |
|---|---:|---:|---:|---:|---:|---|
| `S1` invoke-buffered | 16 | 11,986 | 1.28 ms | 2.32 ms | 72.5 MiB | HTTP/2 and gRPC framing |
| `S1` invoke-buffered | 64 | 16,896 | 3.69 ms | 6.47 ms | 76.7 MiB | HTTP/2 framing across ~14 of 16 vCPUs |
| `S2` invoke-stream (64 x 1 KiB frames) | 16 | 6,838 | 2.26 ms | 4.03 ms | 74.7 MiB | HTTP/2 streaming framing and piping |
| `S3` submit-durable (`full_sync = true`) | 16 | 1,175 | 13.58 ms | 16.96 ms | 73.2 MiB | 2 serial WAL `fdatasync` commits and `sqlite3` |

Run `./bench/load/run.sh --cases S1-c16,S1-c64,S2-c16,S3-c16 --duration 10s --warmup 3s --repeat 2` to reproduce these numbers on your own hardware. Read [BENCHMARKS.md](BENCHMARKS.md) for full ranges, before-and-after deltas, active-console benchmarks, and methodology caveats.

## Live demo

Open the hosted Web Console with no sign-in required to watch a live simulated multi-GPU fleet (local RTX 4090 spillover to Cloud Spot A100, edge Jetson Orin, trace waterfalls, and DuckDB-WASM SQL):

- **Web Console (no login required)**: [https://anyserve.arcosx.org](https://anyserve.arcosx.org)
- **GitHub Login Token Portal**: [https://anyserve.arcosx.org/tokens](https://anyserve.arcosx.org/tokens)

Use the one-click guest sandbox in the Console to run jobs in the browser Playground. To connect your own Python or CLI worker over native HTTP/2 gRPC (`https://anyserve.arcosx.org`) or WebSocket (`wss://anyserve.arcosx.org`), sign in with GitHub at `/tokens` to mint scoped `client` and `worker` tokens in your isolated `gh-<id>` namespace, then invoke it from another terminal.

```bash
pip install anyserve-runtime

# Terminal 1: connect an outbound worker from your machine with zero open ports
ANYSERVE_ENDPOINT=https://anyserve.arcosx.org ANYSERVE_TOKEN="<worker-token>" python3 -c 'from anyserve import serve, worker
@worker(interface="demo.echo.v1", max_active_leases=4)
def echo(payload: bytes) -> bytes:
    return payload
serve(echo)'

# Terminal 2: invoke it and inspect the live trace waterfall in Console
ANYSERVE_ENDPOINT=https://anyserve.arcosx.org ANYSERVE_TOKEN="<client-token>" \
  anyserve invoke demo.echo.v1 --input "hello AnyServe"
```

## Capabilities

- **Execution modes**: `Invoke` runs ephemeral calls with optional full-duplex streaming where dropping the stream cancels the attempt. `Submit` runs durable jobs with crash recovery, `job_id` idempotency, and bounded at-least-once retries.
- **Placement and backpressure**: Supports interface matching, `namespace` isolation, `pool` tiers with spillover and per-pool `reconnect_grace_ms`, `affinity_key` sticky routing, priority and `fairness_key` queueing, `concurrency_key` serialization, required and preferred attributes, resource capacity accounting, worker credits, per-tenant and prefix quotas, and bounded memory budgets.
- **Outbound SDKs and iroh P2P data plane**: Provides Python 3.10+ and Rust SDKs over HTTP/2 gRPC (`http://` or `https://`) and WebSocket (`ws://` or `wss://`). Built-in `iroh` QUIC peer-to-peer direct data plane (`anyserve+iroh://`) supports static large objects (with connection pooling, file-backed streaming, and SHA-256 verification), full-duplex live P2P streaming (`anyserve/p2p-stream/1`), mutual Ed25519 `allowed_peers` authentication, an optional embedded authenticated `iroh-relay` on `anyserve serve --p2p-relay` (`/p2p/*`), and CLI P2P tools (`anyserve p2p keygen|id|relay|ping`, `anyserve invoke --direct`, `anyserve doctor --p2p`). Browser Playground also offers optional WebRTC `RTCDataChannel` P2P bypass.
- **Operations and Console**: Includes client, worker, scoped, and signed bearer tokens, gRPC TLS, `/healthz`, `/readyz`, `/metrics`, CLI commands (`serve`, `gateway`, `db`, `invoke`, `job`, `token`, `doctor`), and an embedded React Console with W3C Trace Waterfall, DuckDB-WASM Explore, and live runtime **Settings** (`/settings`).

## Deployment modes

| Mode | What you get | Guide |
|---|---|---|
| Local or Quick Tunnel | Single binary with SQLite and `--auto-token`, plus optional `cloudflared tunnel` for `wss://` | [Quick Tunnel](docs/deployment.md#zero-vps-quick-tunnel) |
| VPS (Docker Compose and Caddy) | Single-domain HTTPS serving native gRPC, `wss://`, embedded Console, and optional [GitHub Login portal](plugins/anyserve-auth-github/README.md) | [deploy/vps/README.md](deploy/vps/README.md) |
| Fly.io | Persistent NVMe Machine serving native HTTP/2 gRPC (`:50052`), `wss://`, and embedded Console | [deploy/fly/README.md](deploy/fly/README.md) |
| Cloudflare Workers Free | Zero-dollar Hibernatable Durable Object with DO SQLite and R2 (`wss://` and Console, no Docker) | [wrangler.jsonc](deploy/cloudflare/wrangler.jsonc), [Cloudflare guide](docs/deployment.md#cloudflare-deployment-deploycloudflare) |
| Cloudflare Containers | Rust binary inside Cloudflare Containers with DO SQLite and R2 (Workers Paid) | [wrangler.containers.jsonc](deploy/cloudflare/wrangler.containers.jsonc) |
| Docker, Kubernetes, and Sharded HA | Single container with embedded Console, Helm chart for SQLite or PostgreSQL HA, and multi-shard gateway | [Helm chart](deploy/helm/anyserve), [HA architecture](docs/ha-architecture.md), [Sharding design](docs/distributed-sharding-design.md) |

## Limitations

- **High availability topology**: Single-shard HA uses active-standby failover backed by PostgreSQL leader leases. Multi-shard HA scales horizontally across independent shard leaders behind `anyserve gateway`, with each namespace pinned to one active shard leader rather than active-active writes to the same namespace.
- **At-least-once delivery**: Retries run only before output is exposed. Mid-stream drops fail fast with `output_interrupted`. Use caller-provided `job_id` values and idempotent handlers for durable workloads.
- **Not a model host or LLM gateway**: Core does not host weights, shard tensors, or enforce OpenAI schemas. Workers own model integration.
- **Cloudflare Workers Free differences**: Supports WebSocket and HTTP transport only (no native HTTP/2 gRPC) and omits `tenant_quotas`.
- **Optional direct transfers**: Rust `anyserve+iroh://` (`--features direct`) transfers static large objects only and is not cross-WAN verified. Browser WebRTC uses STUN only and falls back to WebSocket relay automatically.
- **Guest sandbox disabled by default**: Self-hosted deployments must enable `ANYSERVE_AUTH_GUEST_ENABLED=true` in `plugins/anyserve-auth-github` and pair it with `guest-` prefix quotas (the hosted demo at `anyserve.arcosx.org` enables it with the bounded caps in [deploy/vps/server.toml](deploy/vps/server.toml)).

## Repository layout

Regenerate this workspace member list with `cargo metadata --no-deps --format-version 1 | python3 -c "import json,sys; print('\n'.join(p['name'] for p in json.load(sys.stdin)['packages']))"`.

- `crates/anyserve-core`: Scheduler state machine, journal backends (SQLite, PostgreSQL, Cloudflare DO), auth, relay, router, and gRPC, HTTP, and WebSocket services.
- `crates/anyserve-proto`: Protobuf definitions and shared HTTP and WebSocket wire constants.
- `crates/anyserve-client`: Rust clients, sticky endpoint failover pool, and bounded worker transport.
- `crates/anyserve-cli`: `anyserve` binary (`serve`, `gateway`, `db`, `job`, `token`, `invoke`, `doctor`) and embedded Console API.
- `clients/python`: Python SDK (`anyserve-runtime`) with PyO3 native transport.
- `console`: React Console, Settings, Playground, and DuckDB-WASM Explore.
- `website`: Astro Starlight documentation site ([anyserve.github.io/anyserve](https://anyserve.github.io/anyserve/)).
- `deploy/vps`, `deploy/fly`, `deploy/ha`, `deploy/helm/anyserve`, `deploy/cloudflare`: Deployment templates.
- `plugins/anyserve-auth-github`: Optional GitHub Login OAuth token portal plugin.
- `bench/load`: Control-plane and console load benchmark suite.

## Documentation

- **[Documentation site](https://anyserve.github.io/anyserve/)**: Guides, architecture diagrams, examples, CLI reference, and installation instructions.
- **[Architecture guide](https://anyserve.github.io/anyserve/guides/architecture/)**: Outbound NAT traversal, ephemeral `Invoke` vs durable `Submit`, and PostgreSQL v6 multi-shard HA.
- **[Benchmarks](BENCHMARKS.md)**: Measured `v0.8.0` throughput, latency, memory, active limiters, and reproduction commands.
- **[Changelog](CHANGELOG.md)**: Release history across `v0.6.0`, `v0.7.0`, and `v0.8.0`.
- **[Examples and integrations](docs/examples.md)**: OpenAI, vLLM, Ollama, Triton, YOLO, SmolVLA, ComfyUI custom nodes, and ROS 2 nodes.
- **[Configuration and CLI](docs/configuration.md)**: Server TOML, zero-TOML flags, environment variables, auth, TLS, and limits.
- **[Python SDK](docs/python-sdk.md)**: Sync and async clients, duplex streaming, `ExecutionOptions`, and `@worker`.
- **[Deployment and recovery](docs/deployment.md)**: Quick Tunnel, VPS, Fly.io, Docker, PostgreSQL HA, Helm, and Cloudflare.
- **[HA architecture](docs/ha-architecture.md)** and **[Distributed sharding design](docs/distributed-sharding-design.md)**: Lease fencing, failover behavior, and multi-shard gateway design.
- **[Security policy](SECURITY.md)**: Supported versions, vulnerability reporting, and control-plane trust boundaries.
- **[Contributing](docs/contributing.md)**: Local checks, PostgreSQL tests, and releases.
