# Local High-Availability Stack (PostgreSQL 18 + 2× Control Plane + Caddy)

This stack runs a two-replica AnyServe leader-standby cluster backed by PostgreSQL 18 behind a `/readyz`-aware Caddy proxy.

## Start

```bash
cd deploy/ha
docker compose up -d --build
```

Endpoints:
- **Load-balanced Console / WSS / HTTP API**: `http://127.0.0.1:8080`
- **Load-balanced Native gRPC (h2c)**: `http://127.0.0.1:50052`
- **Direct replica inspection**: `http://127.0.0.1:3011` (`cp1`) and `http://127.0.0.1:3012` (`cp2`)

## Verify HA Health & Failover

Check both replicas with `anyserve doctor` (recognizes 1 active leader + 1 live standby):

```bash
anyserve doctor --endpoint "http://127.0.0.1:3011,http://127.0.0.1:3012"
```

Run a live failover drill while clients use `ANYSERVE_FAILOVER_TIMEOUT_MS=8000`:

```bash
# Graceful handoff (~100-300ms takeover):
docker compose stop cp1

# Crash failover (~5s lease expiry takeover):
docker compose kill cp2
```

For production deployments, replace the single `postgres` container with a replicated PostgreSQL cluster (CloudNativePG, Patroni, RDS Multi-AZ, or Neon) and configure `[auth]` tokens via environment variables. See [docs/ha-architecture.md](../../docs/ha-architecture.md).
