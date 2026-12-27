# AnyServe Agent Guidelines

Repository-specific verification gates and invariants mirroring `.github/workflows/anyserve-ci.yml`.

## Rust workspace gates

Run these for every change under `crates/`:

```bash
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
```

## Feature-gated Rust checks

Run the matching gate whenever its files or shared dependencies change:

- **Embedded console** (`crates/anyserve-cli/src/serve_console/`, `console/`, or `crates/anyserve-cli/build.rs`):
  Ensure `console/dist` is up to date (`npm --prefix console run build` if `console/` changed), then run:
  ```bash
  cargo clippy --locked -p anyserve --features embed-console --all-targets -- -D warnings
  cargo test --locked -p anyserve --features embed-console serve_console
  ```
- **Direct QUIC transport** (`crates/anyserve-client/src/direct/`, `crates/anyserve-cli/tests/direct_runtime_e2e.rs`, or shared client/proto code):
  ```bash
  cargo clippy --locked -p anyserve-client -p anyserve --features direct --all-targets -- -D warnings
  cargo test --locked -p anyserve-client --features direct
  cargo test --locked -p anyserve --features direct --test direct_runtime_e2e
  ```

## External-service integration tests

These tests are `#[ignore]` by default and require live services:

- **PostgreSQL** (`crates/anyserve-core/src/postgres/`):
  ```bash
  ANYSERVE_TEST_POSTGRES_URL=postgresql://... \
    cargo test --locked -p anyserve-core postgres_ -- --ignored --test-threads=1
  ```
- **Redis / NATS relay** (`crates/anyserve-core/src/relay.rs`, `crates/anyserve-core/tests/gateway_watch.rs`):
  Requires `ANYSERVE_TEST_REDIS_URL` (and NATS where configured).

When editing PostgreSQL, Redis, or NATS code without a local server, explicitly state in the handoff that these ignored tests were not executed locally and must pass in CI before merge.

## Cross-surface checks

Run the matching suite when touching cross-language or deployment boundaries:

- **Python SDK** (`clients/python/`, `crates/anyserve-client/`, or `crates/anyserve-proto/`):
  Build `anyserve` (`cargo build --locked -p anyserve`), install the Python package, and run:
  ```bash
  python -m unittest discover -s clients/python/tests -p 'test_*.py'
  python clients/python/tests/sdk_e2e.py
  python clients/python/tests/native_do_e2e.py
  ```
- **Console frontend** (`console/` or `crates/anyserve-cli/src/serve_console/{handlers,snapshot,metrics,settings}.rs`):
  ```bash
  npm --prefix console test && npm --prefix console run build
  ```
- **Cloudflare Durable Objects** (`deploy/cloudflare/` or `crates/anyserve-core/src/cloudflare_journal.rs`):
  ```bash
  npm --prefix deploy/cloudflare run typecheck && npm --prefix deploy/cloudflare test
  ```
- **Helm / docs / scripts** (`deploy/helm/`, `docs/`, `scripts/`):
  ```bash
  helm lint deploy/helm/anyserve
  python3 scripts/check-doc-links.py
  python3 scripts/check-release-version.py
  python3 scripts/test-devex-scripts.py
  ```

## Durability, performance, and git hygiene

- **Durability.** Never relax SQLite `PRAGMA synchronous = FULL` when `full_sync = true`, and preserve PostgreSQL lease-fencing lock modes (`FOR UPDATE`, `FOR KEY SHARE`, `FOR NO KEY UPDATE`).
- **Benchmarks.** Profile separately (`bench/load/run.sh --profile`) from reported runs (`bench/load/run.sh`). Report median, range, run count, error count, completed request count, and the active limiter. When changing `JobIndex` or console query paths, also run `bench/load/console.py` (with console active) in addition to headless `bench/load/run.sh`.
- **Git hygiene.** Stage explicit file paths (`git add <files>`, never `git add -A`) and leave unrelated untracked files untouched.
