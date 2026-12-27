# Python SDK

Python 3.10+ is required. Install `anyserve-runtime` from the same release as the
server, or `pip install ./clients/python` from this checkout. To try the SDK without
hosting a control plane, mint isolated `client`/`worker` tokens via GitHub Login on
the public demo at [https://anyserve.arcosx.org/tokens](https://anyserve.arcosx.org/tokens)
and point `ANYSERVE_ENDPOINT` to `https://anyserve.arcosx.org` (or `wss://anyserve.arcosx.org`).

## Client

```python
from anyserve import AnyserveClient, AsyncAnyserveClient, ExecutionOptions, inline_object, uri_object

client = AnyserveClient()  # endpoint=None, token=None, namespace=None
output = client.call("demo.echo.v1", b"hello",
                     options=ExecutionOptions(total_timeout_ms=5000))
```

`AnyserveClient` is an alias of `ExecutionClient`; `AsyncAnyserveClient` wraps
`call`, `execute`, `invoke`, `invoke_stream`, `submit`, `get`, `list`, `watch`,
`cancel` and `result` for `asyncio` applications (`await client.call(...)`,
`async with await client.invoke(...) as events: ...`,
`async with client.invoke_stream(...) as stream: ...`). Endpoint resolution is
the explicit argument, then `ANYSERVE_ENDPOINT`, then `http://127.0.0.1:50052`
(comma-separated URLs probe sequentially on `UNAVAILABLE` and stick to the
active leader).
Token resolution is `token=`, then `ANYSERVE_TOKEN`; use a client-role token.
Namespace defaults to `namespace=`, then `ANYSERVE_NAMESPACE`, then `"default"`
(when scoped token auth is configured, the server derives namespace from the token).

`inputs` accepts bytes or a list of object dictionaries. `inline_object(data,
metadata=None)` builds `{"inline": bytes, "metadata": dict}`;
`uri_object(uri, metadata=None, *, sha256=None, size_bytes=None, content_type=None)`
attaches content digests (`anyserve.sha256` / `anyserve.size_bytes`) so
transient presigned URLs still deduplicate under `job_id` idempotency. Set
`@worker(..., uri_resolver=...)` to resolve non-direct URI inputs (e.g. `s3://`,
`https://`) into bytes; without `uri_resolver`, non-direct URIs fail pre-handler
with `code="worker_failed"`, `retryable=False` (`attempt_count=1`, zero retries).

**Native `iroh` P2P direct data plane (`anyserve+iroh://`)** is enabled by default in
`anyserve-runtime` (`clients/python` builds with the `direct` feature by default; pass
`--no-default-features` to omit `iroh`). Pass `direct=True`, `direct=DirectConfig(...)`,
or a shared `DirectEndpoint` handle to `AnyserveClient`, `AsyncAnyserveClient`, or
`serve(...)` to offload large ephemeral objects (`>= threshold_bytes`) and full-duplex
live streams (`invoke_stream`) directly peer-to-peer over `iroh` QUIC. Workers without
`direct=` never advertise `anyserve.direct=1`, and still reject unexpected
`anyserve+iroh://` inputs pre-handler with non-retryable `direct_unsupported`
(`retryable=False`, `attempt_count=1`, handler never called; see
[configuration.md](configuration.md)).

| Method | Result |
|---|---|
| `call(interface, payload=b"", *, options=None)` | One inline terminal result as bytes (auto-uses iroh P2P when `direct=` is enabled) |
| `call_direct(interface, payload=b"", *, options=None)` | Explicit iroh P2P variant of `call()` |
| `execute(interface, inputs=b"", *, options=None)` | Terminal output objects of an ephemeral invocation (auto-uses iroh P2P when `direct=` is enabled) |
| `execute_direct(interface, inputs=b"", *, options=None)` | Explicit iroh P2P variant of `execute()` |
| `invoke(interface, inputs=b"", *, options=None)` | Iterable live event stream; closing cancels unfinished work (auto-uses iroh P2P when `direct=` is enabled) |
| `invoke_direct(interface, inputs=b"", *, options=None)` | Explicit iroh P2P variant of `invoke()` |
| `invoke_stream(interface, *, options=None)` | Duplex event stream with `send(data, metadata=None)` and `finish_input()` (auto-uses iroh P2P when `direct=` is enabled) |
| `invoke_stream_direct(interface, *, options=None)` | Explicit full-duplex iroh QUIC P2P stream (`anyserve/p2p-stream/1`) |
| `submit(interface, inputs=b"", *, job_id=None, durability="durable", conflict_policy=None, options=None)` | Accepted job dictionary with `created`; `durability="ephemeral"` and `conflict_policy="fail"\|"use_existing"` are supported |
| `get(job_id, *, include_outputs=True)` | Current job dictionary |
| `list(*, states=None, interface=None, limit=50, page_token=None)` | Paginated jobs dictionary (`jobs`, `next_page_token`) |
| `watch(job_id, *, after_sequence=0)` | Iterable event stream; closing leaves the job running |
| `cancel(job_id, reason="caller cancelled")` | Job dictionary after requesting cancellation |
| `result(job_id)` | Terminal output objects; waits if unfinished |
| `direct_endpoint_id()`, `direct_status()`, `close_direct()` | Inspect or cleanly shut down the client's `iroh` P2P endpoint |

Reusing `job_id` with the same specification is idempotent while the server
retains that job; a different specification conflicts. `call`, `execute` and
`result` raise `RuntimeError` for a failed/cancelled job. `RpcError` is a
`RuntimeError` subclass with the numeric gRPC `status_code` for RPC failures.
Durable Submit requires an enabled journal. Closing a Watch leaves the job
running; closing an unfinished Invoke cancels it. Invoke and Watch consume
gRPC trailers before returning Finished, so closing at that event is safe.

Use event streams as context managers when you may leave before completion:

```python
# Run this worker in its own process first.
from anyserve import serve, worker

@worker(interface="demo.duplex.v1", streaming_input=True)
def duplex(parts):
    for part in parts:
        if not part["parameter_chunk"]:
            yield part["data"]

serve(duplex)
```

From a client process:

```python
from anyserve import AnyserveClient, ExecutionOptions

client = AnyserveClient()
with client.invoke_stream("demo.duplex.v1",
                          options=ExecutionOptions(total_timeout_ms=5000)) as events:
    events.send(b"first input")
    events.finish_input()
    for event in events:
        if event["type"] == "output":
            print(event["data"])
```

## ExecutionOptions

All maps default to `{}`, `params` to `b""` and numbers to zero.

| Field | Meaning |
|---|---|
| `required_attributes: dict[str, str]` | Worker attributes that must match |
| `preferred_attributes: dict[str, str]` | Worker preferences used for placement |
| `required_capacity: dict[str, int]` | Resource quantities reserved per attempt |
| `metadata: dict[str, str]` | Application metadata |
| `params: bytes` | Opaque handler parameters available in its context |
| `priority: int` | Higher runs first; clamped to 0–3 with default server settings |
| `queue_timeout_ms: int` | Limit each queued period; zero uses the interface default if set |
| `execution_timeout_ms: int` | Limit one attempt; zero leaves it unset |
| `total_timeout_ms: int` | Limit the entire job; zero leaves it unset |
| `spillover_after_ms: int` | Hold for all preferences before allowing partial matches; zero ranks immediately |
| `max_attempts: int` | Includes the first attempt; zero uses the server default (3), one disables retries; default ceiling is 20 |
| `affinity_key: str` | Sticky bounded-load Rendezvous routing preference (`< 0.85` utilization), excluding failed workers |
| `fairness_key: str` | Two-level Priority + per-key round-robin queue key preventing bulk bursts from starving peer tenants |
| `concurrency_key: str` | Per-key in-flight serialization / cap across workers |

Once a non-progress output event is exposed, an interrupted attempt ends with
`output_interrupted` instead of switching workers behind the reader's back.

## Jobs and events

Jobs contain `job_id`, `namespace`, `state`, `durability`, `interface`, `attempt_count`,
`current_attempt_id`, `current_worker_id`, `created_at_ms`, `updated_at_ms`,
`outputs`, `metadata`, `spec_hash` and `error`. State is `queued`, `running`,
`succeeded`, `failed` or `cancelled`. `error` is `None` or a dictionary with
`code`, `message` and `retryable`.

Every event has `job_id`, `sequence`, `attempt_id`, `at_ms` and `type`:

| `type` | Additional fields |
|---|---|
| `accepted` | — |
| `assigned` | `worker_id`, `attempt_number` |
| `output` | `data: bytes`, `metadata: dict`, `progress: bool` |
| `attempt_restarted` | `previous_attempt_id`, `error` |
| `finished` | `state`, `outputs`, `error` |

Sequence zero starts at the earliest retained event. Expired nonzero cursors
report cursor expiry. Live event history is held in memory; once evicted or
after a leader restart, `watch()` replays acceptance and the committed terminal
outcome from the journal. `get()` and `result()` can read a retained durable
result after older events expire. See [recovery behavior](deployment.md#restart-and-backup).

Runtime error codes include `queue_timeout`, `execution_timeout`, `total_timeout`,
`cancelled`, `worker_failed`, `worker_lost`, `worker_rejected`,
`attempts_exhausted`, `output_interrupted`, `output_too_large` and
`consumer_stalled`.

## Workers

```python
from anyserve import WorkerError, serve, worker

@worker(interface="demo.echo.v1", max_active_leases=4, pass_context=True)
def echo(payload, context):
    if context.cancelled:
        return b""
    return payload

serve(echo)
```

`@worker` requires `interface=`. Optional keywords are `attributes`, `capacity`
and `metadata` (empty maps), `codec="bytes"` (`"json"` decodes/encodes JSON),
`max_active_leases=1`, `pass_context=False`, `streaming_input=False`, `pool=""`,
and `uri_resolver=None`. Handlers may be synchronous
functions, synchronous generators, `async def` coroutines, or `async` generators.

`serve(...)` takes one handler and an optional endpoint
(`serve(handler, "http://host:50052")`), several handlers
(`serve(h1, h2, endpoint=...)`) or a list (`serve([h1, h2], endpoint)`), with
the keyword options `endpoint`, `worker_id`, `token`, `namespace`, `pool`,
`reconnect_interval_secs=1.0`, `max_reconnect_interval_secs=30.0`,
`graceful_shutdown_timeout=30.0`, `load_provider=None`, `connection`, and
`direct=None` (`True`, `DirectConfig`, `DirectEndpoint`, or `dict`). It blocks
until stopped or a permanent connection error and multiplexes the handlers onto
one session (reusing a single `iroh` `DirectEndpoint` across reconnects when
`direct` is enabled). Endpoint/token defaults match the client, but
workers need a worker-role token. The default ID is hostname plus process ID;
`connection` is an optional transport supplied by embedded callers. Transport
failures reconnect; authentication and invalid-argument failures propagate.
On the main thread, `SIGTERM` triggers preemptive drain (`preempting=True`) so
unexposed in-flight jobs reschedule immediately; a server-sent `Drain` stops new
assignments while keeping in-flight handlers until completion or cancellation.

With `pass_context=True`, the second argument exposes `job_id`, `attempt_id`,
`lease_id`, `metadata`, `inputs`, `params`, `cancelled`, `terminal_replay`, and
P2P diagnostics (`is_p2p`, `direct_path`, `p2p_bytes_in`, `p2p_bytes_out`).
Poll `cancelled` in long-running handlers: cancellation is cooperative.
With `streaming_input=True`, the first argument is an iterator of fragments
containing `data`, `object_index`, `uri`, `metadata`, `parameter_chunk` and
`object_end`. They arrive before input is complete; JSON decoding is then the
handler's responsibility.

Raise `WorkerError(message, retryable=True, code="worker_failed")` for a failure
that can safely retry elsewhere (defaults: `retryable=False`, `code="worker_failed"`).
Unhandled exceptions also fail without retry using error code `"worker_failed"`.
Runtime execution retries may run the backend again, so make external
side effects idempotent. SDK result-delivery retries do not rerun the handler.
Delivery retries use exponential backoff and jitter, bounded by four negotiated
heartbeat timeouts per open/commit operation. Job deadlines remain enforced by
the server.

## iroh P2P direct transfers and streaming

Pass `direct=True` or `direct=DirectConfig(...)` on both worker and client to
transfer large ephemeral payloads and full-duplex streams directly over `iroh`
QUIC (see [examples/python/p2p_demo.py](../examples/python/p2p_demo.py)):

```python
from anyserve import AnyserveClient, DirectConfig, DirectEndpoint, serve, worker

# Persistent identity + allowlist for mutual Ed25519 peer authentication
peer_id = DirectEndpoint.keygen("worker.key")

direct_cfg = DirectConfig(
    relay_url="https://relay.example.com/p2p",  # self-hosted embedded /p2p/ relay
    secret_key_path="worker.key",
    allowed_peers=["<trusted-client-endpoint-id>"],
    threshold_bytes=1024 * 1024,  # stage payloads >= 1 MiB over iroh QUIC
)

@worker(interface="demo.p2p.v1", max_active_leases=4)
def echo(payload: bytes) -> bytes:
    return payload

serve(echo, endpoint="https://relay.example.com", direct=direct_cfg)
```

On the client side (sync `AnyserveClient` or `AsyncAnyserveClient`), enabling
`direct=` automatically routes `call`, `execute`, `invoke`, and `invoke_stream`
over `iroh` P2P while keeping durable `submit` on the control plane. Use a
`with` / `async with` block (or `close_direct()`) to shut down the local QUIC
endpoint cleanly. Live `ExecutionEvents` / `StreamingInvocation` streams expose
`direct_path`, `fell_back_inline`, `fallback_from_job_id`, `p2p_bytes_in`, and
`p2p_bytes_out`. Pre-handler P2P failures raise `DirectTransferError` (with a
`.code` attribute such as `"direct_peer_rejected"` or
`"direct_public_relay_throttled"`).
