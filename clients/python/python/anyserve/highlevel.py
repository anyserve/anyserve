from __future__ import annotations

import asyncio
import concurrent.futures
import functools
import inspect
import json
import logging
import os
import random
import signal
import socket
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable, Literal, Sequence

from ._native import DirectTransferError, WorkerConnection
from .direct import DirectEndpoint, DirectOptionArg, normalize_direct_arg
from .execution import resolve_endpoint

_LOG = logging.getLogger(__name__)
_PERMANENT_RPC_CODES = frozenset({3, 7, 16})
_TRANSPORT_RPC_CODES = frozenset({1, 2, 4, 13, 14})
_RETIRED_RPC_CODES = frozenset({9, 10})
_DEFAULT_ERROR_CODE = "worker_failed"

HandlerCodec = Literal["bytes", "json"]


class _PreemptShutdown(BaseException):
    """Internal signal raised on SIGTERM so serve() drains preemptively."""


class WorkerError(Exception):
    """Attempt failure raised by a handler with optional retryability and error code."""

    def __init__(self, message: str, *, retryable: bool = False, code: str = _DEFAULT_ERROR_CODE) -> None:
        super().__init__(message)
        self.retryable = retryable
        self.code = code if code and code.strip() else _DEFAULT_ERROR_CODE


@dataclass(frozen=True, slots=True)
class HandlerSpec:
    interface: str
    attributes: dict[str, str] = field(default_factory=dict)
    capacity: dict[str, int] = field(default_factory=dict)
    metadata: dict[str, str] = field(default_factory=dict)
    codec: str = "bytes"
    max_active_leases: int = 1
    pass_context: bool = False
    streaming_input: bool = False
    pool: str = ""
    uri_resolver: Callable[[str, dict[str, str]], bytes] | None = None


class WorkerHandler:
    def __init__(self, fn: Callable[..., Any], spec: HandlerSpec) -> None:
        functools.update_wrapper(self, fn)
        self._fn = fn
        self.spec = spec

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._fn(*args, **kwargs)


def worker(
    *,
    interface: str,
    attributes: dict[str, str] | None = None,
    capacity: dict[str, int] | None = None,
    metadata: dict[str, str] | None = None,
    codec: str = "bytes",
    max_active_leases: int = 1,
    pass_context: bool = False,
    streaming_input: bool = False,
    pool: str = "",
    uri_resolver: Callable[[str, dict[str, str]], bytes] | None = None,
) -> Callable[[Callable[..., Any]], WorkerHandler]:
    if not interface:
        raise ValueError("worker interface must be non-empty")
    if codec not in {"bytes", "json"}:
        raise ValueError(f"unsupported codec: {codec}")
    if streaming_input and codec != "bytes":
        raise ValueError("streaming_input uses byte fragments; decode inside the handler")
    if max_active_leases < 1:
        raise ValueError("max_active_leases must be positive")
    resources = dict(capacity or {})
    resources.setdefault("slot", max_active_leases)
    spec = HandlerSpec(
        interface=interface, attributes=dict(attributes or {}), capacity=resources,
        metadata=dict(metadata or {}), codec=codec, max_active_leases=max_active_leases,
        pass_context=pass_context, streaming_input=streaming_input, pool=pool, uri_resolver=uri_resolver,
    )

    def decorator(fn: Callable[..., Any]) -> WorkerHandler:
        if isinstance(fn, WorkerHandler):
            raise TypeError("handler is already decorated with @worker(...)")
        return WorkerHandler(fn, spec)

    return decorator


def get_handler_spec(handler: Callable[..., Any]) -> HandlerSpec:
    spec = getattr(handler, "spec", None)
    if not isinstance(spec, HandlerSpec):
        raise TypeError("handler must be decorated with @worker(...) before serve(...)")
    return spec


def _normalize_serve_args(
    first: Callable[..., Any] | Sequence[Callable[..., Any]],
    second: str | Callable[..., Any] | None,
    rest: tuple[Callable[..., Any], ...],
    explicit_endpoint: str | None,
) -> tuple[list[tuple[Callable[..., Any], HandlerSpec]], str | None]:
    if isinstance(first, (list, tuple)):
        handlers = list(first)
        if not handlers:
            raise ValueError("serve(...) requires at least one handler")
        ep = explicit_endpoint if explicit_endpoint is not None else (second if isinstance(second, str) else None)
    elif second is not None and not isinstance(second, str):
        handlers, ep = [first, second, *rest], explicit_endpoint
    else:
        handlers = [first, *rest]
        ep = explicit_endpoint if explicit_endpoint is not None else second
    pairs = [(h, get_handler_spec(h)) for h in handlers]
    seen: set[str] = set()
    for _, spec in pairs:
        if spec.interface in seen:
            raise ValueError(f"duplicate handler interface '{spec.interface}' in serve(...)")
        seen.add(spec.interface)
    return pairs, ep


def _reconnect_backoff(attempt: int, base: float, cap: float) -> float:
    return min(cap, base * (2 ** min(max(attempt, 0), 16))) * random.uniform(0.5, 1.0)


def _push_load(conn: Any, load_provider: Callable[[], dict[str, Any]]) -> None:
    try:
        data = load_provider() or {}
        custom = data.get("custom")
        conn.update_load(
            queued=int(data.get("queued", 0)),
            running=int(data.get("running", 0)),
            utilization=float(data.get("utilization", 0.0)),
            custom={str(k): float(v) for k, v in custom.items()} if custom is not None else None,
        )
    except Exception as exc:
        _LOG.warning("load_provider failed: %s", exc)


def _resolve_cancelled(fut: Future[Any]) -> None:
    try:
        fut.set_exception(asyncio.CancelledError())
    except concurrent.futures.InvalidStateError:
        pass


class _AsyncLoopRunner:
    """Lazy persistent asyncio loop thread shared by async handlers in a worker."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._closed = False
        self._entries: dict[Any, list[Any]] = {}  # key -> [done_fut, task, cancel_requested]

    def _ensure_loop(self) -> asyncio.AbstractEventLoop:
        if self._loop is None:
            loop = asyncio.new_event_loop()
            ready = threading.Event()
            thread = threading.Thread(
                target=lambda: (asyncio.set_event_loop(loop), ready.set(), loop.run_forever()),
                name="anyserve-worker-async",
                daemon=True,
            )
            thread.start()
            ready.wait()
            self._loop, self._thread = loop, thread
        return self._loop

    def run(self, coro: Any, *, key: Any = None, is_cancelled: Callable[[], bool] | None = None) -> Any:
        done_fut: Future[Any] = Future()
        entry: list[Any] = [done_fut, None, False]
        entry_key = object() if key is None else key
        with self._lock:
            if self._closed or (is_cancelled is not None and is_cancelled()):
                coro.close()
                raise asyncio.CancelledError()
            loop = self._ensure_loop()
            self._entries[entry_key] = entry

        def _pop() -> None:
            with self._lock:
                if self._entries.get(entry_key) is entry:
                    self._entries.pop(entry_key, None)

        def _start() -> None:
            with self._lock:
                if self._closed or entry[2]:
                    if self._entries.get(entry_key) is entry:
                        self._entries.pop(entry_key, None)
                    coro.close()
                    _resolve_cancelled(done_fut)
                    return
                task = entry[1] = loop.create_task(coro)

            def _on_done(finished: asyncio.Task[Any]) -> None:
                _pop()
                if finished.cancelled():
                    _resolve_cancelled(done_fut)
                    return
                exc = finished.exception()
                try:
                    done_fut.set_exception(exc) if exc is not None else done_fut.set_result(finished.result())
                except concurrent.futures.InvalidStateError:
                    pass

            task.add_done_callback(_on_done)

        try:
            loop.call_soon_threadsafe(_start)
        except RuntimeError:
            _pop()
            coro.close()
            raise asyncio.CancelledError()
        return done_fut.result()

    def cancel(self, key: Any, *, force: bool = False) -> None:
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return
            entry[2] = True
            done_fut, task, _ = entry
            loop = self._loop
        if task is not None and loop is not None and not loop.is_closed():
            try:
                loop.call_soon_threadsafe(task.cancel)
            except RuntimeError:
                pass
        if force:
            _resolve_cancelled(done_fut)

    def close(self, timeout: float = 0.5) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            entries = list(self._entries.values())
            self._entries.clear()
            loop, thread = self._loop, self._thread
        for entry in entries:
            entry[2] = True
        if loop is not None and thread is not None and not loop.is_closed() and thread.is_alive():
            async def _shutdown() -> None:
                try:
                    cur = asyncio.current_task()
                    pending = [t for t in asyncio.all_tasks(loop) if t is not cur and not t.done()]
                    for t in pending:
                        t.cancel()
                    if pending:
                        done, _ = await asyncio.wait(pending, timeout=timeout)
                        for t in done:
                            if not t.cancelled():
                                t.exception()
                    await asyncio.wait_for(loop.shutdown_asyncgens(), timeout=timeout)
                except Exception:
                    pass
                finally:
                    loop.stop()

            coro = _shutdown()
            try:
                loop.call_soon_threadsafe(loop.create_task, coro)
            except RuntimeError:
                coro.close()
                try:
                    loop.call_soon_threadsafe(loop.stop)
                except RuntimeError:
                    pass
            thread.join(timeout=2.0)
        for entry in entries:
            _resolve_cancelled(entry[0])
        if loop is not None and (thread is None or not thread.is_alive()) and not loop.is_closed():
            loop.close()


def serve(
    handler: Callable[..., Any] | Sequence[Callable[..., Any]],
    endpoint_or_handler: str | Callable[..., Any] | None = None,
    *more_handlers: Callable[..., Any],
    endpoint: str | None = None,
    worker_id: str | None = None,
    token: str | None = None,
    namespace: str | None = None,
    pool: str | None = None,
    reconnect_interval_secs: float = 1.0,
    max_reconnect_interval_secs: float = 30.0,
    graceful_shutdown_timeout: float = 30.0,
    load_provider: Callable[[], dict[str, Any]] | None = None,
    connection: Any = None,
    direct: DirectOptionArg = None,
) -> None:
    """Run one or more ``@worker`` handlers over the outbound worker session."""
    handler_pairs, resolved_endpoint = _normalize_serve_args(handler, endpoint_or_handler, more_handlers, endpoint)
    if reconnect_interval_secs <= 0:
        raise ValueError("reconnect_interval_secs must be positive")
    if max_reconnect_interval_secs < reconnect_interval_secs:
        raise ValueError("max_reconnect_interval_secs must be >= reconnect_interval_secs")
    if graceful_shutdown_timeout < 0:
        raise ValueError("graceful_shutdown_timeout must be non-negative")

    resolved_endpoint = resolve_endpoint(resolved_endpoint)
    worker_id = worker_id or f"{socket.gethostname()}-{os.getpid()}"
    resolved_token = token if token is not None else os.environ.get("ANYSERVE_TOKEN")
    norm_direct = normalize_direct_arg(direct, fallback_token=resolved_token)
    direct_ep: DirectEndpoint | None = None
    owns_direct = False
    if connection is None and norm_direct is not None:
        if isinstance(norm_direct, DirectEndpoint):
            direct_ep = norm_direct
        else:
            direct_ep = DirectEndpoint(None if norm_direct is True else norm_direct)
            owns_direct = True
        _LOG.info("iroh P2P direct endpoint bound: %s", direct_ep.endpoint_id)

    by_interface = {spec.interface: (fn, spec) for fn, spec in handler_pairs}
    specs = [spec for _, spec in handler_pairs]
    total_concurrency = sum(s.max_active_leases for s in specs)
    merged_attrs = {k: v for s in specs for k, v in s.attributes.items()}
    merged_meta = {k: v for s in specs for k, v in s.metadata.items()}
    merged_cap: dict[str, int] = {}
    for s in specs:
        for k, v in s.capacity.items():
            merged_cap[k] = merged_cap.get(k, 0) + v
    merged_cap["slot"] = total_concurrency
    session_pool = pool if pool is not None else specs[0].pool

    active: dict[str, tuple[Any, Future[Any], dict[str, int]]] = {}
    active_lock, credit_lock = threading.Lock(), threading.Lock()
    finishing: set[str] = set()
    executor = ThreadPoolExecutor(max_workers=total_concurrency)
    async_runner = _AsyncLoopRunner()

    session_id = ""
    conn = connection
    credit_sent = session_draining = preempting_shutdown = False
    reconnect_attempts = 0
    connected_at = last_load_push = 0.0
    prev_sigterm = None
    installed_sigterm = False

    def _on_sigterm(_signum: int, _frame: Any) -> None:
        nonlocal preempting_shutdown
        preempting_shutdown = True
        raise _PreemptShutdown()

    def backoff(what: str, exc: BaseException) -> None:
        nonlocal reconnect_attempts
        delay = _reconnect_backoff(reconnect_attempts, reconnect_interval_secs, max_reconnect_interval_secs)
        reconnect_attempts += 1
        _LOG.warning("worker %s; reconnecting in %.2fs: %s", what, delay, exc)
        time.sleep(delay)

    def cancel_active(lease_id: str, *, force: bool = False) -> tuple[Any, Future[Any], dict[str, int]] | None:
        with active_lock:
            entry = active.get(lease_id)
        if entry is not None:
            entry[0].cancel()
        async_runner.cancel(lease_id, force=force)
        return entry

    def report_capacity(current: Any) -> None:
        with credit_lock:
            with active_lock:
                busy = len(active)
                blocked = session_draining or any(e[0].cancelled for e in active.values())
            current.credit(0 if blocked else total_concurrency - busy)

    def completed(lease_id: str, future: Future[Any]) -> None:
        with active_lock:
            entry = active.pop(lease_id, None)
            finishing.discard(lease_id)
        failure = None if future.cancelled() else future.exception()
        if failure is not None and (entry is None or not entry[0].cancelled):
            _LOG.warning("attempt %s ended: %s", lease_id, failure)
        current = conn
        if current is not None and entry is not None:
            try:
                if entry[0].cancelled:
                    current.cancel_ack(lease_id)
                if getattr(failure, "status_code", None) in _TRANSPORT_RPC_CODES:
                    current.close()
                    return
                report_capacity(current)
            except RuntimeError as exc:
                _LOG.warning("worker control update failed: %s", exc)

    if threading.current_thread() is threading.main_thread():
        prev_sigterm = signal.getsignal(signal.SIGTERM)
        signal.signal(signal.SIGTERM, _on_sigterm)
        installed_sigterm = True

    try:
        while True:
            if conn is None:
                try:
                    with active_lock:
                        held_ids = list(active)
                    hello: dict[str, Any] = {
                        "worker_id": worker_id,
                        "interfaces": [s.interface for s in specs],
                        "attributes": {**merged_attrs, "worker_id": worker_id},
                        "capacity": merged_cap,
                        "metadata": merged_meta,
                        "max_concurrency": total_concurrency,
                        "resume_session_id": session_id,
                        "held_lease_ids": held_ids,
                        **({"pool": session_pool} if session_pool else {}),
                    }
                    kw = {k: v for k, v in (("namespace", namespace), ("direct", direct_ep)) if v is not None}
                    conn = WorkerConnection(resolved_endpoint, hello, token, **kw)
                    with active_lock:
                        session_draining = False
                        entries = list(active.values())
                    session_id, connected_at = conn.session_id, time.monotonic()
                    resumed = set(conn.resumed_lease_ids)
                    for assignment, _, _ in entries:
                        if assignment.lease_id not in resumed:
                            cancel_active(assignment.lease_id)
                except RuntimeError as exc:
                    if getattr(exc, "status_code", None) in _PERMANENT_RPC_CODES:
                        raise
                    backoff("connection failed", exc)
                    continue
            try:
                if load_provider is not None and (not credit_sent or time.monotonic() - last_load_push >= 1.0):
                    _push_load(conn, load_provider)
                    last_load_push = time.monotonic()
                if not credit_sent:
                    report_capacity(conn)
                    credit_sent = True
                message = conn.receive(0.2)
                if message is None:
                    continue
                reconnect_attempts = 0
                kind, lease_id = message["type"], message.get("lease_id")
                if kind == "assignment":
                    assignment = message["assignment"]
                    target = by_interface.get(getattr(assignment, "interface", specs[0].interface))
                    req_cap = assignment.reserved_capacity
                    with active_lock:
                        busy = 0
                        used: dict[str, int] = {}
                        for lid, (_, _, held_cap) in active.items():
                            if lid not in finishing:
                                busy += 1
                                for r, amt in held_cap.items():
                                    used[r] = used.get(r, 0) + amt
                    accepted = (
                        target is not None and not session_draining and busy < total_concurrency
                        and all(used.get(r, 0) + amt <= merged_cap.get(r, 0) for r, amt in req_cap.items())
                    )
                    conn.accept(lease_id, accepted, "" if accepted else ("unknown interface" if target is None else "local capacity limit"))
                    if accepted and target is not None:
                        fn, target_spec = target
                        fut = executor.submit(
                            _process_assignment, fn, target_spec, assignment,
                            lambda lid=lease_id: _add_locked(active_lock, finishing, lid), async_runner,
                        )
                        with active_lock:
                            active[lease_id] = (assignment, fut, req_cap)
                        fut.add_done_callback(lambda done, lid=lease_id: completed(lid, done))
                    else:
                        report_capacity(conn)
                elif kind in {"cancel", "fence"}:
                    if cancel_active(lease_id) is not None:
                        report_capacity(conn)
                    elif kind == "cancel":
                        conn.cancel_ack(lease_id)
                elif kind == "drain":
                    with active_lock:
                        session_draining = True
                    report_capacity(conn)
            except RuntimeError as exc:
                conn.close()
                if getattr(exc, "status_code", None) in _PERMANENT_RPC_CODES or connection is not None:
                    raise
                if connected_at and time.monotonic() - connected_at >= max(reconnect_interval_secs, 5.0):
                    reconnect_attempts = 0
                conn, credit_sent = None, False
                backoff("session interrupted", exc)
    except _PreemptShutdown:
        preempting_shutdown = True
    finally:
        if installed_sigterm:
            signal.signal(signal.SIGTERM, prev_sigterm)
        with credit_lock:
            with active_lock:
                session_draining = True
            if conn is not None:
                try:
                    try:
                        conn.drain(preempting=True) if preempting_shutdown else conn.drain()
                    except TypeError:
                        conn.drain()
                except RuntimeError:
                    pass
        try:
            if not preempting_shutdown and graceful_shutdown_timeout > 0:
                with active_lock:
                    futs = [e[1] for e in active.values()]
                concurrent.futures.wait(futs, timeout=graceful_shutdown_timeout)
            with active_lock:
                remaining = [(lid, e) for lid, e in active.items() if not e[1].done()]
            for lid, (assignment, _, _) in remaining:
                assignment.cancel()
                async_runner.cancel(lid)
            if remaining:
                _, still_running = concurrent.futures.wait([e[1] for _, e in remaining], timeout=1.0)
                if still_running:
                    for lid, (_, fut, _) in remaining:
                        if not fut.done():
                            async_runner.cancel(lid, force=True)
            executor.shutdown(wait=True, cancel_futures=True)
        finally:
            async_runner.close()
            if conn is not None:
                try:
                    if preempting_shutdown:
                        time.sleep(0.05)
                    conn.close()
                except Exception:
                    pass
            if owns_direct and direct_ep is not None:
                try:
                    direct_ep.close()
                except Exception as exc:
                    _LOG.warning("closing iroh direct endpoint failed: %s", exc)


def _add_locked(lock: threading.Lock, s: set[str], value: str) -> None:
    with lock:
        s.add(value)


async def _drive_async_generator(agen: Any, spec: HandlerSpec, attempt: Any) -> None:
    try:
        async for item in agen:
            if attempt.cancelled:
                return
            await asyncio.to_thread(attempt.frame, _encode_frame(spec.codec, item))
            if attempt.cancelled:
                return
    finally:
        await agen.aclose()


def _read_inputs(attempt: Any, spec: HandlerSpec) -> Any:
    if spec.streaming_input:
        return _input_fragments(attempt)
    inputs = attempt.inputs
    if spec.uri_resolver is None:
        if len(inputs) == 1 and "inline" in inputs[0]:
            raw = inputs[0]["inline"]
        else:
            if any("inline" not in item for item in inputs):
                raise ValueError("serve(...) requires inline inputs")
            raw = b"".join(item["inline"] for item in inputs)
    else:
        parts: list[bytes] = []
        for item in inputs:
            if "inline" in item:
                parts.append(item["inline"])
            elif "uri" in item:
                parts.append(spec.uri_resolver(item["uri"], item.get("metadata") or {}))
            else:
                raise ValueError("input object has neither inline nor uri")
        raw = b"".join(parts)
    if spec.codec == "bytes":
        return raw
    if spec.codec == "json":
        if not raw:
            raise ValueError("json input stream was empty")
        return json.loads(raw.decode("utf-8"))
    raise ValueError(f"unsupported codec: {spec.codec}")


def _process_assignment(
    handler: Callable[..., Any],
    spec: HandlerSpec,
    assignment: Any,
    finishing: Callable[[], None] = lambda: None,
    async_runner: _AsyncLoopRunner | None = None,
) -> None:
    try:
        attempt = assignment.open_stream() if spec.streaming_input else assignment.open()
    except DirectTransferError as exc:
        _LOG.warning("direct pre-handler transfer failed for %s (%s): %s", spec.interface, getattr(exc, "code", "direct_transfer_failed"), exc)
        return
    if attempt.cancelled or attempt.terminal_replay:
        return
    started: float | None = None
    try:
        value = _read_inputs(attempt, spec)
        started = time.monotonic()
        result = handler(value, attempt) if spec.pass_context else handler(value)

        def _run_coro(coro: Any) -> Any:
            return async_runner.run(coro, key=assignment.lease_id, is_cancelled=lambda: attempt.cancelled) if async_runner is not None else asyncio.run(coro)

        if inspect.iscoroutine(result):
            result = _run_coro(result)
        if inspect.isasyncgen(result):
            _run_coro(_drive_async_generator(result, spec, attempt))
            outputs: list[dict[str, Any]] = []
        elif inspect.isgenerator(result):
            try:
                for item in result:
                    if attempt.cancelled:
                        return
                    attempt.frame(_encode_frame(spec.codec, item))
                    if attempt.cancelled:
                        return
            finally:
                result.close()
            outputs = []
        else:
            outputs = [{"inline": _encode(spec.codec, result), "metadata": {}}]
        if not attempt.cancelled:
            finishing()
            _call_with_ms(attempt.complete, outputs, ms=_elapsed_ms(started))
    except (asyncio.CancelledError, concurrent.futures.CancelledError) as exc:
        if attempt.cancelled:
            return
        _LOG.exception("worker handler cancelled for interface %s", spec.interface)
        finishing()
        _call_with_ms(attempt.fail, f"{exc.__class__.__name__}: {exc}", retryable=False, code=_DEFAULT_ERROR_CODE, ms=_elapsed_ms(started))
    except Exception as exc:
        code = getattr(exc, "status_code", None)
        if code in _TRANSPORT_RPC_CODES or code in _RETIRED_RPC_CODES:
            raise
        if attempt.cancelled:
            return
        if not isinstance(exc, WorkerError):
            _LOG.exception("worker handler failed for interface %s", spec.interface)
        err_code = exc.code if isinstance(exc, WorkerError) else getattr(exc, "code", _DEFAULT_ERROR_CODE) if isinstance(exc, DirectTransferError) else _DEFAULT_ERROR_CODE
        msg = str(exc) if isinstance(exc, WorkerError) else f"{exc.__class__.__name__}: {exc}"
        finishing()
        _call_with_ms(attempt.fail, msg, retryable=bool(getattr(exc, "retryable", code == 8)), code=err_code, ms=_elapsed_ms(started))


def _elapsed_ms(started: float | None) -> int | None:
    return None if started is None else max(0, int(round((time.monotonic() - started) * 1000)))


def _call_with_ms(fn: Callable[..., Any], *args: Any, ms: int | None, **kwargs: Any) -> None:
    if ms is not None:
        try:
            fn(*args, handler_duration_ms=ms, **kwargs)
            return
        except TypeError:
            pass
    fn(*args, **kwargs)


def _input_fragments(attempt: Any):
    for i, item in enumerate(attempt.inputs):
        yield {
            "object_index": i, "data": item.get("inline", b""), "uri": item.get("uri", ""),
            "metadata": item.get("metadata", {}), "object_end": True, "parameter_chunk": False,
        }
    while (part := attempt.input_chunk()) is not None:
        yield part


def _encode(codec: str, value: Any) -> bytes:
    if codec == "bytes":
        if type(value) is bytes:
            return value
        if not isinstance(value, (bytes, bytearray)):
            raise TypeError("bytes codec requires the handler to return bytes")
        return bytes(value)
    if codec == "json":
        return json.dumps(value, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    raise ValueError(f"unsupported codec: {codec}")


def _encode_frame(codec: str, value: Any) -> bytes:
    if codec == "json":
        return (json.dumps(value, separators=(",", ":"), ensure_ascii=True) + "\n").encode("utf-8")
    return _encode(codec, value)
