"""Execution API for live inference and recoverable asynchronous jobs."""
from __future__ import annotations

import asyncio
import os
import random
import time
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Iterator

from ._native import ExecutionTransport, RpcError
from .direct import DirectEndpointStatus, DirectOptionArg, normalize_direct_arg

DEFAULT_ENDPOINT = "http://127.0.0.1:50052"
_SENTINEL = object()


def resolve_endpoint(endpoint: str | None) -> str:
    return endpoint or os.environ.get("ANYSERVE_ENDPOINT") or DEFAULT_ENDPOINT


@dataclass(frozen=True, slots=True)
class ExecutionOptions:
    required_attributes: dict[str, str] = field(default_factory=dict)
    preferred_attributes: dict[str, str] = field(default_factory=dict)
    required_capacity: dict[str, int] = field(default_factory=dict)
    metadata: dict[str, str] = field(default_factory=dict)
    params: bytes = b""
    priority: int = 0
    queue_timeout_ms: int = 0
    execution_timeout_ms: int = 0
    total_timeout_ms: int = 0
    spillover_after_ms: int = 0
    max_attempts: int = 0
    affinity_key: str = ""
    fairness_key: str = ""
    concurrency_key: str = ""


class _DirectTelemetryMixin:
    __slots__ = ()
    _events: Any

    @property
    def direct_path(self) -> str | None:
        return getattr(self._events, "direct_path", None)

    @property
    def fell_back_inline(self) -> bool:
        return bool(getattr(self._events, "fell_back_inline", False))

    @property
    def fallback_from_job_id(self) -> str | None:
        return getattr(self._events, "fallback_from_job_id", None)

    @property
    def p2p_bytes_in(self) -> int:
        return int(getattr(self._events, "p2p_bytes_in", 0))

    @property
    def p2p_bytes_out(self) -> int:
        return int(getattr(self._events, "p2p_bytes_out", 0))


class ExecutionEvents(_DirectTelemetryMixin, Iterator[dict[str, Any]]):
    """Use as a context manager when leaving a live response before its end."""

    __slots__ = ("_events",)

    def __init__(self, events: Any) -> None:
        self._events = events

    def __iter__(self) -> ExecutionEvents:
        return self

    def __next__(self) -> dict[str, Any]:
        return next(self._events)

    def close(self) -> None:
        self._events.close()

    def __enter__(self) -> ExecutionEvents:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()


class StreamingInvocation(ExecutionEvents):
    __slots__ = ()

    def send(self, data: bytes, metadata: dict[str, str] | None = None) -> None:
        self._events.send(data, metadata)

    def finish_input(self) -> None:
        self._events.finish_input()


def _default_failover_timeout_secs() -> float:
    raw = os.environ.get("ANYSERVE_FAILOVER_TIMEOUT_MS", "").strip()
    try:
        return max(0, min(int(raw), 60_000)) / 1000.0 if raw else 0.0
    except ValueError:
        return 0.0


class ExecutionClient:
    __slots__ = ("_transport",)

    def __init__(
        self,
        endpoint: str | None = None,
        *,
        token: str | None = None,
        namespace: str | None = None,
        direct: DirectOptionArg = None,
    ) -> None:
        resolved_token = token if token is not None else os.environ.get("ANYSERVE_TOKEN")
        norm_direct = normalize_direct_arg(direct, fallback_token=resolved_token)
        self._transport = ExecutionTransport(resolve_endpoint(endpoint), token, namespace, norm_direct)

    @property
    def direct_enabled(self) -> bool:
        return bool(getattr(self._transport, "direct_enabled", False))

    def direct_endpoint_id(self) -> str | None:
        fn = getattr(self._transport, "direct_endpoint_id", None)
        return fn() if fn is not None else None

    def direct_status(self) -> DirectEndpointStatus | None:
        fn = getattr(self._transport, "direct_status", None)
        return fn() if fn is not None else None

    def close_direct(self) -> None:
        fn = getattr(self._transport, "close_direct", None)
        if fn is not None:
            fn()

    def close(self) -> None:
        self.close_direct()

    def __enter__(self) -> ExecutionClient:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def submit(
        self, interface: str, inputs: bytes | list[dict[str, Any]] = b"", *,
        job_id: str | None = None, durability: str = "durable",
        options: ExecutionOptions | None = None, conflict_policy: str | None = None,
    ) -> dict[str, Any]:
        return self._transport.submit(
            _spec(interface, inputs, options, durability), job_id, conflict_policy=conflict_policy
        )

    def invoke(self, interface: str, inputs: bytes | list[dict[str, Any]] = b"", *, options: ExecutionOptions | None = None) -> ExecutionEvents:
        spec = _spec(interface, inputs, options, "ephemeral")
        return ExecutionEvents(self._transport.invoke(spec, True) if self.direct_enabled else self._transport.invoke(spec))

    def invoke_direct(self, interface: str, inputs: bytes | list[dict[str, Any]] = b"", *, options: ExecutionOptions | None = None) -> ExecutionEvents:
        return ExecutionEvents(self._transport.invoke(_spec(interface, inputs, options, "ephemeral"), True))

    def invoke_stream(self, interface: str, *, options: ExecutionOptions | None = None) -> StreamingInvocation:
        spec = _spec(interface, [], options, "ephemeral")
        return StreamingInvocation(self._transport.invoke_stream(spec, True) if self.direct_enabled else self._transport.invoke_stream(spec))

    def invoke_stream_direct(self, interface: str, *, options: ExecutionOptions | None = None) -> StreamingInvocation:
        return StreamingInvocation(self._transport.invoke_stream(_spec(interface, [], options, "ephemeral"), True))

    def execute(self, interface: str, inputs: bytes | list[dict[str, Any]] = b"", *, options: ExecutionOptions | None = None) -> list[dict[str, Any]]:
        spec = _spec(interface, inputs, options, "ephemeral")
        return _outputs(self._transport.execute(spec, True) if self.direct_enabled else self._transport.execute(spec))

    def execute_direct(self, interface: str, inputs: bytes | list[dict[str, Any]] = b"", *, options: ExecutionOptions | None = None) -> list[dict[str, Any]]:
        return _outputs(self._transport.execute(_spec(interface, inputs, options, "ephemeral"), True))

    def call(self, interface: str, payload: bytes = b"", *, options: ExecutionOptions | None = None) -> bytes:
        return _single_inline(interface, self.execute(interface, payload, options=options), "call")

    def call_direct(self, interface: str, payload: bytes = b"", *, options: ExecutionOptions | None = None) -> bytes:
        return _single_inline(interface, self.execute_direct(interface, payload, options=options), "call_direct")

    def list(self, *, states: list[str] | None = None, limit: int = 100, page_token: str = "") -> dict[str, Any]:
        return self._transport.list(states=states, limit=limit, page_token=page_token)

    def get(self, job_id: str, *, include_outputs: bool = True) -> dict[str, Any]:
        return self._transport.get(job_id, include_outputs)

    def cancel(self, job_id: str, reason: str = "caller cancelled") -> dict[str, Any]:
        return self._transport.cancel(job_id, reason)

    def watch(self, job_id: str, *, after_sequence: int = 0) -> ExecutionEvents:
        return ExecutionEvents(self._transport.watch(job_id, after_sequence))

    def result(self, job_id: str, *, failover_timeout_secs: float | None = None) -> list[dict[str, Any]]:
        """Wait for a job's terminal outputs, optionally surviving leader failover."""
        timeout = _default_failover_timeout_secs() if failover_timeout_secs is None else max(0.0, failover_timeout_secs)
        deadline = time.monotonic() + timeout
        delay = 0.15
        while True:
            try:
                job = self.get(job_id)
                if job["state"] in {"succeeded", "failed", "cancelled"}:
                    return _outputs(job)
                with self.watch(job_id, after_sequence=0) as events:
                    return _terminal_outputs(events)
            except RpcError as exc:
                code = getattr(exc, "status_code", None)
                if code is None and exc.args and isinstance(exc.args[0], int):
                    code = exc.args[0]
                if code != 14 or timeout <= 0.0 or time.monotonic() >= deadline:
                    raise
                sleep_for = min(deadline - time.monotonic(), delay * (0.5 + 0.5 * random.random()))
                if sleep_for > 0:
                    time.sleep(sleep_for)
                delay = min(delay * 2.0, 1.5)


class AsyncExecutionEvents(_DirectTelemetryMixin, AsyncIterator[dict[str, Any]]):
    """Async iterator wrapper over ExecutionEvents; closing cancels unfinished Invoke."""

    __slots__ = ("_events",)

    def __init__(self, events: ExecutionEvents) -> None:
        self._events = events

    def __aiter__(self) -> AsyncExecutionEvents:
        return self

    async def __anext__(self) -> dict[str, Any]:
        item = await asyncio.to_thread(next, self._events, _SENTINEL)
        if item is _SENTINEL:
            raise StopAsyncIteration
        return item

    def close(self) -> None:
        self._events.close()

    async def aclose(self) -> None:
        await asyncio.to_thread(self._events.close)

    async def __aenter__(self) -> AsyncExecutionEvents:
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.aclose()


class AsyncStreamingInvocation(AsyncExecutionEvents):
    __slots__ = ()

    async def send(self, data: bytes, metadata: dict[str, str] | None = None) -> None:
        await asyncio.to_thread(self._events.send, data, metadata)

    async def finish_input(self) -> None:
        await asyncio.to_thread(self._events.finish_input)


class AsyncExecutionClient:
    """Asyncio-friendly client wrapping ExecutionClient off the event loop."""

    __slots__ = ("_sync",)

    def __init__(
        self, endpoint: str | None = None, *, token: str | None = None,
        namespace: str | None = None, direct: DirectOptionArg = None,
    ) -> None:
        self._sync = ExecutionClient(endpoint, token=token, namespace=namespace, direct=direct)

    @property
    def direct_enabled(self) -> bool:
        return self._sync.direct_enabled

    async def direct_endpoint_id(self) -> str | None:
        return await asyncio.to_thread(self._sync.direct_endpoint_id)

    async def direct_status(self) -> DirectEndpointStatus | None:
        return await asyncio.to_thread(self._sync.direct_status)

    async def close_direct(self) -> None:
        await asyncio.to_thread(self._sync.close_direct)

    async def aclose(self) -> None:
        await self.close_direct()

    async def __aenter__(self) -> AsyncExecutionClient:
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.aclose()

    async def submit(self, interface: str, inputs: bytes | list[dict[str, Any]] = b"", *, job_id: str | None = None, durability: str = "durable", options: ExecutionOptions | None = None, conflict_policy: str | None = None) -> dict[str, Any]:
        return await asyncio.to_thread(self._sync.submit, interface, inputs, job_id=job_id, durability=durability, options=options, conflict_policy=conflict_policy)

    async def invoke(self, interface: str, inputs: bytes | list[dict[str, Any]] = b"", *, options: ExecutionOptions | None = None) -> AsyncExecutionEvents:
        return AsyncExecutionEvents(await asyncio.to_thread(self._sync.invoke, interface, inputs, options=options))

    async def invoke_direct(self, interface: str, inputs: bytes | list[dict[str, Any]] = b"", *, options: ExecutionOptions | None = None) -> AsyncExecutionEvents:
        return AsyncExecutionEvents(await asyncio.to_thread(self._sync.invoke_direct, interface, inputs, options=options))

    async def invoke_stream(self, interface: str, *, options: ExecutionOptions | None = None) -> AsyncStreamingInvocation:
        return AsyncStreamingInvocation(await asyncio.to_thread(self._sync.invoke_stream, interface, options=options))

    async def invoke_stream_direct(self, interface: str, *, options: ExecutionOptions | None = None) -> AsyncStreamingInvocation:
        return AsyncStreamingInvocation(await asyncio.to_thread(self._sync.invoke_stream_direct, interface, options=options))

    async def execute(self, interface: str, inputs: bytes | list[dict[str, Any]] = b"", *, options: ExecutionOptions | None = None) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._sync.execute, interface, inputs, options=options)

    async def execute_direct(self, interface: str, inputs: bytes | list[dict[str, Any]] = b"", *, options: ExecutionOptions | None = None) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._sync.execute_direct, interface, inputs, options=options)

    async def call(self, interface: str, payload: bytes = b"", *, options: ExecutionOptions | None = None) -> bytes:
        return await asyncio.to_thread(self._sync.call, interface, payload, options=options)

    async def call_direct(self, interface: str, payload: bytes = b"", *, options: ExecutionOptions | None = None) -> bytes:
        return await asyncio.to_thread(self._sync.call_direct, interface, payload, options=options)

    async def list(self, *, states: list[str] | None = None, limit: int = 100, page_token: str = "") -> dict[str, Any]:
        return await asyncio.to_thread(self._sync.list, states=states, limit=limit, page_token=page_token)

    async def get(self, job_id: str, *, include_outputs: bool = True) -> dict[str, Any]:
        return await asyncio.to_thread(self._sync.get, job_id, include_outputs=include_outputs)

    async def cancel(self, job_id: str, reason: str = "caller cancelled") -> dict[str, Any]:
        return await asyncio.to_thread(self._sync.cancel, job_id, reason)

    async def watch(self, job_id: str, *, after_sequence: int = 0) -> AsyncExecutionEvents:
        return AsyncExecutionEvents(await asyncio.to_thread(self._sync.watch, job_id, after_sequence=after_sequence))

    async def result(self, job_id: str, *, failover_timeout_secs: float | None = None) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._sync.result, job_id, failover_timeout_secs=failover_timeout_secs)


def _spec(interface: str, inputs: bytes | list[dict[str, Any]], options: ExecutionOptions | None, durability: str) -> dict[str, Any]:
    if isinstance(inputs, bytes):
        inputs = [{"inline": inputs, "metadata": {}}]
    spec: dict[str, Any] = {"interface": interface, "inputs": inputs, "durability": durability}
    if options is not None:
        for k in options.__dataclass_fields__:
            if v := getattr(options, k):
                spec[k] = v
    return spec


def _single_inline(interface: str, outputs: list[dict[str, Any]], method: str) -> bytes:
    if len(outputs) != 1 or "inline" not in outputs[0]:
        raise RuntimeError(f"{interface} returned {len(outputs)} result objects; {method}() expects one inline result")
    return outputs[0]["inline"]


def _terminal_outputs(events: Iterator[dict[str, Any]]) -> list[dict[str, Any]]:
    for event in events:
        if event["type"] == "finished":
            return _outputs(event)
    raise RuntimeError("execution ended without a terminal event")


def _outputs(result: dict[str, Any]) -> list[dict[str, Any]]:
    if result["state"] != "succeeded":
        info = result.get("error") or {}
        raise RuntimeError(f"{info.get('code', result['state'])}: {info.get('message', 'execution failed')}")
    return result.get("outputs", [])
