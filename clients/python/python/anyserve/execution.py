"""Execution API for live inference and recoverable asynchronous jobs."""
from __future__ import annotations

import asyncio
import os
import random
import time
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Iterator

from ._native import ExecutionTransport, RpcError
from .direct import DirectOptionArg, normalize_direct_arg

DEFAULT_ENDPOINT = "http://127.0.0.1:50052"


def resolve_endpoint(endpoint: str | None) -> str:
    """The explicit endpoint, else ``ANYSERVE_ENDPOINT``, else the local default."""
    return endpoint or os.environ.get("ANYSERVE_ENDPOINT") or DEFAULT_ENDPOINT


@dataclass(frozen=True)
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


class ExecutionEvents(Iterator[dict[str, Any]]):
    """Use as a context manager when leaving a live response before its end."""

    def __init__(self, events: Any) -> None:
        self._events = events

    def __iter__(self) -> ExecutionEvents:
        return self

    def __next__(self) -> dict[str, Any]:
        return next(self._events)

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

    def close(self) -> None:
        self._events.close()

    def __enter__(self) -> ExecutionEvents:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()


class StreamingInvocation(ExecutionEvents):
    def __init__(self, invocation: Any) -> None:
        super().__init__(invocation.events)
        self._invocation = invocation

    def send(self, data: bytes, metadata: dict[str, str] | None = None) -> None:
        self._invocation.send(data, metadata)

    def finish_input(self) -> None:
        self._invocation.finish_input()

    def close(self) -> None:
        self._invocation.close()


def _default_failover_timeout_secs() -> float:
    raw = os.environ.get("ANYSERVE_FAILOVER_TIMEOUT_MS", "").strip()
    if not raw:
        return 0.0
    try:
        ms = max(0, min(int(raw), 60_000))
        return ms / 1000.0
    except ValueError:
        return 0.0


class ExecutionClient:
    def __init__(
        self,
        endpoint: str | None = None,
        *,
        token: str | None = None,
        namespace: str | None = None,
        direct: DirectOptionArg = None,
    ) -> None:
        resolved_token = token if token is not None else os.environ.get("ANYSERVE_TOKEN")
        normalized_direct = normalize_direct_arg(direct, fallback_token=resolved_token)
        if normalized_direct is None:
            if namespace is None:
                self._transport = ExecutionTransport(resolve_endpoint(endpoint), token)
            else:
                self._transport = ExecutionTransport(
                    resolve_endpoint(endpoint), token, namespace
                )
        else:
            self._transport = ExecutionTransport(
                resolve_endpoint(endpoint),
                token,
                namespace,
                direct=normalized_direct,
            )

    @property
    def direct_enabled(self) -> bool:
        return bool(getattr(self._transport, "direct_enabled", False))

    def direct_endpoint_id(self) -> str | None:
        fn = getattr(self._transport, "direct_endpoint_id", None)
        return fn() if fn is not None else None

    def direct_status(self) -> dict[str, Any] | None:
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
        options: ExecutionOptions | None = None,
        conflict_policy: str | None = None,
    ) -> dict[str, Any]:
        """Return after acceptance. A durable acknowledgement includes saved input.

        Reusing a job_id returns the same job only when its specification matches.
        Idempotency lasts for the server's job retention period.
        """
        return self._transport.submit(
            _spec(interface, inputs, options, durability), job_id, conflict_policy=conflict_policy
        )

    def invoke(
        self, interface: str, inputs: bytes | list[dict[str, Any]] = b"", *,
        options: ExecutionOptions | None = None,
    ) -> ExecutionEvents:
        """Return live events. Uses iroh P2P automatically when ``direct`` is enabled."""
        if self.direct_enabled:
            return self.invoke_direct(interface, inputs, options=options)
        return ExecutionEvents(self._transport.invoke(_spec(interface, inputs, options, "ephemeral")))

    def invoke_direct(
        self, interface: str, inputs: bytes | list[dict[str, Any]] = b"", *,
        options: ExecutionOptions | None = None,
    ) -> ExecutionEvents:
        """Return live events using the iroh P2P direct data plane for large objects."""
        return ExecutionEvents(
            self._transport.invoke_direct(_spec(interface, inputs, options, "ephemeral"))
        )

    def invoke_stream(
        self, interface: str, *, options: ExecutionOptions | None = None,
    ) -> StreamingInvocation:
        """Open a live duplex stream. Uses iroh P2P automatically when ``direct`` is enabled."""
        if self.direct_enabled:
            return self.invoke_stream_direct(interface, options=options)
        native = self._transport.invoke_stream(_spec(interface, [], options, "ephemeral"))
        return StreamingInvocation(native)

    def invoke_stream_direct(
        self, interface: str, *, options: ExecutionOptions | None = None,
    ) -> StreamingInvocation:
        """Open a full-duplex live streaming invocation over iroh QUIC P2P."""
        native = self._transport.invoke_stream_direct(_spec(interface, [], options, "ephemeral"))
        return StreamingInvocation(native)

    def execute(
        self, interface: str, inputs: bytes | list[dict[str, Any]] = b"", *,
        options: ExecutionOptions | None = None,
    ) -> list[dict[str, Any]]:
        if self.direct_enabled:
            return self.execute_direct(interface, inputs, options=options)
        return _outputs(self._transport.execute(_spec(interface, inputs, options, "ephemeral")))

    def execute_direct(
        self, interface: str, inputs: bytes | list[dict[str, Any]] = b"", *,
        options: ExecutionOptions | None = None,
    ) -> list[dict[str, Any]]:
        return _outputs(
            self._transport.execute_direct(_spec(interface, inputs, options, "ephemeral"))
        )

    def call(
        self, interface: str, payload: bytes = b"", *, options: ExecutionOptions | None = None,
    ) -> bytes:
        """Run a bytes-in, bytes-out handler and return its one inline result.

        This is the client side of a ``@worker`` handler that returns bytes.
        Handlers that stream frames or return several objects need ``invoke``
        or ``execute``.
        """
        outputs = self.execute(interface, payload, options=options)
        if len(outputs) != 1 or "inline" not in outputs[0]:
            raise RuntimeError(
                f"{interface} returned {len(outputs)} result objects; call() expects one inline result"
            )
        return outputs[0]["inline"]

    def call_direct(
        self, interface: str, payload: bytes = b"", *, options: ExecutionOptions | None = None,
    ) -> bytes:
        """Explicit iroh P2P variant of ``call()``."""
        outputs = self.execute_direct(interface, payload, options=options)
        if len(outputs) != 1 or "inline" not in outputs[0]:
            raise RuntimeError(
                f"{interface} returned {len(outputs)} result objects; call_direct() expects one inline result"
            )
        return outputs[0]["inline"]

    def list(
        self,
        *,
        states: list[str] | None = None,
        limit: int = 100,
        page_token: str = "",
    ) -> dict[str, Any]:
        return self._transport.list(states=states, limit=limit, page_token=page_token)

    def get(self, job_id: str, *, include_outputs: bool = True) -> dict[str, Any]:
        return self._transport.get(job_id, include_outputs)

    def cancel(self, job_id: str, reason: str = "caller cancelled") -> dict[str, Any]:
        return self._transport.cancel(job_id, reason)

    def watch(self, job_id: str, *, after_sequence: int = 0) -> ExecutionEvents:
        return ExecutionEvents(self._transport.watch(job_id, after_sequence))

    def result(
        self, job_id: str, *, failover_timeout_secs: float | None = None
    ) -> list[dict[str, Any]]:
        """Wait for a job's terminal outputs, optionally surviving leader failover."""
        timeout = (
            _default_failover_timeout_secs()
            if failover_timeout_secs is None
            else max(0.0, failover_timeout_secs)
        )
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
                # Retry UNAVAILABLE (code 14) across leader failovers while within budget.
                code = getattr(exc, "status_code", None)
                if code is None and exc.args and isinstance(exc.args[0], int):
                    code = exc.args[0]
                if code != 14 or timeout <= 0.0 or time.monotonic() >= deadline:
                    raise
                remaining = deadline - time.monotonic()
                sleep_for = min(remaining, delay * (0.5 + 0.5 * random.random()))
                if sleep_for > 0:
                    time.sleep(sleep_for)
                delay = min(delay * 2.0, 1.5)


def _next_or_sentinel(iterator: Iterator[dict[str, Any]], sentinel: object) -> Any:
    return next(iterator, sentinel)


class AsyncExecutionEvents(AsyncIterator[dict[str, Any]]):
    """Async iterator wrapper over ExecutionEvents; closing cancels unfinished Invoke."""

    def __init__(self, events: ExecutionEvents) -> None:
        self._events = events
        self._sentinel = object()

    def __aiter__(self) -> AsyncExecutionEvents:
        return self

    async def __anext__(self) -> dict[str, Any]:
        item = await asyncio.to_thread(_next_or_sentinel, self._events, self._sentinel)
        if item is self._sentinel:
            raise StopAsyncIteration
        return item

    @property
    def direct_path(self) -> str | None:
        return self._events.direct_path

    @property
    def fell_back_inline(self) -> bool:
        return self._events.fell_back_inline

    @property
    def fallback_from_job_id(self) -> str | None:
        return self._events.fallback_from_job_id

    @property
    def p2p_bytes_in(self) -> int:
        return self._events.p2p_bytes_in

    @property
    def p2p_bytes_out(self) -> int:
        return self._events.p2p_bytes_out

    def close(self) -> None:
        self._events.close()

    async def aclose(self) -> None:
        await asyncio.to_thread(self._events.close)

    async def __aenter__(self) -> AsyncExecutionEvents:
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.aclose()


class AsyncStreamingInvocation(AsyncExecutionEvents):
    """Async streaming input+output invocation handle."""

    def __init__(self, invocation: StreamingInvocation) -> None:
        super().__init__(invocation)
        self._invocation = invocation

    async def send(self, data: bytes, metadata: dict[str, str] | None = None) -> None:
        await asyncio.to_thread(self._invocation.send, data, metadata)

    async def finish_input(self) -> None:
        await asyncio.to_thread(self._invocation.finish_input)

    async def aclose(self) -> None:
        await asyncio.to_thread(self._invocation.close)


class AsyncExecutionClient:
    """Asyncio-friendly client wrapping ExecutionClient off the event loop."""

    def __init__(
        self,
        endpoint: str | None = None,
        *,
        token: str | None = None,
        namespace: str | None = None,
        direct: DirectOptionArg = None,
    ) -> None:
        if direct is None:
            self._sync = ExecutionClient(endpoint, token=token, namespace=namespace)
        else:
            self._sync = ExecutionClient(
                endpoint, token=token, namespace=namespace, direct=direct
            )

    @property
    def direct_enabled(self) -> bool:
        return self._sync.direct_enabled

    async def direct_endpoint_id(self) -> str | None:
        return await asyncio.to_thread(self._sync.direct_endpoint_id)

    async def direct_status(self) -> dict[str, Any] | None:
        return await asyncio.to_thread(self._sync.direct_status)

    async def close_direct(self) -> None:
        await asyncio.to_thread(self._sync.close_direct)

    async def aclose(self) -> None:
        await self.close_direct()

    async def __aenter__(self) -> AsyncExecutionClient:
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.aclose()

    async def submit(
        self,
        interface: str,
        inputs: bytes | list[dict[str, Any]] = b"",
        *,
        job_id: str | None = None,
        durability: str = "durable",
        options: ExecutionOptions | None = None,
        conflict_policy: str | None = None,
    ) -> dict[str, Any]:
        return await asyncio.to_thread(
            self._sync.submit,
            interface,
            inputs,
            job_id=job_id,
            durability=durability,
            options=options,
            conflict_policy=conflict_policy,
        )

    async def invoke(
        self,
        interface: str,
        inputs: bytes | list[dict[str, Any]] = b"",
        *,
        options: ExecutionOptions | None = None,
    ) -> AsyncExecutionEvents:
        events = await asyncio.to_thread(
            self._sync.invoke, interface, inputs, options=options
        )
        return AsyncExecutionEvents(events)

    async def invoke_direct(
        self,
        interface: str,
        inputs: bytes | list[dict[str, Any]] = b"",
        *,
        options: ExecutionOptions | None = None,
    ) -> AsyncExecutionEvents:
        events = await asyncio.to_thread(
            self._sync.invoke_direct, interface, inputs, options=options
        )
        return AsyncExecutionEvents(events)

    async def invoke_stream(
        self,
        interface: str,
        *,
        options: ExecutionOptions | None = None,
    ) -> AsyncStreamingInvocation:
        invocation = await asyncio.to_thread(
            self._sync.invoke_stream, interface, options=options
        )
        return AsyncStreamingInvocation(invocation)

    async def invoke_stream_direct(
        self,
        interface: str,
        *,
        options: ExecutionOptions | None = None,
    ) -> AsyncStreamingInvocation:
        invocation = await asyncio.to_thread(
            self._sync.invoke_stream_direct, interface, options=options
        )
        return AsyncStreamingInvocation(invocation)

    async def execute(
        self,
        interface: str,
        inputs: bytes | list[dict[str, Any]] = b"",
        *,
        options: ExecutionOptions | None = None,
    ) -> list[dict[str, Any]]:
        return await asyncio.to_thread(
            self._sync.execute, interface, inputs, options=options
        )

    async def execute_direct(
        self,
        interface: str,
        inputs: bytes | list[dict[str, Any]] = b"",
        *,
        options: ExecutionOptions | None = None,
    ) -> list[dict[str, Any]]:
        return await asyncio.to_thread(
            self._sync.execute_direct, interface, inputs, options=options
        )

    async def call(
        self,
        interface: str,
        payload: bytes = b"",
        *,
        options: ExecutionOptions | None = None,
    ) -> bytes:
        return await asyncio.to_thread(
            self._sync.call, interface, payload, options=options
        )

    async def call_direct(
        self,
        interface: str,
        payload: bytes = b"",
        *,
        options: ExecutionOptions | None = None,
    ) -> bytes:
        return await asyncio.to_thread(
            self._sync.call_direct, interface, payload, options=options
        )

    async def get(self, job_id: str, *, include_outputs: bool = True) -> dict[str, Any]:
        return await asyncio.to_thread(
            self._sync.get, job_id, include_outputs=include_outputs
        )

    async def list(
        self,
        *,
        states: list[str] | None = None,
        limit: int = 100,
        page_token: str = "",
    ) -> dict[str, Any]:
        return await asyncio.to_thread(
            self._sync.list, states=states, limit=limit, page_token=page_token
        )

    async def cancel(
        self, job_id: str, reason: str = "caller cancelled"
    ) -> dict[str, Any]:
        return await asyncio.to_thread(self._sync.cancel, job_id, reason)

    async def watch(
        self, job_id: str, *, after_sequence: int = 0
    ) -> AsyncExecutionEvents:
        events = await asyncio.to_thread(
            self._sync.watch, job_id, after_sequence=after_sequence
        )
        return AsyncExecutionEvents(events)

    async def result(
        self, job_id: str, *, failover_timeout_secs: float | None = None
    ) -> list[dict[str, Any]]:
        return await asyncio.to_thread(
            self._sync.result, job_id, failover_timeout_secs=failover_timeout_secs
        )


def _spec(
    interface: str, inputs: bytes | list[dict[str, Any]],
    options: ExecutionOptions | None, durability: str,
) -> dict[str, Any]:
    if isinstance(inputs, bytes):
        inputs = [{"inline": inputs, "metadata": {}}]
    spec: dict[str, Any] = {
        "interface": interface,
        "inputs": inputs,
        "durability": durability,
    }
    if options is None:
        return spec
    if options.required_attributes:
        spec["required_attributes"] = options.required_attributes
    if options.preferred_attributes:
        spec["preferred_attributes"] = options.preferred_attributes
    if options.required_capacity:
        spec["required_capacity"] = options.required_capacity
    if options.metadata:
        spec["metadata"] = options.metadata
    if options.params:
        spec["params"] = options.params
    if options.priority:
        spec["priority"] = options.priority
    if options.queue_timeout_ms:
        spec["queue_timeout_ms"] = options.queue_timeout_ms
    if options.execution_timeout_ms:
        spec["execution_timeout_ms"] = options.execution_timeout_ms
    if options.total_timeout_ms:
        spec["total_timeout_ms"] = options.total_timeout_ms
    if options.spillover_after_ms:
        spec["spillover_after_ms"] = options.spillover_after_ms
    if options.max_attempts:
        spec["max_attempts"] = options.max_attempts
    if options.affinity_key:
        spec["affinity_key"] = options.affinity_key
    if options.fairness_key:
        spec["fairness_key"] = options.fairness_key
    if options.concurrency_key:
        spec["concurrency_key"] = options.concurrency_key
    return spec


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
