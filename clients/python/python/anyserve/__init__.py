from __future__ import annotations

from typing import TypedDict

from ._native import (
    DirectEndpointHandle as DirectEndpoint,
    DirectTransferError,
    RpcError,
    WorkerAttempt as AttemptContext,
    WorkerConnection,
)
from .direct import DirectConfig, DirectEndpointStatus, DirectOptionArg, DirectPingResult
from .execution import (
    AsyncExecutionClient,
    AsyncExecutionClient as AsyncAnyserveClient,
    AsyncExecutionEvents,
    AsyncStreamingInvocation,
    ExecutionClient,
    ExecutionClient as AnyserveClient,
    ExecutionEvents,
    ExecutionOptions,
    StreamingInvocation,
)
from .highlevel import HandlerCodec, HandlerSpec, WorkerError, WorkerHandler, get_handler_spec, serve, worker


class ObjectRef(TypedDict, total=False):
    inline: bytes
    uri: str
    metadata: dict[str, str]


def inline_object(content: bytes, metadata: dict[str, str] | None = None) -> ObjectRef:
    return {"inline": content, "metadata": dict(metadata or {})}


def uri_object(
    uri: str,
    metadata: dict[str, str] | None = None,
    *,
    sha256: str | None = None,
    size_bytes: int | None = None,
    content_type: str | None = None,
) -> ObjectRef:
    if not uri:
        raise ValueError("object URI must not be empty")
    meta = dict(metadata or {})
    if sha256 is not None:
        meta["anyserve.sha256"] = sha256
    if size_bytes is not None:
        meta["anyserve.size_bytes"] = str(size_bytes)
    if content_type is not None:
        meta["content_type"] = content_type
    return {"uri": uri, "metadata": meta}


__all__ = [
    "AnyserveClient",
    "AsyncAnyserveClient",
    "AsyncExecutionClient",
    "AsyncExecutionEvents",
    "AsyncStreamingInvocation",
    "AttemptContext",
    "DirectConfig",
    "DirectEndpoint",
    "DirectEndpointStatus",
    "DirectOptionArg",
    "DirectPingResult",
    "DirectTransferError",
    "ExecutionClient",
    "ExecutionEvents",
    "ExecutionOptions",
    "HandlerCodec",
    "HandlerSpec",
    "ObjectRef",
    "RpcError",
    "StreamingInvocation",
    "WorkerConnection",
    "WorkerError",
    "WorkerHandler",
    "get_handler_spec",
    "inline_object",
    "serve",
    "uri_object",
    "worker",
]
