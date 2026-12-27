"""Configuration and endpoint helpers for the iroh P2P direct data plane."""
from __future__ import annotations

import os
from dataclasses import dataclass
from os import PathLike
from typing import Any, TypedDict

from ._native import DirectEndpointHandle as DirectEndpoint, DirectTransferError


class DirectEndpointStatus(TypedDict):
    endpoint_id: str
    direct_addrs: list[str]
    relay_urls: list[str]
    pooled_connections: int
    staged_inputs: int
    cached_outputs: int
    cached_output_bytes: int
    pending_streams: int


class DirectPingResult(TypedDict):
    peer_id: str
    path: str
    rtt_ms: float


@dataclass(frozen=True, slots=True)
class DirectConfig:
    """Configuration for an ``iroh`` P2P direct data-plane endpoint."""

    relay_url: str | None = None
    relay_urls: list[str] | tuple[str, ...] | None = None
    relay_auth_token: str | None = None
    disable_relays: bool | None = None
    bind_addr: str | None = None
    secret_key_path: str | PathLike[str] | None = None
    allowed_peers: list[str] | tuple[str, ...] | None = None
    advertise_direct_addrs: bool | None = None
    threshold_bytes: int | None = None
    inline_fallback_limit_bytes: int | None = None
    upgrade_window_ms: int | None = None
    idle_timeout_ms: int | None = None
    input_token_ttl_secs: int | None = None
    output_cache_max_bytes: int | None = None
    output_cache_ttl_secs: int | None = None
    max_concurrent_connections: int | None = None
    max_pooled_connections: int | None = None
    max_streams_per_connection: int | None = None
    max_concurrent_fetches_per_token: int | None = None
    max_object_bytes: int | None = None
    max_pending_streams: int | None = None
    stream_rendezvous_ttl_secs: int | None = None
    max_stream_frame_bytes: int | None = None
    fallback_to_relay: bool | None = None

    def to_native_dict(self) -> dict[str, Any]:
        return {
            k: list(v) if k in ("relay_urls", "allowed_peers") else v
            for k in self.__dataclass_fields__
            if (v := getattr(self, k)) is not None
        }


DirectOptionArg = bool | DirectConfig | DirectEndpoint | dict[str, Any] | None


def normalize_direct_arg(
    direct: DirectOptionArg,
    *,
    fallback_token: str | None = None,
) -> DirectEndpoint | dict[str, Any] | bool | None:
    """Normalize ``direct=`` and scope fallback auth tokens strictly to custom relays."""
    if direct is None or direct is False:
        return None
    if isinstance(direct, DirectEndpoint):
        return direct
    if isinstance(direct, DirectConfig):
        cfg = direct.to_native_dict()
    elif isinstance(direct, dict):
        cfg = dict(direct)
    elif direct is True:
        cfg = {}
    else:
        return direct

    has_custom_relay = bool(
        cfg.get("relay_url")
        or cfg.get("relay_urls")
        or os.environ.get("ANYSERVE_DIRECT_RELAY_URL", "").strip()
    )
    has_relay_token = bool(
        cfg.get("relay_auth_token")
        or os.environ.get("ANYSERVE_DIRECT_RELAY_TOKEN", "").strip()
    )
    if has_custom_relay and not cfg.get("disable_relays") and not has_relay_token and fallback_token:
        cfg["relay_auth_token"] = fallback_token
    return cfg or True


__all__ = [
    "DirectConfig",
    "DirectEndpoint",
    "DirectEndpointStatus",
    "DirectOptionArg",
    "DirectPingResult",
    "DirectTransferError",
    "normalize_direct_arg",
]
