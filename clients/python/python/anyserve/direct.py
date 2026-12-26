"""Configuration and endpoint helpers for the iroh P2P direct data plane."""
from __future__ import annotations

from dataclasses import dataclass
from os import PathLike
from typing import Any

from ._native import DirectEndpointHandle as DirectEndpoint, DirectTransferError


@dataclass(frozen=True)
class DirectConfig:
    """Configuration for an ``iroh`` P2P direct data-plane endpoint.

    Fields left as ``None`` defer to the Rust defaults (including
    ``ANYSERVE_DIRECT_RELAY_URL``, ``ANYSERVE_DIRECT_RELAY_TOKEN``, and
    ``ANYSERVE_DIRECT_SECRET_KEY_PATH`` environment fallbacks).
    """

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
        out: dict[str, Any] = {}
        for name in self.__dataclass_fields__:
            val = getattr(self, name)
            if val is None:
                continue
            if name in ("relay_urls", "allowed_peers"):
                out[name] = list(val)
            else:
                out[name] = val
        return out


DirectOptionArg = bool | DirectConfig | DirectEndpoint | dict[str, Any] | None


def normalize_direct_arg(
    direct: DirectOptionArg,
    *,
    fallback_token: str | None = None,
) -> DirectEndpoint | dict[str, Any] | bool | None:
    """Normalize a user-supplied ``direct=`` argument for the native bindings.

    If a custom self-hosted relay URL is configured (explicitly or via
    ``ANYSERVE_DIRECT_RELAY_URL``) and no explicit ``relay_auth_token`` is set,
    ``fallback_token`` is forwarded so self-hosted authenticated ``/p2p/``
    relays work seamlessly without leaking control-plane tokens to public relays.
    """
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

    import os

    has_custom_relay = bool(
        cfg.get("relay_url")
        or cfg.get("relay_urls")
        or os.environ.get("ANYSERVE_DIRECT_RELAY_URL", "").strip()
    )
    has_relay_token = bool(
        cfg.get("relay_auth_token")
        or os.environ.get("ANYSERVE_DIRECT_RELAY_TOKEN", "").strip()
    )
    if (
        has_custom_relay
        and not cfg.get("disable_relays")
        and not has_relay_token
        and fallback_token
    ):
        cfg["relay_auth_token"] = fallback_token
    return cfg if cfg else True


__all__ = [
    "DirectConfig",
    "DirectEndpoint",
    "DirectOptionArg",
    "DirectTransferError",
    "normalize_direct_arg",
]
