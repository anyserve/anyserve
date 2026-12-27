"""End-to-end iroh P2P direct object and full-duplex streaming example.

Usage:
    # Terminal 1: start control plane (with optional embedded /p2p/ relay)
    anyserve serve --console-listen 127.0.0.1:3001 --p2p-relay --auto-token

    # Terminal 2: start a P2P-enabled worker
    ANYSERVE_TOKEN="<worker-token>" python examples/python/p2p_demo.py worker \
      --relay-url http://127.0.0.1:3001/p2p

    # Terminal 3: run buffered large-object and full-duplex streaming P2P calls
    ANYSERVE_TOKEN="<client-token>" python examples/python/p2p_demo.py client \
      --relay-url http://127.0.0.1:3001/p2p
"""
from __future__ import annotations

import argparse
import hashlib
import os
import signal
import threading

from anyserve import AnyserveClient, DirectConfig, ExecutionOptions, serve, worker

ECHO_INTERFACE = "demo.p2p.echo.v1"
STREAM_INTERFACE = "demo.p2p.stream.v1"


def _build_direct_config(args: argparse.Namespace) -> DirectConfig:
    return DirectConfig(
        relay_url=args.relay_url,
        relay_auth_token=args.relay_token,
        disable_relays=args.no_relay,
        secret_key_path=args.secret_key,
        allowed_peers=args.allow_peer or None,
        threshold_bytes=args.threshold_bytes,
    )


def run_worker(args: argparse.Namespace) -> None:
    @worker(interface=ECHO_INTERFACE, max_active_leases=4, pass_context=True)
    def echo_large(payload: bytes, context) -> bytes:
        print(
            f"[worker] echo job={context.job_id} bytes={len(payload)} "
            f"p2p={context.is_p2p} path={context.direct_path}"
        )
        return payload

    @worker(interface=STREAM_INTERFACE, max_active_leases=4, pass_context=True, streaming_input=True)
    def duplex_stream(parts, context):
        print(f"[worker] stream job={context.job_id} p2p={context.is_p2p} path={context.direct_path}")
        for part in parts:
            if part["parameter_chunk"]:
                continue
            if part["data"]:
                yield b"p2p-reply:" + part["data"]

    signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        serve(
            [echo_large, duplex_stream],
            endpoint=args.endpoint,
            worker_id=args.worker_id,
            direct=_build_direct_config(args),
        )
    except KeyboardInterrupt:
        pass


def run_client(args: argparse.Namespace) -> None:
    direct_cfg = _build_direct_config(args)
    with AnyserveClient(args.endpoint, direct=direct_cfg) as client:
        print(f"[client] iroh EndpointId: {client.direct_endpoint_id()}")

        # 1. Large buffered object transfer over iroh P2P QUIC
        payload = os.urandom(args.size_kb * 1024)
        expected_sha = hashlib.sha256(payload).hexdigest()
        with client.invoke(
            ECHO_INTERFACE,
            payload,
            options=ExecutionOptions(total_timeout_ms=30_000),
        ) as events:
            result = b""
            for ev in events:
                if ev["type"] == "finished":
                    if ev["state"] != "succeeded":
                        raise RuntimeError(f"echo failed: {ev.get('error')}")
                    result = ev["outputs"][0]["inline"]
            assert hashlib.sha256(result).hexdigest() == expected_sha
            print(
                f"[client] buffered P2P OK: {len(result)} B "
                f"path={events.direct_path} p2p_in={events.p2p_bytes_in} B"
            )

        # 2. Full-duplex live streaming over iroh P2P QUIC (anyserve/p2p-stream/1)
        chunks = [f"frame-{i}".encode("utf-8") for i in range(1, 5)]
        replies: list[bytes] = []
        with client.invoke_stream(
            STREAM_INTERFACE,
            options=ExecutionOptions(total_timeout_ms=30_000),
        ) as inv:
            def _send() -> None:
                for ch in chunks:
                    inv.send(ch)
                inv.finish_input()

            t = threading.Thread(target=_send, daemon=True)
            t.start()
            for ev in inv:
                if ev["type"] == "output":
                    replies.append(ev["data"])
                elif ev["type"] == "finished" and ev["state"] != "succeeded":
                    raise RuntimeError(f"stream failed: {ev.get('error')}")
            t.join(timeout=5)
            print(
                f"[client] duplex P2P stream OK: {len(replies)} frames "
                f"path={inv.direct_path} p2p_in={inv.p2p_bytes_in} B p2p_out={inv.p2p_bytes_out} B"
            )
            assert replies == [b"p2p-reply:" + ch for ch in chunks]


def main() -> None:
    parser = argparse.ArgumentParser(description="AnyServe iroh P2P buffered + streaming demo.")
    parser.add_argument("role", choices=["worker", "client"])
    parser.add_argument("--endpoint", help="Control-plane URL (default: ANYSERVE_ENDPOINT or http://127.0.0.1:50052)")
    parser.add_argument("--worker-id", help="Optional worker ID")
    parser.add_argument("--relay-url", help="Custom self-hosted iroh-relay URL (e.g. http://127.0.0.1:3001/p2p)")
    parser.add_argument("--relay-token", help="Dedicated relay bearer token (defaults to ANYSERVE_TOKEN)")
    parser.add_argument("--no-relay", action="store_true", help="Disable relays (LAN/loopback UDP only)")
    parser.add_argument("--secret-key", help="Path to persistent 0600 Ed25519 key file")
    parser.add_argument("--allow-peer", action="append", default=[], help="Allowlisted remote EndpointId (repeatable)")
    parser.add_argument("--threshold-bytes", type=int, default=1024, help="Minimum payload bytes staged over iroh P2P")
    parser.add_argument("--size-kb", type=int, default=512, help="Payload size in KiB for the buffered client demo")
    args = parser.parse_args()
    if args.role == "worker":
        run_worker(args)
    else:
        run_client(args)


if __name__ == "__main__":
    main()
