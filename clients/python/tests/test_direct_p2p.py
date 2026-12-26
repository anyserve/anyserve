from __future__ import annotations

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from anyserve import (
    DirectConfig,
    DirectEndpoint,
    DirectTransferError,
    worker,
)
from anyserve.direct import normalize_direct_arg
from anyserve.highlevel import _process_assignment


class DirectP2PUnitTests(unittest.TestCase):
    def test_direct_config_to_native_dict_and_token_scoping(self):
        cfg = DirectConfig(
            relay_urls=("https://relay1.example/p2p", "https://relay2.example/p2p"),
            disable_relays=False,
            threshold_bytes=4096,
            allowed_peers=("peer-a",),
            fallback_to_relay=True,
        )
        d = cfg.to_native_dict()
        self.assertEqual(
            d["relay_urls"],
            ["https://relay1.example/p2p", "https://relay2.example/p2p"],
        )
        self.assertEqual(d["allowed_peers"], ["peer-a"])
        self.assertEqual(d["threshold_bytes"], 4096)
        self.assertNotIn("relay_auth_token", d)

        # Fallback token is attached ONLY when a custom relay URL is configured.
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("ANYSERVE_DIRECT_RELAY_URL", None)
            os.environ.pop("ANYSERVE_DIRECT_RELAY_TOKEN", None)
            norm_public = normalize_direct_arg(True, fallback_token="secret-cp-tok")
            self.assertEqual(norm_public, True)

            norm_no_relay = normalize_direct_arg(
                DirectConfig(relay_url="http://127.0.0.1:3001/p2p", disable_relays=True),
                fallback_token="secret-cp-tok",
            )
            self.assertIsInstance(norm_no_relay, dict)
            self.assertNotIn("relay_auth_token", norm_no_relay)

            norm_custom = normalize_direct_arg(
                DirectConfig(relay_url="http://127.0.0.1:3001/p2p"),
                fallback_token="secret-cp-tok",
            )
            self.assertIsInstance(norm_custom, dict)
            self.assertEqual(norm_custom["relay_auth_token"], "secret-cp-tok")

            norm_explicit = normalize_direct_arg(
                DirectConfig(
                    relay_url="http://127.0.0.1:3001/p2p",
                    relay_auth_token="dedicated-relay-tok",
                ),
                fallback_token="secret-cp-tok",
            )
            self.assertEqual(norm_explicit["relay_auth_token"], "dedicated-relay-tok")

    def test_direct_endpoint_keygen_load_id_status_and_loopback_ping(self):
        with tempfile.TemporaryDirectory(prefix="anyserve-py-p2p-") as tmp:
            key_path = Path(tmp) / "peer.key"
            ep_id_1 = DirectEndpoint.keygen(key_path)
            self.assertEqual(len(ep_id_1), 64)
            self.assertEqual(DirectEndpoint.load_id(key_path), ep_id_1)
            # Without force=True, keygen preserves existing identity.
            self.assertEqual(DirectEndpoint.keygen(key_path), ep_id_1)
            # With force=True, keygen rotates identity.
            ep_id_2 = DirectEndpoint.keygen(key_path, force=True)
            self.assertEqual(len(ep_id_2), 64)
            self.assertNotEqual(ep_id_1, ep_id_2)

            with (
                DirectEndpoint(
                    DirectConfig(
                        disable_relays=True,
                        bind_addr="127.0.0.1:0",
                        secret_key_path=key_path,
                    )
                ) as server_ep,
                DirectEndpoint(
                    DirectConfig(disable_relays=True, bind_addr="127.0.0.1:0")
                ) as client_ep,
            ):
                self.assertEqual(server_ep.endpoint_id, ep_id_2)
                status = server_ep.status()
                self.assertEqual(status["endpoint_id"], ep_id_2)
                self.assertTrue(status["direct_addrs"])
                self.assertEqual(status["relay_urls"], [])

                report = client_ep.ping_peer(
                    server_ep.endpoint_id,
                    addrs=status["direct_addrs"],
                    timeout_secs=5.0,
                )
                self.assertEqual(report["peer_id"], server_ep.endpoint_id)
                self.assertEqual(report["path"], "direct")
                self.assertGreaterEqual(report["rtt_ms"], 0.0)

    def test_direct_endpoint_rejects_invalid_config_fields(self):
        with self.assertRaises(ValueError):
            DirectEndpoint({"not_a_real_field": 123})
        with self.assertRaises(ValueError):
            DirectEndpoint({"allowed_peers": ["not-a-valid-endpoint-id"]})
        with self.assertRaises(ValueError):
            DirectEndpoint({"bind_addr": "not-an-addr"})

    def test_process_assignment_skips_handler_on_pre_handler_direct_transfer_error(self):
        called = False

        @worker(interface="direct.pre_err")
        def handler(payload: bytes) -> bytes:
            nonlocal called
            called = True
            return payload

        class FailingOpenAssignment:
            lease_id = "lease-direct-pre"

            def open(self):
                err = DirectTransferError("public relay throttled")
                err.code = "direct_public_relay_throttled"
                raise err

        with self.assertLogs("anyserve.highlevel", level="WARNING") as logs:
            _process_assignment(handler, handler.spec, FailingOpenAssignment())
        self.assertFalse(called)
        self.assertTrue(any("direct_public_relay_throttled" in line for line in logs.output))

    def test_process_assignment_reports_post_handler_direct_transfer_error_code(self):
        @worker(interface="direct.post_err")
        def handler(payload: bytes) -> bytes:
            return payload

        class PostFailAttempt:
            terminal_replay = False
            cancelled = False
            inputs = [{"inline": b"ok", "metadata": {}}]

            def __init__(self):
                self.failed = None

            def complete(self, _outputs, handler_duration_ms=None):
                err = DirectTransferError("output cache exceeded")
                err.code = "direct_transfer_failed"
                raise err

            def fail(self, message, retryable=False, code=None, handler_duration_ms=None):
                self.failed = (message, retryable, code)

        attempt = PostFailAttempt()

        class PostFailAssignment:
            lease_id = "lease-direct-post"

            def open(self):
                return attempt

        with self.assertLogs("anyserve.highlevel", level="ERROR"):
            _process_assignment(handler, handler.spec, PostFailAssignment())
        self.assertIsNotNone(attempt.failed)
        self.assertEqual(attempt.failed[1], False)
        self.assertEqual(attempt.failed[2], "direct_transfer_failed")


if __name__ == "__main__":
    unittest.main(verbosity=2)
