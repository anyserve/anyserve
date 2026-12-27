"""Cross-language E2E verification of the unmodified Python `_native` SDK
against `node --experimental-strip-types deploy/cloudflare/src/node-native-gateway.ts`
over `ws://` (HTTP unary + RFC 6455 WebSocket streaming + R2 spill).
"""
from __future__ import annotations

import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import subprocess
import time
import unittest
import urllib.request
import uuid

from anyserve import AnyserveClient, ExecutionOptions, RpcError, serve, worker

CLIENT_TOKEN = "py-native-client-tok"
WORKER_TOKEN = "py-native-worker-tok"
REPO_ROOT = Path(__file__).resolve().parents[3]
GATEWAY_SCRIPT = REPO_ROOT / "deploy" / "cloudflare" / "src" / "node-native-gateway.ts"


def _run_py_worker(ws_endpoint: str, interface: str, mode: str) -> None:
    if mode == "stream":
        @worker(interface=interface, max_active_leases=2, streaming_input=True)
        def handler(parts):
            buf = bytearray()
            for part in parts:
                if part["parameter_chunk"]:
                    continue
                buf.extend(part["data"])
                if part["object_end"]:
                    yield b"py-stream:" + bytes(buf)
                    buf.clear()
    else:
        @worker(interface=interface, max_active_leases=4)
        def handler(payload: bytes) -> bytes:
            return payload

    serve(handler, ws_endpoint, worker_id=f"py-native-{mode}-{os.getpid()}", token=WORKER_TOKEN, reconnect_interval_secs=0.1)


class PythonNativeGatewayE2E(unittest.TestCase):
    def setUp(self) -> None:
        env = {
            **os.environ,
            "HOST": "127.0.0.1",
            "PORT": "0",
            "ANYSERVE_TEST_HOOKS": "1",
            "ANYSERVE_CLIENT_TOKENS": CLIENT_TOKEN,
            "ANYSERVE_WORKER_TOKENS": WORKER_TOKEN,
        }
        self.gateway = subprocess.Popen(
            ["node", "--experimental-strip-types", str(GATEWAY_SCRIPT)],
            cwd=str(REPO_ROOT),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        assert self.gateway.stdout is not None
        deadline = time.monotonic() + 10.0
        self.http_url = self.ws_url = ""
        while time.monotonic() < deadline:
            line = self.gateway.stdout.readline()
            if not line:
                if self.gateway.poll() is not None:
                    raise AssertionError("node-native-gateway exited prematurely")
                continue
            if line.startswith("ANYSERVE_NATIVE_GATEWAY_LISTENING "):
                _, self.http_url, self.ws_url = line.strip().split()[:3]
                break
        if not self.http_url or not self.ws_url:
            raise AssertionError("did not receive listening banner from node-native-gateway")
        self.workers: list[multiprocessing.Process] = []
        self.client = AnyserveClient(self.ws_url, token=CLIENT_TOKEN)

    def tearDown(self) -> None:
        for proc in self.workers:
            proc.terminate()
            proc.join(timeout=3)
            if proc.is_alive():
                proc.kill()
                proc.join(timeout=2)
        if self.gateway.poll() is None:
            self.gateway.terminate()
            try:
                self.gateway.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.gateway.kill()
                self.gateway.wait(timeout=2)
        if self.gateway.stdout is not None:
            self.gateway.stdout.close()

    def _start_worker(self, interface: str, mode: str = "echo") -> None:
        proc = multiprocessing.get_context("spawn").Process(target=_run_py_worker, args=(self.ws_url, interface, mode))
        proc.start()
        self.workers.append(proc)

    def _stats(self) -> dict:
        with urllib.request.urlopen(f"{self.http_url}/__test/stats", timeout=5) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def test_python_sdk_ws_invoke_stream_and_durable_2_5mib_r2_spill(self) -> None:
        self._start_worker("py.native.echo", "echo")
        self._start_worker("py.native.stream", "stream")

        # 1. Auth role errors over ws://
        with self.assertRaises(RpcError) as denied:
            AnyserveClient(self.ws_url, token=WORKER_TOKEN).get("missing")
        self.assertEqual(denied.exception.status_code, 7)

        # 2. Unary `call` (512 KiB) & duplex `invoke_stream` over ws://
        invoke_payload = os.urandom(512 * 1024)
        self.assertEqual(
            self.client.call("py.native.echo", invoke_payload, options=ExecutionOptions(total_timeout_ms=15_000)),
            invoke_payload,
        )
        with self.client.invoke_stream("py.native.stream", options=ExecutionOptions(total_timeout_ms=15_000)) as inv:
            chunk = b"hello-from-python-ws-" * 1024
            inv.send(chunk)
            expected = b"py-stream:" + chunk
            got = bytearray()
            while len(got) < len(expected):
                ev = next(inv)
                if ev["type"] == "output" and not ev.get("progress", False):
                    got.extend(ev["data"])
            self.assertEqual(bytes(got), expected)
            inv.finish_input()
            fin = [ev for ev in inv if ev["type"] == "finished"]
            self.assertEqual((len(fin), fin[0]["state"]), (1, "succeeded"))

        # 3. Durable `submit` + `watch` + `get(include_outputs=True)` + idempotency with 2.5 MiB R2 spill
        before_puts = self._stats()["r2_put_count"]
        payload = os.urandom(2 * 1024 * 1024 + 512 * 1024)
        expected_sha = hashlib.sha256(payload).hexdigest()
        job_id = f"py-r2-{uuid.uuid4()}"
        opts = ExecutionOptions(total_timeout_ms=20_000)

        submitted = self.client.submit("py.native.echo", payload, job_id=job_id, durability="durable", options=opts)
        self.assertEqual((submitted["created"], submitted["durability"]), (True, "durable"))

        watched = next(ev["outputs"] for ev in self.client.watch(job_id) if ev["type"] == "finished" and ev["state"] == "succeeded")
        self.assertEqual(hashlib.sha256(watched[0]["inline"]).hexdigest(), expected_sha)

        fetched = self.client.get(job_id, include_outputs=True)
        self.assertEqual(fetched["state"], "succeeded")
        self.assertEqual(hashlib.sha256(fetched["outputs"][0]["inline"]).hexdigest(), expected_sha)
        self.assertFalse(self.client.submit("py.native.echo", payload, job_id=job_id, durability="durable", options=opts)["created"])

        self.assertGreaterEqual(self._stats()["r2_put_count"], before_puts + 2, "2.5 MiB input and output must spill to R2")


if __name__ == "__main__":
    unittest.main(verbosity=2)
