"""End-to-end suite exercising the native Python SDK against `anyserve serve`."""
from __future__ import annotations

import asyncio
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import multiprocessing
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.request
import uuid

from anyserve import (
    AnyserveClient,
    AsyncAnyserveClient,
    AsyncStreamingInvocation,
    DirectConfig,
    DirectEndpoint,
    ExecutionOptions,
    RpcError,
    WorkerConnection,
    inline_object,
    serve,
    uri_object,
    worker,
)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _eventually(check, timeout: float = 10.0):
    until = time.monotonic() + timeout
    while True:
        try:
            if res := check():
                return res
        except (RuntimeError, OSError):
            pass
        if time.monotonic() >= until:
            raise AssertionError("condition did not become true before deadline")
        time.sleep(0.02)


def _run_worker(endpoint: str, echo_iface: str, duplex_iface: str, direct_cfg: dict | None = None, marker: str | None = None, slow: bool = False) -> None:
    @worker(interface=echo_iface, max_active_leases=4, pass_context=True)
    def echo_fn(payload: bytes, ctx):
        if marker:
            Path(marker).write_text(
                ctx.attempt_id
                if direct_cfg is None
                else json.dumps({"is_p2p": ctx.is_p2p, "direct_path": ctx.direct_path, "p2p_bytes_in": ctx.p2p_bytes_in})
            )
        if slow:
            until = time.monotonic() + 2.0
            while time.monotonic() < until:
                if ctx.cancelled:
                    return b""
                time.sleep(0.01)
        return payload

    @worker(interface=duplex_iface, max_active_leases=4, pass_context=True, streaming_input=True)
    def duplex_fn(parts, ctx):
        buf = bytearray()
        try:
            for part in parts:
                if part["parameter_chunk"]:
                    continue
                if direct_cfg is not None:
                    if part["data"]:
                        yield b"p2p:" + part["data"]
                else:
                    buf.extend(part["data"])
                    if part["object_end"]:
                        yield b"result:" + bytes(buf)
                        buf.clear()
        finally:
            if marker and ctx.cancelled:
                Path(marker).write_text("cancelled")

    serve([echo_fn, duplex_fn], endpoint, worker_id=f"py-{os.getpid()}", token="worker", reconnect_interval_secs=0.1, direct=direct_cfg)


def _fork_child_probe(endpoint: str, token: str, q) -> None:
    try:
        q.put(("ok", isinstance(AnyserveClient(endpoint, token=token).list(limit=1).get("jobs"), list)))
    except BaseException as exc:
        q.put(("err", repr(exc)))


def _stop_proc(p) -> None:
    p.terminate()
    if hasattr(p, "join"):
        p.join(timeout=3)
        if p.is_alive():
            p.kill()
            p.join(timeout=2)
    else:
        try:
            p.wait(timeout=5)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=3)


class SDKEndToEnd(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tmpdir = tempfile.TemporaryDirectory(prefix="anyserve-py-e2e-")
        cls.path = Path(cls.tmpdir.name)
        cls.grpc_port, cls.console_port = _free_port(), _free_port()
        cls.grpc_ep = f"http://127.0.0.1:{cls.grpc_port}"
        cls.ws_ep = f"ws://127.0.0.1:{cls.console_port}"
        cls.http_base = f"http://127.0.0.1:{cls.console_port}"
        cls.relay_url = f"{cls.http_base}/p2p"
        cls.binary = Path(os.environ.get("ANYSERVE_BIN", "target/debug/anyserve")).resolve()
        cfg = cls.path / "server.toml"
        cfg.write_text(
            f'[server]\ngrpc_host="127.0.0.1"\ngrpc_port={cls.grpc_port}\n'
            f'[console]\nenabled=true\nlisten="127.0.0.1:{cls.console_port}"\n'
            f'[p2p]\nrelay_enabled=true\nrelay_url="{cls.relay_url}"\n'
            f'[runtime]\nheartbeat_interval_ms=500\nheartbeat_timeout_ms=3000\n'
            f'[journal]\npath="{cls.path / "journal.sqlite"}"\n'
            f'[auth]\nclient_tokens=["client"]\nworker_tokens=["worker"]\n'
        )
        cls.log = (cls.path / "server.log").open("ab")
        cls.server = subprocess.Popen([str(cls.binary), "serve", "--config", str(cfg)], stdout=cls.log, stderr=subprocess.STDOUT)

        def ready():
            if cls.server.poll() is not None:
                raise AssertionError((cls.path / "server.log").read_text())
            with urllib.request.urlopen(f"{cls.http_base}/api/info", timeout=2) as r:
                return r.status == 200 and bool(json.loads(r.read()).get("p2p_relay_enabled"))

        _eventually(ready, timeout=15)
        cls.client = AnyserveClient(cls.grpc_ep, token="client")

    @classmethod
    def tearDownClass(cls) -> None:
        _stop_proc(cls.server)
        cls.log.close()
        cls.tmpdir.cleanup()

    def setUp(self) -> None:
        self.workers: list = []

    def tearDown(self) -> None:
        for p in self.workers:
            _stop_proc(p)

    def _spawn_worker(self, endpoint: str, echo_iface: str, duplex_iface: str, direct_cfg=None, marker: Path | None = None, slow: bool = False):
        proc = multiprocessing.get_context("spawn").Process(
            target=_run_worker,
            args=(endpoint, echo_iface, duplex_iface, direct_cfg, str(marker) if marker else None, slow),
            daemon=True,
        )
        proc.start()
        self.workers.append(proc)
        return proc

    def test_sync_durable_uri_auth_load_gil_and_fork(self):
        # 1. Typed auth role errors
        for tok, code in (("", 16), ("invalid", 16), ("worker", 7)):
            with self.assertRaises(RpcError) as err:
                AnyserveClient(self.grpc_ep, token=tok).get("missing")
            self.assertEqual(err.exception.status_code, code)

        # 2. Durable 5 MiB idempotency + spec conflict (6) + conflict_policy="reject" + list pagination + URI sha256 idempotency
        iface = f"e2e.echo.{uuid.uuid4().hex[:8]}"
        self._spawn_worker(self.grpc_ep, iface, f"e2e.dup.{uuid.uuid4().hex[:8]}")
        payload = b"x" * (5 * 1024 * 1024)
        opts = ExecutionOptions(total_timeout_ms=15_000, metadata={"k": "v"})
        jid = str(uuid.uuid4())
        first = self.client.submit(iface, payload, job_id=jid, options=opts)
        self.assertEqual((first["created"], first["durability"]), (True, "durable"))
        self.assertEqual(self.client.result(jid)[0]["inline"], payload)
        self.assertFalse(self.client.submit(iface, payload, job_id=jid, options=opts)["created"])
        with self.assertRaises(RpcError) as conflict:
            self.client.submit(iface, b"other", job_id=jid, options=opts)
        self.assertEqual(conflict.exception.status_code, 6)

        cid = str(uuid.uuid4())
        self.assertTrue(self.client.submit("e2e.queued", b"a", job_id=cid, conflict_policy="reject")["created"])
        with self.assertRaises(RpcError) as dup:
            self.client.submit("e2e.queued", b"a", job_id=cid, conflict_policy="reject")
        self.assertEqual(dup.exception.status_code, 6)
        self.client.submit("e2e.queued", b"b", job_id=str(uuid.uuid4()))
        p1 = self.client.list(states=["queued"], limit=1)
        p2 = self.client.list(states=["queued"], limit=1, page_token=p1["next_page_token"])
        self.assertNotEqual(p1["jobs"][0]["job_id"], p2["jobs"][0]["job_id"])

        digest = "a" * 64
        self.assertTrue(self.client.submit("e2e.uri.idem", [uri_object("https://cdn/p?sig=1", sha256=digest, size_bytes=10)], job_id="uri-idem-1", options=ExecutionOptions(affinity_key="a1"))["created"])
        self.assertFalse(self.client.submit("e2e.uri.idem", [uri_object("https://cdn/p?sig=2", sha256=digest, size_bytes=10)], job_id="uri-idem-1", options=ExecutionOptions(affinity_key="a2"))["created"])

        # 3. URI validation + nullable objects over InputData (65 KiB params) + update_load + default/custom fail codes
        u_iface = f"e2e.uri.{uuid.uuid4().hex[:8]}"
        with self.assertRaisesRegex(ValueError, "URI must not be empty"):
            uri_object("")
        with self.assertRaisesRegex(ValueError, "URI must not be empty"):
            self.client.submit(u_iface, [{"uri": ""}])
        for invalid in ({}, {"inline": None, "uri": None}, {"inline": b"x", "uri": "v.mp4"}):
            with self.assertRaisesRegex(ValueError, "exactly one"):
                self.client.submit(u_iface, [invalid])

        conn = WorkerConnection(self.grpc_ep, {"worker_id": "u-w", "interfaces": [u_iface], "max_concurrency": 1}, "worker")
        try:
            for bad in (float("nan"), float("inf"), float("-inf")):
                with self.assertRaises(ValueError):
                    conn.update_load(utilization=bad)
                with self.assertRaises(ValueError):
                    conn.update_load(custom={"vram": bad})
            conn.update_load(queued=1, running=0, utilization=-0.5, custom={"vram": 4.0})
            conn.update_load(queued=2, running=1, utilization=1.5, custom={"vram": 8.0})
            objs = [inline_object(b""), uri_object("relative/v.mp4", {"content_type": "video/mp4", "size_bytes": "1099511627776"})]
            nullable = [{"inline": b"", "uri": None, "metadata": None}, {**objs[1], "inline": None}]
            job = self.client.submit(u_iface, nullable, options=ExecutionOptions(params=b"p" * (65 * 1024), total_timeout_ms=10_000))
            msg = _eventually(lambda: conn.receive(0.1))
            conn.accept(msg["lease_id"])
            attempt = msg["assignment"].open()
            self.assertEqual(attempt.inputs, objs)
            with self.assertRaisesRegex(ValueError, "URI must not be empty"):
                attempt.complete([{"uri": ""}])
            attempt.complete(nullable)
            self.assertEqual(self.client.result(job["job_id"]), objs)

            for exp_code, fail_kw in (("worker_failed", {}), ("MY_CODE", {"code": "MY_CODE"})):
                conn.credit(1)
                fjob = self.client.submit(u_iface, b"x", options=ExecutionOptions(total_timeout_ms=10_000))
                msg2 = _eventually(lambda: conn.receive(0.1))
                conn.accept(msg2["lease_id"])
                msg2["assignment"].open().fail("boom", **fail_kw)
                done = _eventually(lambda j=fjob["job_id"]: g if (g := self.client.get(j))["state"] == "failed" else None)
                self.assertEqual(done["error"]["code"], exp_code)
        finally:
            conn.close()

        # 4. WorkerConnection.close() releases the GIL while receive() holds its lock
        gconn = WorkerConnection(self.grpc_ep, {"worker_id": "gil-close", "interfaces": ["e2e.gil"], "max_concurrency": 1}, "worker")
        entered, stop, ticks, errs = threading.Event(), threading.Event(), [], []
        def _recv():
            entered.set()
            try:
                gconn.receive(0.4)
            except RuntimeError as e:
                errs.append(e)
        t_recv = threading.Thread(target=_recv)
        t_tick = threading.Thread(target=lambda: [ticks.append(1) or time.sleep(0.005) for _ in iter(lambda: not stop.is_set(), False)])
        t_recv.start()
        t_tick.start()
        try:
            self.assertTrue(entered.wait(timeout=2))
            time.sleep(0.03)
            before = len(ticks)
            gconn.close()
            self.assertGreater(len(ticks) - before, 2)
        finally:
            stop.set()
            t_recv.join(timeout=2)
            t_tick.join(timeout=2)
            gconn.close()
        self.assertEqual((t_recv.is_alive(), errs), (False, []))

        # 5. Fork safety of shared Tokio runtime
        if "fork" in multiprocessing.get_all_start_methods():
            ctx = multiprocessing.get_context("fork")
            q = ctx.Queue()
            p = ctx.Process(target=_fork_child_probe, args=(self.grpc_ep, "client", q))
            p.start()
            p.join(timeout=5)
            self.assertEqual((p.exitcode, q.get(timeout=1)), (0, ("ok", True)))

    def test_async_duplex_cancel_h2_resets_and_local_model_example(self):
        marker = self.path / "cancel_marker.txt"
        e_iface, d_iface = f"e2e.e.{uuid.uuid4().hex[:8]}", f"e2e.duplex.{uuid.uuid4().hex[:8]}"
        self._spawn_worker(self.grpc_ep, e_iface, d_iface, marker=marker)

        # 1. Sync duplex output arrives before finish_input (256 KiB chunk)
        with self.client.invoke_stream(d_iface, options=ExecutionOptions(total_timeout_ms=10_000)) as inv:
            for chunk in (b"first", b"x" * (256 * 1024)):
                inv.send(chunk)
                expected = b"result:" + chunk
                got = bytearray()
                while len(got) < len(expected):
                    ev = next(inv)
                    if ev["type"] == "output":
                        got.extend(ev["data"])
                self.assertEqual(bytes(got), expected)
            inv.finish_input()
            self.assertEqual([e["state"] for e in inv if e["type"] == "finished"], ["succeeded"])

        # 2. Multi-interface async worker + AsyncAnyserveClient + async duplex streaming
        w_code = (
            "import asyncio, sys\nfrom anyserve import serve, worker\n"
            "@worker(interface='e2e.a.unary')\nasync def u(p): await asyncio.sleep(0); return b'a:' + p\n"
            "@worker(interface='e2e.a.stream', codec='json')\nasync def s(o): yield {'x': o['x'] + 1}\n"
            "serve([u, s], sys.argv[1], token='worker', worker_id='py-async')\n"
        )
        self.workers.append(subprocess.Popen([sys.executable, "-c", w_code, self.grpc_ep], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))

        async def run_async():
            ac = AsyncAnyserveClient(self.grpc_ep, token="client")
            self.assertEqual(await ac.call("e2e.a.unary", b"hi", options=ExecutionOptions(total_timeout_ms=10_000)), b"a:hi")
            async with await ac.invoke("e2e.a.stream", b'{"x":41}', options=ExecutionOptions(total_timeout_ms=10_000)) as evs:
                chunks = [ev["data"] async for ev in evs if ev["type"] == "output"]
            self.assertEqual(json.loads(b"".join(chunks)), {"x": 42})
            async with await ac.invoke_stream(d_iface, options=ExecutionOptions(total_timeout_ms=10_000)) as inv:
                self.assertIsInstance(inv, AsyncStreamingInvocation)
                await inv.send(b"async")
                await inv.finish_input()
                self.assertEqual(b"".join([ev["data"] async for ev in inv if ev["type"] == "output"]), b"result:async")

        asyncio.run(run_async())

        # 3. Closing unfinished invocation cancels handler & job
        inv = self.client.invoke_stream(d_iface, options=ExecutionOptions(total_timeout_ms=10_000))
        inv.send(b"hold")
        jid = next(ev["job_id"] for ev in inv if ev["type"] == "output")
        inv.close()
        _eventually(marker.exists)
        _eventually(lambda: self.client.get(jid)["state"] == "cancelled")

        # 4. Finished-then-close/drop keeps invoke & watch usable past h2 local reset limit
        opts = ExecutionOptions(total_timeout_ms=10_000)
        for i in range(600):
            p = f"c-{i}".encode()
            for route in ("invoke", "watch"):
                evs = self.client.invoke(e_iface, p, options=opts) if route == "invoke" else self.client.watch(self.client.submit(e_iface, p, durability="ephemeral", options=opts)["job_id"])
                fin = next(ev for ev in evs if ev["type"] == "finished")
                self.assertEqual((fin["state"], fin["outputs"][0]["inline"]), ("succeeded", p))
                if i % 2 == 0:
                    evs.close()
                del evs

        # 5. examples/python/local_model_worker.py executes against stub HTTP backend
        example_script = Path(__file__).resolve().parents[3] / "examples" / "python" / "local_model_worker.py"
        if example_script.is_file():
            received: list[tuple[str, str | None, bytes]] = []

            class StubHandler(BaseHTTPRequestHandler):
                def do_POST(self):
                    body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                    received.append((self.path, self.headers.get("Content-Type"), body))
                    out = json.dumps({"backend": "stub-http", "echo": json.loads(body)}).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(out)))
                    self.end_headers()
                    self.wfile.write(out)
                def log_message(self, *_):
                    pass

            httpd = ThreadingHTTPServer(("127.0.0.1", 0), StubHandler)
            srv_t = threading.Thread(target=httpd.serve_forever, daemon=True)
            srv_t.start()
            m_iface = f"e2e.local_model.{uuid.uuid4().hex[:8]}"
            env = {**os.environ, "ANYSERVE_ENDPOINT": self.grpc_ep, "ANYSERVE_TOKEN": "worker", "ANYSERVE_INTERFACE": m_iface, "MODEL_URL": f"http://127.0.0.1:{httpd.server_address[1]}/predict"}
            wp = subprocess.Popen([sys.executable, str(example_script)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                req = json.dumps({"prompt": "ping", "tokens": 4}).encode()
                reply = self.client.call(m_iface, req, options=ExecutionOptions(total_timeout_ms=15_000))
                self.assertEqual(json.loads(reply), {"backend": "stub-http", "echo": {"prompt": "ping", "tokens": 4}})
                self.assertEqual(received, [("/predict", "application/json", req)])
            finally:
                _stop_proc(wp)
                httpd.shutdown()
                httpd.server_close()
                srv_t.join(timeout=3)

    def test_iroh_p2p_direct_relay_acl_and_unsupported_rejection(self):
        # 1. Loopback P2P large object + full-duplex QUIC streaming + receipt metadata
        e1, d1 = f"p2p.e.{uuid.uuid4().hex[:8]}", f"p2p.d.{uuid.uuid4().hex[:8]}"
        marker = self.path / "p2p_worker.json"
        lo_cfg = DirectConfig(disable_relays=True, bind_addr="127.0.0.1:0", threshold_bytes=1024)
        self._spawn_worker(self.grpc_ep, e1, d1, direct_cfg=lo_cfg.to_native_dict(), marker=marker)

        with AnyserveClient(self.grpc_ep, token="client", direct=lo_cfg) as cli:
            self.assertTrue(cli.direct_enabled and len(cli.direct_endpoint_id()) == 64)
            payload = os.urandom(512 * 1024)
            with cli.invoke(e1, payload, options=ExecutionOptions(total_timeout_ms=15_000)) as evs:
                out = next(ev["outputs"][0]["inline"] for ev in evs if ev["type"] == "finished")
                self.assertEqual((evs.direct_path, evs.fell_back_inline), ("direct", False))
                self.assertGreaterEqual(evs.p2p_bytes_in, len(payload))
            self.assertEqual(hashlib.sha256(out).hexdigest(), hashlib.sha256(payload).hexdigest())
            self.assertTrue(json.loads(marker.read_text())["is_p2p"])

            chunks = [b"c1-" + b"a" * 32768, b"c2"]
            stream_jid = None
            with cli.invoke_stream(d1, options=ExecutionOptions(total_timeout_ms=15_000)) as inv:
                t = threading.Thread(target=lambda: ([inv.send(c) for c in chunks], inv.finish_input()), daemon=True)
                t.start()
                frames = []
                for ev in inv:
                    stream_jid = ev["job_id"]
                    if ev["type"] == "output":
                        frames.append(ev["data"])
                t.join(timeout=5)
                self.assertEqual((frames, inv.direct_path), ([b"p2p:" + c for c in chunks], "direct"))
                self.assertTrue(inv.p2p_bytes_in > 0 and inv.p2p_bytes_out > 0)
            job = cli.get(stream_jid, include_outputs=True)
            self.assertTrue(any(o.get("metadata", {}).get("anyserve.direct_stream") == "1" and o.get("metadata", {}).get("anyserve.direct_path") == "direct" for o in job["outputs"]))

        # 2. Embedded authenticated /p2p relay + ws:// + AsyncAnyserveClient + Prometheus /metrics
        e2, d2 = f"p2p.re.{uuid.uuid4().hex[:8]}", f"p2p.rd.{uuid.uuid4().hex[:8]}"
        relay_cfg = DirectConfig(relay_url=self.relay_url, advertise_direct_addrs=False, bind_addr="127.0.0.1:0", threshold_bytes=1024)
        self._spawn_worker(self.ws_ep, e2, d2, direct_cfg=relay_cfg.to_native_dict())

        async def check_relay():
            async with AsyncAnyserveClient(self.ws_ep, token="client", direct=relay_cfg) as ac:
                self.assertIsNotNone(await ac.direct_status())
                blob = os.urandom(64 * 1024)
                self.assertEqual(await ac.call(e2, blob, options=ExecutionOptions(total_timeout_ms=15_000)), blob)
                async with await ac.invoke_stream(d2, options=ExecutionOptions(total_timeout_ms=15_000)) as inv:
                    await inv.send(b"r1")
                    await inv.finish_input()
                    self.assertEqual([ev["data"] async for ev in inv if ev["type"] == "output"], [b"p2p:r1"])
                    self.assertIn(inv.direct_path, ("direct", "relay"))

        asyncio.run(check_relay())
        req = urllib.request.Request(f"{self.http_base}/metrics", headers={"Authorization": "Bearer client"})
        with urllib.request.urlopen(req, timeout=3) as resp:
            metrics = resp.read().decode("utf-8")
        accepts = next((int(float(l.split()[1])) for l in metrics.splitlines() if l.startswith("anyserve_p2p_relay_accepts_total ")), None)
        self.assertIsNotNone(accepts)
        self.assertGreaterEqual(accepts, 2)

        # 3. Ed25519 allowed_peers mutual auth + post-rejection health
        e3, d3 = f"p2p.acl.{uuid.uuid4().hex[:8]}", f"p2p.acld.{uuid.uuid4().hex[:8]}"
        wk, ok_k, bad_k = self.path / "w.key", self.path / "ok.key", self.path / "bad.key"
        w_id, ok_id, _ = DirectEndpoint.keygen(wk), DirectEndpoint.keygen(ok_k), DirectEndpoint.keygen(bad_k)
        self._spawn_worker(self.grpc_ep, e3, d3, direct_cfg=DirectConfig(disable_relays=True, bind_addr="127.0.0.1:0", secret_key_path=wk, allowed_peers=[ok_id], threshold_bytes=64).to_native_dict())
        sample = b"acl-" + os.urandom(2048)
        with (
            AnyserveClient(self.grpc_ep, token="client", direct=DirectConfig(disable_relays=True, bind_addr="127.0.0.1:0", secret_key_path=ok_k, allowed_peers=[w_id], threshold_bytes=64)) as ok_c,
            AnyserveClient(self.grpc_ep, token="client", direct=DirectConfig(disable_relays=True, bind_addr="127.0.0.1:0", secret_key_path=bad_k, threshold_bytes=64, inline_fallback_limit_bytes=0, idle_timeout_ms=2000)) as bad_c,
        ):
            self.assertEqual(ok_c.call(e3, sample, options=ExecutionOptions(total_timeout_ms=15_000)), sample)
            with self.assertRaises(RuntimeError):
                bad_c.call(e3, sample, options=ExecutionOptions(total_timeout_ms=6_000, max_attempts=1))
            self.assertEqual(ok_c.call(e3, sample, options=ExecutionOptions(total_timeout_ms=15_000)), sample)

        # 4. Non-direct worker rejects anyserve+iroh:// as non-retryable direct_unsupported, stays healthy
        e4, m4 = f"p2p.nodir.{uuid.uuid4().hex[:8]}", self.path / "nodir.txt"
        self._spawn_worker(self.grpc_ep, e4, f"p2p.nodird.{uuid.uuid4().hex[:8]}", marker=m4)
        j = self.client.submit(
            e4,
            [uri_object("anyserve+iroh://0000000000000000000000000000000000000000000000000000000000000001/0123456789abcdef0123456789abcdef", sha256="0" * 64, size_bytes=128)],
            options=ExecutionOptions(max_attempts=3, total_timeout_ms=10_000),
        )
        done = _eventually(lambda: g if (g := self.client.get(j["job_id"]))["state"] == "failed" else None)
        self.assertEqual((done["error"]["code"], done["error"]["retryable"], done["attempt_count"], m4.exists()), ("direct_unsupported", False, 1, False))
        self.assertEqual(self.client.call(e4, b"still-healthy", options=ExecutionOptions(total_timeout_ms=10_000)), b"still-healthy")
        self.assertTrue(m4.exists())

    def test_sigkill_recovery_and_graceful_server_restart(self):
        with tempfile.TemporaryDirectory(prefix="anyserve-py-restart-") as td:
            root = Path(td)
            port = _free_port()
            ep = f"http://127.0.0.1:{port}"
            cfg = root / "server.toml"
            cfg.write_text(
                f'[server]\ngrpc_host="127.0.0.1"\ngrpc_port={port}\n'
                f'[runtime]\nheartbeat_interval_ms=500\nheartbeat_timeout_ms=3000\n'
                f'[journal]\npath="{root / "journal.sqlite"}"\n'
                f'[auth]\nclient_tokens=["client"]\nworker_tokens=["worker"]\n'
            )
            log = (root / "server.log").open("ab")
            srv = None

            def start():
                nonlocal srv
                srv = subprocess.Popen([str(self.binary), "serve", "--config", str(cfg)], stdout=log, stderr=subprocess.STDOUT)
                def probe():
                    if srv.poll() is not None:
                        raise AssertionError((root / "server.log").read_text())
                    c = AnyserveClient(ep, token="client")
                    try:
                        c.get("startup-probe")
                    except RpcError as e:
                        if e.status_code == 5:
                            return c
                        raise
                    raise AssertionError("unexpected probe")
                return _eventually(probe)

            try:
                client = start()
                # Graceful restart: server Drain must not exit worker
                p_fast = self._spawn_worker(ep, "e2e.graceful", "e2e.gdup")
                self.assertEqual(client.call("e2e.graceful", b"before", options=ExecutionOptions(total_timeout_ms=10_000)), b"before")
                _stop_proc(srv)
                self.assertTrue(p_fast.is_alive())
                client = start()
                self.assertEqual(client.call("e2e.graceful", b"after", options=ExecutionOptions(total_timeout_ms=10_000)), b"after")

                # SIGKILL recovery: in-flight durable job recovers & fences old attempt
                marker = root / "slow_attempt"
                p_slow = self._spawn_worker(ep, "e2e.recovery", "e2e.rdup", marker=marker, slow=True)
                job = client.submit("e2e.recovery", b"recover me", options=ExecutionOptions(total_timeout_ms=20_000))
                _eventually(marker.exists)
                srv.kill()
                srv.wait(timeout=3)
                client = start()
                self.assertTrue(p_slow.is_alive())
                self.assertEqual(client.result(job["job_id"])[0]["inline"], b"recover me")
                self.assertEqual(client.get(job["job_id"])["attempt_count"], 2)
            finally:
                if srv is not None and srv.poll() is None:
                    _stop_proc(srv)
                log.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
