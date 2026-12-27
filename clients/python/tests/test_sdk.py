from __future__ import annotations

import asyncio
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import tempfile
import threading
import time
import unittest
from collections import deque
from unittest.mock import patch

import anyserve
from anyserve import (
    AsyncAnyserveClient,
    AsyncStreamingInvocation,
    DirectConfig,
    DirectEndpoint,
    DirectTransferError,
    ExecutionClient,
    ExecutionOptions,
    RpcError,
    StreamingInvocation,
    WorkerError,
    get_handler_spec,
    serve,
    uri_object,
    worker,
)
from anyserve.direct import normalize_direct_arg
from anyserve.execution import _spec, _terminal_outputs
from anyserve.highlevel import _AsyncLoopRunner, _process_assignment, _reconnect_backoff


class RPCFailure(RuntimeError):
    def __init__(self, code: int):
        super().__init__(f"test RPC status {code}")
        self.status_code = code


class FakeAttempt:
    def __init__(self, assignment: FakeAssignment, payload: bytes):
        self.assignment = assignment
        self.terminal_replay = False
        self.inputs = [{"inline": payload, "metadata": {}}]
        self.frames: list[bytes] = []
        self.outputs = None
        self.failure = None
        self.failure_code = None
        self.on_frame = None

    @property
    def cancelled(self) -> bool:
        return self.assignment.cancelled

    def frame(self, data: bytes) -> None:
        self.frames.append(data)
        if self.on_frame:
            self.on_frame()

    def complete(self, outputs) -> None:
        self.outputs = outputs

    def fail(self, message: str, retryable: bool = False, code: str | None = None) -> None:
        self.failure = (message, retryable)
        self.failure_code = code


class FakeAssignment:
    def __init__(self, lease_id: str = "lease", payload: bytes = b"hello", interface: str | None = None):
        self.lease_id = lease_id
        self.job_id = lease_id
        self.cancelled = False
        self.reserved_capacity = {"slot": 1}
        self.attempt = FakeAttempt(self, payload)
        if interface is not None:
            self.interface = interface

    def cancel(self) -> None:
        self.cancelled = True

    def open(self) -> FakeAttempt:
        return self.attempt


class FakeConn:
    def __init__(self, messages=(), stop_when=lambda: False):
        self.messages = deque(messages)
        self.stop_when = stop_when
        self.credits: list[int] = []
        self.acks: list[str] = []
        self.accepted: list[tuple[str, bool, str]] = []
        self.drains: list[bool] = []
        self.loads: list[dict] = []
        self.timeline: list[tuple[str, object]] = []
        self.closed = False
        self.closed_before_stop = None
        self.session_id = "session"
        self.resumed_lease_ids: list[str] = []
        self.deadline = time.monotonic() + 3

    def credit(self, free: int) -> None:
        self.credits.append(free)
        self.timeline.append(("credit", free))

    def accept(self, lease_id: str, accepted: bool, reason: str) -> None:
        self.accepted.append((lease_id, accepted, reason))

    def receive(self, _timeout: float):
        if self.closed:
            raise RPCFailure(14)
        if self.messages:
            msg = self.messages.popleft()
            if isinstance(msg, BaseException):
                raise msg
            return msg
        if self.stop_when():
            self.closed_before_stop = self.closed
            raise KeyboardInterrupt
        if time.monotonic() >= self.deadline:
            raise AssertionError("worker control loop did not reach expected state")
        time.sleep(0.001)
        return None

    def cancel_ack(self, lease_id: str) -> None:
        self.acks.append(lease_id)

    def drain(self, preempting: bool = False) -> None:
        self.drains.append(preempting)
        self.timeline.append(("drain", preempting))

    def update_load(self, **kwargs) -> None:
        self.loads.append(kwargs)

    def close(self) -> None:
        self.closed = True


def _assign_msg(a: FakeAssignment) -> dict:
    return {"type": "assignment", "lease_id": a.lease_id, "assignment": a}


class SDKUnitTests(unittest.TestCase):
    def test_worker_codecs_errors_generators_and_uri_resolver(self):
        for bad in (
            {"interface": ""},
            {"interface": "x", "codec": "pickle"},
            {"interface": "x", "codec": "json", "streaming_input": True},
            {"interface": "x", "max_active_leases": 0},
        ):
            with self.assertRaises(ValueError):
                worker(**bad)
        with self.assertRaises(TypeError):
            get_handler_spec(lambda x: x)

        @worker(interface="echo", max_active_leases=4)
        def echo(payload: bytes) -> bytes:
            return payload.upper()

        with self.assertRaises(TypeError):
            worker(interface="dup")(echo)

        a = FakeAssignment()
        _process_assignment(echo, get_handler_spec(echo), a)
        self.assertEqual(a.attempt.outputs, [{"inline": b"HELLO", "metadata": {}}])
        self.assertEqual(echo.spec.capacity["slot"], 4)

        # Known cancellation skips handler completely
        called: list[bool] = []

        @worker(interface="skip")
        def skip_fn(_):
            called.append(True)
            return b"unused"

        ac = FakeAssignment()
        ac.cancel()
        _process_assignment(skip_fn, skip_fn.spec, ac)
        self.assertEqual(called, [])

        # JSON decode error, unhandled error, WorkerError default & custom codes
        @worker(interface="j", codec="json")
        def j_id(v):
            return v

        aj = FakeAssignment(payload=b"bad-json")
        with self.assertLogs("anyserve.highlevel", level="ERROR"):
            _process_assignment(j_id, j_id.spec, aj)
        self.assertIn("JSONDecodeError", aj.attempt.failure[0])
        self.assertFalse(aj.attempt.failure[1])

        for exc, expected_fail, expected_code in [
            (ValueError("bad"), ("ValueError: bad", False), "worker_failed"),
            (WorkerError("retry", retryable=True, code="INVALID_SHAPE"), ("retry", True), "INVALID_SHAPE"),
            (WorkerError("strict", code=""), ("strict", False), "worker_failed"),
        ]:
            @worker(interface="err")
            def err_fn(_, exc=exc):
                raise exc

            ae = FakeAssignment()
            if isinstance(exc, WorkerError):
                _process_assignment(err_fn, err_fn.spec, ae)
            else:
                with self.assertLogs("anyserve.highlevel", level="ERROR"):
                    _process_assignment(err_fn, err_fn.spec, ae)
            self.assertEqual(ae.attempt.failure, expected_fail)
            self.assertEqual(ae.attempt.failure_code, expected_code)

        # Generator cancellation closes generator and never completes
        cleaned = threading.Event()

        @worker(interface="gen", pass_context=True)
        def gen(_, _ctx):
            try:
                yield b"first"
                yield b"second"
            finally:
                cleaned.set()

        ag = FakeAssignment()
        ag.attempt.on_frame = ag.cancel
        _process_assignment(gen, gen.spec, ag)
        self.assertEqual(ag.attempt.frames, [b"first"])
        self.assertTrue(cleaned.is_set())
        self.assertIsNone(ag.attempt.outputs)

        # JSON stream framing + URI resolver
        @worker(interface="jstream", codec="json")
        def jstream(_):
            yield {"n": 1}
            yield {"n": 2}

        ajs = FakeAssignment(payload=b"{}")
        _process_assignment(jstream, jstream.spec, ajs)
        self.assertEqual([json.loads(x) for x in b"".join(ajs.attempt.frames).splitlines()], [{"n": 1}, {"n": 2}])

        blob = b"tensor-blob"
        digest = hashlib.sha256(blob).hexdigest()

        @worker(interface="uri", uri_resolver=lambda uri, _m: blob if uri == "s3://b/k" else b"")
        def resolve_fn(data: bytes) -> bytes:
            return data.upper()

        au = FakeAssignment()
        au.attempt.inputs = [uri_object("s3://b/k", sha256=digest, size_bytes=len(blob), content_type="application/octet-stream")]
        _process_assignment(resolve_fn, resolve_fn.spec, au)
        self.assertEqual(au.attempt.outputs, [{"inline": b"TENSOR-BLOB", "metadata": {}}])

    def test_async_handlers_lazy_runner_cancel_and_stubborn_shutdown(self):
        runner = _AsyncLoopRunner()
        try:
            self.assertIsNone(runner._loop)  # Lazy: zero thread/loop until first async run
            loops = []

            async def rec():
                loops.append(asyncio.get_running_loop())
                return len(loops)

            self.assertEqual(runner.run(rec()), 1)
            self.assertEqual(runner.run(rec()), 2)
            self.assertIs(loops[0], loops[1])

            @worker(interface="a.gen", codec="json")
            async def agen(obj):
                loops.append(asyncio.get_running_loop())
                yield {"v": obj["n"] + 1}

            a = FakeAssignment(payload=b'{"n":4}')
            _process_assignment(agen, agen.spec, a, async_runner=runner)
            self.assertIs(loops[2], loops[0])
            self.assertEqual(json.loads(a.attempt.frames[0]), {"v": 5})
        finally:
            runner.close()

        # Cancel & fence promptly cancel both async coroutines and async generators
        for kind in ("cancel", "fence"):
            for mode in ("coro", "agen"):
                entered, cleaned = threading.Event(), threading.Event()
                a = FakeAssignment(f"{mode}-{kind}")
                if mode == "coro":
                    @worker(interface=f"a.{kind}")
                    async def slow(_):
                        entered.set()
                        try:
                            await asyncio.sleep(60)
                            return b"never"
                        finally:
                            cleaned.set()
                else:
                    @worker(interface=f"ag.{kind}")
                    async def slow(_):
                        try:
                            yield b"first"
                            entered.set()
                            await asyncio.sleep(60)
                            yield b"never"
                        finally:
                            cleaned.set()

                sent = False

                class CancelConn(FakeConn):
                    def receive(self, timeout):
                        nonlocal sent
                        if not sent and entered.is_set():
                            sent = True
                            return {"type": kind, "lease_id": a.lease_id, "reason": "stop"}
                        return super().receive(timeout)

                conn = CancelConn([_assign_msg(a)], stop_when=lambda: a.lease_id in conn.acks and conn.credits[-1] == 1)
                t0 = time.monotonic()
                with self.assertRaises(KeyboardInterrupt):
                    serve(slow, connection=conn, graceful_shutdown_timeout=1.0)
                self.assertLess(time.monotonic() - t0, 2.0)
                self.assertTrue(cleaned.is_set() and a.cancelled)
                if mode == "agen":
                    self.assertEqual(a.attempt.frames, [b"first"])

        # Stubborn async handler ignoring CancelledError still exits cleanly on shutdown
        entered2 = threading.Event()
        a2 = FakeAssignment("stubborn")

        @worker(interface="a.stubborn")
        async def stubborn(_):
            entered2.set()
            while True:
                try:
                    await asyncio.sleep(60)
                except asyncio.CancelledError:
                    continue

        conn2 = FakeConn([_assign_msg(a2)], stop_when=entered2.is_set)
        t0 = time.monotonic()
        with self.assertRaises(KeyboardInterrupt):
            serve(stubborn, connection=conn2, graceful_shutdown_timeout=0.05)
        self.assertLess(time.monotonic() - t0, 3.0)
        self.assertTrue(conn2.closed)

    def test_serve_concurrency_handover_drain_and_graceful_shutdown(self):
        # Concurrency + multi-interface routing
        barrier = threading.Barrier(2)
        a1, a2 = FakeAssignment("l1", b"one", "i.a"), FakeAssignment("l2", b"two", "i.b")

        @worker(interface="i.a", max_active_leases=1)
        def ha(p):
            barrier.wait(timeout=2)
            return b"A:" + p

        @worker(interface="i.b", max_active_leases=1)
        def hb(p):
            barrier.wait(timeout=2)
            return b"B:" + p

        conn = FakeConn([_assign_msg(a1), _assign_msg(a2)], stop_when=lambda: a1.attempt.outputs is not None and a2.attempt.outputs is not None)
        with self.assertRaises(KeyboardInterrupt):
            serve([ha, hb], connection=conn)
        self.assertEqual(a1.attempt.outputs, [{"inline": b"A:one", "metadata": {}}])
        self.assertEqual(a2.attempt.outputs, [{"inline": b"B:two", "metadata": {}}])

        # Assignment arriving while last lease commits terminal message is accepted (finishing handover)
        first, second = FakeAssignment("f1"), FakeAssignment("f2")
        decided = threading.Event()

        @worker(interface="single", max_active_leases=1)
        def echo(p):
            return p

        conn_h = FakeConn([_assign_msg(first)], stop_when=lambda: second.attempt.outputs is not None)
        orig_accept = conn_h.accept

        def track_accept(lid, ok, reason):
            orig_accept(lid, ok, reason)
            if lid == "f2":
                decided.set()

        conn_h.accept = track_accept

        def complete_and_push(outputs):
            first.attempt.outputs = outputs
            conn_h.messages.append(_assign_msg(second))
            self.assertTrue(decided.wait(timeout=2))

        first.attempt.complete = complete_and_push
        with self.assertRaises(KeyboardInterrupt):
            serve(echo, connection=conn_h)
        self.assertEqual([(lid, ok) for lid, ok, _ in conn_h.accepted], [("f1", True), ("f2", True)])

        # Server drain pauses credit without cancelling active handler
        d_entered, d_release = threading.Event(), threading.Event()
        da = FakeAssignment("drain-lease")

        @worker(interface="drain")
        def drain_fn(p):
            d_entered.set()
            d_release.wait(timeout=0.5)
            return p

        observed: list[bool] = []

        def drain_stop():
            if d_entered.is_set() and not d_release.is_set():
                observed.append(not da.cancelled and conn_d.credits[-1] == 0)
                d_release.set()
            return da.attempt.outputs is not None and len(conn_d.credits) >= 3

        conn_d = FakeConn([_assign_msg(da), {"type": "drain"}], stop_when=drain_stop)
        try:
            with self.assertRaises(KeyboardInterrupt):
                serve(drain_fn, connection=conn_d)
        finally:
            d_release.set()
        self.assertEqual((observed, da.cancelled, conn_d.credits[-1]), ([True], False, 0))

        # Graceful shutdown waits for in-flight handler, pushes load, never sends positive credit after drain
        entered = threading.Event()
        slow_a = FakeAssignment("slow")

        @worker(interface="slow")
        def slow_fn(_):
            entered.set()
            time.sleep(0.05)
            return b"ok"

        conn_g = FakeConn([_assign_msg(slow_a)], stop_when=entered.is_set)
        with self.assertRaises(KeyboardInterrupt):
            serve(slow_fn, connection=conn_g, graceful_shutdown_timeout=2.0, load_provider=lambda: {"queued": 3, "running": 1, "utilization": 0.5, "custom": {"vram": 8.0}})
        self.assertIsNotNone(slow_a.attempt.outputs)
        self.assertEqual(conn_g.loads[0]["queued"], 3)
        drain_idx = next(i for i, (ev, _) in enumerate(conn_g.timeline) if ev == "drain")
        self.assertTrue(all(v == 0 for ev, v in conn_g.timeline[drain_idx + 1 :] if ev == "credit"))

    def test_serve_rpc_errors_reconnect_endpoint_and_sigterm(self):
        @worker(interface="echo")
        def echo(p):
            return p

        # Permanent errors escape immediately; transient reconnects
        for code in (3, 7, 16):
            with patch("anyserve.highlevel.WorkerConnection", side_effect=RPCFailure(code)) as m, patch("anyserve.highlevel.time.sleep") as sl:
                with self.assertRaises(RPCFailure):
                    serve(echo, "http://unused")
                self.assertEqual(m.call_count, 1)
                sl.assert_not_called()

        with patch("anyserve.highlevel.WorkerConnection", side_effect=[RPCFailure(14), FakeConn([KeyboardInterrupt()])]) as m, patch("anyserve.highlevel.time.sleep"), self.assertLogs("anyserve.highlevel", level="WARNING"):
            with self.assertRaises(KeyboardInterrupt):
                serve(echo, "http://unused")
        self.assertEqual(m.call_count, 2)
        self.assertGreaterEqual(_reconnect_backoff(2, 1.0, 10.0), 2.0)

        # Endpoint resolution: default -> env -> explicit
        for env, explicit, expected in [
            ({}, None, "http://127.0.0.1:50052"),
            ({"ANYSERVE_ENDPOINT": "http://cp:50052"}, None, "http://cp:50052"),
            ({"ANYSERVE_ENDPOINT": "http://cp:50052"}, "http://explicit:1", "http://explicit:1"),
        ]:
            with patch.dict(os.environ, env, clear=False), patch("anyserve.highlevel.WorkerConnection", side_effect=RPCFailure(3)) as m:
                if "ANYSERVE_ENDPOINT" not in env:
                    os.environ.pop("ANYSERVE_ENDPOINT", None)
                with self.assertRaises(RPCFailure):
                    serve(echo, explicit)
                self.assertEqual(m.call_args.args[0], expected)

        # Fenced (9, 10) acks without closing; transport (1, 2, 4, 13, 14) closes; over-capacity reject refreshes credit
        for code in (9, 10):
            af = FakeAssignment("fenced")
            af.attempt.complete = lambda _o, c=code, a=af: (a.cancel(), (_ for _ in ()).throw(RPCFailure(c)))
            cf = FakeConn([_assign_msg(af)], stop_when=lambda c=None: bool(cf.acks) and cf.credits[-1] == 1)
            with self.assertRaises(KeyboardInterrupt):
                serve(echo, connection=cf)
            self.assertFalse(cf.closed_before_stop)

        for code in (1, 2, 4, 13, 14):
            at = FakeAssignment("transport")
            at.attempt.complete = lambda _o, c=code: (_ for _ in ()).throw(RPCFailure(c))
            ct = FakeConn([_assign_msg(at)])
            with self.assertRaises(RPCFailure):
                serve(echo, connection=ct)
            self.assertTrue(ct.closed)

        ar = FakeAssignment("gpu-req")
        ar.reserved_capacity = {"gpu": 1}
        cr = FakeConn([_assign_msg(ar), KeyboardInterrupt()])
        with self.assertRaises(KeyboardInterrupt):
            serve(echo, connection=cr)
        self.assertEqual(([(l, ok) for l, ok, _ in cr.accepted], cr.credits), ([("gpu-req", False)], [1, 1]))

        # SIGTERM sends drain(preempting=True), cancels async lease immediately, no positive credit after drain
        sig_entered, sig_cleaned = threading.Event(), threading.Event()
        sig_a = FakeAssignment("sigterm")

        @worker(interface="sig")
        async def slow_sig(_):
            sig_entered.set()
            try:
                await asyncio.sleep(60)
                return b""
            finally:
                sig_cleaned.set()

        class SigConn(FakeConn):
            def receive(self, _timeout):
                if self.messages:
                    return self.messages.popleft()
                if sig_entered.is_set():
                    signal.raise_signal(signal.SIGTERM)
                    time.sleep(0.02)
                else:
                    time.sleep(0.002)
                return None

        before_sig = signal.getsignal(signal.SIGTERM)
        sc = SigConn([_assign_msg(sig_a)])
        serve(slow_sig, connection=sc, graceful_shutdown_timeout=30.0)
        self.assertEqual(sc.drains, [True])
        self.assertTrue(sig_cleaned.is_set() and sc.closed)
        sig_drain_idx = next(i for i, (ev, _) in enumerate(sc.timeline) if ev == "drain")
        self.assertTrue(all(v == 0 for ev, v in sc.timeline[sig_drain_idx + 1 :] if ev == "credit"))
        self.assertEqual(signal.getsignal(signal.SIGTERM), before_sig)

    def test_execution_clients_sync_and_async(self):
        self.assertIn("StreamingInvocation", anyserve.__all__)
        self.assertIn("AsyncStreamingInvocation", anyserve.__all__)
        o1 = ExecutionOptions()
        o1.metadata["k"] = "v"
        self.assertEqual(ExecutionOptions().metadata, {})
        spec = _spec("vla", b"hi", ExecutionOptions(affinity_key="r1", fairness_key="vip", concurrency_key="c1"), "ephemeral")
        self.assertEqual((spec["affinity_key"], spec["fairness_key"], spec["concurrency_key"]), ("r1", "vip", "c1"))
        with self.assertRaisesRegex(RuntimeError, "without a terminal"):
            _terminal_outputs(iter([{"type": "output", "data": b"x"}]))

        # call() rejects non-single/non-inline outputs; result() reads get -> watch(0) & closes on error
        class WatchEvents:
            def __init__(self, code=None):
                self.code, self.closed = code, False
            def __iter__(self):
                return self
            def __next__(self):
                if self.code is not None:
                    e = RpcError("status")
                    e.status_code = self.code
                    raise e
                return {"type": "finished", "state": "succeeded", "outputs": [{"inline": b"done"}]}
            def close(self):
                self.closed = True

        class WatchTransport:
            def __init__(self, outputs=None, code=None):
                self.outputs, self.calls, self.events = outputs, [], WatchEvents(code)
            def execute(self, _spec):
                return {"type": "finished", "state": "succeeded", "outputs": self.outputs}
            def get(self, jid, inc):
                self.calls.append(("get", jid, inc))
                return {"state": "queued"}
            def watch(self, jid, seq):
                self.calls.append(("watch", jid, seq))
                return self.events

        wc = ExecutionClient.__new__(ExecutionClient)
        for bad_out in ([], [{"uri": "s3://x", "metadata": {}}], [{"inline": b"a"}, {"inline": b"b"}]):
            wc._transport = WatchTransport(outputs=bad_out)
            with self.assertRaisesRegex(RuntimeError, "expects one inline result"):
                wc.call("echo", b"hi")
        wc._transport = WatchTransport()
        self.assertEqual(wc.result("job"), [{"inline": b"done"}])
        self.assertEqual((wc._transport.calls, wc._transport.events.closed), ([("get", "job", True), ("watch", "job", 0)], True))
        for code in (11, 14):
            wc._transport = WatchTransport(code=code)
            with self.assertRaises(RpcError):
                wc.result("job")
            self.assertTrue(wc._transport.events.closed)

        # Result failover retry on code 14 + call/execute/list/submit/async streaming forwarding
        calls = []
        close_threads: list[int] = []

        class MockStream:
            def __init__(self):
                self._it = iter([{"type": "output", "data": b"ok"}, {"type": "finished", "state": "succeeded", "outputs": []}])
            def __iter__(self):
                return self
            def __next__(self):
                return next(self._it)
            def send(self, data, _meta=None):
                calls.append(("send", data))
            def finish_input(self):
                calls.append(("finish_input",))
            def close(self):
                close_threads.append(threading.get_ident())

        class MockTransport:
            def __init__(self):
                self.gets = 0
            def submit(self, _spec, jid, conflict_policy=None):
                calls.append(("submit", jid, conflict_policy))
                return {"job_id": jid or "j1", "state": "queued"}
            def execute(self, _spec):
                return {"type": "finished", "state": "succeeded", "outputs": [{"inline": b"HELLO", "metadata": {}}]}
            def list(self, *, states=None, limit=100, page_token=""):
                calls.append(("list", states, limit, page_token))
                return {"jobs": [{"job_id": "j1"}], "next_page_token": "p2"}
            def get(self, _jid, _inc):
                self.gets += 1
                if self.gets < 3:
                    raise RpcError(14, "standby")
                return {"state": "succeeded", "outputs": [{"inline": b"recovered"}]}
            def invoke_stream(self, _spec):
                return MockStream()

        client = ExecutionClient.__new__(ExecutionClient)
        client._transport = MockTransport()
        self.assertEqual(client.call("echo", b"hi"), b"HELLO")
        client.submit("echo", b"hi", job_id="j1", conflict_policy="reject")
        self.assertEqual(client.result("j1", failover_timeout_secs=2.0), [{"inline": b"recovered"}])

        async def check_async():
            loop_tid = threading.get_ident()
            ac = AsyncAnyserveClient.__new__(AsyncAnyserveClient)
            ac._sync = client
            res = await ac.list(states=["running"], limit=5)
            self.assertEqual(res["jobs"][0]["job_id"], "j1")
            async with await ac.invoke_stream("duplex") as inv:
                self.assertIsInstance(inv, AsyncStreamingInvocation)
                await inv.send(b"hi")
                await inv.finish_input()
                self.assertEqual([ev["type"] async for ev in inv], ["output", "finished"])
            self.assertNotEqual(close_threads[0], loop_tid)

        asyncio.run(check_async())
        self.assertIn(("submit", "j1", "reject"), calls)
        self.assertIn(("send", b"hi"), calls)
        self.assertIs(anyserve.StreamingInvocation, StreamingInvocation)

    def test_direct_p2p_config_endpoint_and_errors(self):
        cfg = DirectConfig(relay_urls=("https://r1/p2p", "https://r2/p2p"), threshold_bytes=4096, allowed_peers=("p1",))
        d = cfg.to_native_dict()
        self.assertEqual(d["relay_urls"], ["https://r1/p2p", "https://r2/p2p"])
        self.assertEqual(d["allowed_peers"], ["p1"])

        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("ANYSERVE_DIRECT_RELAY_URL", None)
            os.environ.pop("ANYSERVE_DIRECT_RELAY_TOKEN", None)
            self.assertEqual(normalize_direct_arg(True, fallback_token="cp-tok"), True)
            self.assertNotIn("relay_auth_token", normalize_direct_arg(DirectConfig(relay_url="http://127.0.0.1/p2p", disable_relays=True), fallback_token="cp-tok"))
            self.assertEqual(normalize_direct_arg(DirectConfig(relay_url="http://127.0.0.1/p2p"), fallback_token="cp-tok")["relay_auth_token"], "cp-tok")
            self.assertEqual(normalize_direct_arg(DirectConfig(relay_url="http://127.0.0.1/p2p", relay_auth_token="ded"), fallback_token="cp-tok")["relay_auth_token"], "ded")

        with tempfile.TemporaryDirectory(prefix="anyserve-py-p2p-") as tmp:
            kp = Path(tmp) / "peer.key"
            id1 = DirectEndpoint.keygen(kp)
            self.assertEqual((len(id1), DirectEndpoint.load_id(kp), DirectEndpoint.keygen(kp)), (64, id1, id1))
            id2 = DirectEndpoint.keygen(kp, force=True)
            self.assertNotEqual(id1, id2)
            with (
                DirectEndpoint(DirectConfig(disable_relays=True, bind_addr="127.0.0.1:0", secret_key_path=kp)) as srv,
                DirectEndpoint(DirectConfig(disable_relays=True, bind_addr="127.0.0.1:0")) as cli,
            ):
                st = srv.status()
                self.assertEqual(st["endpoint_id"], id2)
                rep = cli.ping_peer(srv.endpoint_id, addrs=st["direct_addrs"], timeout_secs=5.0)
                self.assertEqual((rep["peer_id"], rep["path"]), (srv.endpoint_id, "direct"))

                # Closing ExecutionClient with a shared DirectEndpoint must NOT close the shared endpoint,
                # and closing an unused direct=DirectConfig client must NOT bind/initialize a lazy endpoint.
                with socket.socket() as sock:
                    sock.bind(("127.0.0.1", 0))
                    sock.listen(4)
                    ws_url = f"ws://127.0.0.1:{sock.getsockname()[1]}"
                    with ExecutionClient(ws_url, direct=srv):
                        pass
                    rep_after = cli.ping_peer(srv.endpoint_id, addrs=st["direct_addrs"], timeout_secs=5.0)
                    self.assertEqual((rep_after["peer_id"], rep_after["path"]), (srv.endpoint_id, "direct"))

                    unused_key = Path(tmp) / "unused-lazy.key"
                    with ExecutionClient(
                        ws_url,
                        direct=DirectConfig(disable_relays=True, bind_addr="127.0.0.1:0", secret_key_path=unused_key),
                    ):
                        pass
                    self.assertFalse(unused_key.exists())

        for bad_cfg in ({"bad_field": 1}, {"allowed_peers": ["invalid"]}, {"bind_addr": "bad"}):
            with self.assertRaises(ValueError):
                DirectEndpoint(bad_cfg)

        # Pre-handler DirectTransferError skips handler; post-handler reports structured code
        called = False

        @worker(interface="direct.err")
        def handler(p: bytes) -> bytes:
            nonlocal called
            called = True
            return p

        class PreErr:
            lease_id = "pre"
            def open(self):
                e = DirectTransferError("throttled")
                e.code = "direct_public_relay_throttled"
                raise e

        with self.assertLogs("anyserve.highlevel", level="WARNING"):
            _process_assignment(handler, handler.spec, PreErr())
        self.assertFalse(called)

        ap = FakeAssignment("post")
        def fail_complete(_o):
            e = DirectTransferError("cache full")
            e.code = "direct_transfer_failed"
            raise e
        ap.attempt.complete = fail_complete
        with self.assertLogs("anyserve.highlevel", level="ERROR"):
            _process_assignment(handler, handler.spec, ap)
        self.assertEqual((ap.attempt.failure[1], ap.attempt.failure_code), (False, "direct_transfer_failed"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
