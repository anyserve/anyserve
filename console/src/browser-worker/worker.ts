/// <reference lib="webworker" />

import {
  ECHO_INTERFACE,
  LLM_INTERFACE,
  SMOLLM_MODEL_ID,
  buildWsSubprotocols,
  clampBenchParams,
  concatBytes,
  decodeUtf8,
  decodeWsPayload,
  encodeUtf8,
  pb,
} from "./protocol";
import {
  RTC_SIGNAL_META_KEY,
  RTC_SIGNAL_META_VALUE,
  type ClientRtcSignal,
  type DataChannelClientRequest,
  type DataChannelWorkerMsg,
  type WorkerRtcSignal,
} from "./rtc";

const TRANSFORMERS_CDN_URL = "https://cdn.jsdelivr.net/npm/@huggingface/transformers@3/+esm";

export type WorkerSlotRole = "primary" | "standby";
export type ComputeBackend = "echo-only" | "webgpu" | "wasm";

export type HostToWorkerCmd =
  | { type: "start"; wsBaseUrl: string; workerId: string; role: WorkerSlotRole; token: string | null }
  | { type: "load_model" }
  | { type: "stop" }
  | { type: "rtc_signal_out"; leaseId: string; signal: WorkerRtcSignal }
  | { type: "rtc_req"; leaseId: string; req: DataChannelClientRequest; iceMs: number }
  | { type: "rtc_ack"; leaseId: string }
  | { type: "rtc_disconnected"; leaseId: string };

export type WorkerToHostEvent =
  | { type: "state"; status: "connecting" | "online" | "busy" | "stopped" | "error"; sessionId: string | null; interfaces: string[]; activeJobId: string | null; jobsCompleted: number; backend: ComputeBackend; error: string | null }
  | { type: "model"; status: "idle" | "loading" | "ready" | "error"; backend: ComputeBackend; progress: number; file: string | null; error: string | null }
  | { type: "rtc_signal_in"; leaseId: string; signal: ClientRtcSignal }
  | { type: "rtc_send"; leaseId: string; payload: DataChannelWorkerMsg | Uint8Array }
  | { type: "rtc_close"; leaseId: string }
  | { type: "log"; message: string };

interface LoadedPipeline {
  backend: "webgpu" | "wasm";
  generator: (messages: Array<{ role: string; content: string }>, options: Record<string, unknown>) => Promise<unknown>;
  TextStreamerCtor: new (tokenizer: unknown, options: { skip_prompt?: boolean; skip_special_tokens?: boolean; callback_function?: (text: string) => void }) => unknown;
  tokenizer: unknown;
}

const ctx: DedicatedWorkerGlobalScope = self as unknown as DedicatedWorkerGlobalScope;

let wsBaseUrl = "";
let workerId = "browser-worker-1";
let workerRole: WorkerSlotRole = "primary";
let workerToken: string | null = null;
let sessionWs: WebSocket | null = null;
let sessionId: string | null = null;
let heartbeatTimer: ReturnType<typeof setInterval> | null = null;
let stopping = false;
let jobsCompleted = 0;
let activeJobId: string | null = null;
let loadedModel: LoadedPipeline | null = null;
let modelLoading = false;
let currentBackend: ComputeBackend = "echo-only";
const activeAborts = new Map<string, AbortController>();
const rtcHandlers = new Map<string, { onSignalOut: (sig: WorkerRtcSignal) => void; onReq: (req: DataChannelClientRequest, iceMs: number) => void; onAck: () => void; onDisconnected: () => void }>();

const emit = (ev: WorkerToHostEvent) => ctx.postMessage(ev);
const activeInterfaces = () => (loadedModel ? [ECHO_INTERFACE, LLM_INTERFACE] : [ECHO_INTERFACE]);
const emitState = (status: "connecting" | "online" | "busy" | "stopped" | "error", error: string | null = null) =>
  emit({ type: "state", status, sessionId, interfaces: activeInterfaces(), activeJobId, jobsCompleted, backend: currentBackend, error });
const clearHeartbeat = () => { if (heartbeatTimer !== null) { clearInterval(heartbeatTimer); heartbeatTimer = null; } };
const sendControl = (msg: pb.WorkerMessageInput) => { if (sessionWs?.readyState === WebSocket.OPEN) sessionWs.send(pb.encodeWorkerMessage(msg)); };
const safeCloseWs = (ws: WebSocket | null, reason: string) => {
  if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) {
    try { ws.close(1000, reason); } catch { /* ignore */ }
  }
};
const sendAttemptOpen = (ws: WebSocket, assign: pb.Assign) =>
  ws.send(pb.encodeAttemptUp({ msg: { case: "open", value: { leaseId: assign.leaseId, generation: assign.generation, resumeAfterSequence: 0n } } }));

function closeSession(nextStatus: "stopped" | "error", reason: string | null = null): void {
  clearHeartbeat();
  for (const ctrl of activeAborts.values()) ctrl.abort();
  activeAborts.clear();
  activeJobId = null;
  const ws = sessionWs;
  sessionWs = null;
  sessionId = null;
  safeCloseWs(ws, reason ?? "stopped");
  emitState(nextStatus, nextStatus === "error" ? reason : null);
}

function connectSession(): void {
  clearHeartbeat();
  const prev = sessionWs;
  sessionWs = null;
  safeCloseWs(prev, "reconnecting");
  stopping = false;
  emitState("connecting");

  const ws = new WebSocket(`${wsBaseUrl.replace(/\/+$/, "")}/ws/v2/worker/session`, buildWsSubprotocols(workerToken));
  ws.binaryType = "arraybuffer";
  sessionWs = ws;

  ws.onopen = () => {
    if (sessionWs !== ws) return;
    sendControl({
      msg: {
        case: "hello",
        value: { workerId, pool: "browser", interfaces: activeInterfaces(), maxConcurrency: 1, attributes: { runtime: "browser", role: workerRole, backend: currentBackend } },
      },
    });
  };

  ws.onmessage = (ev: MessageEvent) => {
    if (sessionWs !== ws || (!(ev.data instanceof ArrayBuffer) && !(ev.data instanceof Uint8Array))) return;
    let decoded;
    try { decoded = decodeWsPayload(ev.data, pb.decodeServerMessage); }
    catch (err) { emit({ type: "log", message: `Failed to decode ServerMessage: ${String(err)}` }); return; }
    if (decoded.kind === "error") {
      emit({ type: "log", message: `Session error (${decoded.code}): ${decoded.message}` });
      closeSession("error", decoded.message || `Session error (${decoded.code})`);
      return;
    }
    const msg = decoded.value.msg;
    if (!msg) return;
    if (msg.case === "welcome") {
      sessionId = msg.value.sessionId;
      const intervalMs = Math.max(1_000, Math.min(msg.value.heartbeatIntervalMs || 5_000, 30_000));
      clearHeartbeat();
      heartbeatTimer = setInterval(() => {
        sendControl({ msg: { case: "heartbeat", value: { load: { queued: 0, running: activeJobId ? 1 : 0, utilization: activeJobId ? 1 : 0, custom: {} } } } });
      }, intervalMs);
      sendControl({ msg: { case: "credit", value: { freeSlots: 1 } } });
      emitState("online");
      emit({ type: "log", message: `Registered ${workerId} (${sessionId}) for [${activeInterfaces().join(", ")}]` });
    } else if (msg.case === "assign") {
      void handleAssign(msg.value);
    } else if (msg.case === "cancel") {
      activeAborts.get(msg.value.leaseId)?.abort();
      sendControl({ msg: { case: "cancelAck", value: { leaseId: msg.value.leaseId } } });
    } else if (msg.case === "fence") {
      activeAborts.get(msg.value.leaseId)?.abort();
      emit({ type: "log", message: `Lease ${msg.value.leaseId} fenced: ${msg.value.reason}` });
    } else if (msg.case === "drain") {
      emit({ type: "log", message: "Received drain signal from control plane" });
    }
  };

  ws.onerror = () => { if (sessionWs === ws && !stopping) closeSession("error", "WebSocket session connection failed (check worker token & server)"); };
  ws.onclose = (ev: CloseEvent) => {
    if (sessionWs !== ws) return;
    clearHeartbeat();
    sessionWs = null;
    sessionId = null;
    if (!stopping) emitState("error", ev.reason || `Session closed (${ev.code})`);
  };
}

function sleepMs(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) { reject(new Error("aborted")); return; }
    const onAbort = () => { clearTimeout(id); reject(new Error("aborted")); };
    const id = setTimeout(() => { signal.removeEventListener("abort", onAbort); resolve(); }, ms);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

function makeFrameSender(ws: WebSocket) {
  let seq = 1n;
  return (data: Uint8Array, progress: boolean, metadata: Record<string, string>) => {
    if (ws.readyState !== WebSocket.OPEN) return;
    ws.send(pb.encodeAttemptUp({ msg: { case: "frame", value: { sequence: seq++, data, metadata, progress } } }));
  };
}

async function handleAssign(assign: pb.Assign): Promise<void> {
  sendControl({ msg: { case: "assignReply", value: { leaseId: assign.leaseId, accepted: true, rejectReason: "" } } });
  const abortCtrl = new AbortController();
  activeAborts.set(assign.leaseId, abortCtrl);
  activeJobId = assign.jobId;
  emitState("busy");

  const attemptWs = new WebSocket(`${wsBaseUrl.replace(/\/+$/, "")}/ws/v2/worker/attempt`, buildWsSubprotocols(workerToken));
  attemptWs.binaryType = "arraybuffer";

  try {
    const wantsWebRtc = assign.metadata["anyserve.transport"] === "webrtc";
    if (wantsWebRtc && assign.streamingInput && assign.metadata["anyserve.durability"] !== "durable") {
      await handleWebRtcAttempt(attemptWs, assign, abortCtrl.signal);
      return;
    }

    const inputBytes = await openAttemptAndReadInputs(attemptWs, assign, abortCtrl.signal);
    const prompt = decodeUtf8(inputBytes).trim() || "Hello from AnyServe browser worker!";
    const handlerStart = performance.now();
    const sendFrame = makeFrameSender(attemptWs);

    if (wantsWebRtc) sendFrame(encodeUtf8("WebRTC P2P requires EPHEMERAL streaming Invoke; falling back to WS relay"), true, { content_type: "text/plain; charset=utf-8" });

    const prefillMs = Math.min(5_000, Math.max(0, Number(assign.metadata["demo.prefill_ms"] ?? "0") || 0));
    if (prefillMs > 0) {
      sendFrame(encodeUtf8(`prefilling on ${workerId} (${workerRole})...`), true, { content_type: "text/plain; charset=utf-8" });
      await sleepMs(prefillMs, abortCtrl.signal);
    }

    const { benchChunks, benchChunkBytes } = clampBenchParams(assign.metadata["demo.bench_chunks"], assign.metadata["demo.bench_chunk_bytes"]);
    await executePayloadHandler({
      interfaceName: assign.interface, prompt, benchChunks, benchChunkBytes,
      tokenDelayMs: Math.min(200, Math.max(0, Number(assign.metadata["demo.token_delay_ms"] ?? "28") || 28)),
      signal: abortCtrl.signal,
      onProgress: (msg) => sendFrame(encodeUtf8(msg), true, { content_type: "text/plain; charset=utf-8" }),
      onTextToken: (tok) => sendFrame(encodeUtf8(tok), false, { content_type: "text/plain; charset=utf-8" }),
      onBinaryChunk: (chunk) => sendFrame(chunk, false, { content_type: "application/octet-stream" }),
    });

    const handlerDurationMs = BigInt(Math.max(0, Math.round(performance.now() - handlerStart)));
    await sendFinishAndWait(attemptWs, { outcome: abortCtrl.signal.aborted ? { case: "cancelled", value: {} } : { case: "succeeded", value: {} }, handlerDurationMs });
    if (!abortCtrl.signal.aborted) jobsCompleted += 1;
  } catch (err) {
    if (attemptWs.readyState === WebSocket.OPEN) {
      try {
        await sendFinishAndWait(attemptWs, {
          outcome: abortCtrl.signal.aborted
            ? { case: "cancelled", value: {} }
            : { case: "failed", value: { code: "worker_failed", message: err instanceof Error ? err.message : String(err), retryable: false } },
        });
      } catch { /* ignore finish error on failed attempt */ }
    }
  } finally {
    activeAborts.delete(assign.leaseId);
    safeCloseWs(attemptWs, "attempt done");
    activeJobId = null;
    if (sessionWs?.readyState === WebSocket.OPEN) {
      sendControl({ msg: { case: "credit", value: { freeSlots: 1 } } });
      emitState("online");
    }
  }
}

async function executePayloadHandler(opts: {
  interfaceName: string; prompt: string; benchChunks: number; benchChunkBytes: number; tokenDelayMs: number;
  signal: AbortSignal; onProgress: (msg: string) => void; onTextToken: (tok: string) => void; onBinaryChunk: (chunk: Uint8Array) => void;
}): Promise<{ bytes: number; frames: number }> {
  let bytes = 0;
  let frames = 0;
  if (opts.benchChunks > 0) {
    const chunk = new Uint8Array(opts.benchChunkBytes);
    for (let i = 0; i < chunk.byteLength; i++) chunk[i] = i & 0xff;
    for (let c = 0; c < opts.benchChunks && !opts.signal.aborted; c++) {
      opts.onBinaryChunk(chunk);
      bytes += chunk.byteLength;
      frames += 1;
    }
    return { bytes, frames };
  }
  if (opts.interfaceName === LLM_INTERFACE) {
    if (!loadedModel) throw new Error("SmolLM2-135M model is not loaded on this browser worker");
    opts.onProgress(`running ${SMOLLM_MODEL_ID.split("/").pop()} on ${loadedModel.backend.toUpperCase()} (${workerId})...`);
    const streamer = new loadedModel.TextStreamerCtor(loadedModel.tokenizer, {
      skip_prompt: true, skip_special_tokens: true,
      callback_function: (tok: string) => {
        if (!opts.signal.aborted && tok) { bytes += encodeUtf8(tok).byteLength; frames += 1; opts.onTextToken(tok); }
      },
    });
    await loadedModel.generator(
      [{ role: "system", content: "You are a concise assistant running inside a browser Web Worker scheduled by AnyServe." }, { role: "user", content: opts.prompt }],
      { max_new_tokens: 96, do_sample: false, streamer },
    );
    return { bytes, frames };
  }
  for (const tok of `[${workerId} · ${workerRole}] ${opts.prompt}`.split(/(\s+)/)) {
    if (!tok) continue;
    if (opts.signal.aborted) break;
    bytes += encodeUtf8(tok).byteLength;
    frames += 1;
    opts.onTextToken(tok);
    if (opts.tokenDelayMs > 0) await sleepMs(opts.tokenDelayMs, opts.signal);
  }
  return { bytes, frames };
}

async function handleWebRtcAttempt(attemptWs: WebSocket, assign: pb.Assign, signal: AbortSignal): Promise<void> {
  if (signal.aborted) throw new Error("cancelled");
  const leaseId = assign.leaseId;
  const sendFrame = makeFrameSender(attemptWs);

  type ModeDecision =
    | { mode: "p2p"; req: DataChannelClientRequest; iceMs: number }
    | { mode: "fallback"; reason: string; prompt: string; benchChunks: number; benchChunkBytes: number };

  let resolveDecision!: (d: ModeDecision) => void;
  let rejectDecision!: (err: Error) => void;
  let decided = false;
  const decisionPromise = new Promise<ModeDecision>((res, rej) => {
    resolveDecision = (d) => { if (!decided) { decided = true; res(d); } };
    rejectDecision = (e) => { if (!decided) { decided = true; rej(e); } };
  });

  let resolveAck!: () => void;
  let acked = false;
  const ackPromise = new Promise<void>((res) => { resolveAck = () => { if (!acked) { acked = true; res(); } }; });
  const onAbort = () => { resolveAck(); rejectDecision(new Error("cancelled")); };
  signal.addEventListener("abort", onAbort, { once: true });

  rtcHandlers.set(leaseId, {
    onSignalOut: (sig) => sendFrame(encodeUtf8(JSON.stringify(sig)), true, { [RTC_SIGNAL_META_KEY]: RTC_SIGNAL_META_VALUE }),
    onReq: (req, iceMs) => resolveDecision({ mode: "p2p", req, iceMs }),
    onAck: () => resolveAck(),
    onDisconnected: () => resolveAck(),
  });

  const objBuffers = new Map<number, Uint8Array[]>();
  attemptWs.onopen = () => sendAttemptOpen(attemptWs, assign);
  attemptWs.onmessage = (ev: MessageEvent) => {
    if (!(ev.data instanceof ArrayBuffer) && !(ev.data instanceof Uint8Array)) return;
    let decoded;
    try { decoded = decodeWsPayload(ev.data, pb.decodeAttemptDown); }
    catch (err) { rejectDecision(err instanceof Error ? err : new Error(String(err))); return; }
    if (decoded.kind === "error") { rejectDecision(new Error(decoded.message || `attempt error ${decoded.code}`)); return; }
    const msg = decoded.value.msg;
    if (msg?.case === "input" && !msg.value.parameterChunk && msg.value.objectIndex !== undefined) {
      const idx = msg.value.objectIndex;
      const list = objBuffers.get(idx) ?? [];
      if (msg.value.data.byteLength > 0) list.push(msg.value.data);
      objBuffers.set(idx, list);
      if (msg.value.objectEnd) {
        objBuffers.delete(idx);
        try {
          const sig = JSON.parse(decodeUtf8(concatBytes(list))) as ClientRtcSignal;
          if (sig.t === "fallback") resolveDecision({ mode: "fallback", reason: sig.reason, prompt: sig.prompt, ...clampBenchParams(sig.benchChunks, sig.benchChunkBytes) });
          else if (sig.t === "offer" || sig.t === "ice" || sig.t === "ice_end") emit({ type: "rtc_signal_in", leaseId, signal: sig });
        } catch { /* ignore non-JSON chunk */ }
      }
    } else if (msg?.case === "finished") {
      rejectDecision(new Error(msg.value.reason || "attempt finished early"));
    }
  };
  attemptWs.onerror = () => rejectDecision(new Error("attempt WebSocket failed"));
  attemptWs.onclose = () => rejectDecision(new Error("attempt WebSocket closed before signaling finished"));

  try {
    const decision = await decisionPromise;
    const handlerStart = performance.now();
    const isP2p = decision.mode === "p2p";
    const { benchChunks, benchChunkBytes } = isP2p
      ? clampBenchParams(decision.req.benchChunks, decision.req.benchChunkBytes)
      : decision;
    if (!isP2p) emit({ type: "rtc_close", leaseId });

    const stats = await executePayloadHandler({
      interfaceName: assign.interface,
      prompt: (isP2p ? decision.req.prompt : decision.prompt).trim() || (isP2p ? "Hello over WebRTC P2P!" : "Hello over AnyServe relay fallback!"),
      benchChunks, benchChunkBytes, tokenDelayMs: benchChunks > 0 ? 0 : 28, signal,
      onProgress: (text) => isP2p ? emit({ type: "rtc_send", leaseId, payload: { t: "progress", text } }) : sendFrame(encodeUtf8(text), true, { content_type: "text/plain; charset=utf-8" }),
      onTextToken: (text) => isP2p ? emit({ type: "rtc_send", leaseId, payload: { t: "tok", text } }) : sendFrame(encodeUtf8(text), false, { content_type: "text/plain; charset=utf-8" }),
      onBinaryChunk: (chunk) => isP2p ? emit({ type: "rtc_send", leaseId, payload: chunk }) : sendFrame(chunk, false, { content_type: "application/octet-stream" }),
    });
    const handlerMs = Math.max(0, Math.round(performance.now() - handlerStart));

    if (isP2p) {
      emit({ type: "rtc_send", leaseId, payload: { t: "done", handlerMs, p2pBytes: stats.bytes, frames: stats.frames } });
      let ackTimer: ReturnType<typeof setTimeout> | undefined;
      try {
        await Promise.race([ackPromise, new Promise<void>((res) => { ackTimer = setTimeout(res, 30_000); })]);
      } finally {
        if (ackTimer !== undefined) clearTimeout(ackTimer);
      }
    }

    const summary = isP2p
      ? { transport: "p2p", p2p_bytes: stats.bytes, relayed_payload_bytes: 0, ice_ms: decision.iceMs, frames: stats.frames }
      : { transport: "relay", fallback_reason: decision.reason, relayed_payload_bytes: stats.bytes, frames: stats.frames };
    const metadata: Record<string, string> = isP2p
      ? { content_type: "application/json", "anyserve.transport_actual": "p2p", "anyserve.p2p_bytes": String(stats.bytes), "anyserve.relayed_payload_bytes": "0", "anyserve.ice_ms": String(decision.iceMs) }
      : { content_type: "application/json", "anyserve.transport_actual": "relay", "anyserve.fallback_reason": decision.reason, "anyserve.relayed_payload_bytes": String(stats.bytes) };

    if (attemptWs.readyState === WebSocket.OPEN) {
      attemptWs.send(pb.encodeAttemptUp({ msg: { case: "result", value: { index: 0, data: encodeUtf8(JSON.stringify(summary)), last: true, metadata } } }));
    }
    await sendFinishAndWait(attemptWs, { outcome: signal.aborted ? { case: "cancelled", value: {} } : { case: "succeeded", value: {} }, handlerDurationMs: BigInt(handlerMs) });
    if (!signal.aborted) jobsCompleted += 1;
  } finally {
    signal.removeEventListener("abort", onAbort);
    rtcHandlers.delete(leaseId);
    emit({ type: "rtc_close", leaseId });
  }
}

function openAttemptAndReadInputs(ws: WebSocket, assign: pb.Assign, signal: AbortSignal): Promise<Uint8Array> {
  return new Promise((resolve, reject) => {
    const chunks: Uint8Array[] = [];
    let opened = false;
    let settled = false;
    const done = (fn: () => void) => {
      if (settled) return;
      settled = true;
      signal.removeEventListener("abort", onAbort);
      ws.onmessage = ws.onerror = ws.onclose = null;
      fn();
    };
    const onAbort = () => done(() => reject(new Error("cancelled")));
    if (signal.aborted) { reject(new Error("cancelled")); return; }
    signal.addEventListener("abort", onAbort, { once: true });

    ws.onopen = () => sendAttemptOpen(ws, assign);
    ws.onmessage = (ev: MessageEvent) => {
      if (!(ev.data instanceof ArrayBuffer) && !(ev.data instanceof Uint8Array)) return;
      let decoded;
      try { decoded = decodeWsPayload(ev.data, pb.decodeAttemptDown); }
      catch (err) { done(() => reject(err instanceof Error ? err : new Error(String(err)))); return; }
      if (decoded.kind === "error") { done(() => reject(new Error(decoded.message || `attempt error ${decoded.code}`))); return; }
      const msg = decoded.value.msg;
      if (msg?.case === "opened") {
        opened = true;
        if (!assign.inputsViaAttempt) {
          done(() => resolve(concatBytes(assign.inlineInputs.map((o) => (o.body?.case === "inline" ? o.body.value : new Uint8Array(0))).filter((b) => b.byteLength > 0))));
        }
      } else if (msg?.case === "input") {
        if (!msg.value.parameterChunk && msg.value.data.byteLength > 0) chunks.push(msg.value.data);
        if (msg.value.last) done(() => resolve(concatBytes(chunks)));
      } else if (msg?.case === "finished") {
        done(() => reject(new Error(msg.value.reason || "attempt finished early")));
      }
    };
    ws.onerror = () => done(() => reject(new Error("attempt WebSocket failed")));
    ws.onclose = () => done(() => (opened ? resolve(concatBytes(chunks)) : reject(new Error("attempt WebSocket closed before Opened"))));
  });
}

function sendFinishAndWait(ws: WebSocket, finish: pb.FinishInput): Promise<void> {
  return new Promise((resolve) => {
    if (ws.readyState !== WebSocket.OPEN) { resolve(); return; }
    const done = () => { clearTimeout(timer); ws.onmessage = null; resolve(); };
    const timer = setTimeout(done, 5_000);
    ws.onmessage = (ev: MessageEvent) => {
      if (!(ev.data instanceof ArrayBuffer) && !(ev.data instanceof Uint8Array)) return;
      try {
        const decoded = decodeWsPayload(ev.data, pb.decodeAttemptDown);
        if (decoded.kind === "error" || decoded.value.msg?.case === "finished") done();
      } catch { /* ignore */ }
    };
    ws.send(pb.encodeAttemptUp({ msg: { case: "finish", value: finish } }));
  });
}

async function detectWebGpu(): Promise<boolean> {
  try {
    const nav = navigator as Navigator & { gpu?: { requestAdapter: () => Promise<unknown> } };
    return Boolean(nav.gpu && (await nav.gpu.requestAdapter()));
  } catch { return false; }
}

async function loadSmolLmModel(): Promise<void> {
  if (loadedModel) { emit({ type: "model", status: "ready", backend: loadedModel.backend, progress: 100, file: null, error: null }); return; }
  if (modelLoading) return;
  modelLoading = true;
  const targetBackend: "webgpu" | "wasm" = (await detectWebGpu()) ? "webgpu" : "wasm";
  const targetDtype = targetBackend === "webgpu" ? "q4f16" : "q8";
  emit({ type: "model", status: "loading", backend: targetBackend, progress: 0, file: "Downloading @huggingface/transformers@3 runtime...", error: null });

  try {
    const transformers = (await import(/* @vite-ignore */ TRANSFORMERS_CDN_URL)) as {
      pipeline: (task: string, model: string, opts: Record<string, unknown>) => Promise<{ (messages: Array<{ role: string; content: string }>, opts: Record<string, unknown>): Promise<unknown>; tokenizer: unknown }>;
      TextStreamer: LoadedPipeline["TextStreamerCtor"];
    };
    const generator = await transformers.pipeline("text-generation", SMOLLM_MODEL_ID, {
      device: targetBackend, dtype: targetDtype,
      progress_callback: (info: { status?: string; file?: string; progress?: number }) => {
        if (typeof info.progress === "number" && Number.isFinite(info.progress)) {
          emit({ type: "model", status: "loading", backend: targetBackend, progress: Math.min(100, Math.max(0, Math.round(info.progress))), file: info.file ?? info.status ?? null, error: null });
        }
      },
    });
    loadedModel = { backend: targetBackend, generator, TextStreamerCtor: transformers.TextStreamer, tokenizer: generator.tokenizer };
    currentBackend = targetBackend;
    emit({ type: "model", status: "ready", backend: targetBackend, progress: 100, file: null, error: null });
    emit({ type: "log", message: `Loaded ${SMOLLM_MODEL_ID} on ${targetBackend.toUpperCase()} (${targetDtype})` });
    if (sessionWs?.readyState === WebSocket.OPEN) connectSession();
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    emit({ type: "model", status: "error", backend: targetBackend, progress: 0, file: null, error: message });
    emit({ type: "log", message: `Model load failed: ${message}` });
  } finally {
    modelLoading = false;
  }
}

ctx.onmessage = (ev: MessageEvent<HostToWorkerCmd>) => {
  const cmd = ev.data;
  if (!cmd) return;
  if (cmd.type === "start") { wsBaseUrl = cmd.wsBaseUrl; workerId = cmd.workerId; workerRole = cmd.role; workerToken = cmd.token; connectSession(); }
  else if (cmd.type === "load_model") void loadSmolLmModel();
  else if (cmd.type === "stop") { stopping = true; closeSession("stopped"); }
  else if (cmd.type === "rtc_signal_out") rtcHandlers.get(cmd.leaseId)?.onSignalOut(cmd.signal);
  else if (cmd.type === "rtc_req") rtcHandlers.get(cmd.leaseId)?.onReq(cmd.req, cmd.iceMs);
  else if (cmd.type === "rtc_ack") rtcHandlers.get(cmd.leaseId)?.onAck();
  else if (cmd.type === "rtc_disconnected") rtcHandlers.get(cmd.leaseId)?.onDisconnected();
};
