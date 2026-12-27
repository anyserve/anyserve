// Native Durable Object Execution Engine.

import { attemptHandlers, type AttemptHandlers } from "./attempt-handlers";
import { clientHandlers, type ClientHandlers } from "./client-handlers";
import { consoleQueries, type ConsoleQueries } from "./console-queries";
import { eventDelivery, type EventDelivery } from "./event-delivery";
import { AuthPolicy, GrpcCode, GrpcStatusError, grpcErrorResponse, validateNamespace, type Principal } from "./auth";
import { formatAnalyticsNextCursor, handleConsoleOrHealthRequest, withCorsHeaders, type AdminResetResult, type ConsoleAnalyticsResult, type ConsoleAnalyticsScan, type ConsoleBackend, type ConsoleJobsQuery, type ConsoleJobsQueryResult } from "./console-api";
import { BUNDLE_INLINE_MAX_BYTES, EVENT_OVERHEAD_BYTES, HTTP_MAX_BODY_BYTES, IsolateMemoryBudget, MAX_IDENTIFIER_BYTES, MAX_INTERFACE_BYTES, MAX_METADATA_BYTES, MAX_OBJECTS, WS_MAX_ENCODED_BYTES, WS_READY_STATE_OPEN, boundCustomLoad, isValidInterfaceName, readSocketAttachment, writeSocketAttachment, type NativeEnvConfig, type NativeHost, type NativeWebSocket, type SocketAttachment, type SocketKind } from "./host";
import { DEFAULT_NAMESPACE, decodeScopedId, encodeScopedId, extractTraceHeaders, mergeTraceHeaders } from "./identity";
import { NativeStore, decodeInlineAssignBundle, extractR2KeysFromManifest, joinU64, normalizeBlob, parseCapacityJson, serializeCapacityJson, splitU64, type CompletedAttemptObjectRef, type StoredErrorInfo, type StoredObject } from "./store";
import { utf8ByteLen } from "./utf8";
import * as pb from "./proto";
import { CONN_SEQ_BLOCK, DISPATCH_SCAN, JobRecord, PROTOBUF_CONTENT_TYPE, RUNTIME_CODES, metadataByteLen, nameToProtoState, resolveEngineConfig, type JobMem, type LeaseMem, type ReplayUploadState, type ResolvedEngineConfig, type SessionMem, type WatcherMem } from "./engine-types";
import { FairPriorityQueue, MASK_64, pickSessionForJob, sessionFreeSlots } from "./scheduler";

export { CONN_SEQ_BLOCK, INLINE_ASSIGN_CACHE_MAX_BYTES, RUNTIME_CODES } from "./engine-types";
export { rendezvousHash64 } from "./scheduler";
export { DEFAULT_NAMESPACE, decodeScopedId, encodeScopedId };

export function validateNamespaceSafe(ns: string): boolean {
  try { validateNamespace(ns); return true; } catch { return false; }
}

const EMPTY_BYTES = new Uint8Array(0);
const HANDSHAKE_TIMEOUT_MSG: Record<SocketKind, string> = { session: "no Hello received", attempt: "no Open received", invoke: "no Start received", watch: "no WatchRequest received" };
const WS_ROUTES: Record<string, { kind: SocketKind; isWorker: boolean }> = {
  "/ws/v2/worker/session": { kind: "session", isWorker: true },
  "/ws/v2/worker/attempt": { kind: "attempt", isWorker: true },
  "/ws/v2/client/invoke": { kind: "invoke", isWorker: false },
  "/ws/v2/client/watch": { kind: "watch", isWorker: false },
};
const isTerminalState = (s: string) => s === "succeeded" || s === "failed" || s === "cancelled";

export class NativeEngine implements ConsoleBackend {
  readonly host: NativeHost; readonly config: ResolvedEngineConfig; readonly store: NativeStore;
  readonly auth: AuthPolicy; readonly isolateBudget: IsolateMemoryBudget;
  readonly bootId: string; readonly constructorRuns: number; readonly constructorDurationMs: number;

  generation = 1n; disposed = false; connSeq = 0; connSeqCeiling = 0; queueSeq = 0n;
  rng = { state: 0x5dee_ce66_d1ce_4e5bn }; armedAlarmMs: number | null = null;
  committedBatches = 0; committedOps = 0; droppedCustomLoadEntries = 0;

  readonly sessions = new Map<string, SessionMem>();
  readonly sessionsByInterface = new Map<string, Map<string, Set<string>>>();
  readonly leases = new Map<string, LeaseMem>();
  readonly jobs = new Map<string, JobMem>();
  readonly activeJobs = new Set<string>();
  readonly timedActiveJobs = new Set<string>();
  readonly terminalJobsOrder = new Set<string>();
  lastTerminalUpdatedAtMs = 0; terminalOrderDirty = false;
  readonly queues = new Map<string, Map<string, FairPriorityQueue>>();
  readonly inFlightConcurrency = new Map<string, Map<string, number>>();
  readonly watchers = new Map<number, WatcherMem>();
  readonly watchersByJob = new Map<string, Set<number>>();
  readonly replayStates = new Map<number, ReplayUploadState>();
  readonly socketsByConnId = new Map<number, NativeWebSocket>();
  readonly socketChains = new Map<number, Promise<void>>();
  readonly pumpingAttempts = new Set<string>();
  readonly deliveringPrimary = new Set<string>();
  readonly deliveringPrimaryAgain = new Set<string>();
  readonly pendingInvokeTraceHeaders = new Map<number, Record<string, string>>();
  readonly pendingSessionAuth = new Map<number, { jti: string | null; exp: number | null }>();
  readonly executeWaiters = new Map<string, { resolve: (ev: pb.ExecutionEventInput) => void; reject: (err: Error) => void }>();

  totalInputBytesHeld = 0; totalResultBytesHeld = 0; totalEventBytesHeld = 0; inlineAssignCacheBytes = 0;

  constructor(host: NativeHost) {
    const t0 = host.nowMs();
    this.host = host; this.config = resolveEngineConfig(host); this.bootId = crypto.randomUUID();
    this.constructorRuns = host.nextConstructorRun ? host.nextConstructorRun() : 1;
    this.auth = AuthPolicy.fromEnv(host.env);
    this.auth.setClock(() => this.host.nowMs());
    this.isolateBudget = new IsolateMemoryBudget({ isolateCapBytes: host.overrides?.isolateMemoryCapBytes, largeSendCapBytes: host.overrides?.largeSendCapBytes, largeSendThresholdBytes: host.overrides?.largeSendThresholdBytes });
    this.store = new NativeStore(host.doId, host.storage, host.r2, host.overrides);
    this.auth.setRevocationListener((snap) => {
      if (this.disposed) return;
      const now = this.host.nowMs();
      this.store.transactionSync(() => this.store.setMeta("auth_revocations", JSON.stringify(snap)));
      const { evicted, notifyJobs } = this.evictRevokedOrExpiredSessionsSync(now);
      if (evicted > 0) { for (const jid of notifyJobs) void this.notifyJobFollowers(jid); void this.refreshAlarm(now); }
    });
    this.rehydrateAfterWake(t0);
    this.constructorDurationMs = Math.max(0, host.nowMs() - t0);
  }

  get env(): NativeEnvConfig { return this.host.env; }
  get currentGeneration(): bigint { return this.generation; }

  dispose(): void {
    this.disposed = true;
    for (const w of this.executeWaiters.values()) w.reject(GrpcStatusError.unavailable("execution ended without a terminal event"));
    this.executeWaiters.clear();
  }

  rehydrateAfterWake(nowMs: number): void {
    const meta = this.store.initOrLoadMeta(nowMs);
    this.generation = meta.generation; this.connSeq = this.connSeqCeiling = meta.connSeq; this.queueSeq = meta.queueSeq;
    this.rng.state = (this.generation ^ 0x5dee_ce66_d1ce_4e5bn) & MASK_64;
    if (meta.authRevocations) this.auth.applyRevocations(meta.authRevocations, false);

    for (const ws of this.host.getWebSockets()) {
      if (ws.readyState !== WS_READY_STATE_OPEN) continue;
      const att = readSocketAttachment(ws);
      if (att) { this.noteConnId(att.connId); this.socketsByConnId.set(att.connId, ws); }
    }

    for (const r of this.store.exec<Record<string, any>>(`SELECT * FROM native_sessions`)) {
      const connId = Number(r.current_conn_id);
      this.noteConnId(connId);
      const liveWs = this.socketsByConnId.get(connId), liveAtt = liveWs ? readSocketAttachment(liveWs) : null;
      const s: SessionMem = {
        sessionId: String(r.session_id), workerId: String(r.worker_id), namespace: String(r.namespace), pool: String(r.pool),
        forcedPool: r.forced_pool !== null ? String(r.forced_pool) : null, interfaces: JSON.parse(String(r.interfaces_json)),
        attributes: JSON.parse(String(r.attributes_json)), metadata: JSON.parse(String(r.metadata_json)),
        totalCapacity: parseCapacityJson(r.total_capacity_json), reservedCapacity: parseCapacityJson(r.reserved_capacity_json),
        activeLeases: new Set(JSON.parse(String(r.active_leases_json))), maxConcurrency: Number(r.max_concurrency),
        reportedFree: Number(r.reported_free), assignedSinceReport: Number(r.assigned_since_report),
        draining: Number(r.draining) === 1, connected: Number(r.connected) === 1, currentConnId: connId,
        connectedAtMs: Number(r.connected_at_ms), lastSeenMs: liveAtt ? Math.max(Number(r.last_seen_ms), liveAtt.lastSeenAtMs) : Number(r.last_seen_ms),
        graceDeadlineMs: r.grace_deadline_ms !== null ? Number(r.grace_deadline_ms) : null, consecutiveFailures: Number(r.consecutive_failures),
        cooldownUntilMs: Number(r.cooldown_until_ms), queued: liveAtt ? liveAtt.queued : Number(r.queued ?? 0),
        running: liveAtt ? liveAtt.running : Number(r.running ?? 0), utilization: liveAtt ? liveAtt.utilization : Number(r.utilization ?? 0),
        customLoad: {}, tokenJti: r.token_jti != null ? String(r.token_jti) : null, tokenExp: r.token_exp != null ? Number(r.token_exp) : null,
      };
      this.sessions.set(s.sessionId, s); this.indexSessionInMemory(s);
    }

    for (const r of this.store.exec<Record<string, any>>(`SELECT * FROM native_active_leases`)) {
      const aConn = r.attempt_conn_id !== null ? Number(r.attempt_conn_id) : null;
      if (aConn !== null) this.noteConnId(aConn);
      const l: LeaseMem = {
        leaseId: String(r.lease_id), scopedJobId: String(r.scoped_job_id), rawJobId: String(r.raw_job_id), namespace: String(r.namespace),
        attemptId: String(r.attempt_id), attemptNumber: Number(r.attempt_number), sessionId: String(r.session_id), workerId: String(r.worker_id),
        generation: BigInt(String(r.generation_text)), reservedCapacity: parseCapacityJson(r.reserved_capacity_json),
        startedAtMs: Number(r.started_at_ms), executionDeadlineMs: r.execution_deadline_ms !== null ? Number(r.execution_deadline_ms) : null,
        inputsViaAttempt: Number(r.inputs_via_attempt) === 1, accepted: Number(r.accepted) === 1, cancelling: Number(r.cancelling) === 1,
        cancelDeadlineMs: r.cancel_deadline_ms !== null ? Number(r.cancel_deadline_ms) : null,
        attemptConnId: aConn !== null && this.socketsByConnId.has(aConn) ? aConn : null,
        lastFrameSeq: joinU64(r.last_frame_seq_hi, r.last_frame_seq_lo), exposed: Number(r.exposed) === 1,
        concurrencyCounted: Number(r.concurrency_counted) === 1, inputStage: Number(r.input_stage), inputItemIdx: Number(r.input_item_idx),
        inputByteOff: Number(r.input_byte_off), inputSeq: joinU64(r.input_seq_hi, r.input_seq_lo),
        curObjIndex: r.cur_obj_index !== null ? Number(r.cur_obj_index) : null,
        curObjMeta: r.cur_obj_meta_json ? JSON.parse(String(r.cur_obj_meta_json)) : {},
        curObjUri: r.cur_obj_uri !== null ? String(r.cur_obj_uri) : "", curObjBytes: Number(r.cur_obj_bytes ?? 0),
        nextObjIndex: Number(r.next_obj_index ?? 0), tailBytes: Number(r.tail_bytes ?? 0), tailNextChunkSeq: Number(r.tail_next_chunk_seq ?? 0),
        nextSegIndex: Number(r.next_seg_index ?? 0), totalResultBytes: Number(r.total_result_bytes ?? 0),
        ackedResultBytes: Number(r.acked_result_bytes ?? 0), resultTooLarge: Number(r.result_too_large ?? 0) === 1,
        completedObjs: JSON.parse(String(r.completed_objs_json ?? "[]")) as CompletedAttemptObjectRef[],
        inlineResultBlob: r.inline_result_blob ? normalizeBlob(r.inline_result_blob) : EMPTY_BYTES,
      };
      this.leases.set(l.leaseId, l); this.totalResultBytesHeld += l.totalResultBytes;
    }

    this.store.reservedRetainedBytes = 0;
    const queuedJobs: JobMem[] = [];
    for (const r of this.store.exec<Record<string, any>>(`SELECT * FROM native_jobs`)) {
      const j = JobRecord.fromDbRow(r);
      if (j.callerConnId !== null) this.noteConnId(j.callerConnId);
      this.jobs.set(j.scopedJobId, j);
      this.store.reservedRetainedBytes += j.retainedBytesEst; this.totalEventBytesHeld += j.eventLogBytes;
      if (j.state === "queued" || j.state === "running") {
        this.activeJobs.add(j.scopedJobId); this.syncJobTimerTracking(j); this.totalInputBytesHeld += j.totalInputBytes;
        if (j.state === "queued") queuedJobs.push(j);
      } else {
        if (j.updatedAtMs < this.lastTerminalUpdatedAtMs) this.terminalOrderDirty = true; else this.lastTerminalUpdatedAtMs = j.updatedAtMs;
        this.terminalJobsOrder.add(j.scopedJobId);
      }
    }
    queuedJobs.sort((a, b) => (a.createdAtMs !== b.createdAtMs ? a.createdAtMs - b.createdAtMs : a.scopedJobId < b.scopedJobId ? -1 : a.scopedJobId > b.scopedJobId ? 1 : 0));
    for (const j of queuedJobs) {
      j.queueSeq = ++this.queueSeq;
      this.getOrCreateQueue(j.namespace, j.interfaceName).insert(this.config.priorityLevels, j.priority, j.fairnessKey, { seq: j.queueSeq, scopedJobId: j.scopedJobId });
    }
    for (const l of this.leases.values()) {
      if (l.cancelling) continue;
      const j = this.jobs.get(l.scopedJobId);
      if (j?.state === "running") { j.currentLeaseId = l.leaseId; if (l.concurrencyCounted && j.concurrencyKey) this.incConcurrencyKey(j.namespace, j.concurrencyKey); }
    }
    for (const r of this.store.exec<Record<string, any>>(`SELECT * FROM native_watchers`)) {
      const wid = Number(r.watch_conn_id); this.noteConnId(wid);
      const w: WatcherMem = { watchConnId: wid, scopedJobId: String(r.scoped_job_id), rawJobId: String(r.raw_job_id), namespace: String(r.namespace), afterSeq: joinU64(r.after_seq_hi, r.after_seq_lo), deliveredSeq: joinU64(r.delivered_seq_hi, r.delivered_seq_lo), finished: Number(r.finished) === 1 };
      this.watchers.set(wid, w);
      let set = this.watchersByJob.get(w.scopedJobId);
      if (!set) { set = new Set(); this.watchersByJob.set(w.scopedJobId, set); }
      set.add(wid);
    }
    for (const [cid, ws] of this.socketsByConnId) {
      const att = readSocketAttachment(ws);
      if (att?.kind === "attempt" && att.handshakeDone === 1 && att.replay === 1 && att.id) {
        const rec = this.lookupRecordedReceiptSync(att.id, att.namespace);
        if (rec !== null) this.replayStates.set(cid, { leaseId: att.id, namespace: att.namespace, recordedDigest: rec, lastFrameSeq: 0n, curObjIndex: null, curObjMeta: {}, curObjUri: "", curObjBytes: 0, curObjSha: null, nextObjIndex: 0, totalResultBytes: 0n, tooLarge: false, objectHashes: [] });
      }
    }

    const vanishedSessions = [...this.sessions.values()].filter((s) => s.connected && !this.socketsByConnId.has(s.currentConnId));
    const vanishedInvokes: JobMem[] = [];
    let hasOverdue = false;
    for (const jid of this.activeJobs) {
      const j = this.jobs.get(jid);
      if (!j) continue;
      if (j.callerConnId !== null && !this.socketsByConnId.has(j.callerConnId)) vanishedInvokes.push(j);
      if (!hasOverdue && ((j.state === "queued" && ((j.notBeforeMs <= nowMs && this.hasMatchingFreeWorker(j, nowMs)) || (j.queueDeadlineMs !== null && j.queueDeadlineMs <= nowMs) || (j.totalDeadlineMs !== null && j.totalDeadlineMs <= nowMs))) || (j.state === "running" && j.totalDeadlineMs !== null && j.totalDeadlineMs <= nowMs))) hasOverdue = true;
    }
    const vanishedWatchers = [...this.watchers.values()].filter((w) => !this.socketsByConnId.has(w.watchConnId)).map((w) => w.watchConnId);

    const notifyJobs = new Set<string>();
    if (vanishedSessions.length || vanishedInvokes.length || vanishedWatchers.length || hasOverdue) {
      let needsAlarm = false;
      this.store.transactionSync(() => {
        for (const s of vanishedSessions) { this.disconnectSessionInTxn(s.sessionId, s.currentConnId, nowMs); needsAlarm = true; }
        for (const j of vanishedInvokes) { this.cancelJobInTxn(j.scopedJobId, "caller disconnected", nowMs); notifyJobs.add(j.scopedJobId); needsAlarm = true; }
        for (const wid of vanishedWatchers) this.removeWatcherInTxn(wid);
        if (hasOverdue && (this.dispatchInTxn(nowMs, notifyJobs) > 0 || notifyJobs.size > 0)) needsAlarm = true;
      });
      for (const jid of notifyJobs) void this.notifyJobFollowers(jid);
      if (needsAlarm) void this.refreshAlarm(nowMs);
    } else if (this.computeNextAlarmDueMs(nowMs) !== null) void this.syncPlatformAlarmOnWake();

    const evict = this.evictRevokedOrExpiredSessionsSync(nowMs);
    if (evict.evicted > 0) { for (const jid of evict.notifyJobs) void this.notifyJobFollowers(jid); void this.refreshAlarm(nowMs); }
    for (const l of this.leases.values()) {
      if (!l.cancelling && l.inputsViaAttempt && l.attemptConnId !== null && l.inputStage < 4) {
        const ws = this.socketsByConnId.get(l.attemptConnId);
        if (ws?.readyState === WS_READY_STATE_OPEN && ws.bufferedAmount === 0) void this.pumpAttemptInputs(l.leaseId);
      }
    }
  }

  async syncPlatformAlarmOnWake(): Promise<void> {
    try {
      const existing = await this.host.getAlarm();
      if (this.disposed) return;
      const now = this.host.nowMs(), due = this.computeNextAlarmDueMs(now);
      if (due === null || (existing !== null && existing <= due)) { this.armedAlarmMs = existing; return; }
      await this.refreshAlarm(now);
    } catch { /* ignore */ }
  }

  hasMatchingFreeWorker(job: JobMem, _nowMs: number): boolean {
    const set = this.sessionsByInterface.get(job.namespace)?.get(job.interfaceName);
    if (!set) return false;
    for (const sid of set) { const s = this.sessions.get(sid); if (s && sessionFreeSlots(s) > 0) return true; }
    return false;
  }

  // ---------- Entry Points ----------

  async fetch(request: Request): Promise<Response> {
    const nowMs = this.host.nowMs();
    this.store.recordHttpOrAlarmRequest(nowMs);
    const consoleRes = await handleConsoleOrHealthRequest(request, this, nowMs);
    if (consoleRes !== null) return consoleRes;
    const path = new URL(request.url).pathname;
    if (path.startsWith("/ws/v2/")) return await this.handleWebSocketUpgrade(request, path, nowMs);
    if (path.startsWith("/rpc/v2/client/") && request.method.toUpperCase() === "POST") return withCorsHeaders(request, await this.handleUnaryClientRpc(request, path, nowMs), this.host.env);
    return withCorsHeaders(request, new Response("Not Found", { status: 404 }), this.host.env);
  }

  countOpenSocketsByKind() {
    const c = { session: 0, attempt: 0, invoke: 0, watch: 0, pendingHandshake: 0 };
    for (const [cid, ws] of this.socketsByConnId) {
      if (ws.readyState !== WS_READY_STATE_OPEN) { this.socketsByConnId.delete(cid); continue; }
      const att = readSocketAttachment(ws);
      if (!att) continue;
      if (att.handshakeDone === 0) c.pendingHandshake++;
      c[att.kind]++;
    }
    return c;
  }

  async handleWebSocketUpgrade(req: Request, path: string, nowMs: number): Promise<Response> {
    const route = WS_ROUTES[path];
    if (!route) return grpcErrorResponse(GrpcCode.Unimplemented, `unknown websocket endpoint: ${path}`);
    let principal: Principal, selectedProtocol: string | null = null;
    try {
      const r = route.isWorker ? await this.auth.verifyWsWorkerHeaders(req.headers) : await this.auth.verifyWsClientHeaders(req.headers);
      principal = r.principal; selectedProtocol = r.selectedProtocol;
    } catch (err) { return err instanceof GrpcStatusError ? grpcErrorResponse(err) : grpcErrorResponse(GrpcCode.Internal, String(err)); }
    if (req.headers.get("upgrade")?.toLowerCase() !== "websocket") return grpcErrorResponse(GrpcCode.InvalidArgument, "expected WebSocket upgrade");

    const counts = this.countOpenSocketsByKind();
    if (counts.pendingHandshake >= this.config.maxPendingHandshakeSockets) return grpcErrorResponse(GrpcCode.ResourceExhausted, `too many pending WebSocket handshakes (${counts.pendingHandshake})`);
    const caps: Record<SocketKind, [number, string]> = {
      session: [this.config.maxSessionSockets, "worker session"], attempt: [this.config.maxAttemptSockets, "worker attempt"],
      invoke: [this.config.maxInvokeSockets, "client invoke"], watch: [this.config.maxWatchSockets, "client watch"],
    };
    if (counts[route.kind] >= caps[route.kind][0]) return grpcErrorResponse(GrpcCode.ResourceExhausted, `${caps[route.kind][1]} socket cap (${caps[route.kind][0]}) reached`);
    if (route.kind === "invoke") { const s = this.store.checkNewJobAdmission(nowMs, 4096, false); if (s) return grpcErrorResponse(GrpcCode.ResourceExhausted, s); }
    if (route.kind === "watch") { const s = this.store.checkReadAdmission(nowMs); if (s) return grpcErrorResponse(GrpcCode.ResourceExhausted, s); }

    const connId = this.allocateConnId(nowMs), pair = this.host.createWebSocketPair();
    writeSocketAttachment(pair.server, { kind: route.kind, connId, id: "", namespace: principal.namespace, forcedPool: principal.forcedPool, handshakeDone: 0, openedAtMs: nowMs, lastSeenAtMs: nowMs, queued: 0, running: 0, utilization: 0, replay: 0 });
    this.host.acceptWebSocket(pair.server, [route.kind]);
    this.socketsByConnId.set(connId, pair.server);
    if (route.kind === "session" && (principal.jti || principal.exp != null)) this.pendingSessionAuth.set(connId, { jti: principal.jti ?? null, exp: principal.exp ?? null });
    if (route.kind === "invoke") { const th = extractTraceHeaders(req.headers); if (Object.keys(th).length) this.pendingInvokeTraceHeaders.set(connId, th); }
    await this.refreshAlarm(nowMs);
    return pair.toUpgradeResponse(selectedProtocol ? { "Sec-WebSocket-Protocol": selectedProtocol } : undefined);
  }

  noteConnId(connId: number) { if (connId > this.connSeq) this.connSeq = connId; }
  allocateConnId(_nowMs: number): number {
    const id = ++this.connSeq;
    if (id > this.connSeqCeiling) {
      const ceil = id + CONN_SEQ_BLOCK - 1;
      this.store.transactionSync(() => this.store.setMeta("conn_seq", String(ceil)));
      this.connSeqCeiling = ceil;
    }
    return id;
  }

  async handleUnaryClientRpc(req: Request, path: string, nowMs: number): Promise<Response> {
    let principal: Principal;
    try { principal = await this.auth.verifyClientHeaders(req.headers); }
    catch (err) { return err instanceof GrpcStatusError ? grpcErrorResponse(err) : grpcErrorResponse(GrpcCode.Internal, String(err)); }
    const cl = Number(req.headers.get("content-length") ?? "");
    if (Number.isFinite(cl) && cl > HTTP_MAX_BODY_BYTES) return grpcErrorResponse(GrpcCode.ResourceExhausted, `HTTP protobuf body exceeds ${HTTP_MAX_BODY_BYTES} bytes`);
    const raw = new Uint8Array(await req.arrayBuffer());
    if (raw.byteLength > HTTP_MAX_BODY_BYTES) return grpcErrorResponse(GrpcCode.ResourceExhausted, `HTTP protobuf body of ${raw.byteLength} bytes exceeds ${HTTP_MAX_BODY_BYTES} bytes`);

    try {
      if (path === "/rpc/v2/client/submit") {
        const r = pb.decodeSubmitRequest(raw);
        if (r.spec) mergeTraceHeaders(r.spec.metadata, extractTraceHeaders(req.headers));
        return this.protoOkResponse(pb.encodeSubmitResponse(await this.handleSubmitRpc(principal.namespace, r, nowMs)));
      }
      if (path === "/rpc/v2/client/execute") {
        const s = pb.decodeInvokeStart(raw);
        if (s.streamingInput) throw GrpcStatusError.invalidArgument("/rpc/v2/client/execute does not accept streaming_input");
        if (s.spec) mergeTraceHeaders(s.spec.metadata, extractTraceHeaders(req.headers));
        return this.protoOkResponse(pb.encodeExecutionEvent(await this.handleExecuteRpc(principal.namespace, s, req.signal, nowMs)));
      }
      if (path === "/rpc/v2/client/get_job") {
        const shed = this.store.checkReadAdmission(nowMs);
        if (shed) throw GrpcStatusError.resourceExhausted(shed);
        return this.protoOkResponse(pb.encodeJob(await this.handleGetJobRpc(principal.namespace, pb.decodeGetJobRequest(raw), nowMs)));
      }
      if (path === "/rpc/v2/client/cancel") return this.protoOkResponse(pb.encodeJob(await this.handleCancelRpc(principal.namespace, pb.decodeCancelRequest(raw), nowMs)));
      if (path === "/rpc/v2/client/list_jobs") {
        const shed = this.store.checkReadAdmission(nowMs);
        if (shed) throw GrpcStatusError.resourceExhausted(shed);
        return this.protoOkResponse(pb.encodeListJobsResponse(this.handleListJobsRpc(principal.namespace, pb.decodeListJobsRequest(raw), nowMs)));
      }
      return grpcErrorResponse(GrpcCode.Unimplemented, `unknown unary route: ${path}`);
    } catch (err) {
      if (err instanceof pb.ProtoDecodeError) return grpcErrorResponse(GrpcCode.InvalidArgument, `invalid protobuf request: ${err.message}`);
      if (err instanceof GrpcStatusError) return grpcErrorResponse(err);
      return grpcErrorResponse(GrpcCode.Internal, err instanceof Error ? err.message : String(err));
    }
  }

  protoOkResponse(bytes: Uint8Array): Response {
    const buf = bytes.buffer;
    const body = buf instanceof ArrayBuffer && bytes.byteOffset === 0 && bytes.byteLength === buf.byteLength ? buf : (bytes.slice().buffer as ArrayBuffer);
    return new Response(body, { status: 200, headers: { "Content-Type": PROTOBUF_CONTENT_TYPE } });
  }

  onSocketBufferDrain(ws: NativeWebSocket): void {
    this.isolateBudget.refreshSockets();
    const att = readSocketAttachment(ws);
    if (!att || ws.readyState !== WS_READY_STATE_OPEN) return;
    if (att.kind === "attempt" && att.id && att.replay === 0) {
      const l = this.leases.get(att.id);
      if (l && !l.cancelling && l.attemptConnId === att.connId && l.inputsViaAttempt && l.inputStage < 4) void this.pumpAttemptInputs(l.leaseId);
    } else if (att.kind === "invoke" && att.id) {
      const j = this.jobs.get(att.id);
      if (j) { if (j.stalledSinceMs !== null) { j.stalledSinceMs = null; this.syncJobTimerTracking(j); } void this.deliverPrimaryInvokeEvents(j.scopedJobId); }
    } else if (att.kind === "watch" && att.id) void this.deliverWatcherEvents(att.connId);
  }

  async webSocketMessage(ws: NativeWebSocket, message: ArrayBuffer | Uint8Array | string): Promise<void> {
    const nowMs = this.host.nowMs();
    this.store.recordWsInboundMessage(nowMs);
    const att = readSocketAttachment(ws);
    if (!att) { ws.close(1000, ""); return; }
    if (typeof message === "string") { this.sendWsErrorAndClose(ws, GrpcCode.InvalidArgument, "expected binary protobuf frame"); return; }
    const bytes = message instanceof Uint8Array ? message : new Uint8Array(message);
    if (bytes.byteLength > WS_MAX_ENCODED_BYTES) { this.sendWsErrorAndClose(ws, GrpcCode.ResourceExhausted, `WebSocket frame of ${bytes.byteLength} bytes exceeds ${WS_MAX_ENCODED_BYTES} bytes`); return; }

    let decodedControl: pb.WorkerMessage | null = null;
    if (att.kind === "session" && att.handshakeDone === 1) {
      if (bytes.byteLength > this.config.maxControlMessageBytes) { this.sendWsErrorAndClose(ws, GrpcCode.InvalidArgument, `control message of ${bytes.byteLength} bytes exceeds ${this.config.maxControlMessageBytes}`); return; }
      try { decodedControl = pb.decodeWorkerMessage(bytes); }
      catch (err) { this.sendWsErrorAndClose(ws, GrpcCode.InvalidArgument, `invalid protobuf WorkerMessage: ${err instanceof Error ? err.message : String(err)}`); return; }
      if (!decodedControl.msg || decodedControl.msg.case === "heartbeat") {
        this.handleSessionHeartbeatSync(ws, att, decodedControl.msg?.case === "heartbeat" ? decodedControl.msg.value : undefined, nowMs);
        return;
      }
    }

    const prev = this.socketChains.get(att.connId) ?? Promise.resolve();
    const cur = prev.then(async () => {
      if (ws.readyState !== WS_READY_STATE_OPEN) return;
      const fresh = readSocketAttachment(ws);
      if (fresh) await this.dispatchSocketMessage(ws, fresh, bytes, this.host.nowMs(), decodedControl);
    });
    const safe = cur.catch(() => {});
    this.socketChains.set(att.connId, safe);
    try { await cur; } finally { if (this.socketChains.get(att.connId) === safe) this.socketChains.delete(att.connId); }
  }

  async webSocketClose(ws: NativeWebSocket, code: number, _reason: string, _wasClean: boolean): Promise<void> {
    const nowMs = this.host.nowMs();
    this.isolateBudget.releaseSocket(ws);
    const att = readSocketAttachment(ws);
    if (att) { this.socketsByConnId.delete(att.connId); this.replayStates.delete(att.connId); this.pendingInvokeTraceHeaders.delete(att.connId); this.pendingSessionAuth.delete(att.connId); }
    if (code === 1005 && ws.readyState === WS_READY_STATE_OPEN) { try { ws.close(); } catch { /* ignore */ } }
    if (!att || att.handshakeDone === 0 || !att.id) return;

    let needsAlarm = false;
    if (att.kind === "session") {
      const s = this.sessions.get(att.id);
      if (s && s.currentConnId === att.connId && s.connected) { this.store.transactionSync(() => this.disconnectSessionInTxn(s.sessionId, att.connId, nowMs)); needsAlarm = true; }
    } else if (att.kind === "attempt") {
      const l = this.leases.get(att.id);
      if (l && l.attemptConnId === att.connId) {
        l.attemptConnId = null;
        this.store.transactionSync(() => this.store.exec(`UPDATE native_active_leases SET attempt_conn_id = NULL WHERE lease_id = ? AND attempt_conn_id = ?`, l.leaseId, att.connId));
      }
    } else if (att.kind === "invoke") {
      const j = this.jobs.get(att.id);
      if (j && j.callerConnId === att.connId && !isTerminalState(j.state)) {
        this.store.transactionSync(() => { this.cancelJobInTxn(j.scopedJobId, "caller disconnected", nowMs); this.dispatchInTxn(nowMs); });
        needsAlarm = true;
      }
    } else if (att.kind === "watch" && this.watchers.has(att.connId)) this.store.transactionSync(() => this.removeWatcherInTxn(att.connId));
    if (needsAlarm) await this.refreshAlarm(nowMs);
  }

  // ---------- Revocations, Alarms & Timers ----------

  credentialInvalidReason(jti: string | null, exp: number | null, nowMs: number): string | null {
    if (jti !== null && this.auth.isJtiRevoked(jti)) return "worker token revoked";
    return exp !== null && Math.floor(nowMs / 1000) >= exp ? "worker token expired" : null;
  }

  private fenceAttemptSocket(attemptConnId: number | null, reason: string): void {
    if (attemptConnId === null) return;
    const aws = this.socketsByConnId.get(attemptConnId);
    this.socketsByConnId.delete(attemptConnId);
    if (aws?.readyState === WS_READY_STATE_OPEN) {
      try { this.sendWsRawSync(aws, pb.encodeAttemptDownWsFrame({ msg: { case: "finished", value: { status: pb.AttemptFinishedStatus.FENCED, reason } } })); aws.close(1000, ""); } catch { /* ignore */ }
    }
  }

  evictRevokedOrExpiredSessionsSync(nowMs: number): { evicted: number; notifyJobs: Set<string> } {
    const notifyJobs = new Set<string>();
    const victims: Array<{ session: SessionMem; reason: string }> = [];
    for (const s of this.sessions.values()) { const r = this.credentialInvalidReason(s.tokenJti, s.tokenExp, nowMs); if (r) victims.push({ session: s, reason: r }); }
    let evictedPending = 0;
    for (const [cid, info] of [...this.pendingSessionAuth.entries()]) {
      const r = this.credentialInvalidReason(info.jti, info.exp, nowMs);
      if (!r) continue;
      this.pendingSessionAuth.delete(cid);
      const ws = this.socketsByConnId.get(cid); this.socketsByConnId.delete(cid);
      if (ws?.readyState === WS_READY_STATE_OPEN) this.sendWsErrorAndClose(ws, GrpcCode.Unauthenticated, r);
      evictedPending++;
    }
    if (!victims.length) return { evicted: evictedPending, notifyJobs };

    const toClose: Array<{ ws: NativeWebSocket; reason: string }> = [];
    this.store.transactionSync(() => {
      for (const { session, reason } of victims) {
        if (!this.sessions.has(session.sessionId)) continue;
        const sws = session.connected ? this.socketsByConnId.get(session.currentConnId) : undefined;
        if (session.connected) this.socketsByConnId.delete(session.currentConnId);
        for (const lid of [...session.activeLeases]) {
          const l = this.leases.get(lid);
          if (sws?.readyState === WS_READY_STATE_OPEN) { try { this.sendWsRawSync(sws, pb.encodeServerMessageWsFrame({ msg: { case: "fence", value: { leaseId: lid, reason } } })); } catch { /* ignore */ } }
          this.fenceAttemptSocket(l?.attemptConnId ?? null, reason);
          const aff = this.leaseLostInTxn(lid, nowMs);
          if (aff) notifyJobs.add(aff);
        }
        this.removeSessionInTxn(session.sessionId);
        if (sws?.readyState === WS_READY_STATE_OPEN) toClose.push({ ws: sws, reason });
      }
      this.dispatchInTxn(nowMs, notifyJobs);
    });
    for (const item of toClose) this.sendWsErrorAndClose(item.ws, GrpcCode.Unauthenticated, item.reason);
    return { evicted: evictedPending + victims.length, notifyJobs };
  }

  async alarm(): Promise<void> {
    const nowMs = this.host.nowMs();
    this.armedAlarmMs = null;
    this.store.recordHttpOrAlarmRequest(nowMs);
    this.isolateBudget.refreshSockets();

    if (this.auth.hasRevocationPolling() && ([...this.sessions.values()].some((s) => s.tokenJti !== null) || [...this.pendingSessionAuth.values()].some((a) => a.jti !== null))) {
      await this.auth.maybeSyncRevocations(nowMs);
    }
    const evicted = this.evictRevokedOrExpiredSessionsSync(nowMs);

    const silent: Array<{ sessionId: string; connId: number; ws: NativeWebSocket }> = [];
    const expiredHs: Array<{ ws: NativeWebSocket; kind: SocketKind; connId: number }> = [];
    for (const [cid, ws] of this.socketsByConnId) {
      if (ws.readyState !== WS_READY_STATE_OPEN) { this.socketsByConnId.delete(cid); continue; }
      const att = readSocketAttachment(ws);
      if (!att) continue;
      if (att.handshakeDone === 0) { if (nowMs - att.openedAtMs >= this.config.heartbeatTimeoutMs) expiredHs.push({ ws, kind: att.kind, connId: cid }); }
      else if (att.kind === "session") {
        const s = this.sessions.get(att.id);
        if (s && s.connected && s.currentConnId === cid) {
          s.lastSeenMs = Math.max(s.lastSeenMs, att.lastSeenAtMs); s.queued = att.queued; s.running = att.running; s.utilization = att.utilization;
          if (nowMs - s.lastSeenMs >= this.config.heartbeatTimeoutMs) silent.push({ sessionId: s.sessionId, connId: cid, ws });
        }
      }
    }
    for (const h of expiredHs) {
      this.socketsByConnId.delete(h.connId); this.pendingInvokeTraceHeaders.delete(h.connId); this.pendingSessionAuth.delete(h.connId);
      this.sendWsErrorAndClose(h.ws, GrpcCode.DeadlineExceeded, HANDSHAKE_TIMEOUT_MSG[h.kind]);
    }
    for (const s of silent) { this.socketsByConnId.delete(s.connId); try { s.ws.close(1000, "heartbeat timeout"); } catch { /* ignore */ } }

    const notifyJobs = new Set<string>(evicted.notifyJobs);
    this.store.transactionSync(() => {
      for (const s of silent) this.disconnectSessionInTxn(s.sessionId, s.connId, nowMs);
      for (const s of [...this.sessions.values()]) {
        if (!s.connected && s.graceDeadlineMs !== null && s.graceDeadlineMs <= nowMs) {
          for (const jid of this.expireDisconnectedSessionInTxn(s.sessionId, s.currentConnId, nowMs)) notifyJobs.add(jid);
        }
      }
      for (const l of [...this.leases.values()]) {
        if (l.cancelling && l.cancelDeadlineMs !== null && l.cancelDeadlineMs <= nowMs) {
          this.releaseLeaseInTxn(l.leaseId, nowMs);
          this.sendControlMessageToSession(l.sessionId, { msg: { case: "fence", value: { leaseId: l.leaseId, reason: "cancel_not_acknowledged" } } }, nowMs);
        }
      }
      let handled = 0;
      for (const jid of [...this.activeJobs]) {
        if (handled >= 128) break;
        const j = this.jobs.get(jid);
        if (!j || isTerminalState(j.state)) continue;
        if (j.totalDeadlineMs !== null && j.totalDeadlineMs <= nowMs) {
          this.failJobInTxn(j.scopedJobId, RUNTIME_CODES.TOTAL_TIMEOUT, "job exceeded its total timeout", nowMs);
          notifyJobs.add(j.scopedJobId); handled++; continue;
        }
        if (j.state === "queued" && j.queueDeadlineMs !== null && j.queueDeadlineMs <= nowMs) {
          this.failJobInTxn(j.scopedJobId, RUNTIME_CODES.QUEUE_TIMEOUT, "no worker took the job within its queue timeout", nowMs);
          notifyJobs.add(j.scopedJobId); handled++; continue;
        }
        if (j.state === "running" && j.currentLeaseId) {
          const l = this.leases.get(j.currentLeaseId);
          if (l && !l.cancelling && l.executionDeadlineMs !== null && l.executionDeadlineMs <= nowMs) {
            this.endAttemptWithErrorInTxn(j.scopedJobId, { code: RUNTIME_CODES.EXECUTION_TIMEOUT, message: "attempt exceeded its execution timeout", retryable: true }, { mode: "cancel", reason: RUNTIME_CODES.EXECUTION_TIMEOUT }, null, nowMs);
            notifyJobs.add(j.scopedJobId); handled++; continue;
          }
          if (j.stalledSinceMs !== null && nowMs - j.stalledSinceMs >= this.config.consumerStallTimeoutMs) {
            this.failJobInTxn(j.scopedJobId, RUNTIME_CODES.CONSUMER_STALLED, `consumer did not read output for ${Math.floor(this.config.consumerStallTimeoutMs / 1000)}s`, nowMs);
            notifyJobs.add(j.scopedJobId); handled++;
          }
        }
      }
      this.store.exec(`DELETE FROM native_receipts WHERE created_at_ms <= ?`, nowMs - this.config.receiptRetentionMs);
      this.purgeExpiredTerminalJobsInTxn(nowMs, 64);
      this.dispatchInTxn(nowMs, notifyJobs);
    });

    await this.store.sweepR2Gc(nowMs, 32);
    for (const jid of notifyJobs) await this.notifyJobFollowers(jid);
    await this.refreshAlarm(nowMs);
  }

  private considerJobDeadlines(j: JobMem, nowMs: number, consider: (t: number | null | undefined) => void, includeLease: boolean): void {
    consider(j.totalDeadlineMs);
    if (j.state === "queued") {
      consider(j.queueDeadlineMs);
      if (j.notBeforeMs > nowMs) consider(j.notBeforeMs);
      if (j.spilloverAtMs !== null && j.spilloverAtMs > nowMs) consider(j.spilloverAtMs);
      for (const t of this.config.interfaces[j.interfaceName]?.poolTiers ?? []) {
        const u = j.queuedSinceMs + t.spilloverAfterMs;
        if (t.spilloverAfterMs > 0 && u > nowMs) consider(u);
      }
    } else if (j.state === "running") {
      if (j.stalledSinceMs !== null) consider(j.stalledSinceMs + this.config.consumerStallTimeoutMs);
      if (includeLease && j.currentLeaseId) { const l = this.leases.get(j.currentLeaseId); if (l && !l.cancelling) consider(l.executionDeadlineMs); }
    }
  }

  computeNextAlarmDueMs(nowMs: number): number | null {
    let biz: number | null = null, maint: number | null = null;
    const b = this.config.maintenanceBucketMs;
    const addBiz = (t: number | null | undefined) => { if (t != null) { const c = Math.max(nowMs, t); if (biz === null || c < biz) biz = c; } };
    const addMaint = (t: number) => { const bk = Math.ceil(Math.max(nowMs + 1, t) / b) * b; if (maint === null || bk < maint) maint = bk; };

    for (const ws of this.socketsByConnId.values()) {
      if (ws.readyState !== WS_READY_STATE_OPEN) continue;
      const att = readSocketAttachment(ws);
      if (att?.handshakeDone === 0) addBiz(att.openedAtMs + this.config.heartbeatTimeoutMs);
    }
    let hasSigned = false;
    for (const s of this.sessions.values()) {
      if (s.tokenExp !== null) addBiz(s.tokenExp * 1000);
      if (s.connected) {
        if (s.cooldownUntilMs > nowMs) addBiz(s.cooldownUntilMs);
        if (s.tokenJti !== null) hasSigned = true;
        const ws = this.socketsByConnId.get(s.currentConnId), att = ws?.readyState === WS_READY_STATE_OPEN ? readSocketAttachment(ws) : null;
        const seen = att?.kind === "session" && att.connId === s.currentConnId ? Math.max(s.lastSeenMs, att.lastSeenAtMs) : s.lastSeenMs;
        const to = seen + this.config.heartbeatTimeoutMs;
        if (this.config.heartbeatTimeoutMs < b) addBiz(to); else addMaint(to);
      } else addBiz(s.graceDeadlineMs);
    }
    for (const l of this.leases.values()) addBiz(l.cancelling ? l.cancelDeadlineMs : l.executionDeadlineMs);
    for (const jid of this.timedActiveJobs) { const j = this.jobs.get(jid); if (j) this.considerJobDeadlines(j, nowMs, addBiz, false); }
    if (hasSigned && this.auth.hasRevocationPolling()) {
      const iv = this.auth.revocationPollIntervalMs();
      if (iv < b) addBiz(nowMs + iv); else addMaint(nowMs + iv);
    }
    const r2Due = this.store.nextR2GcDueMs();
    if (r2Due !== null) addMaint(r2Due);
    if (maint === null && this.terminalJobsOrder.size > 0) {
      this.ensureTerminalOrderSorted();
      for (const jid of this.terminalJobsOrder) { const j = this.jobs.get(jid); if (j) { addMaint(j.updatedAtMs + this.config.terminalRetentionMs); break; } }
    }
    return biz !== null && maint !== null ? Math.min(biz, maint) : (biz ?? maint);
  }

  syncJobTimerTracking(j: JobMem): void {
    const has = (j.state === "queued" && (j.totalDeadlineMs !== null || j.queueDeadlineMs !== null || j.notBeforeMs > 0 || j.spilloverAtMs !== null || (this.config.interfaces[j.interfaceName]?.poolTiers.length ?? 0) > 0)) ||
      (j.state === "running" && (j.totalDeadlineMs !== null || j.stalledSinceMs !== null));
    if (has) this.timedActiveJobs.add(j.scopedJobId); else this.timedActiveJobs.delete(j.scopedJobId);
  }

  async refreshAlarmForAddedJob(job: JobMem | null, nowMs: number): Promise<void> {
    if (job && this.armedAlarmMs !== null && this.armedAlarmMs > nowMs) {
      let due: number | null = null;
      this.considerJobDeadlines(job, nowMs, (t) => { if (t != null) { const c = Math.max(nowMs, t); if (due === null || c < due) due = c; } }, true);
      if (due === null || due >= this.armedAlarmMs) return;
      this.armedAlarmMs = due; this.store.recordAlarmSet(nowMs);
      try { await this.host.setAlarm(due); } catch { this.armedAlarmMs = null; }
      return;
    }
    await this.refreshAlarm(nowMs);
  }

  async refreshAlarm(nowMs: number): Promise<void> {
    const due = this.computeNextAlarmDueMs(nowMs);
    if (due === null || (this.armedAlarmMs !== null && this.armedAlarmMs <= due && this.armedAlarmMs > nowMs)) return;
    this.armedAlarmMs = due; this.store.recordAlarmSet(nowMs);
    try { await this.host.setAlarm(due); } catch { this.armedAlarmMs = null; }
  }

  async dispatchSocketMessage(ws: NativeWebSocket, att: SocketAttachment, bytes: Uint8Array, nowMs: number, decoded: pb.WorkerMessage | null = null): Promise<void> {
    try {
      if (att.kind === "session") await this.handleSessionSocketMessage(ws, att, bytes, nowMs, decoded);
      else if (att.kind === "attempt") await this.handleAttemptSocketMessage(ws, att, bytes, nowMs);
      else if (att.kind === "invoke") await this.handleInvokeSocketMessage(ws, att, bytes, nowMs);
      else await this.handleWatchSocketMessage(ws, att, bytes, nowMs);
    } catch (err) {
      if (err instanceof pb.ProtoDecodeError) this.sendWsErrorAndClose(ws, GrpcCode.InvalidArgument, `invalid protobuf frame: ${err.message}`);
      else if (err instanceof GrpcStatusError) this.sendWsErrorAndClose(ws, err.code, err.message);
      else this.sendWsErrorAndClose(ws, GrpcCode.Internal, err instanceof Error ? err.message : String(err));
    }
  }

  // ---------- Worker Control Session ----------

  handleSessionHeartbeatSync(ws: NativeWebSocket, att: SocketAttachment, hb: pb.Heartbeat | undefined, nowMs: number): void {
    const s = this.sessions.get(att.id);
    if (!s || !s.connected || s.currentConnId !== att.connId) return;
    if (this.credentialInvalidReason(s.tokenJti, s.tokenExp, nowMs) !== null) {
      const { notifyJobs } = this.evictRevokedOrExpiredSessionsSync(nowMs);
      for (const jid of notifyJobs) void this.notifyJobFollowers(jid);
      void this.refreshAlarm(nowMs); return;
    }
    s.lastSeenMs = nowMs;
    if (hb?.load) {
      s.queued = hb.load.queued; s.running = hb.load.running;
      s.utilization = Number.isFinite(hb.load.utilization) ? Math.min(1, Math.max(0, hb.load.utilization)) : 0;
      const b = boundCustomLoad(hb.load.custom); s.customLoad = b.custom; this.droppedCustomLoadEntries += b.dropped;
    }
    writeSocketAttachment(ws, { ...att, lastSeenAtMs: nowMs, queued: s.queued, running: s.running, utilization: s.utilization });
  }

  async handleSessionSocketMessage(ws: NativeWebSocket, att: SocketAttachment, bytes: Uint8Array, nowMs: number, predecoded: pb.WorkerMessage | null = null): Promise<void> {
    if (bytes.byteLength > this.config.maxControlMessageBytes) throw GrpcStatusError.invalidArgument(`control message of ${bytes.byteLength} bytes exceeds ${this.config.maxControlMessageBytes}`);
    const decoded = predecoded ?? pb.decodeWorkerMessage(bytes);
    if (att.handshakeDone === 0) {
      if (decoded.msg?.case !== "hello") throw GrpcStatusError.invalidArgument("a session must start with Hello");
      await this.handleSessionHello(ws, att, decoded.msg.value, nowMs); return;
    }
    if (!decoded.msg) return;
    if (decoded.msg.case === "hello") throw GrpcStatusError.invalidArgument("Hello may only open a session");
    if (decoded.msg.case === "heartbeat") { this.handleSessionHeartbeatSync(ws, att, decoded.msg.value, nowMs); return; }

    const s = this.sessions.get(att.id);
    if (!s || !s.connected || s.currentConnId !== att.connId) return;
    if (this.credentialInvalidReason(s.tokenJti, s.tokenExp, nowMs) !== null) {
      const { notifyJobs } = this.evictRevokedOrExpiredSessionsSync(nowMs);
      for (const jid of notifyJobs) await this.notifyJobFollowers(jid);
      await this.refreshAlarm(nowMs); return;
    }
    s.lastSeenMs = nowMs;
    writeSocketAttachment(ws, { ...att, lastSeenAtMs: nowMs });

    const notifyJobs = new Set<string>(), msg = decoded.msg;
    this.store.transactionSync(() => {
      let mayFree = false;
      if (msg.case === "credit") { s.reportedFree = msg.value.freeSlots; s.assignedSinceReport = 0; this.persistSessionCreditInTxn(s); mayFree = true; }
      else if (msg.case === "draining") {
        s.draining = true; this.persistSessionRowInTxn(s);
        if (msg.value.preempting) {
          for (const lid of [...s.activeLeases]) {
            const l = this.leases.get(lid), j = l && !l.cancelling && !l.exposed ? this.jobs.get(l.scopedJobId) : undefined;
            if (j?.state === "running" && j.currentLeaseId === lid) {
              this.endAttemptWithErrorInTxn(j.scopedJobId, { code: RUNTIME_CODES.WORKER_PREEMPTED, message: "worker preempted while draining", retryable: true }, { mode: "cancel", reason: RUNTIME_CODES.WORKER_PREEMPTED }, null, nowMs);
              notifyJobs.add(j.scopedJobId); mayFree = true;
            }
          }
        }
      } else if (msg.case === "cancelAck") {
        const l = this.leases.get(msg.value.leaseId);
        if (l && l.sessionId === s.sessionId && l.cancelling) { this.releaseLeaseInTxn(l.leaseId, nowMs); mayFree = true; }
      } else if (msg.case === "assignReply") {
        const l = this.leases.get(msg.value.leaseId), j = l && l.sessionId === s.sessionId && !l.cancelling ? this.jobs.get(l.scopedJobId) : undefined;
        if (l && j?.state === "running" && j.currentLeaseId === l.leaseId) {
          if (msg.value.accepted) { if (!l.accepted) { l.accepted = true; this.store.exec(`UPDATE native_active_leases SET accepted = 1 WHERE lease_id = ?`, l.leaseId); } }
          else {
            j.rejectedSessions.add(s.sessionId);
            this.endAttemptWithErrorInTxn(j.scopedJobId, { code: RUNTIME_CODES.WORKER_REJECTED, message: msg.value.rejectReason || "worker rejected the assignment", retryable: true }, { mode: "release" }, null, nowMs);
            notifyJobs.add(j.scopedJobId); mayFree = true;
          }
        }
      }
      if (mayFree) this.dispatchInTxn(nowMs, notifyJobs);
    });
    for (const jid of notifyJobs) await this.notifyJobFollowers(jid);
    await this.refreshAlarm(nowMs);
  }

  async handleSessionHello(ws: NativeWebSocket, att: SocketAttachment, hello: pb.Hello, nowMs: number): Promise<void> {
    const authInfo = this.pendingSessionAuth.get(att.connId) ?? null;
    this.pendingSessionAuth.delete(att.connId);
    const bad = this.credentialInvalidReason(authInfo?.jti ?? null, authInfo?.exp ?? null, nowMs);
    if (bad) throw GrpcStatusError.unauthenticated(bad);
    if (!hello.interfaces.length) throw GrpcStatusError.invalidArgument("Hello.interfaces is required");
    if (hello.interfaces.length > MAX_OBJECTS || !hello.interfaces.every(isValidInterfaceName)) throw GrpcStatusError.invalidArgument(`Hello.interfaces entries must be 1..=${MAX_INTERFACE_BYTES} bytes (no ASCII whitespace or control characters) and at most ${MAX_OBJECTS} interfaces`);
    if (utf8ByteLen(hello.workerId) > MAX_IDENTIFIER_BYTES || utf8ByteLen(hello.resumeSessionId) > MAX_IDENTIFIER_BYTES || utf8ByteLen(hello.pool) > MAX_IDENTIFIER_BYTES) throw GrpcStatusError.invalidArgument(`Hello identifiers must be at most ${MAX_IDENTIFIER_BYTES} bytes`);
    if (hello.heldLeaseIds.length > MAX_OBJECTS) throw GrpcStatusError.invalidArgument("too many held leases");
    if (hello.maxConcurrency > 65_536) throw GrpcStatusError.invalidArgument("Hello.max_concurrency must be at most 65536");
    const capEntries = Object.entries(hello.totalCapacity);
    if (capEntries.length > MAX_OBJECTS) throw GrpcStatusError.invalidArgument(`Hello.total_capacity may contain at most ${MAX_OBJECTS} entries`);
    let capKeyBytes = 0;
    for (const [k, v] of capEntries) {
      const kb = utf8ByteLen(k);
      if (!kb || kb > MAX_IDENTIFIER_BYTES) throw GrpcStatusError.invalidArgument(`Hello.total_capacity keys must be 1..=${MAX_IDENTIFIER_BYTES} bytes`);
      if (typeof v === "bigint" ? v < 0n : (typeof v !== "number" || !Number.isFinite(v) || v < 0)) throw GrpcStatusError.invalidArgument("Hello.total_capacity values cannot be negative");
      capKeyBytes += kb;
    }
    if (metadataByteLen(hello.attributes) + metadataByteLen(hello.metadata) + hello.interfaces.reduce((a, i) => a + utf8ByteLen(i), 0) + capKeyBytes > MAX_METADATA_BYTES) {
      throw GrpcStatusError.invalidArgument(`worker attributes and metadata exceed ${MAX_METADATA_BYTES} bytes`);
    }

    const workerId = hello.workerId.trim() || crypto.randomUUID(), interfaces = [...new Set(hello.interfaces)].sort();
    const maxConcurrency = Math.max(1, hello.maxConcurrency), namespace = att.namespace, pool = att.forcedPool ?? hello.pool;
    const existing = hello.resumeSessionId ? this.sessions.get(hello.resumeSessionId) : undefined;
    const isResume = Boolean(existing && existing.workerId === workerId && existing.namespace === namespace);
    if (!isResume && this.sessions.size >= this.config.maxSessionSockets) throw GrpcStatusError.resourceExhausted("worker session limit reached");

    const sessionId = isResume ? existing!.sessionId : crypto.randomUUID();
    const oldConn = isResume && existing!.connected && existing!.currentConnId !== att.connId ? existing!.currentConnId : null;
    const resumedLeaseIds: string[] = [], fencedLeaseIds: string[] = [], notifyJobs = new Set<string>();
    writeSocketAttachment(ws, { ...att, id: sessionId, handshakeDone: 1, lastSeenAtMs: nowMs });

    this.store.transactionSync(() => {
      let s: SessionMem;
      if (isResume && existing) {
        this.unindexSessionInMemory(existing); s = existing;
        Object.assign(s, { pool, forcedPool: att.forcedPool, interfaces, attributes: { ...hello.attributes }, metadata: { ...hello.metadata }, totalCapacity: { ...hello.totalCapacity }, maxConcurrency, reportedFree: maxConcurrency, assignedSinceReport: 0, draining: false, connected: true, currentConnId: att.connId, graceDeadlineMs: null, lastSeenMs: nowMs, tokenJti: authInfo?.jti ?? null, tokenExp: authInfo?.exp ?? null });
      } else {
        s = { sessionId, workerId, namespace, pool, forcedPool: att.forcedPool, interfaces, attributes: { ...hello.attributes }, metadata: { ...hello.metadata }, totalCapacity: { ...hello.totalCapacity }, reservedCapacity: {}, activeLeases: new Set(), maxConcurrency, reportedFree: maxConcurrency, assignedSinceReport: 0, draining: false, connected: true, currentConnId: att.connId, connectedAtMs: nowMs, lastSeenMs: nowMs, graceDeadlineMs: null, consecutiveFailures: 0, cooldownUntilMs: 0, queued: 0, running: 0, utilization: 0, customLoad: {}, tokenJti: authInfo?.jti ?? null, tokenExp: authInfo?.exp ?? null };
        this.sessions.set(sessionId, s);
      }
      this.indexSessionInMemory(s);
      const heldSet = new Set(hello.heldLeaseIds);
      for (const lid of heldSet) {
        const l = this.leases.get(lid), owner = l ? this.sessions.get(l.sessionId) : undefined;
        if (!l || l.cancelling || l.generation !== this.generation || !owner || owner.workerId !== workerId || owner.namespace !== namespace) { fencedLeaseIds.push(lid); continue; }
        if (l.sessionId !== sessionId) {
          this.detachLeaseFromSessionMem(owner, lid, l.reservedCapacity); this.persistSessionRowInTxn(owner);
          l.sessionId = sessionId; this.attachLeaseToSessionMem(s, lid, l.reservedCapacity);
          this.store.exec(`UPDATE native_active_leases SET session_id = ? WHERE lease_id = ?`, sessionId, lid);
        }
        resumedLeaseIds.push(lid);
      }
      for (const lid of [...s.activeLeases]) if (!heldSet.has(lid)) { const jid = this.leaseLostInTxn(lid, nowMs); if (jid) notifyJobs.add(jid); }
      this.persistSessionRowInTxn(s);
    });

    if (oldConn !== null) {
      const oldWs = this.socketsByConnId.get(oldConn); this.socketsByConnId.delete(oldConn);
      if (oldWs?.readyState === WS_READY_STATE_OPEN) { try { oldWs.close(1000, "session replaced"); } catch { /* ignore */ } }
    }
    this.sendWsRawSync(ws, pb.encodeServerMessageWsFrame({ msg: { case: "welcome", value: { sessionId, generation: this.generation, heartbeatIntervalMs: this.config.heartbeatIntervalMs, heartbeatTimeoutMs: this.config.heartbeatTimeoutMs, limits: { maxControlMessageBytes: this.config.maxControlMessageBytes, maxChunkBytes: this.config.maxChunkBytes, attemptWindowBytes: this.config.attemptWindowBytes, assignInlineLimit: this.config.assignInlineLimit }, resumedLeaseIds } } }));
    for (const fid of fencedLeaseIds) this.sendWsRawSync(ws, pb.encodeServerMessageWsFrame({ msg: { case: "fence", value: { leaseId: fid, reason: "lease is not held by this worker in the current generation" } } }));
    this.store.transactionSync(() => this.dispatchInTxn(nowMs, notifyJobs));
    for (const jid of notifyJobs) await this.notifyJobFollowers(jid);
    await this.refreshAlarm(nowMs);
  }

  specUsesMultiChunkOrR2(inputs: readonly StoredObject[], params: Uint8Array, streamingInput: boolean): boolean {
    if (streamingInput || params.byteLength > this.config.maxChunkBytes) return true;
    let sum = params.byteLength;
    for (const o of inputs) if (o.kind === "inline" && o.data) { if (o.data.byteLength > this.config.maxChunkBytes) return true; sum += o.data.byteLength; }
    return sum > BUNDLE_INLINE_MAX_BYTES;
  }

  // ---------- Scheduling & Dispatch ----------

  dispatchPairInTxn(namespace: string, iface: string, nowMs: number, notifyJobs?: Set<string>): number {
    const queue = this.queues.get(namespace)?.get(iface);
    const ifaceSessions = this.sessionsByInterface.get(namespace)?.get(iface);
    if (!queue?.totalLen || !ifaceSessions?.size) return 0;
    const candidates = [...ifaceSessions].filter((sid) => { const s = this.sessions.get(sid); return Boolean(s && sessionFreeSlots(s) > 0); });
    if (!candidates.length) return 0;

    const policy = this.config.interfaces[iface];
    const entries = queue.totalLen <= DISPATCH_SCAN ? queue.collectCandidates(DISPATCH_SCAN) : queue.collectAllOrdered();
    let count = 0;
    for (const entry of entries) {
      if (!candidates.length) break;
      const j = this.jobs.get(entry.scopedJobId);
      if (!j || j.state !== "queued") continue;
      if (j.totalDeadlineMs !== null && j.totalDeadlineMs <= nowMs) { this.failJobInTxn(j.scopedJobId, RUNTIME_CODES.TOTAL_TIMEOUT, "job exceeded its total timeout", nowMs); notifyJobs?.add(j.scopedJobId); continue; }
      if (j.queueDeadlineMs !== null && j.queueDeadlineMs <= nowMs) { this.failJobInTxn(j.scopedJobId, RUNTIME_CODES.QUEUE_TIMEOUT, "no worker took the job within its queue timeout", nowMs); notifyJobs?.add(j.scopedJobId); continue; }
      if (j.notBeforeMs > nowMs) continue;
      if (j.concurrencyKey && this.getConcurrencyKeyCount(namespace, j.concurrencyKey) >= (policy?.maxInFlightPerKey ?? this.config.defaultMaxInFlightPerKey ?? 1)) continue;
      const picked = pickSessionForJob(this, j, policy, candidates, nowMs);
      if (!picked) continue;
      this.beginAttemptInTxn(j, picked, nowMs);
      queue.rotateKeyToBack(j.priority, j.fairnessKey);
      notifyJobs?.add(j.scopedJobId); count++;
      const ps = this.sessions.get(picked);
      if (!ps || sessionFreeSlots(ps) === 0) { const ci = candidates.indexOf(picked); if (ci >= 0) candidates.splice(ci, 1); }
    }
    return count;
  }

  dispatchInTxn(nowMs: number, notifyJobs?: Set<string>): number {
    if (!this.activeJobs.size || !this.sessions.size) return 0;
    let count = 0;
    for (const [ns, map] of this.queues) for (const [iface, q] of map) if (q.totalLen > 0) count += this.dispatchPairInTxn(ns, iface, nowMs, notifyJobs);
    return count;
  }

  beginAttemptInTxn(job: JobMem, sessionId: string, nowMs: number): void {
    const cached = job.inlineAssign;
    this.dequeueJobInMemory(job);
    const s = this.sessions.get(sessionId)!, leaseId = crypto.randomUUID(), attemptId = crypto.randomUUID(), attemptNumber = job.attemptCount + 1;
    let inlineInputs: pb.ProtoObjectInput[] = [], inlineParams: Uint8Array = EMPTY_BYTES;
    let inputsViaAttempt = job.streamingInput || job.totalInputBytes > this.config.assignInlineLimit;
    if (!inputsViaAttempt && (job.spec.input_count > 0 || job.spec.params_len > 0)) {
      const dec = cached ?? decodeInlineAssignBundle(this.store.exec<{ manifest: string; pack_blob: Uint8Array | null }>(`SELECT seq, manifest, pack_blob FROM native_object_bundles WHERE scoped_job_id = ? AND role = 'static_in' ORDER BY seq ASC`, job.scopedJobId));
      if (!dec || dec.bytes > this.config.assignInlineLimit) inputsViaAttempt = true;
      else { inlineInputs = dec.inputs; inlineParams = dec.params; }
    }
    const execDeadlineMs = job.spec.policy.execution_timeout_ms !== null ? nowMs + job.spec.policy.execution_timeout_ms : null;
    this.attachLeaseToSessionMem(s, leaseId, job.spec.demand.required_capacity);
    s.assignedSinceReport++; this.persistSessionLeasesInTxn(s);
    const conc = job.concurrencyKey.length > 0;
    if (conc) this.incConcurrencyKey(job.namespace, job.concurrencyKey);

    const lease: LeaseMem = {
      leaseId, scopedJobId: job.scopedJobId, rawJobId: job.rawJobId, namespace: job.namespace, attemptId, attemptNumber,
      sessionId: s.sessionId, workerId: s.workerId, generation: this.generation, reservedCapacity: { ...job.spec.demand.required_capacity },
      startedAtMs: nowMs, executionDeadlineMs: execDeadlineMs, inputsViaAttempt, accepted: false, cancelling: false, cancelDeadlineMs: null,
      attemptConnId: null, lastFrameSeq: 0n, exposed: false, concurrencyCounted: conc, inputStage: inputsViaAttempt ? 0 : 4,
      inputItemIdx: 0, inputByteOff: 0, inputSeq: 0n, curObjIndex: null, curObjMeta: {}, curObjUri: "", curObjBytes: 0,
      nextObjIndex: 0, tailBytes: 0, tailNextChunkSeq: 0, nextSegIndex: 0, totalResultBytes: 0, ackedResultBytes: 0,
      resultTooLarge: false, completedObjs: [], inlineResultBlob: EMPTY_BYTES,
    };
    this.leases.set(leaseId, lease); this.insertLeaseRowInTxn(lease);
    Object.assign(job, { state: "running", attemptCount: attemptNumber, currentLeaseId: leaseId, lastAttemptId: attemptId, lastWorkerId: s.workerId, updatedAtMs: nowMs });
    this.syncJobTimerTracking(job);
    this.appendJobEventInTxn(job, attemptId, "assigned", { workerId: s.workerId, attemptNumber }, null, EVENT_OVERHEAD_BYTES, nowMs);
    const ls = splitU64(job.lastSequence);
    this.store.exec(`UPDATE native_jobs SET state='running', attempt_count=?, updated_at_ms=?, last_attempt_id=?, last_worker_id=?, last_seq_hi=?, last_seq_lo=?, event_log_count=?, event_log_bytes=? WHERE scoped_job_id=?`,
      job.attemptCount, nowMs, attemptId, s.workerId, ls.hi, ls.lo, job.eventLogCount, job.eventLogBytes, job.scopedJobId);
    this.committedBatches++; this.committedOps++;
    this.sendControlMessageToSession(s.sessionId, { msg: { case: "assign", value: { leaseId, attemptId, jobId: job.rawJobId, attemptNumber, generation: this.generation, interface: job.interfaceName, params: inputsViaAttempt ? EMPTY_BYTES : inlineParams, reservedCapacity: job.spec.demand.required_capacity, metadata: job.spec.metadata, inlineInputs: inputsViaAttempt ? [] : inlineInputs, inputsViaAttempt, streamingInput: job.streamingInput, executionDeadlineMs: execDeadlineMs !== null ? BigInt(execDeadlineMs) : 0n, totalDeadlineMs: job.totalDeadlineMs !== null ? BigInt(job.totalDeadlineMs) : 0n } } }, nowMs);
  }

  // ---------- Retry, Failure, Cancel & Reset ----------

  endAttemptWithErrorInTxn(scopedJobId: string, error: StoredErrorInfo, leaseEnd: { mode: "release" } | { mode: "cancel"; reason: string }, receipt: { leaseId: string; digest: string } | null, nowMs: number): boolean {
    const job = this.jobs.get(scopedJobId);
    const lease = job?.currentLeaseId ? this.leases.get(job.currentLeaseId) : undefined;
    if (!job || !lease) { if (job) job.currentLeaseId = null; return false; }
    if (lease.concurrencyCounted && job.concurrencyKey) { lease.concurrencyCounted = false; this.decConcurrencyKey(job.namespace, job.concurrencyKey); }
    job.failedWorkers.add(lease.workerId); job.currentLeaseId = null;

    if (error.code === RUNTIME_CODES.WORKER_FAILED || error.code === RUNTIME_CODES.WORKER_REJECTED || error.code === RUNTIME_CODES.EXECUTION_TIMEOUT || error.code === RUNTIME_CODES.WORKER_LOST) {
      const s = this.sessions.get(lease.sessionId);
      if (s) { if (++s.consecutiveFailures >= 3) s.cooldownUntilMs = nowMs + 2_000; this.persistSessionLeasesInTxn(s); }
    }
    if (receipt) this.insertReceiptInTxn(receipt.leaseId, job.scopedJobId, job.namespace, receipt.digest, nowMs);

    const endLease = () => { if (leaseEnd.mode === "release") this.releaseLeaseInTxn(lease.leaseId, nowMs); else this.cancelLeaseInTxn(lease.leaseId, leaseEnd.reason, nowMs); };
    if (error.retryable && !lease.exposed && job.cancelRequested === null && job.attemptCount < job.maxAttempts) {
      const backoff = error.code === RUNTIME_CODES.WORKER_PREEMPTED ? 0 : Math.min(this.config.defaultMaxBackoffMs, this.config.defaultInitialBackoffMs * (1 << Math.min(16, Math.max(0, job.attemptCount - 1))));
      const qTo = job.spec.policy.queue_timeout_ms ?? this.config.interfaces[job.interfaceName]?.queueTimeoutMs ?? null;
      Object.assign(job, { state: "queued", queuedSinceMs: nowMs, updatedAtMs: nowMs, notBeforeMs: nowMs + backoff, queueDeadlineMs: qTo !== null ? nowMs + qTo : null, queueSeq: ++this.queueSeq });
      this.syncJobTimerTracking(job);
      this.appendJobEventInTxn(job, lease.attemptId, "attempt_restarted", { previousAttemptId: lease.attemptId, reason: error }, null, EVENT_OVERHEAD_BYTES, nowMs);
      this.getOrCreateQueue(job.namespace, job.interfaceName).insert(this.config.priorityLevels, job.priority, job.fairnessKey, { seq: job.queueSeq!, scopedJobId: job.scopedJobId });
      const ls = splitU64(job.lastSequence);
      this.store.exec(`UPDATE native_jobs SET state='queued', updated_at_ms=?, queued_since_ms=?, not_before_ms=?, queue_deadline_ms=?, failed_workers_json=?, rejected_sessions_json=?, last_seq_hi=?, last_seq_lo=?, event_log_count=?, event_log_bytes=? WHERE scoped_job_id=?`,
        nowMs, nowMs, job.notBeforeMs, job.queueDeadlineMs, job.failedWorkers.size ? JSON.stringify([...job.failedWorkers]) : "[]", job.rejectedSessions.size ? JSON.stringify([...job.rejectedSessions]) : "[]", ls.hi, ls.lo, job.eventLogCount, job.eventLogBytes, job.scopedJobId);
      endLease(); return true;
    }

    const finalErr: StoredErrorInfo = lease.exposed && error.retryable
      ? { code: RUNTIME_CODES.OUTPUT_INTERRUPTED, message: `attempt failed after its output was delivered: ${error.message}`, retryable: false }
      : error.retryable && job.attemptCount >= job.maxAttempts
        ? { code: RUNTIME_CODES.ATTEMPTS_EXHAUSTED, message: `${error.message} (${error.code}) after ${job.attemptCount} attempts`, retryable: false }
        : error;
    this.applyJobTerminalInTxn(job, "failed", finalErr, receipt?.leaseId ?? null, receipt?.digest ?? null, nowMs);
    endLease(); return false;
  }

  private terminateNonRunningOrActiveInTxn(scopedJobId: string, state: "cancelled" | "failed", code: string, message: string, leaseReason: string, nowMs: number): void {
    const job = this.jobs.get(scopedJobId);
    if (!job || isTerminalState(job.state)) return;
    if (state === "cancelled" && job.cancelRequested === null) job.cancelRequested = message;
    const msg = state === "cancelled" ? (job.cancelRequested || message) : message;
    const activeLease = job.currentLeaseId;
    if (activeLease) {
      const l = this.leases.get(activeLease);
      if (l?.concurrencyCounted && job.concurrencyKey) { l.concurrencyCounted = false; this.decConcurrencyKey(job.namespace, job.concurrencyKey); }
      job.currentLeaseId = null;
    } else this.dequeueJobInMemory(job);
    this.applyJobTerminalInTxn(job, state, { code, message: msg, retryable: false }, null, null, nowMs);
    if (activeLease) this.cancelLeaseInTxn(activeLease, state === "cancelled" ? msg : leaseReason, nowMs);
  }

  cancelJobInTxn = (scopedJobId: string, reason: string, nowMs: number) => this.terminateNonRunningOrActiveInTxn(scopedJobId, "cancelled", RUNTIME_CODES.CANCELLED, reason, reason, nowMs);
  failJobInTxn = (scopedJobId: string, code: string, message: string, nowMs: number) => this.terminateNonRunningOrActiveInTxn(scopedJobId, "failed", code, message, code, nowMs);

  applyJobTerminalInTxn(job: JobMem, state: "succeeded" | "failed" | "cancelled", error: StoredErrorInfo | null, winningLeaseId: string | null, resultDigest: string | null, nowMs: number): void {
    if (job.currentLeaseId) {
      const l = this.leases.get(job.currentLeaseId);
      if (l?.concurrencyCounted && job.concurrencyKey) { l.concurrencyCounted = false; this.decConcurrencyKey(job.namespace, job.concurrencyKey); }
      job.currentLeaseId = null;
    }
    this.dequeueJobInMemory(job);
    this.totalInputBytesHeld = Math.max(0, this.totalInputBytesHeld - job.totalInputBytes);
    if (job.streamingInput) {
      const keys = this.store.exec<{ manifest: string }>(`SELECT manifest FROM native_object_bundles WHERE scoped_job_id = ? AND role = 'stream_in'`, job.scopedJobId).flatMap((r) => extractR2KeysFromManifest(r.manifest));
      if (keys.length) this.store.queuePendingDeleteInTxn(keys, nowMs);
      this.store.exec(`DELETE FROM native_object_bundles WHERE scoped_job_id = ? AND role = 'stream_in'`, job.scopedJobId);
    }
    Object.assign(job, { state, updatedAtMs: nowMs, error, winningLeaseId, resultDigest, queueDeadlineMs: null, totalDeadlineMs: null, stalledSinceMs: null });
    this.activeJobs.delete(job.scopedJobId); this.timedActiveJobs.delete(job.scopedJobId);
    if (nowMs < this.lastTerminalUpdatedAtMs) this.terminalOrderDirty = true; else this.lastTerminalUpdatedAtMs = nowMs;
    this.terminalJobsOrder.add(job.scopedJobId);
    this.appendJobEventInTxn(job, job.lastAttemptId, "finished", { state, error }, null, EVENT_OVERHEAD_BYTES, nowMs);
    const ls = splitU64(job.lastSequence), evs = splitU64(job.evictedThrough);
    this.store.exec(`UPDATE native_jobs SET state=?, updated_at_ms=?, error_json=?, winning_lease_id=?, result_digest=?, failed_workers_json=?, rejected_sessions_json=?, last_seq_hi=?, last_seq_lo=?, evicted_seq_hi=?, evicted_seq_lo=?, event_log_count=?, event_log_bytes=? WHERE scoped_job_id=?`,
      state, nowMs, error ? JSON.stringify(error) : null, winningLeaseId, resultDigest, job.failedWorkers.size ? JSON.stringify([...job.failedWorkers]) : "[]", job.rejectedSessions.size ? JSON.stringify([...job.rejectedSessions]) : "[]", ls.hi, ls.lo, evs.hi, evs.lo, job.eventLogCount, job.eventLogBytes, job.scopedJobId);
    this.committedBatches++; this.committedOps++;
    this.enforceMaxTerminalJobsInTxn(nowMs);
  }

  async adminReset(nowMs: number): Promise<AdminResetResult> {
    let fencedLeases = 0, requeuedJobs = 0, failedJobs = 0, cancelledJobs = 0;
    const notifyJobs = new Set<string>();
    this.store.transactionSync(() => {
      this.generation += 1n;
      this.rng.state = (this.generation ^ 0x5dee_ce66_d1ce_4e5bn) & MASK_64;
      this.store.setMeta("generation", this.generation.toString());
      const exposedByJob = new Map<string, boolean>();
      for (const l of [...this.leases.values()]) {
        if (!l.cancelling && l.exposed) exposedByJob.set(l.scopedJobId, true);
        fencedLeases++;
        this.cleanupLeaseUploadsInTxn(l.leaseId, true, nowMs);
        const s = this.sessions.get(l.sessionId);
        if (s) {
          this.detachLeaseFromSessionMem(s, l.leaseId, l.reservedCapacity);
          this.sendControlMessageToSession(s.sessionId, { msg: { case: "fence", value: { leaseId: l.leaseId, reason: "administrative_reset" } } }, nowMs);
        }
        this.fenceAttemptSocket(l.attemptConnId, "administrative_reset");
      }
      this.leases.clear(); this.inFlightConcurrency.clear();
      this.store.exec(`DELETE FROM native_active_leases`);
      for (const s of this.sessions.values()) { s.activeLeases.clear(); s.reservedCapacity = {}; s.assignedSinceReport = 0; this.persistSessionRowInTxn(s); }

      const newGenBase = this.generation << 32n;
      for (const j of this.jobs.values()) {
        if (isTerminalState(j.state)) continue;
        const wasRunning = j.state === "running";
        j.currentLeaseId = null;
        if (wasRunning && j.lastWorkerId) j.failedWorkers.add(j.lastWorkerId);
        if (j.lastSequence < newGenBase) j.lastSequence = newGenBase;
        if (j.callerConnId !== null) {
          if (!this.socketsByConnId.has(j.callerConnId)) { this.cancelJobInTxn(j.scopedJobId, "caller disconnected", nowMs); cancelledJobs++; notifyJobs.add(j.scopedJobId); continue; }
          if (exposedByJob.get(j.scopedJobId)) { this.failJobInTxn(j.scopedJobId, RUNTIME_CODES.OUTPUT_INTERRUPTED, "control plane reset after output was exposed to Invoke caller", nowMs); failedJobs++; notifyJobs.add(j.scopedJobId); continue; }
        }
        if (j.attemptCount >= j.maxAttempts) { this.failJobInTxn(j.scopedJobId, RUNTIME_CODES.ATTEMPTS_EXHAUSTED, `${j.attemptCount} attempts were started before the control plane restarted`, nowMs); failedJobs++; notifyJobs.add(j.scopedJobId); continue; }
        if (wasRunning) {
          Object.assign(j, { state: "queued", queuedSinceMs: nowMs, updatedAtMs: nowMs, notBeforeMs: 0, queueSeq: ++this.queueSeq });
          this.syncJobTimerTracking(j);
          this.getOrCreateQueue(j.namespace, j.interfaceName).insert(this.config.priorityLevels, j.priority, j.fairnessKey, { seq: j.queueSeq!, scopedJobId: j.scopedJobId });
        }
        const ls = splitU64(j.lastSequence);
        this.store.exec(`UPDATE native_jobs SET state='queued', updated_at_ms=?, queued_since_ms=?, not_before_ms=0, failed_workers_json=?, last_seq_hi=?, last_seq_lo=? WHERE scoped_job_id=?`, nowMs, j.queuedSinceMs, JSON.stringify([...j.failedWorkers]), ls.hi, ls.lo, j.scopedJobId);
        requeuedJobs++; notifyJobs.add(j.scopedJobId);
      }
      this.dispatchInTxn(nowMs, notifyJobs);
    });
    for (const jid of notifyJobs) await this.notifyJobFollowers(jid);
    await this.refreshAlarm(nowMs);
    return { generation: Number(this.generation), reset_at_ms: nowMs, fenced_leases: fencedLeases, requeued_jobs: requeuedJobs, failed_jobs: failedJobs, cancelled_jobs: cancelledJobs };
  }

  // ---------- Session & Lease Persistence Helpers ----------

  disconnectSessionInTxn(sessionId: string, connId: number, nowMs: number): void {
    const s = this.sessions.get(sessionId);
    if (!s || !s.connected || s.currentConnId !== connId) return;
    s.connected = false; s.customLoad = {};
    if (!s.activeLeases.size) { this.removeSessionInTxn(sessionId); return; }
    let grace: number | null = null;
    for (const iface of s.interfaces) {
      const g = this.config.interfaces[iface]?.poolTiers.find((t) => t.pool === s.pool)?.reconnectGraceMs ?? null;
      if (g !== null) grace = grace === null ? g : Math.min(grace, g);
    }
    const graceMs = grace ?? this.config.reconnectGraceMs ?? this.config.heartbeatTimeoutMs;
    if (graceMs <= 0) { this.expireDisconnectedSessionInTxn(sessionId, connId, nowMs); return; }
    s.graceDeadlineMs = nowMs + graceMs;
    this.persistSessionRowInTxn(s);
  }

  expireDisconnectedSessionInTxn(sessionId: string, connId: number, nowMs: number): string[] {
    const s = this.sessions.get(sessionId);
    if (!s || s.connected || s.currentConnId !== connId) return [];
    const affected = [...s.activeLeases].map((lid) => this.leaseLostInTxn(lid, nowMs)).filter((x): x is string => x !== null);
    this.removeSessionInTxn(sessionId);
    return affected;
  }

  leaseLostInTxn(leaseId: string, nowMs: number): string | null {
    const l = this.leases.get(leaseId);
    if (!l) return null;
    this.cleanupLeaseUploadsInTxn(leaseId, true, nowMs);
    if (l.cancelling) { this.releaseLeaseInTxn(leaseId, nowMs); return null; }
    const j = this.jobs.get(l.scopedJobId);
    if (j?.state === "running" && j.currentLeaseId === leaseId) {
      this.endAttemptWithErrorInTxn(j.scopedJobId, { code: RUNTIME_CODES.WORKER_LOST, message: "worker session ended", retryable: true }, { mode: "release" }, null, nowMs);
      return j.scopedJobId;
    }
    this.releaseLeaseInTxn(leaseId, nowMs);
    return null;
  }

  cancelLeaseInTxn(leaseId: string, reason: string, nowMs: number): void {
    const l = this.leases.get(leaseId);
    if (!l || l.cancelling) return;
    l.cancelling = true; l.cancelDeadlineMs = nowMs + this.config.cancelGraceMs;
    this.store.exec(`UPDATE native_active_leases SET cancelling=1, cancel_deadline_ms=?, concurrency_counted=0 WHERE lease_id=?`, l.cancelDeadlineMs, leaseId);
    this.sendControlMessageToSession(l.sessionId, { msg: { case: "cancel", value: { leaseId, reason } } }, nowMs);
  }

  releaseLeaseInTxn(leaseId: string, _nowMs: number): void {
    const l = this.leases.get(leaseId);
    if (!l) return;
    const j = this.jobs.get(l.scopedJobId);
    if (l.concurrencyCounted) { l.concurrencyCounted = false; if (j?.concurrencyKey) this.decConcurrencyKey(j.namespace, j.concurrencyKey); }
    if (j?.currentLeaseId === leaseId) j.currentLeaseId = null;
    this.leases.delete(leaseId);
    this.totalResultBytesHeld = Math.max(0, this.totalResultBytesHeld - l.totalResultBytes);
    this.store.exec(`DELETE FROM native_active_leases WHERE lease_id = ?`, leaseId);
    const s = this.sessions.get(l.sessionId);
    if (s) {
      this.detachLeaseFromSessionMem(s, leaseId, l.reservedCapacity);
      if (!s.connected && !s.activeLeases.size) this.removeSessionInTxn(s.sessionId); else this.persistSessionLeasesInTxn(s);
    }
  }

  cleanupLeaseUploadsInTxn(leaseId: string, deleteR2: boolean, nowMs: number): void {
    const l = this.leases.get(leaseId);
    if (deleteR2 && (!l || l.nextSegIndex > 0)) {
      const keys = this.store.exec<{ r2_key: string | null }>(`SELECT r2_key FROM native_upload_segments WHERE lease_id = ? AND r2_key IS NOT NULL`, leaseId).map((r) => r.r2_key!).filter(Boolean);
      if (keys.length) this.store.queuePendingDeleteInTxn(keys, nowMs);
    }
    if (l && (l.tailNextChunkSeq > 0 || l.nextSegIndex > 0)) {
      this.store.exec(`DELETE FROM native_upload_tail WHERE lease_id = ?`, leaseId);
      this.store.exec(`DELETE FROM native_upload_segments WHERE lease_id = ?`, leaseId);
    }
  }

  insertReceiptInTxn(leaseId: string, scopedJobId: string, namespace: string, digest: string, nowMs: number): void {
    this.store.exec(`INSERT INTO native_receipts (lease_id, scoped_job_id, namespace, outcome_digest, created_at_ms) VALUES (?, ?, ?, ?, ?) ON CONFLICT(lease_id) DO NOTHING`, leaseId, scopedJobId, namespace, digest, nowMs);
  }

  attachLeaseToSessionMem(s: SessionMem, leaseId: string, cap: Record<string, bigint>): void {
    if (s.activeLeases.has(leaseId)) return;
    s.activeLeases.add(leaseId);
    for (const [k, v] of Object.entries(cap)) if (v !== 0n) s.reservedCapacity[k] = (s.reservedCapacity[k] ?? 0n) + v;
  }

  detachLeaseFromSessionMem(s: SessionMem, leaseId: string, cap: Record<string, bigint>): void {
    if (!s.activeLeases.delete(leaseId)) return;
    for (const [k, v] of Object.entries(cap)) {
      const cur = s.reservedCapacity[k];
      if (cur !== undefined) { const n = cur - v; if (n <= 0n) delete s.reservedCapacity[k]; else s.reservedCapacity[k] = n; }
    }
  }

  indexSessionInMemory(s: SessionMem): void {
    let m = this.sessionsByInterface.get(s.namespace);
    if (!m) { m = new Map(); this.sessionsByInterface.set(s.namespace, m); }
    for (const iface of s.interfaces) { let set = m.get(iface); if (!set) { set = new Set(); m.set(iface, set); } set.add(s.sessionId); }
  }

  unindexSessionInMemory(s: SessionMem): void {
    const m = this.sessionsByInterface.get(s.namespace);
    if (!m) return;
    for (const iface of s.interfaces) { const set = m.get(iface); if (set) { set.delete(s.sessionId); if (!set.size) m.delete(iface); } }
    if (!m.size) this.sessionsByInterface.delete(s.namespace);
  }

  removeSessionInTxn(sessionId: string): void {
    const s = this.sessions.get(sessionId);
    if (s) { this.unindexSessionInMemory(s); this.sessions.delete(sessionId); this.store.exec(`DELETE FROM native_sessions WHERE session_id = ?`, sessionId); }
  }

  persistSessionRowInTxn(s: SessionMem): void {
    this.store.exec(
      `INSERT INTO native_sessions (session_id, worker_id, namespace, pool, forced_pool, interfaces_json, attributes_json, metadata_json, total_capacity_json, reserved_capacity_json, active_leases_json, max_concurrency, reported_free, assigned_since_report, draining, connected, current_conn_id, connected_at_ms, last_seen_ms, grace_deadline_ms, consecutive_failures, cooldown_until_ms, queued, running, utilization, token_jti, token_exp)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(session_id) DO UPDATE SET pool=excluded.pool, forced_pool=excluded.forced_pool, interfaces_json=excluded.interfaces_json, attributes_json=excluded.attributes_json, metadata_json=excluded.metadata_json, total_capacity_json=excluded.total_capacity_json, reserved_capacity_json=excluded.reserved_capacity_json, active_leases_json=excluded.active_leases_json, max_concurrency=excluded.max_concurrency, reported_free=excluded.reported_free, assigned_since_report=excluded.assigned_since_report, draining=excluded.draining, connected=excluded.connected, current_conn_id=excluded.current_conn_id, last_seen_ms=excluded.last_seen_ms, grace_deadline_ms=excluded.grace_deadline_ms, consecutive_failures=excluded.consecutive_failures, cooldown_until_ms=excluded.cooldown_until_ms, queued=excluded.queued, running=excluded.running, utilization=excluded.utilization, token_jti=excluded.token_jti, token_exp=excluded.token_exp`,
      s.sessionId, s.workerId, s.namespace, s.pool, s.forcedPool, JSON.stringify(s.interfaces), JSON.stringify(s.attributes), JSON.stringify(s.metadata),
      serializeCapacityJson(s.totalCapacity), serializeCapacityJson(s.reservedCapacity), JSON.stringify([...s.activeLeases]), s.maxConcurrency,
      s.reportedFree, s.assignedSinceReport, s.draining ? 1 : 0, s.connected ? 1 : 0, s.currentConnId, s.connectedAtMs, s.lastSeenMs,
      s.graceDeadlineMs, s.consecutiveFailures, s.cooldownUntilMs, s.queued, s.running, s.utilization, s.tokenJti, s.tokenExp,
    );
  }

  persistSessionLeasesInTxn(s: SessionMem) {
    this.store.exec(`UPDATE native_sessions SET reserved_capacity_json=?, active_leases_json=?, assigned_since_report=?, consecutive_failures=?, cooldown_until_ms=? WHERE session_id=?`,
      serializeCapacityJson(s.reservedCapacity), s.activeLeases.size ? JSON.stringify([...s.activeLeases]) : "[]", s.assignedSinceReport, s.consecutiveFailures, s.cooldownUntilMs, s.sessionId);
  }
  persistSessionCreditInTxn(s: SessionMem) {
    this.store.exec(`UPDATE native_sessions SET reported_free=?, assigned_since_report=?, last_seen_ms=? WHERE session_id=?`, s.reportedFree, s.assignedSinceReport, s.lastSeenMs, s.sessionId);
  }

  insertLeaseRowInTxn(l: LeaseMem): void {
    const f = splitU64(l.lastFrameSeq), i = splitU64(l.inputSeq);
    this.store.exec(
      `INSERT INTO native_active_leases (lease_id, scoped_job_id, raw_job_id, namespace, attempt_id, attempt_number, session_id, worker_id, generation_text, reserved_capacity_json, started_at_ms, execution_deadline_ms, inputs_via_attempt, accepted, cancelling, cancel_deadline_ms, attempt_conn_id, last_frame_seq_hi, last_frame_seq_lo, exposed, concurrency_counted, input_stage, input_item_idx, input_byte_off, input_seq_hi, input_seq_lo, cur_obj_index, cur_obj_meta_json, cur_obj_uri, cur_obj_bytes, next_obj_index, tail_bytes, tail_next_chunk_seq, next_seg_index, total_result_bytes, acked_result_bytes, result_too_large, completed_objs_json, inline_result_blob)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      l.leaseId, l.scopedJobId, l.rawJobId, l.namespace, l.attemptId, l.attemptNumber, l.sessionId, l.workerId, l.generation.toString(),
      serializeCapacityJson(l.reservedCapacity), l.startedAtMs, l.executionDeadlineMs, l.inputsViaAttempt ? 1 : 0, l.accepted ? 1 : 0,
      l.cancelling ? 1 : 0, l.cancelDeadlineMs, l.attemptConnId, f.hi, f.lo, l.exposed ? 1 : 0, l.concurrencyCounted ? 1 : 0,
      l.inputStage, l.inputItemIdx, l.inputByteOff, i.hi, i.lo, l.curObjIndex, l.curObjIndex !== null ? JSON.stringify(l.curObjMeta) : null,
      l.curObjIndex !== null ? l.curObjUri : null, l.curObjBytes, l.nextObjIndex, l.tailBytes, l.tailNextChunkSeq, l.nextSegIndex,
      l.totalResultBytes, l.ackedResultBytes, l.resultTooLarge ? 1 : 0, JSON.stringify(l.completedObjs), l.inlineResultBlob.byteLength ? l.inlineResultBlob : null,
    );
  }

  persistLeaseRowInTxn(l: LeaseMem): void {
    const f = splitU64(l.lastFrameSeq), i = splitU64(l.inputSeq);
    this.store.exec(
      `UPDATE native_active_leases SET accepted=?, attempt_conn_id=?, last_frame_seq_hi=?, last_frame_seq_lo=?, exposed=?, input_stage=?, input_item_idx=?, input_byte_off=?, input_seq_hi=?, input_seq_lo=?, cur_obj_index=?, cur_obj_meta_json=?, cur_obj_uri=?, cur_obj_bytes=?, next_obj_index=?, tail_bytes=?, tail_next_chunk_seq=?, next_seg_index=?, total_result_bytes=?, acked_result_bytes=?, result_too_large=?, completed_objs_json=?, inline_result_blob=? WHERE lease_id=?`,
      l.accepted ? 1 : 0, l.attemptConnId, f.hi, f.lo, l.exposed ? 1 : 0, l.inputStage, l.inputItemIdx, l.inputByteOff, i.hi, i.lo,
      l.curObjIndex, l.curObjIndex !== null ? JSON.stringify(l.curObjMeta) : null, l.curObjIndex !== null ? l.curObjUri : null, l.curObjBytes,
      l.nextObjIndex, l.tailBytes, l.tailNextChunkSeq, l.nextSegIndex, l.totalResultBytes, l.ackedResultBytes, l.resultTooLarge ? 1 : 0,
      JSON.stringify(l.completedObjs), l.inlineResultBlob.byteLength ? l.inlineResultBlob : null, l.leaseId,
    );
  }

  persistLeaseInputCursorInTxn(l: LeaseMem) {
    const i = splitU64(l.inputSeq);
    this.store.exec(`UPDATE native_active_leases SET input_stage=?, input_item_idx=?, input_byte_off=?, input_seq_hi=?, input_seq_lo=? WHERE lease_id=?`, l.inputStage, l.inputItemIdx, l.inputByteOff, i.hi, i.lo, l.leaseId);
  }

  persistLeaseResultStateInTxn(l: LeaseMem) {
    this.store.exec(`UPDATE native_active_leases SET cur_obj_index=?, cur_obj_meta_json=?, cur_obj_uri=?, cur_obj_bytes=?, next_obj_index=?, tail_bytes=?, tail_next_chunk_seq=?, next_seg_index=?, total_result_bytes=?, acked_result_bytes=?, result_too_large=?, completed_objs_json=?, inline_result_blob=? WHERE lease_id=?`,
      l.curObjIndex, l.curObjIndex !== null ? JSON.stringify(l.curObjMeta) : null, l.curObjIndex !== null ? l.curObjUri : null, l.curObjBytes,
      l.nextObjIndex, l.tailBytes, l.tailNextChunkSeq, l.nextSegIndex, l.totalResultBytes, l.ackedResultBytes, l.resultTooLarge ? 1 : 0,
      JSON.stringify(l.completedObjs), l.inlineResultBlob.byteLength ? l.inlineResultBlob : null, l.leaseId);
  }

  // ---------- Retention & Purge ----------

  ensureTerminalOrderSorted(): void {
    if (!this.terminalOrderDirty) return;
    const ordered = [...this.terminalJobsOrder].map((id) => this.jobs.get(id)).filter((j): j is JobMem => Boolean(j)).sort((a, b) => a.updatedAtMs - b.updatedAtMs);
    this.terminalJobsOrder.clear();
    this.lastTerminalUpdatedAtMs = 0;
    for (const j of ordered) { this.terminalJobsOrder.add(j.scopedJobId); if (j.updatedAtMs > this.lastTerminalUpdatedAtMs) this.lastTerminalUpdatedAtMs = j.updatedAtMs; }
    this.terminalOrderDirty = false;
  }

  enforceMaxTerminalJobsInTxn(nowMs: number): void {
    let excess = this.terminalJobsOrder.size - this.config.maxTerminalJobs;
    if (excess <= 0) return;
    this.ensureTerminalOrderSorted();
    for (const jid of this.terminalJobsOrder) { if (excess-- <= 0) break; this.purgeSingleJobInTxn(jid, nowMs); }
  }

  purgeExpiredTerminalJobsInTxn(nowMs: number, maxCount: number): number {
    if (!this.terminalJobsOrder.size || maxCount <= 0) return 0;
    this.ensureTerminalOrderSorted();
    const cutoff = nowMs - this.config.terminalRetentionMs;
    let purged = 0;
    for (const jid of this.terminalJobsOrder) {
      if (purged >= maxCount) break;
      const j = this.jobs.get(jid);
      if (!j) { this.terminalJobsOrder.delete(jid); continue; }
      if (j.updatedAtMs > cutoff) break;
      this.purgeSingleJobInTxn(jid, nowMs); purged++;
    }
    return purged;
  }

  purgeSingleJobInTxn(scopedJobId: string, nowMs: number): void {
    const j = this.jobs.get(scopedJobId);
    if (!j) return;
    const keys = this.store.exec<{ manifest: string }>(`SELECT manifest FROM native_object_bundles WHERE scoped_job_id = ?`, scopedJobId).flatMap((r) => extractR2KeysFromManifest(r.manifest));
    if (keys.length) this.store.queuePendingDeleteInTxn(keys, nowMs);
    for (const tbl of ["native_object_bundles", "native_job_events", "native_receipts", "native_jobs"]) this.store.exec(`DELETE FROM ${tbl} WHERE scoped_job_id = ?`, scopedJobId);
    this.store.reservedRetainedBytes = Math.max(0, this.store.reservedRetainedBytes - j.retainedBytesEst);
    this.totalEventBytesHeld = Math.max(0, this.totalEventBytesHeld - j.eventLogBytes);
    this.jobs.delete(scopedJobId); this.activeJobs.delete(scopedJobId); this.timedActiveJobs.delete(scopedJobId); this.terminalJobsOrder.delete(scopedJobId);
  }

  // ---------- Proto Conversions & Socket Helpers ----------

  jobMemToProtoSyncWithoutOutputs(j: JobMem): pb.Job {
    return {
      jobId: j.rawJobId, namespace: j.namespace, state: nameToProtoState(j.state),
      durability: j.durability === "durable" ? pb.Durability.DURABLE : pb.Durability.EPHEMERAL,
      interface: j.interfaceName, attemptCount: j.attemptCount, currentAttemptId: j.lastAttemptId ?? "",
      currentWorkerId: j.lastWorkerId ?? "", createdAtMs: BigInt(j.createdAtMs), updatedAtMs: BigInt(j.updatedAtMs),
      ...(j.error ? { error: { code: j.error.code, message: j.error.message, retryable: j.error.retryable } } : {}),
      outputs: [], metadata: { ...j.spec.metadata }, specHash: j.specHash,
    };
  }

  async jobMemToProto(j: JobMem, includeOutputs: boolean, nowMs: number): Promise<pb.Job> {
    const base = this.jobMemToProtoSyncWithoutOutputs(j);
    if (includeOutputs && j.state === "succeeded") {
      base.outputs = (await this.store.loadBundleObjects(j.scopedJobId, "output", nowMs)).objects.map((o) =>
        o.kind === "uri" ? { body: { case: "uri", value: o.uri ?? "" }, metadata: o.metadata } : { body: { case: "inline", value: o.data ?? EMPTY_BYTES }, metadata: o.metadata });
    }
    return base;
  }

  sendControlMessageToSession(sessionId: string, msg: pb.ServerMessageInput, nowMs: number): void {
    const s = this.sessions.get(sessionId);
    if (!s?.connected) return;
    const ws = this.socketsByConnId.get(s.currentConnId);
    if (!ws || ws.readyState !== WS_READY_STATE_OPEN) { this.disconnectSessionInTxn(sessionId, s.currentConnId, nowMs); return; }
    try { this.sendWsRawSync(ws, pb.encodeServerMessageWsFrame(msg)); } catch { this.disconnectSessionInTxn(sessionId, s.currentConnId, nowMs); }
  }

  sendWsProtoSync = (ws: NativeWebSocket, protoBytes: Uint8Array) => this.sendWsRawSync(ws, pb.encodeWsDataFrame(protoBytes));
  sendWsRawSync(ws: NativeWebSocket, frameBytes: Uint8Array): void {
    if (ws.readyState !== WS_READY_STATE_OPEN) return;
    const p = this.isolateBudget.tryAcquireOutboundSync(ws, frameBytes.byteLength);
    ws.send(frameBytes);
    p?.completeSend();
  }
  sendWsErrorAndClose(ws: NativeWebSocket, code: GrpcCode | number, msg: string): void {
    if (ws.readyState !== WS_READY_STATE_OPEN) return;
    try { ws.send(pb.encodeWsErrorFrame(code, msg)); } catch { /* ignore */ }
    try { ws.close(1000, ""); } catch { /* ignore */ }
  }

  getOrCreateQueue(ns: string, iface: string): FairPriorityQueue {
    let m = this.queues.get(ns);
    if (!m) { m = new Map(); this.queues.set(ns, m); }
    let q = m.get(iface);
    if (!q) { q = new FairPriorityQueue(); m.set(iface, q); }
    return q;
  }

  dequeueJobInMemory(j: JobMem): void {
    this.queues.get(j.namespace)?.get(j.interfaceName)?.remove(j.priority, j.fairnessKey, j.scopedJobId);
    j.queueSeq = null;
    if (j.inlineAssign) { this.inlineAssignCacheBytes = Math.max(0, this.inlineAssignCacheBytes - j.inlineAssign.bytes); j.inlineAssign = null; }
  }

  getConcurrencyKeyCount = (ns: string, k: string) => this.inFlightConcurrency.get(ns)?.get(k) ?? 0;
  incConcurrencyKey(ns: string, k: string) { let m = this.inFlightConcurrency.get(ns); if (!m) { m = new Map(); this.inFlightConcurrency.set(ns, m); } m.set(k, (m.get(k) ?? 0) + 1); }
  decConcurrencyKey(ns: string, k: string) {
    const m = this.inFlightConcurrency.get(ns);
    if (!m) return;
    const next = (m.get(k) ?? 0) - 1;
    if (next <= 0) { m.delete(k); if (!m.size) this.inFlightConcurrency.delete(ns); } else m.set(k, next);
  }

  queryJobsForConsole(query: ConsoleJobsQuery, nowMs: number): ConsoleJobsQueryResult {
    const res = this.queryJobsInternal(query, nowMs);
    return { jobs: res.matchedPage.map((j) => this.jobMemToConsoleSummary(j)), total: res.total, next_page_token: res.nextPageToken, histogram: res.histogram };
  }

  scanAnalyticsJobsForConsole(scan: ConsoleAnalyticsScan, _nowMs: number): ConsoleAnalyticsResult {
    const items: Array<{ job: JobMem; cursorId: string }> = [];
    for (const j of this.jobs.values()) {
      if ((scan.namespace !== null && j.namespace !== scan.namespace) || j.createdAtMs < scan.fromMs || j.createdAtMs >= scan.toMs) continue;
      if (scan.archived && (j.durability !== "durable" || !isTerminalState(j.state))) continue;
      const cid = scan.namespace !== null ? j.rawJobId : j.scopedJobId;
      if (scan.before && (j.createdAtMs > scan.before.createdAtMs || (j.createdAtMs === scan.before.createdAtMs && cid >= scan.before.cursorId))) continue;
      items.push({ job: j, cursorId: cid });
    }
    items.sort((a, b) => (b.job.createdAtMs !== a.job.createdAtMs ? b.job.createdAtMs - a.job.createdAtMs : b.cursorId < a.cursorId ? -1 : b.cursorId > a.cursorId ? 1 : 0));
    const summaries = items.slice(0, scan.limit).map((x) => this.jobMemToConsoleSummary(x.job));
    return { jobs: summaries, next_cursor: formatAnalyticsNextCursor(summaries[summaries.length - 1], items.length > scan.limit, scan.namespace) };
  }
}

export interface NativeEngine extends AttemptHandlers, ClientHandlers, ConsoleQueries, EventDelivery {}
Object.assign(NativeEngine.prototype, attemptHandlers, clientHandlers, consoleQueries, eventDelivery);
