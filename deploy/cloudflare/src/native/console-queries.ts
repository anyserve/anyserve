// Console / health read model for NativeEngine (`ConsoleBackend`).

import {
  buildJobSummary, type ConsoleEventItem, type ConsoleHistogram, type ConsoleHistogramBucket,
  type ConsoleJobDetailResult, type ConsoleJobSummaryData, type ConsoleJobsQuery,
  type ConsoleOverviewSnapshot, type ConsoleWorkerData,
} from "./console-api";
import { PREVIEW_MAX_BYTES, readSocketAttachment } from "./host";
import { encodeScopedId } from "./identity";
import { joinU64, normalizeBlob, type JobStateName } from "./store";
import type { JobMem, SessionMem } from "./engine-types";
import { sessionFreeSlots } from "./scheduler";
import type { NativeEngine } from "./engine";

function refreshSessionAttachment(engine: NativeEngine, s: SessionMem): void {
  if (!s.connected) return;
  const ws = engine.socketsByConnId.get(s.currentConnId);
  const att = ws ? readSocketAttachment(ws) : null;
  if (att) {
    s.lastSeenMs = Math.max(s.lastSeenMs, att.lastSeenAtMs);
    s.queued = att.queued; s.running = att.running; s.utilization = att.utilization;
  }
}

export const consoleQueries = {
  getHealth(this: NativeEngine) {
    const err = this.store.checkHardWriteCeiling(this.host.nowMs());
    return { live: true, ready: err === null, message: err };
  },

  getOverviewSnapshot(this: NativeEngine, nowMs: number, namespace?: string): ConsoleOverviewSnapshot {
    const health = this.getHealth();
    const counts = { queued: 0, running: 0, succeeded: 0, failed: 0, cancelled: 0 };
    const ifaceStats = new Map<string, { queued: number; running: number; oldest: number | null; sessions: number; free: number }>();
    const getIface = (n: string) => {
      let s = ifaceStats.get(n);
      if (!s) { s = { queued: 0, running: 0, oldest: null, sessions: 0, free: 0 }; ifaceStats.set(n, s); }
      return s;
    };
    if (namespace === undefined) for (const n of Object.keys(this.config.interfaces)) getIface(n);

    for (const j of this.jobs.values()) {
      if (namespace !== undefined && j.namespace !== namespace) continue;
      counts[j.state]++;
      const st = getIface(j.interfaceName);
      if (j.state === "queued") { st.queued++; if (st.oldest === null || j.queuedSinceMs < st.oldest) st.oldest = j.queuedSinceMs; }
      else if (j.state === "running") st.running++;
    }

    let wHealthy = 0, wDraining = 0, wActiveLeases = 0, wLastSeen: number | null = null, sessionsCount = 0;
    const wTotalCap: Record<string, number> = {};
    const poolMap = new Map<string, { namespace: string; interface: string; pool: string; sessions: number; free_slots: number; active_leases: number; desired_additional_slots: number }>();
    const getPool = (ns: string, iface: string, pool: string) => {
      const k = `${ns}\0${iface}\0${pool}`;
      let p = poolMap.get(k);
      if (!p) { p = { namespace: ns, interface: iface, pool, sessions: 0, free_slots: 0, active_leases: 0, desired_additional_slots: 0 }; poolMap.set(k, p); }
      return p;
    };

    for (const s of this.sessions.values()) {
      refreshSessionAttachment(this, s);
      if (namespace !== undefined && s.namespace !== namespace) continue;
      sessionsCount++;
      const free = sessionFreeSlots(s), leases = s.activeLeases.size;
      wActiveLeases += leases;
      wLastSeen = wLastSeen === null ? s.lastSeenMs : Math.max(wLastSeen, s.lastSeenMs);
      if (s.draining) wDraining++;
      if (s.connected && !s.draining) {
        wHealthy++;
        for (const k in s.totalCapacity) wTotalCap[k] = (wTotalCap[k] ?? 0) + Number(s.totalCapacity[k]);
      }
      for (const iface of s.interfaces) {
        const st = getIface(iface);
        st.sessions++; st.free += free;
        let onIface = s.interfaces.length === 1 ? leases : 0;
        if (s.interfaces.length > 1 && leases > 0) {
          for (const lid of s.activeLeases) { const l = this.leases.get(lid); if (l && this.jobs.get(l.scopedJobId)?.interfaceName === iface) onIface++; }
        }
        const pe = getPool(s.namespace, iface, s.pool);
        pe.sessions++; pe.free_slots += free; pe.active_leases += onIface;
      }
    }

    for (const [ns, iQueues] of this.queues) {
      if (namespace !== undefined && ns !== namespace) continue;
      for (const [iface, q] of iQueues) {
        if (!q.totalLen) continue;
        const pe = getPool(ns, iface, this.config.interfaces[iface]?.poolTiers[0]?.pool ?? "");
        pe.desired_additional_slots = Math.max(0, q.totalLen - pe.free_slots);
      }
    }

    const interfaces = [...ifaceStats.entries()].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)).map(([name, st]) => ({
      name, queued: st.queued, running: st.running, oldest_queued_age_ms: st.oldest !== null ? Math.max(0, nowMs - st.oldest) : 0,
      sessions: st.sessions, free_slots: st.free, policy: this.config.interfaces[name] ?? null,
    }));
    const pools = [...poolMap.values()].sort((a, b) => (a.namespace !== b.namespace ? (a.namespace < b.namespace ? -1 : 1) : a.interface !== b.interface ? (a.interface < b.interface ? -1 : 1) : a.pool < b.pool ? -1 : a.pool > b.pool ? 1 : 0));
    const q = this.store.quotaSnapshot(nowMs);

    return {
      live: health.live, ready: health.ready, journalMessage: health.message, generation: Number(this.generation),
      bootId: this.bootId, constructorRuns: this.constructorRuns, droppedCustomLoadEntries: this.droppedCustomLoadEntries,
      retainedJobs: counts.succeeded + counts.failed + counts.cancelled, sessions: sessionsCount, maxSessions: this.config.maxSessionSockets,
      priorityLevels: this.config.priorityLevels, defaultMaxAttempts: this.config.defaultMaxAttempts,
      heartbeatIntervalMs: this.config.heartbeatIntervalMs, heartbeatTimeoutMs: this.config.heartbeatTimeoutMs, reconnectGraceMs: this.config.reconnectGraceMs,
      inputBytes: namespace !== undefined ? 0 : this.totalInputBytesHeld, maxPendingBytes: this.config.maxPendingBytes,
      resultBytes: namespace !== undefined ? 0 : this.totalResultBytesHeld, maxResultBytes: this.config.maxResultBytes,
      eventBytes: namespace !== undefined ? 0 : this.totalEventBytesHeld, maxEventBytes: this.config.maxEventBytes,
      committedBatches: this.committedBatches, committedOps: this.committedOps, ...counts,
      workersRollup: { total: sessionsCount, healthy: wHealthy, draining: wDraining, unavailable: Math.max(0, sessionsCount - wHealthy), active_leases: wActiveLeases, total_capacity: wTotalCap, last_seen_at_ms: wLastSeen },
      interfaces, pools,
      quotaDayUtc: q.dayUtc, quotaMonthUtc: q.monthUtc, quotaRowsWritten: q.rowsWritten, quotaRowsRead: q.rowsRead,
      quotaDoRequests: q.doRequests, quotaWsMessages: q.wsMessages, quotaR2ClassA: q.r2ClassA, quotaR2ClassB: q.r2ClassB,
      quotaLargeJobs: q.largeJobs, databaseSizeBytes: q.databaseSizeBytes, reservedRetainedBytes: q.reservedRetainedBytes,
    };
  },

  queryJobsInternal(this: NativeEngine, query: ConsoleJobsQuery, nowMs: number) {
    const needle = query.search?.trim().toLowerCase() || null;
    const stateSet = query.states.length ? new Set(query.states) : null;
    const matched: JobMem[] = [];
    for (const j of this.jobs.values()) {
      if (stateSet && !stateSet.has(j.state)) continue;
      if (query.interfaceName !== null && j.interfaceName !== query.interfaceName) continue;
      if (query.namespace !== null && j.namespace !== query.namespace) continue;
      if (query.fromMs !== null && j.createdAtMs < query.fromMs) continue;
      if (query.toMs !== null && j.createdAtMs >= query.toMs) continue;
      if (query.workerId !== null && j.lastWorkerId !== query.workerId) continue;
      if (needle) {
        let hit = j.rawJobId.toLowerCase().includes(needle) || j.interfaceName.toLowerCase().includes(needle) ||
          j.namespace.toLowerCase().includes(needle) || Boolean(j.lastWorkerId?.toLowerCase().includes(needle)) ||
          Boolean(j.error && (j.error.code.toLowerCase().includes(needle) || j.error.message.toLowerCase().includes(needle)));
        if (!hit) for (const [k, v] of Object.entries(j.spec.metadata)) if (k.toLowerCase().includes(needle) || v.toLowerCase().includes(needle)) { hit = true; break; }
        if (!hit) continue;
      }
      matched.push(j);
    }

    const total = matched.length, endIdx = query.offset + query.limit;
    let matchedPage: JobMem[];
    if (query.offset >= total || query.limit <= 0) matchedPage = [];
    else if (total > 64 && endIdx > 0 && endIdx < (total >> 2)) matchedPage = selectTopKJobs(matched, endIdx).slice(query.offset);
    else { matched.sort(compareJobsUpdatedDesc); matchedPage = matched.slice(query.offset, endIdx); }
    const histogram = query.histogramBuckets > 0 ? buildHistogram(query.fromMs, query.toMs, query.histogramBuckets, matched, (j) => j.createdAtMs, (j) => j.state, nowMs) : null;
    return { matchedPage, total, nextPageToken: endIdx < total ? String(endIdx) : null, histogram };
  },

  async getJobDetailForConsole(this: NativeEngine, namespace: string, rawJobId: string, nowMs: number): Promise<ConsoleJobDetailResult | null> {
    const scopedJobId = encodeScopedId(namespace, rawJobId);
    const job = this.jobs.get(scopedJobId);
    if (!job) return null;
    const inputBundle = await this.store.loadBundlePreviews(scopedJobId, "static_in", nowMs, PREVIEW_MAX_BYTES);
    const outputBundle = job.state === "succeeded" ? await this.store.loadBundlePreviews(scopedJobId, "output", nowMs, PREVIEW_MAX_BYTES) : { previews: [], paramsSizeBytes: 0, paramsHead: null };
    const events: ConsoleEventItem[] = this.readJobEventsAfterSync(scopedJobId, 0n).map((ev) => {
      const meta = ev.meta_json ? (JSON.parse(ev.meta_json) as Record<string, any>) : {};
      const payload = ev.payload ? normalizeBlob(ev.payload) : undefined;
      const kind = ev.kind as ConsoleEventItem["kind"];
      return {
        sequence: Number(joinU64(ev.seq_hi, ev.seq_lo)), attemptId: ev.attempt_id, atMs: Number(ev.at_ms), kind,
        payloadSizeBytes: kind === "output" || kind === "progress" ? (payload?.byteLength ?? 0) : 0,
        payloadHead: payload?.subarray(0, Math.min(payload.byteLength, PREVIEW_MAX_BYTES)),
        payloadMeta: (meta.metadata as Record<string, string>) ?? {},
        workerId: typeof meta.workerId === "string" ? meta.workerId : undefined,
        previousAttemptId: typeof meta.previousAttemptId === "string" ? meta.previousAttemptId : undefined,
        reasonMessage: meta.reason?.message, terminalState: meta.state as JobStateName | undefined, terminalErrorMessage: meta.error?.message ?? null,
      };
    });
    const wid = job.lastWorkerId ?? [...events].reverse().find((e) => e.workerId)?.workerId ?? null;
    const latestSession = wid ? [...this.sessions.values()].filter((s) => s.namespace === job.namespace && s.workerId === wid).sort((a, b) => (a.sessionId < b.sessionId ? -1 : 1))[0] : undefined;
    return {
      summary: this.jobMemToConsoleSummary(job), demand: job.spec.demand, policy: job.spec.policy,
      paramsSizeBytes: job.spec.params_len, paramsHead: inputBundle.paramsHead,
      inputPreviews: inputBundle.previews, outputPreviews: outputBundle.previews, events,
      latestWorker: latestSession ? this.sessionToConsoleWorker(latestSession) : null,
    };
  },

  async cancelJobForConsole(this: NativeEngine, namespace: string, rawJobId: string, reason: string, nowMs: number): Promise<ConsoleJobSummaryData | null> {
    const scopedJobId = encodeScopedId(namespace, rawJobId);
    const job = this.jobs.get(scopedJobId);
    if (!job) return null;
    if (job.state === "queued" || job.state === "running") {
      const notifyJobs = new Set<string>([scopedJobId]);
      this.store.transactionSync(() => { this.cancelJobInTxn(scopedJobId, reason, nowMs); this.dispatchInTxn(nowMs, notifyJobs); });
      for (const jid of notifyJobs) await this.notifyJobFollowers(jid);
      await this.refreshAlarm(nowMs);
    }
    return this.jobMemToConsoleSummary(job);
  },

  listWorkersForConsole(this: NativeEngine, _nowMs: number): ConsoleWorkerData[] {
    for (const s of this.sessions.values()) refreshSessionAttachment(this, s);
    return [...this.sessions.values()]
      .sort((a, b) => (a.workerId !== b.workerId ? (a.workerId < b.workerId ? -1 : 1) : a.sessionId < b.sessionId ? -1 : a.sessionId > b.sessionId ? 1 : 0))
      .map((s) => this.sessionToConsoleWorker(s));
  },

  drainWorkerForConsole(this: NativeEngine, sessionId: string, scopeNamespace: string | null, nowMs: number): boolean {
    const s = this.sessions.get(sessionId);
    if (!s || (scopeNamespace !== null && s.namespace !== scopeNamespace)) return false;
    this.store.transactionSync(() => { s.draining = true; this.persistSessionRowInTxn(s); this.sendControlMessageToSession(s.sessionId, { msg: { case: "drain", value: {} } }, nowMs); });
    return true;
  },

  jobMemToConsoleSummary(this: NativeEngine, j: JobMem): ConsoleJobSummaryData {
    return buildJobSummary({
      jobId: j.rawJobId, namespace: j.namespace, state: j.state, durability: j.durability, interfaceName: j.interfaceName,
      createdAtMs: j.createdAtMs, updatedAtMs: j.updatedAtMs, currentAttemptId: j.lastAttemptId, latestWorkerId: j.lastWorkerId,
      attemptCount: j.attemptCount, error: j.error, metadata: j.spec.metadata,
    });
  },

  sessionToConsoleWorker(this: NativeEngine, s: SessionMem): ConsoleWorkerData {
    return {
      session_id: s.sessionId, worker_id: s.workerId, namespace: s.namespace, pool: s.pool, healthy: s.connected && !s.draining,
      interfaces: [...s.interfaces], attributes: { ...s.attributes },
      total_capacity: Object.fromEntries(Object.entries(s.totalCapacity).map(([k, v]) => [k, Number(v)])),
      max_concurrency: s.maxConcurrency, active_leases: s.activeLeases.size, free_slots: sessionFreeSlots(s), utilization: s.utilization,
      load: { queued: s.queued, running: s.running, utilization: s.utilization, custom: { ...s.customLoad } },
      connected: s.connected, draining: s.draining, connected_at_ms: s.connectedAtMs, last_seen_at_ms: s.lastSeenMs,
    };
  },
};

export type ConsoleQueries = typeof consoleQueries;

function compareJobsUpdatedDesc(a: JobMem, b: JobMem): number {
  if (b.updatedAtMs !== a.updatedAtMs) return b.updatedAtMs - a.updatedAtMs;
  return a.scopedJobId < b.scopedJobId ? -1 : a.scopedJobId > b.scopedJobId ? 1 : 0;
}

function selectTopKJobs(items: readonly JobMem[], k: number): JobMem[] {
  const heap: JobMem[] = new Array(k);
  for (let i = 0; i < k; i++) heap[i] = items[i]!;
  const siftDown = (idx: number) => {
    let i = idx;
    const half = k >>> 1, item = heap[i]!;
    while (i < half) {
      let child = (i << 1) + 1;
      const right = child + 1;
      if (right < k && compareJobsUpdatedDesc(heap[right]!, heap[child]!) > 0) child = right;
      if (compareJobsUpdatedDesc(heap[child]!, item) <= 0) break;
      heap[i] = heap[child]!;
      i = child;
    }
    heap[i] = item;
  };
  for (let i = (k >>> 1) - 1; i >= 0; i--) siftDown(i);
  for (let i = k; i < items.length; i++) {
    const cand = items[i]!;
    if (compareJobsUpdatedDesc(cand, heap[0]!) < 0) { heap[0] = cand; siftDown(0); }
  }
  heap.sort(compareJobsUpdatedDesc);
  return heap;
}

function buildHistogram<T>(
  fromMs: number | null, toMs: number | null, bucketsReq: number, items: readonly T[],
  getTs: (item: T) => number, getState: (item: T) => JobStateName, nowMs: number,
): ConsoleHistogram | null {
  if (bucketsReq <= 0) return null;
  let minTs = Number.MAX_SAFE_INTEGER, maxTs = 0;
  for (let i = 0; i < items.length; i++) { const ts = getTs(items[i]!); if (ts < minTs) minTs = ts; if (ts > maxTs) maxTs = ts; }
  let startMs: number, rawEndMs: number;
  if (fromMs !== null && toMs !== null) { startMs = fromMs; rawEndMs = Math.max(toMs, fromMs + 1); }
  else if (fromMs !== null) { startMs = fromMs; rawEndMs = Math.max(items.length ? maxTs : nowMs, fromMs) + 1; }
  else if (toMs !== null) { if (!items.length) return null; startMs = Math.min(minTs, Math.max(0, toMs - 1)); rawEndMs = Math.max(1, toMs); }
  else { if (!items.length) return null; startMs = minTs; rawEndMs = maxTs + 1; }

  const num = Math.max(8, Math.min(96, bucketsReq));
  const span = Math.max(num, rawEndMs - startMs), endMs = startMs + span;
  const fastFloat = span * num <= Number.MAX_SAFE_INTEGER;
  const buckets: ConsoleHistogramBucket[] = new Array(num);
  let prev = startMs;
  if (fastFloat) {
    for (let i = 0; i < num; i++) {
      const next = startMs + Math.floor(((i + 1) * span) / num);
      buckets[i] = { start_ms: prev, end_ms: next, active: 0, succeeded: 0, failed: 0, cancelled: 0 };
      prev = next;
    }
    const lastIdx = num - 1;
    for (let i = 0; i < items.length; i++) {
      const ts = getTs(items[i]!);
      if (ts < startMs || ts >= endMs) continue;
      let idx = Math.floor(((ts - startMs + 1) * num - 1) / span);
      if (idx > lastIdx) idx = lastIdx;
      const st = getState(items[i]!), b = buckets[idx]!;
      if (st === "queued" || st === "running") b.active++; else b[st]++;
    }
  } else {
    const spanBig = BigInt(span), bBig = BigInt(num);
    for (let i = 0; i < num; i++) {
      const next = startMs + Number((BigInt(i + 1) * spanBig) / bBig);
      buckets[i] = { start_ms: prev, end_ms: next, active: 0, succeeded: 0, failed: 0, cancelled: 0 };
      prev = next;
    }
    for (let i = 0; i < items.length; i++) {
      const ts = getTs(items[i]!);
      if (ts < startMs || ts >= endMs) continue;
      const idx = Math.min(num - 1, Number(((BigInt(ts - startMs) + 1n) * bBig - 1n) / spanBig));
      const st = getState(items[i]!), b = buckets[idx]!;
      if (st === "queued" || st === "running") b.active++; else b[st]++;
    }
  }
  return { start_ms: startMs, end_ms: endMs, bucket_ms: Math.max(1, Math.floor(span / num)), buckets };
}

export const buildConsoleHistogram = (fromMs: number | null, toMs: number | null, bucketsReq: number, samples: ReadonlyArray<{ ts: number; state: JobStateName }>, nowMs: number) =>
  buildHistogram(fromMs, toMs, bucketsReq, samples, (s) => s.ts, (s) => s.state, nowMs);
