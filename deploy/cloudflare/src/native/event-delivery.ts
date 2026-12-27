// Job event log append + delivery to primary Invoke callers and Watchers (incl. large Finished streaming).

import { GrpcCode } from "./auth";
import { R2_READ_BUFFER_BYTES, WS_MAX_ENCODED_BYTES, WS_READY_STATE_OPEN, type NativeWebSocket } from "./host";
import { joinU64, normalizeBlob, splitU64, type StoredErrorInfo } from "./store";
import * as pb from "./proto";
import { nameToProtoState, type JobMem, type PendingJobEvent } from "./engine-types";
import { encodedObjectLenFromManifestEntry, lenDelimitedSize, varintLen32, varintLen64, writeStringMapAt, writeVarint32At, writeVarint64At, type OutputManifestItemRef } from "./event-wire";
import type { NativeEngine } from "./engine";

const utf8Enc = new TextEncoder();
const EMPTY_BYTES = new Uint8Array(0);
const EMPTY_META: Record<string, string> = {};

function encodeEventFrame(rawJobId: string, seq: bigint, attemptId: string | null, atMs: number, kind: string, meta: Record<string, any> | null, payload: Uint8Array | null): Uint8Array {
  let variant: pb.ExecutionEventVariantInput;
  if (kind === "assigned") variant = { case: "assigned", value: { workerId: String(meta?.workerId ?? ""), attemptNumber: Number(meta?.attemptNumber ?? 1) } };
  else if (kind === "output" || kind === "progress") variant = { case: "output", value: { data: payload ?? EMPTY_BYTES, metadata: (meta?.metadata as Record<string, string>) ?? EMPTY_META, progress: kind === "progress" || Boolean(meta?.progress) } };
  else if (kind === "attempt_restarted") variant = { case: "attemptRestarted", value: { previousAttemptId: String(meta?.previousAttemptId ?? ""), reason: meta?.reason as StoredErrorInfo | undefined } };
  else variant = { case: "accepted", value: {} };
  return pb.encodeExecutionEventWsFrame({ jobId: rawJobId, sequence: seq, attemptId: attemptId ?? "", atMs: BigInt(atMs), event: variant });
}

async function sendBudgetedFrame(engine: NativeEngine, ws: NativeWebSocket, frame: Uint8Array): Promise<boolean> {
  const permit = await engine.isolateBudget.acquireOutboundSend(ws, frame.byteLength, 0);
  if (engine.disposed || ws.readyState !== WS_READY_STATE_OPEN) { permit.abort(); return false; }
  try { ws.send(frame); permit.completeSend(); return true; }
  catch { permit.abort(); return false; }
}

export const eventDelivery = {
  appendJobEventInTxn(
    this: NativeEngine, job: JobMem, attemptId: string | null,
    kind: "accepted" | "assigned" | "output" | "progress" | "attempt_restarted" | "finished",
    meta: Record<string, unknown> | null, payload: Uint8Array | null, sizeBytes: number, nowMs: number,
  ): bigint {
    while (
      job.eventLogCount >= this.config.eventLogMaxEvents ||
      ((kind === "output" || kind === "progress") && job.eventLogBytes + sizeBytes > this.config.perJobEventCapBytes)
    ) {
      const front = this.store.exec<{ seq_hi: number; seq_lo: number; size_bytes: number }>(
        `SELECT seq_hi, seq_lo, size_bytes FROM native_job_events WHERE scoped_job_id = ? ORDER BY seq_hi ASC, seq_lo ASC LIMIT 1`,
        job.scopedJobId,
      )[0];
      if (!front) break;
      const frontSeq = joinU64(front.seq_hi, front.seq_lo);
      if (job.primaryConsumed !== null && frontSeq > job.primaryConsumed) break;
      this.store.exec(`DELETE FROM native_job_events WHERE scoped_job_id = ? AND seq_hi = ? AND seq_lo = ?`, job.scopedJobId, front.seq_hi, front.seq_lo);
      job.evictedThrough = frontSeq;
      job.eventLogCount = Math.max(0, job.eventLogCount - 1);
      job.eventLogBytes = Math.max(0, job.eventLogBytes - Number(front.size_bytes));
      this.totalEventBytesHeld = Math.max(0, this.totalEventBytesHeld - Number(front.size_bytes));
      const evSplit = splitU64(job.evictedThrough);
      this.store.exec(`UPDATE native_jobs SET evicted_seq_hi = ?, evicted_seq_lo = ?, event_log_count = ?, event_log_bytes = ? WHERE scoped_job_id = ?`, evSplit.hi, evSplit.lo, job.eventLogCount, job.eventLogBytes, job.scopedJobId);
    }

    job.lastSequence += 1n;
    const seq = job.lastSequence, s = splitU64(seq);
    const stored = payload && payload.byteLength > 0 ? payload : null;
    this.store.exec(
      `INSERT INTO native_job_events (scoped_job_id, seq_hi, seq_lo, attempt_id, at_ms, kind, meta_json, payload, size_bytes) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      job.scopedJobId, s.hi, s.lo, attemptId, nowMs, kind, meta ? JSON.stringify(meta) : null, stored, sizeBytes,
    );
    job.eventLogCount++; job.eventLogBytes += sizeBytes; this.totalEventBytesHeld += sizeBytes;
    if (job.pendingEvents !== null) {
      if (job.pendingEvents.length < 256) job.pendingEvents.push({ seq, attemptId, atMs: nowMs, kind, meta, payload: stored });
      else job.pendingEvents = null;
    }
    return seq;
  },

  async notifyJobFollowers(this: NativeEngine, scopedJobId: string): Promise<void> {
    const job = this.jobs.get(scopedJobId);
    if (!job) return;
    const tasks: Array<Promise<void>> = [];
    if (job.callerConnId !== null) tasks.push(this.deliverPrimaryInvokeEvents(scopedJobId));
    const waiter = this.executeWaiters.get(scopedJobId);
    if (waiter && (job.state === "succeeded" || job.state === "failed" || job.state === "cancelled")) {
      this.executeWaiters.delete(scopedJobId);
      tasks.push((async () => {
        try {
          const outputs: pb.ProtoObjectInput[] = job.state === "succeeded"
            ? (await this.store.loadBundleObjects(job.scopedJobId, "output", this.host.nowMs())).objects.map((o) =>
                o.kind === "uri" ? { body: { case: "uri" as const, value: o.uri ?? "" }, metadata: o.metadata }
                  : { body: { case: "inline" as const, value: o.data ?? EMPTY_BYTES }, metadata: o.metadata })
            : [];
          waiter.resolve({
            jobId: job.rawJobId, sequence: job.lastSequence, attemptId: job.lastAttemptId ?? "", atMs: BigInt(job.updatedAtMs),
            event: { case: "finished", value: { state: nameToProtoState(job.state), outputs, ...(job.error ? { error: { code: job.error.code, message: job.error.message, retryable: job.error.retryable } } : {}) } },
          });
        } catch (err) { waiter.reject(err instanceof Error ? err : new Error(String(err))); }
      })());
    }
    const wSet = this.watchersByJob.get(scopedJobId);
    if (wSet?.size) for (const wid of [...wSet]) tasks.push(this.deliverWatcherEvents(wid));
    if (tasks.length) await Promise.all(tasks);
  },

  async deliverPrimaryInvokeEvents(this: NativeEngine, scopedJobId: string): Promise<void> {
    if (this.deliveringPrimary.has(scopedJobId)) { this.deliveringPrimaryAgain.add(scopedJobId); return; }
    this.deliveringPrimary.add(scopedJobId);
    try {
      do {
        this.deliveringPrimaryAgain.delete(scopedJobId);
        const job = this.jobs.get(scopedJobId);
        const ws = job && job.callerConnId !== null ? this.socketsByConnId.get(job.callerConnId) : undefined;
        if (!job || !ws || ws.readyState !== WS_READY_STATE_OPEN) return;

        const afterSeq = job.primaryConsumed ?? 0n;
        let lastDelivered: bigint | null = null, finished = false;
        const fromPending = job.pendingEvents !== null;
        let items: PendingJobEvent[];
        if (fromPending) {
          const p = job.pendingEvents!;
          let skip = 0;
          while (skip < p.length && p[skip]!.seq <= afterSeq) skip++;
          if (skip) p.splice(0, skip);
          if (!p.length) continue;
          items = p.splice(0, p.length);
        } else {
          const rows = this.readJobEventsAfterSync(scopedJobId, afterSeq);
          if (!rows.length) continue;
          items = rows.map((r) => ({ seq: joinU64(r.seq_hi, r.seq_lo), attemptId: r.attempt_id, atMs: Number(r.at_ms), kind: r.kind as PendingJobEvent["kind"], meta: r.meta_json ? JSON.parse(r.meta_json) : null, payload: r.payload ? normalizeBlob(r.payload) : null }));
        }

        try {
          for (let i = 0; i < items.length; i++) {
            const ev = items[i]!;
            if (ws.readyState !== WS_READY_STATE_OPEN) { if (fromPending && job.pendingEvents) job.pendingEvents.unshift(...items.slice(i)); break; }
            if (ev.kind === "finished") {
              await this.sendFinishedEventToSocket(ws, job, ev.seq, ev.attemptId, ev.atMs);
              this.store.transactionSync(() => {
                job.primaryConsumed = null; job.callerConnId = null; job.pendingEvents = null;
                this.store.exec(`UPDATE native_jobs SET caller_conn_id = NULL, primary_seq_hi = NULL, primary_seq_lo = NULL WHERE scoped_job_id = ?`, job.scopedJobId);
              });
              finished = true; return;
            }
            const frame = encodeEventFrame(job.rawJobId, ev.seq, ev.attemptId, ev.atMs, ev.kind, ev.meta, ev.payload);
            if (!(await sendBudgetedFrame(this, ws, frame))) {
              if (fromPending && job.pendingEvents) job.pendingEvents.unshift(...items.slice(i));
              break;
            }
            job.primaryConsumed = ev.seq; lastDelivered = ev.seq;
          }
        } finally {
          if (!finished && lastDelivered !== null && job.callerConnId !== null) {
            const ps = splitU64(lastDelivered);
            this.store.transactionSync(() => this.store.exec(`UPDATE native_jobs SET primary_seq_hi = ?, primary_seq_lo = ? WHERE scoped_job_id = ?`, ps.hi, ps.lo, job.scopedJobId));
          }
        }
      } while (this.deliveringPrimaryAgain.has(scopedJobId));
    } finally {
      this.deliveringPrimary.delete(scopedJobId);
      this.deliveringPrimaryAgain.delete(scopedJobId);
    }
  },

  async deliverWatcherEvents(this: NativeEngine, watchConnId: number): Promise<void> {
    const w = this.watchers.get(watchConnId);
    if (!w || w.finished) return;
    const ws = this.socketsByConnId.get(watchConnId);
    const job = this.jobs.get(w.scopedJobId);
    if (!ws || ws.readyState !== WS_READY_STATE_OPEN || !job) {
      if (ws?.readyState === WS_READY_STATE_OPEN) ws.close(1000, "");
      this.store.transactionSync(() => this.removeWatcherInTxn(watchConnId));
      return;
    }
    if (ws.bufferedAmount > this.config.perJobEventCapBytes) {
      this.sendWsErrorAndClose(ws, GrpcCode.ResourceExhausted, "watch subscriber fell too far behind");
      this.store.transactionSync(() => this.removeWatcherInTxn(watchConnId));
      return;
    }
    const cursor = w.deliveredSeq;
    if (cursor !== 0n && cursor < job.evictedThrough) {
      this.sendWsErrorAndClose(ws, GrpcCode.OutOfRange, `cursor expired; oldest available sequence is ${job.evictedThrough + 1n}`);
      this.store.transactionSync(() => this.removeWatcherInTxn(watchConnId));
      return;
    }

    const rows = this.readJobEventsAfterSync(job.scopedJobId, cursor);
    if (!rows.length) {
      if ((job.state === "succeeded" || job.state === "failed" || job.state === "cancelled") && job.eventLogCount === 0) {
        const base = this.generation << 32n, accSeq = base + 1n, finSeq = base + 0xffff_ffffn;
        if (accSeq > cursor) this.sendWsRawSync(ws, pb.encodeExecutionEventWsFrame({ jobId: job.rawJobId, sequence: accSeq, attemptId: job.lastAttemptId ?? "", atMs: BigInt(job.updatedAtMs), event: { case: "accepted", value: {} } }));
        if (finSeq > cursor) await this.sendFinishedEventToSocket(ws, job, finSeq, job.lastAttemptId, job.updatedAtMs);
        else ws.close(1000, "");
        this.store.transactionSync(() => this.removeWatcherInTxn(watchConnId));
      }
      return;
    }

    for (const ev of rows) {
      if (ws.readyState !== WS_READY_STATE_OPEN) return;
      const seq = joinU64(ev.seq_hi, ev.seq_lo);
      if (ev.kind === "finished") {
        await this.sendFinishedEventToSocket(ws, job, seq, ev.attempt_id, Number(ev.at_ms));
        this.store.transactionSync(() => this.removeWatcherInTxn(watchConnId));
        return;
      }
      const frame = encodeEventFrame(job.rawJobId, seq, ev.attempt_id, Number(ev.at_ms), ev.kind, ev.meta_json ? JSON.parse(ev.meta_json) : null, ev.payload ? normalizeBlob(ev.payload) : null);
      if (!(await sendBudgetedFrame(this, ws, frame))) {
        if (!this.disposed) this.store.transactionSync(() => this.removeWatcherInTxn(watchConnId));
        return;
      }
      const ds = splitU64(seq);
      this.store.transactionSync(() => {
        w.deliveredSeq = seq;
        this.store.exec(`UPDATE native_watchers SET delivered_seq_hi = ?, delivered_seq_lo = ? WHERE watch_conn_id = ?`, ds.hi, ds.lo, watchConnId);
      });
    }
  },

  removeWatcherInTxn(this: NativeEngine, watchConnId: number): void {
    const w = this.watchers.get(watchConnId);
    if (!w) return;
    this.watchers.delete(watchConnId);
    const set = this.watchersByJob.get(w.scopedJobId);
    if (set) { set.delete(watchConnId); if (!set.size) this.watchersByJob.delete(w.scopedJobId); }
    this.store.exec(`DELETE FROM native_watchers WHERE watch_conn_id = ?`, watchConnId);
  },

  readJobEventsAfterSync(this: NativeEngine, scopedJobId: string, afterSeq: bigint) {
    const s = splitU64(afterSeq);
    return this.store.exec<{ seq_hi: number; seq_lo: number; attempt_id: string | null; at_ms: number; kind: string; meta_json: string | null; payload: Uint8Array | null; size_bytes: number }>(
      `SELECT seq_hi, seq_lo, attempt_id, at_ms, kind, meta_json, payload, size_bytes FROM native_job_events WHERE scoped_job_id = ? AND (seq_hi > ? OR (seq_hi = ? AND seq_lo > ?)) ORDER BY seq_hi ASC, seq_lo ASC`,
      scopedJobId, s.hi, s.hi, s.lo,
    );
  },

  async sendFinishedEventToSocket(this: NativeEngine, ws: NativeWebSocket, job: JobMem, sequence: bigint, attemptId: string | null, atMs: number): Promise<void> {
    if (ws.readyState !== WS_READY_STATE_OPEN) return;
    const protoState = nameToProtoState(job.state);
    const outputRefs: OutputManifestItemRef[] = [];
    let needsR2 = false, maxObjLen = 0;
    if (job.state === "succeeded") {
      for (const m of this.store.readBundleManifestsSync(job.scopedJobId, "output")) {
        for (const e of m.entries) {
          if (e.t === "p" || e.t === "pr2") continue;
          outputRefs.push({ seq: m.seq, entry: e });
          if (e.t !== "u" && e.l > maxObjLen) maxObjLen = e.l;
          if (e.t === "r2" || (e.t === "segs" && e.s.some((s) => "k" in s))) needsR2 = true;
        }
      }
    }
    const errProto: pb.ErrorInfoInput | undefined = job.error ? { code: job.error.code, message: job.error.message, retryable: job.error.retryable } : undefined;
    const jobIdBytes = utf8Enc.encode(job.rawJobId), attIdBytes = utf8Enc.encode(attemptId ?? "");
    const objLens = outputRefs.map((r) => encodedObjectLenFromManifestEntry(r.entry));
    let finLen = (protoState ? 1 + varintLen32(protoState) : 0) + objLens.reduce((a, l) => a + lenDelimitedSize(1, l), 0);
    if (errProto) finLen += lenDelimitedSize(1, pb.encodedLenErrorInfo(errProto));
    const totalLen = 1 +
      (jobIdBytes.byteLength ? lenDelimitedSize(1, jobIdBytes.byteLength) : 0) +
      (sequence !== 0n ? 1 + varintLen64(sequence) : 0) +
      (attIdBytes.byteLength ? lenDelimitedSize(1, attIdBytes.byteLength) : 0) +
      (atMs !== 0 ? 1 + varintLen64(BigInt(atMs)) : 0) +
      lenDelimitedSize(1, finLen);
    if (totalLen > WS_MAX_ENCODED_BYTES) {
      this.sendWsErrorAndClose(ws, GrpcCode.ResourceExhausted, `ExecutionFinished frame of ${totalLen} bytes exceeds ${WS_MAX_ENCODED_BYTES} bytes`);
      return;
    }

    const r2Buf = needsR2 ? Math.min(R2_READ_BUFFER_BYTES, Math.max(65_536, maxObjLen)) : 0;
    const permit = await this.isolateBudget.acquireOutboundSend(ws, totalLen, r2Buf);
    if (this.disposed || ws.readyState !== WS_READY_STATE_OPEN) { permit.abort(); return; }

    try {
      const nowMs = this.host.nowMs(), frame = new Uint8Array(totalLen);
      let pos = 0;
      frame[pos++] = 0x00;
      const writeBytesField = (tag: number, b: Uint8Array) => { pos = writeVarint32At(frame, writeVarint32At(frame, pos, tag), b.byteLength); frame.set(b, pos); pos += b.byteLength; };
      if (jobIdBytes.byteLength) writeBytesField(0x0a, jobIdBytes);
      if (sequence !== 0n) { pos = writeVarint32At(frame, pos, 0x10); pos = writeVarint64At(frame, pos, sequence); }
      if (attIdBytes.byteLength) writeBytesField(0x1a, attIdBytes);
      if (atMs !== 0) { pos = writeVarint32At(frame, pos, 0x20); pos = writeVarint64At(frame, pos, BigInt(atMs)); }
      pos = writeVarint32At(frame, writeVarint32At(frame, pos, (14 << 3) | 2), finLen);
      if (protoState) pos = writeVarint32At(frame, writeVarint32At(frame, pos, 0x08), protoState);

      for (let i = 0; i < outputRefs.length; i++) {
        const ref = outputRefs[i]!, e = ref.entry;
        pos = writeVarint32At(frame, writeVarint32At(frame, pos, 0x12), objLens[i]!);
        if (e.t === "u") {
          writeBytesField(0x12, utf8Enc.encode(e.u));
          pos = writeStringMapAt(frame, pos, 0x1a, e.m);
        } else {
          pos = writeVarint32At(frame, writeVarint32At(frame, pos, 0x0a), e.l);
          for (let copied = 0; copied < e.l; ) {
            const sl = await this.store.readEntrySlice(job.scopedJobId, "output", ref.seq, e, copied, Math.min(R2_READ_BUFFER_BYTES, e.l - copied), nowMs);
            if (!sl.byteLength) throw new Error(`Short read streaming output for ${job.scopedJobId}`);
            frame.set(sl, pos); pos += sl.byteLength; copied += sl.byteLength;
          }
          pos = writeStringMapAt(frame, pos, 0x1a, "m" in e ? e.m : undefined);
        }
      }
      if (errProto) writeBytesField(0x1a, pb.encodeErrorInfo(errProto));
      if (pos !== totalLen) throw new Error(`ExecutionFinished pre-sized frame length mismatch: wrote ${pos}, expected ${totalLen}`);
      if (ws.readyState !== WS_READY_STATE_OPEN) { permit.abort(); return; }
      ws.send(frame);
      permit.completeSend();
      ws.close(1000, "");
    } catch (err) { permit.abort(); throw err; }
  },
};

export type EventDelivery = typeof eventDelivery;
