// Worker attempt-socket protocol (AttemptOpen, input pump, live Frame/ResultChunk/Finish, terminal replay).

import { GrpcStatusError } from "./auth";
import { BUNDLE_INLINE_MAX_BYTES, EVENT_OVERHEAD_BYTES, INPUT_BATCH_MAX_BYTES, INPUT_BATCH_MAX_CHUNKS, MAX_METADATA_BYTES, MAX_OBJECTS, UPLOAD_SEGMENT_BYTES, UPLOAD_WINDOW_SLACK_THRESHOLD, WS_READY_STATE_OPEN, writeSocketAttachment, type NativeWebSocket, type SocketAttachment } from "./host";
import { IncrementalSha256, OBJECT_OVERHEAD, outcomeDigest, outcomeDigestStream, resultObjectAccountedBytes, type CanonicalObjectInput, type StreamingCanonicalObjectInput } from "./identity";
import { concatBytes, normalizeBlob, splitU64, type BundleManifestEntry, type SegmentSliceRef, type StoredErrorInfo } from "./store";
import { utf8ByteLen } from "./utf8";
import * as pb from "./proto";
import { RUNTIME_CODES, metadataByteLen, type LeaseMem } from "./engine-types";
import type { NativeEngine } from "./engine";

const EMPTY_BYTES = new Uint8Array(0);
const sendAttemptFinished = (e: NativeEngine, ws: NativeWebSocket, status: pb.AttemptFinishedStatus, reason: string) => {
  e.sendWsRawSync(ws, pb.encodeAttemptDownWsFrame({ msg: { case: "finished", value: { status, reason } } }));
  ws.close(1000, "");
};
const sendAttemptAck = (e: NativeEngine, ws: NativeWebSocket, upToSequence: bigint, resultBytes: bigint) =>
  e.sendWsRawSync(ws, pb.encodeAttemptDownWsFrame({ msg: { case: "ack", value: { upToSequence, resultBytes } } }));

async function releaseCancellingLease(e: NativeEngine, ws: NativeWebSocket, leaseId: string, nowMs: number) {
  const notifyJobs = new Set<string>();
  e.store.transactionSync(() => { e.cleanupLeaseUploadsInTxn(leaseId, true, nowMs); e.releaseLeaseInTxn(leaseId, nowMs); e.dispatchInTxn(nowMs, notifyJobs); });
  for (const jid of notifyJobs) await e.notifyJobFollowers(jid);
  await e.refreshAlarm(nowMs);
  sendAttemptFinished(e, ws, pb.AttemptFinishedStatus.FENCED, "the job was cancelled");
}

export const attemptHandlers = {
  async handleAttemptSocketMessage(this: NativeEngine, ws: NativeWebSocket, att: SocketAttachment, bytes: Uint8Array, nowMs: number): Promise<void> {
    const up = pb.decodeAttemptUp(bytes);
    if (att.handshakeDone === 0) {
      if (up.msg?.case !== "open") throw GrpcStatusError.invalidArgument("an attempt stream must start with Open");
      await this.handleAttemptOpen(ws, att, up.msg.value, nowMs);
      return;
    }
    if (!up.msg) return;
    if (up.msg.case === "open") throw GrpcStatusError.invalidArgument("Open was already received");
    if (att.replay === 1) { await this.handleReplayAttemptMessage(ws, att, up.msg, nowMs); return; }
    if (up.msg.case === "frame") await this.handleLiveAttemptFrame(ws, att, up.msg.value, nowMs);
    else if (up.msg.case === "result") await this.handleLiveAttemptResultChunk(ws, att, up.msg.value, nowMs);
    else await this.handleLiveAttemptFinish(ws, att, up.msg.value, nowMs);
  },

  lookupRecordedReceiptSync(this: NativeEngine, leaseId: string, namespace: string): string | null {
    const rec = this.store.exec<{ outcome_digest: string }>(`SELECT outcome_digest FROM native_receipts WHERE lease_id = ? AND namespace = ?`, leaseId, namespace)[0];
    if (rec) return rec.outcome_digest;
    const win = this.store.exec<{ result_digest: string | null }>(`SELECT result_digest FROM native_jobs WHERE winning_lease_id = ? AND namespace = ?`, leaseId, namespace)[0];
    return win?.result_digest ?? null;
  },

  async handleAttemptOpen(this: NativeEngine, ws: NativeWebSocket, att: SocketAttachment, open: pb.AttemptOpen, nowMs: number): Promise<void> {
    const lease = this.leases.get(open.leaseId);
    const isLive = Boolean(lease && !lease.cancelling && open.generation === this.generation && lease.namespace === att.namespace && this.jobs.get(lease.scopedJobId)?.currentLeaseId === lease.leaseId);

    if (isLive && lease) {
      const prevConn = lease.attemptConnId;
      const clean = prevConn === null && !lease.tailNextChunkSeq && !lease.nextSegIndex && !lease.nextObjIndex && lease.curObjIndex === null && !lease.totalResultBytes && lease.inputSeq === 0n && !lease.inputItemIdx && !lease.inputByteOff;
      this.store.transactionSync(() => {
        if (clean) {
          lease.attemptConnId = att.connId; lease.accepted = true;
          this.store.exec(`UPDATE native_active_leases SET attempt_conn_id = ?, accepted = 1 WHERE lease_id = ?`, att.connId, lease.leaseId);
          return;
        }
        if (lease.nextSegIndex > 0) {
          const keys = this.store.exec<{ r2_key: string | null }>(`SELECT r2_key FROM native_upload_segments WHERE lease_id = ? AND r2_key IS NOT NULL`, lease.leaseId).map((r) => r.r2_key!).filter(Boolean);
          if (keys.length) this.store.queuePendingDeleteInTxn(keys, nowMs);
        }
        if (lease.tailNextChunkSeq > 0 || lease.nextSegIndex > 0) {
          this.store.exec(`DELETE FROM native_upload_tail WHERE lease_id = ?`, lease.leaseId);
          this.store.exec(`DELETE FROM native_upload_segments WHERE lease_id = ?`, lease.leaseId);
        }
        this.totalResultBytesHeld = Math.max(0, this.totalResultBytesHeld - lease.totalResultBytes);
        Object.assign(lease, {
          attemptConnId: att.connId, accepted: true, inputStage: lease.inputsViaAttempt ? 0 : 4, inputItemIdx: 0, inputByteOff: 0, inputSeq: 0n,
          curObjIndex: null, curObjMeta: {}, curObjUri: "", curObjBytes: 0, nextObjIndex: 0, tailBytes: 0, tailNextChunkSeq: 0,
          nextSegIndex: 0, totalResultBytes: 0, ackedResultBytes: 0, resultTooLarge: false, completedObjs: [], inlineResultBlob: EMPTY_BYTES,
        });
        this.persistLeaseRowInTxn(lease);
      });
      if (prevConn !== null && prevConn !== att.connId) {
        const oldWs = this.socketsByConnId.get(prevConn);
        this.socketsByConnId.delete(prevConn);
        if (oldWs?.readyState === WS_READY_STATE_OPEN) { try { oldWs.close(1000, "attempt reopened"); } catch { /* ignore */ } }
      }
      writeSocketAttachment(ws, { ...att, id: lease.leaseId, handshakeDone: 1, lastSeenAtMs: nowMs, replay: 0 });
      this.sendWsRawSync(ws, pb.encodeAttemptDownWsFrame({ msg: { case: "opened", value: { resumeFromSequence: lease.lastFrameSeq, terminalReplay: false } } }));
      if (lease.inputsViaAttempt) await this.pumpAttemptInputs(lease.leaseId);
      return;
    }

    const recordedDigest = this.lookupRecordedReceiptSync(open.leaseId, att.namespace);
    if (recordedDigest !== null) {
      writeSocketAttachment(ws, { ...att, id: open.leaseId, handshakeDone: 1, lastSeenAtMs: nowMs, replay: 1 });
      this.replayStates.set(att.connId, {
        leaseId: open.leaseId, namespace: att.namespace, recordedDigest, lastFrameSeq: 0n, curObjIndex: null, curObjMeta: {},
        curObjUri: "", curObjBytes: 0, curObjSha: null, nextObjIndex: 0, totalResultBytes: 0n, tooLarge: false, objectHashes: [],
      });
      this.sendWsRawSync(ws, pb.encodeAttemptDownWsFrame({ msg: { case: "opened", value: { resumeFromSequence: 0n, terminalReplay: true } } }));
      return;
    }
    sendAttemptFinished(this, ws, pb.AttemptFinishedStatus.FENCED, "lease is not active in this generation and has no recorded outcome");
  },

  async pumpAttemptInputs(this: NativeEngine, leaseId: string): Promise<void> {
    if (this.pumpingAttempts.has(leaseId)) return;
    this.pumpingAttempts.add(leaseId);
    let staticCache: { scopedJobId: string; connId: number; staticInputs: Array<{ seq: number; entry: BundleManifestEntry }>; paramsRef: { seq: number; entry: BundleManifestEntry } | null } | null = null;
    try {
      while (!this.disposed) {
        const lease = this.leases.get(leaseId);
        if (!lease || lease.cancelling || !lease.inputsViaAttempt || lease.attemptConnId === null || lease.inputStage >= 4) return;
        const ws = this.socketsByConnId.get(lease.attemptConnId);
        const job = this.jobs.get(lease.scopedJobId);
        if (!ws || ws.readyState !== WS_READY_STATE_OPEN || ws.bufferedAmount >= INPUT_BATCH_MAX_BYTES || !job) return;

        const nowMs = this.host.nowMs(), chunkLimit = Math.max(1, this.config.maxChunkBytes);
        const { attemptConnId: snapConn, inputStage: snapStage, inputItemIdx: snapIdx, inputByteOff: snapOff, inputSeq: snapSeq } = lease;

        if (!staticCache || staticCache.scopedJobId !== job.scopedJobId || staticCache.connId !== snapConn) {
          const staticInputs: Array<{ seq: number; entry: BundleManifestEntry }> = [];
          let paramsRef: { seq: number; entry: BundleManifestEntry } | null = null;
          for (const row of this.store.readBundleManifestsSync(job.scopedJobId, "static_in")) {
            for (const e of row.entries) { if (e.t === "p" || e.t === "pr2") paramsRef = { seq: row.seq, entry: e }; else staticInputs.push({ seq: row.seq, entry: e }); }
          }
          staticCache = { scopedJobId: job.scopedJobId, connId: snapConn, staticInputs, paramsRef };
        }
        const { staticInputs, paramsRef } = staticCache;
        const streamInputs = job.streamingInput ? this.store.readBundleManifestsSync(job.scopedJobId, "stream_in").flatMap((r) => r.entries.map((entry) => ({ seq: r.seq, entry }))) : [];

        const planned: Array<{ frame: Uint8Array; stage: number; idx: number; off: number; seq: bigint }> = [];
        let st = snapStage, idx = snapIdx, off = snapOff, seq = snapSeq, bytes = 0;

        while (planned.length < INPUT_BATCH_MAX_CHUNKS && bytes < INPUT_BATCH_MAX_BYTES && st < 4) {
          if (st === 0) {
            if (idx >= staticInputs.length) { st = 1; idx = 0; off = 0; continue; }
            const item = staticInputs[idx]!, e = item.entry;
            if (e.t === "u") {
              seq++;
              const nextSt = idx + 1 >= staticInputs.length ? 1 : 0, nextIdx = nextSt === 0 ? idx + 1 : 0;
              planned.push({ frame: pb.encodeAttemptDownWsFrame({ msg: { case: "input", value: { sequence: seq, data: EMPTY_BYTES, last: false, metadata: e.m ?? {}, objectIndex: idx, uri: e.u, parameterChunk: false, objectEnd: true } } }), stage: nextSt, idx: nextIdx, off: 0, seq });
              st = nextSt; idx = nextIdx; off = 0; continue;
            }
            const take = Math.min(chunkLimit, INPUT_BATCH_MAX_BYTES - bytes, Math.max(0, e.l - off));
            const sl = take > 0 ? await this.store.readEntrySlice(job.scopedJobId, "static_in", item.seq, e, off, take, nowMs) : EMPTY_BYTES;
            const end = off + sl.byteLength >= e.l;
            seq++; bytes += sl.byteLength;
            const frame = pb.encodeAttemptDownWsFrame({ msg: { case: "input", value: { sequence: seq, data: sl, last: false, metadata: off === 0 && "m" in e && e.m ? e.m : {}, objectIndex: idx, uri: "", parameterChunk: false, objectEnd: end } } });
            if (end) { st = idx + 1 >= staticInputs.length ? 1 : 0; idx = st === 0 ? idx + 1 : 0; off = 0; } else off += sl.byteLength;
            planned.push({ frame, stage: st, idx, off, seq });
          } else if (st === 1) {
            if (!paramsRef || paramsRef.entry.t === "u" || paramsRef.entry.l === 0) { st = job.streamingInput ? 2 : 3; idx = 0; off = 0; continue; }
            const e = paramsRef.entry, take = Math.min(chunkLimit, INPUT_BATCH_MAX_BYTES - bytes, Math.max(0, e.l - off));
            const sl = await this.store.readEntrySlice(job.scopedJobId, "static_in", paramsRef.seq, e, off, take, nowMs);
            const end = off + sl.byteLength >= e.l;
            seq++; bytes += sl.byteLength;
            const frame = pb.encodeAttemptDownWsFrame({ msg: { case: "input", value: { sequence: seq, data: sl, last: false, metadata: {}, objectIndex: undefined, uri: "", parameterChunk: true, objectEnd: end } } });
            if (end) { st = job.streamingInput ? 2 : 3; idx = 0; off = 0; } else off += sl.byteLength;
            planned.push({ frame, stage: st, idx, off, seq });
          } else if (st === 2) {
            if (idx >= streamInputs.length) { if (job.inputEnded) { st = 3; off = 0; continue; } break; }
            const item = streamInputs[idx]!, e = item.entry, totalLen = e.t === "u" ? 0 : e.l;
            const take = Math.min(chunkLimit, INPUT_BATCH_MAX_BYTES - bytes, Math.max(0, totalLen - off));
            const sl = take > 0 ? await this.store.readEntrySlice(job.scopedJobId, "stream_in", item.seq, e, off, take, nowMs) : EMPTY_BYTES;
            const end = off + sl.byteLength >= totalLen;
            seq++; bytes += sl.byteLength;
            const frame = pb.encodeAttemptDownWsFrame({ msg: { case: "input", value: { sequence: seq, data: sl, last: false, metadata: off === 0 && "m" in e && e.m ? e.m : {}, objectIndex: staticInputs.length + idx, uri: "", parameterChunk: false, objectEnd: end } } });
            if (end) { idx++; off = 0; } else off += sl.byteLength;
            planned.push({ frame, stage: st, idx, off, seq });
          } else {
            seq++; st = 4;
            planned.push({ frame: pb.encodeAttemptDownWsFrame({ msg: { case: "input", value: { sequence: seq, data: EMPTY_BYTES, last: true, metadata: {}, objectIndex: undefined, uri: "", parameterChunk: false, objectEnd: false } } }), stage: 4, idx, off: 0, seq });
            break;
          }
        }

        if (this.disposed) return;
        const live = this.leases.get(leaseId);
        if (!live || live.cancelling || live.attemptConnId !== snapConn || live.inputSeq !== snapSeq || ws.readyState !== WS_READY_STATE_OPEN) return;
        if (!planned.length) {
          if (st !== snapStage) this.store.transactionSync(() => { live.inputStage = st; live.inputItemIdx = idx; live.inputByteOff = off; this.persistLeaseInputCursorInTxn(live); });
          return;
        }

        let sent = 0, lastPlan: (typeof planned)[number] | null = null;
        for (const p of planned) {
          if (sent > 0 && ws.bufferedAmount + p.frame.byteLength > INPUT_BATCH_MAX_BYTES) break;
          const permit = this.isolateBudget.tryAcquireOutboundSync(ws, p.frame.byteLength);
          if (!permit) break;
          try { ws.send(p.frame); permit.completeSend(); lastPlan = p; sent++; } catch { permit.abort(); break; }
        }
        if (lastPlan) {
          const cp = lastPlan;
          this.store.transactionSync(() => { live.inputStage = cp.stage; live.inputItemIdx = cp.idx; live.inputByteOff = cp.off; live.inputSeq = cp.seq; this.persistLeaseInputCursorInTxn(live); });
        }
        if (!sent || live.inputStage >= 4 || ws.bufferedAmount >= INPUT_BATCH_MAX_BYTES) return;
        await Promise.resolve();
      }
    } finally { this.pumpingAttempts.delete(leaseId); }
  },

  async handleLiveAttemptFrame(this: NativeEngine, ws: NativeWebSocket, att: SocketAttachment, frame: pb.Frame, nowMs: number): Promise<void> {
    if (frame.data.byteLength > this.config.maxChunkBytes) throw GrpcStatusError.invalidArgument(`frame of ${frame.data.byteLength} bytes exceeds max_chunk_bytes ${this.config.maxChunkBytes}`);
    const metaBytes = metadataByteLen(frame.metadata);
    if (metaBytes > MAX_METADATA_BYTES) throw GrpcStatusError.invalidArgument("frame metadata is too large");
    const lease = this.leases.get(att.id);
    if (!lease || lease.cancelling || lease.attemptConnId !== att.connId) { sendAttemptFinished(this, ws, pb.AttemptFinishedStatus.FENCED, "lease is no longer active"); return; }
    const job = this.jobs.get(lease.scopedJobId);
    if (!job || job.currentLeaseId !== lease.leaseId || job.state !== "running") { sendAttemptFinished(this, ws, pb.AttemptFinishedStatus.FENCED, "lease is not the job's current attempt"); return; }
    if (frame.sequence <= lease.lastFrameSeq) { sendAttemptAck(this, ws, lease.lastFrameSeq, BigInt(lease.ackedResultBytes)); return; }
    if (frame.sequence !== lease.lastFrameSeq + 1n) throw GrpcStatusError.invalidArgument(`frame sequence ${frame.sequence} does not follow ${lease.lastFrameSeq}`);

    const eventSize = EVENT_OVERHEAD_BYTES + frame.data.byteLength + metaBytes;
    if (job.callerConnId !== null) {
      const invokeWs = this.socketsByConnId.get(job.callerConnId);
      const failStalled = async (ts: number) => {
        this.store.transactionSync(() => this.failJobInTxn(job.scopedJobId, RUNTIME_CODES.CONSUMER_STALLED, `consumer did not read output for ${Math.floor(this.config.consumerStallTimeoutMs / 1000)}s`, ts));
        await this.notifyJobFollowers(job.scopedJobId);
        sendAttemptFinished(this, ws, pb.AttemptFinishedStatus.FENCED, "the job's consumer stopped reading");
      };
      if (job.eventLogBytes + eventSize > this.config.perJobEventCapBytes || (invokeWs && invokeWs.bufferedAmount >= this.config.perJobEventCapBytes)) {
        if (job.stalledSinceMs === null) { job.stalledSinceMs = nowMs; this.syncJobTimerTracking(job); await this.refreshAlarm(nowMs); }
        if (nowMs - job.stalledSinceMs >= this.config.consumerStallTimeoutMs) { await failStalled(nowMs); return; }
        await new Promise<void>((r) => setTimeout(r, Math.max(10, Math.min(250, this.config.consumerStallTimeoutMs - (nowMs - job.stalledSinceMs!)))));
        if (!this.leases.has(lease.leaseId) || lease.cancelling || lease.attemptConnId !== att.connId) return;
        if (job.eventLogBytes + eventSize > this.config.perJobEventCapBytes) {
          const reNow = this.host.nowMs();
          if (reNow - (job.stalledSinceMs ?? nowMs) >= this.config.consumerStallTimeoutMs) { await failStalled(reNow); return; }
          throw GrpcStatusError.resourceExhausted("primary consumer event buffer full");
        }
      }
    }

    this.store.transactionSync(() => {
      lease.lastFrameSeq = frame.sequence;
      if (job.callerConnId !== null && !frame.progress) lease.exposed = true;
      const ss = splitU64(lease.lastFrameSeq);
      this.store.exec(`UPDATE native_active_leases SET last_frame_seq_hi = ?, last_frame_seq_lo = ?, exposed = ? WHERE lease_id = ?`, ss.hi, ss.lo, lease.exposed ? 1 : 0, lease.leaseId);
      const hasMeta = Object.keys(frame.metadata).length > 0;
      this.appendJobEventInTxn(job, lease.attemptId, frame.progress ? "progress" : "output", hasMeta || frame.progress ? { metadata: frame.metadata, progress: frame.progress } : null, frame.data, eventSize, nowMs);
      const ls = splitU64(job.lastSequence);
      this.store.exec(`UPDATE native_jobs SET last_seq_hi = ?, last_seq_lo = ?, event_log_count = ?, event_log_bytes = ? WHERE scoped_job_id = ?`, ls.hi, ls.lo, job.eventLogCount, job.eventLogBytes, job.scopedJobId);
    });
    sendAttemptAck(this, ws, lease.lastFrameSeq, BigInt(lease.ackedResultBytes));
    await this.notifyJobFollowers(job.scopedJobId);
  },

  async handleLiveAttemptResultChunk(this: NativeEngine, ws: NativeWebSocket, att: SocketAttachment, chunk: pb.ResultChunk, nowMs: number): Promise<void> {
    if (chunk.data.byteLength > this.config.maxChunkBytes) throw GrpcStatusError.invalidArgument(`result chunk of ${chunk.data.byteLength} bytes exceeds max_chunk_bytes ${this.config.maxChunkBytes}`);
    if (chunk.uri.length > 0 && chunk.data.byteLength > 0) throw GrpcStatusError.invalidArgument("a URI result carries no data");
    const lease = this.leases.get(att.id);
    if (!lease || lease.cancelling || lease.attemptConnId !== att.connId) { sendAttemptFinished(this, ws, pb.AttemptFinishedStatus.FENCED, "lease is no longer active"); return; }
    const expected = lease.curObjIndex ?? lease.nextObjIndex;
    if (chunk.index !== expected) throw GrpcStatusError.invalidArgument(`result chunk for object ${chunk.index} while object ${expected} is expected`);

    const isStart = lease.curObjIndex === null;
    if (isStart && chunk.last && lease.inlineResultBlob.byteLength + chunk.data.byteLength <= BUNDLE_INLINE_MAX_BYTES) {
      this.store.transactionSync(() => {
        const mb = metadataByteLen(chunk.metadata);
        const added = Number(resultObjectAccountedBytes({ metadata: chunk.metadata, uri: chunk.uri, dataByteLength: chunk.data.byteLength }));
        lease.totalResultBytes += added; this.totalResultBytesHeld += added;
        if (lease.nextObjIndex >= MAX_OBJECTS || mb > MAX_METADATA_BYTES || lease.totalResultBytes > this.config.maxInlineTotalBytes || chunk.data.byteLength > this.config.maxInlineObjectBytes) {
          lease.resultTooLarge = true; lease.completedObjs = []; lease.inlineResultBlob = EMPTY_BYTES;
        } else if (chunk.uri.length > 0) {
          lease.completedObjs.push({ kind: "uri", uri: chunk.uri, metadata: { ...chunk.metadata }, byteLen: 0 });
        } else {
          const offset = lease.inlineResultBlob.byteLength;
          if (chunk.data.byteLength > 0) lease.inlineResultBlob = concatBytes([lease.inlineResultBlob, chunk.data], offset + chunk.data.byteLength);
          lease.completedObjs.push({ kind: "inline", metadata: { ...chunk.metadata }, inlineOffset: offset, byteLen: chunk.data.byteLength });
        }
        lease.nextObjIndex = chunk.index + 1; lease.ackedResultBytes = lease.totalResultBytes;
        this.persistLeaseResultStateInTxn(lease);
      });
      sendAttemptAck(this, ws, lease.lastFrameSeq, BigInt(lease.ackedResultBytes));
      return;
    }

    if (isStart && chunk.data.byteLength > 0) this.store.recordLargeJob(nowMs);
    let sealNeeded = false, sealUpTo = 0, isOverflow = false;
    this.store.transactionSync(() => {
      if (lease.curObjIndex === null) {
        const mb = metadataByteLen(chunk.metadata), hdr = OBJECT_OVERHEAD + mb + utf8ByteLen(chunk.uri);
        lease.totalResultBytes += hdr; this.totalResultBytesHeld += hdr;
        Object.assign(lease, { curObjIndex: chunk.index, curObjMeta: { ...chunk.metadata }, curObjUri: chunk.uri, curObjBytes: 0, tailBytes: 0, tailNextChunkSeq: 0, nextSegIndex: 0 });
        if (lease.nextObjIndex >= MAX_OBJECTS || mb > MAX_METADATA_BYTES) lease.resultTooLarge = true;
      }
      lease.curObjBytes += chunk.data.byteLength; lease.totalResultBytes += chunk.data.byteLength; this.totalResultBytesHeld += chunk.data.byteLength;
      if (lease.totalResultBytes > this.config.maxInlineTotalBytes || lease.curObjBytes > this.config.maxInlineObjectBytes) lease.resultTooLarge = true;
      isOverflow = lease.resultTooLarge;
      const cSeq = lease.tailNextChunkSeq++;
      lease.tailBytes += chunk.data.byteLength;
      if (!isOverflow && chunk.data.byteLength > 0) {
        this.store.exec(`INSERT INTO native_upload_tail (lease_id, attempt_conn_id, obj_index, chunk_seq, data) VALUES (?, ?, ?, ?, ?)`, lease.leaseId, att.connId, chunk.index, cSeq, chunk.data);
      }
      if (lease.tailBytes >= UPLOAD_SEGMENT_BYTES || chunk.last || this.config.attemptWindowBytes - (lease.totalResultBytes - lease.ackedResultBytes) < UPLOAD_WINDOW_SLACK_THRESHOLD) {
        sealNeeded = true; sealUpTo = cSeq;
      }
      this.persistLeaseResultStateInTxn(lease);
    });
    if (!sealNeeded) return;

    if (isOverflow) {
      this.store.transactionSync(() => {
        const keys = this.store.exec<{ r2_key: string | null }>(`SELECT r2_key FROM native_upload_segments WHERE lease_id = ? AND r2_key IS NOT NULL`, lease.leaseId).map((r) => r.r2_key!).filter(Boolean);
        if (keys.length) this.store.queuePendingDeleteInTxn(keys, nowMs);
        this.store.exec(`DELETE FROM native_upload_tail WHERE lease_id = ?`, lease.leaseId);
        this.store.exec(`DELETE FROM native_upload_segments WHERE lease_id = ?`, lease.leaseId);
        lease.completedObjs = []; lease.inlineResultBlob = EMPTY_BYTES; lease.tailBytes = 0; lease.ackedResultBytes = lease.totalResultBytes;
        if (chunk.last) { lease.curObjIndex = null; lease.nextObjIndex = chunk.index + 1; }
        this.persistLeaseResultStateInTxn(lease);
      });
      sendAttemptAck(this, ws, lease.lastFrameSeq, BigInt(lease.ackedResultBytes));
      return;
    }

    const tailRows = this.store.exec<{ chunk_seq: number; data: Uint8Array }>(
      `SELECT chunk_seq, data FROM native_upload_tail WHERE lease_id = ? AND attempt_conn_id = ? AND obj_index = ? AND chunk_seq <= ? ORDER BY chunk_seq ASC`,
      lease.leaseId, att.connId, chunk.index, sealUpTo,
    );
    const segData = concatBytes(tailRows.map((r) => normalizeBlob(r.data)));
    const inlineSeg = !this.host.r2 || (chunk.last && lease.nextSegIndex === 0 && segData.byteLength <= BUNDLE_INLINE_MAX_BYTES);
    const staged = !inlineSeg && segData.byteLength > 0 ? await this.store.stageR2Blob(segData, nowMs) : null;

    let committed = false;
    this.store.transactionSync(() => {
      const cur = this.leases.get(lease.leaseId);
      if (!cur || cur.cancelling || cur.generation !== this.generation || cur.attemptConnId !== att.connId || cur.curObjIndex !== chunk.index) return;
      if (staged && !this.store.claimStagedUploadsInTxn([staged])) return;
      const segIdx = cur.nextSegIndex++;
      if (segData.byteLength > 0) {
        this.store.exec(`INSERT INTO native_upload_segments (lease_id, attempt_conn_id, obj_index, seg_index, byte_len, r2_key, blob) VALUES (?, ?, ?, ?, ?, ?, ?)`,
          cur.leaseId, att.connId, chunk.index, segIdx, segData.byteLength, staged ? staged.r2Key : null, staged ? null : segData);
      }
      this.store.exec(`DELETE FROM native_upload_tail WHERE lease_id = ? AND attempt_conn_id = ? AND obj_index = ? AND chunk_seq <= ?`, cur.leaseId, att.connId, chunk.index, sealUpTo);
      cur.tailBytes = Math.max(0, cur.tailBytes - segData.byteLength);
      cur.ackedResultBytes = cur.totalResultBytes - cur.tailBytes;
      if (chunk.last) {
        const allSegs = this.store.exec<{ seg_index: number; byte_len: number; r2_key: string | null }>(
          `SELECT seg_index, byte_len, r2_key FROM native_upload_segments WHERE lease_id = ? AND attempt_conn_id = ? AND obj_index = ? ORDER BY seg_index ASC`,
          cur.leaseId, att.connId, chunk.index,
        );
        cur.completedObjs.push({ kind: "segments", metadata: { ...cur.curObjMeta }, byteLen: cur.curObjBytes, segments: allSegs.map((s) => ({ r2Key: s.r2_key, segIndex: Number(s.seg_index), byteLen: Number(s.byte_len) })) });
        Object.assign(cur, { curObjIndex: null, curObjMeta: {}, curObjUri: "", curObjBytes: 0, nextObjIndex: chunk.index + 1, ackedResultBytes: cur.totalResultBytes });
      }
      this.persistLeaseResultStateInTxn(cur);
      committed = true;
    });
    if (!committed) {
      if (staged) await this.store.compensateUnpublishedUploads([staged], nowMs);
      if (!this.leases.has(lease.leaseId) || lease.cancelling) return;
      throw GrpcStatusError.unavailable("result segment staging expired; retry upload");
    }
    if (ws.readyState === WS_READY_STATE_OPEN) sendAttemptAck(this, ws, lease.lastFrameSeq, BigInt(lease.ackedResultBytes));
  },

  async handleLiveAttemptFinish(this: NativeEngine, ws: NativeWebSocket, att: SocketAttachment, finish: pb.Finish, nowMs: number): Promise<void> {
    if (!finish.outcome) throw GrpcStatusError.invalidArgument("Finish requires an outcome");
    const lease = this.leases.get(att.id);
    if (!lease) {
      const recorded = this.lookupRecordedReceiptSync(att.id, att.namespace);
      if (recorded !== null) {
        const ok = outcomeDigest([], this.finishOutcomeError(finish.outcome, false)) === recorded;
        sendAttemptFinished(this, ws, ok ? pb.AttemptFinishedStatus.COMMITTED : pb.AttemptFinishedStatus.REJECTED, ok ? "" : "a different outcome was already recorded for this lease");
      } else sendAttemptFinished(this, ws, pb.AttemptFinishedStatus.FENCED, "lease is no longer active");
      return;
    }
    if (lease.curObjIndex !== null) throw GrpcStatusError.invalidArgument("Finish arrived before the last result chunk");
    if (lease.cancelling) { await releaseCancellingLease(this, ws, lease.leaseId, nowMs); return; }
    if (lease.attemptConnId !== att.connId) { sendAttemptFinished(this, ws, pb.AttemptFinishedStatus.FENCED, "attempt connection was superseded"); return; }

    let errorInfo = this.finishOutcomeError(finish.outcome, lease.resultTooLarge);
    if (errorInfo && !errorInfo.code.length) errorInfo = { ...errorInfo, code: RUNTIME_CODES.WORKER_FAILED };
    const digest = await this.computeLiveLeaseOutcomeDigest(lease, errorInfo, nowMs);

    const cur = this.leases.get(lease.leaseId);
    if (!cur || cur.generation !== this.generation) { sendAttemptFinished(this, ws, pb.AttemptFinishedStatus.FENCED, "lease is no longer active"); return; }
    if (cur.cancelling) { await releaseCancellingLease(this, ws, cur.leaseId, nowMs); return; }
    const job = this.jobs.get(cur.scopedJobId);
    if (!job || job.currentLeaseId !== cur.leaseId || job.state !== "running") { sendAttemptFinished(this, ws, pb.AttemptFinishedStatus.FENCED, "lease is not the job's current attempt"); return; }

    const commitNow = this.host.nowMs(), notifyJobs = new Set<string>([job.scopedJobId]);
    let armedRetry = false;
    this.store.transactionSync(() => {
      if (errorInfo === null) {
        const sess = this.sessions.get(cur.sessionId);
        if (sess) { sess.consecutiveFailures = 0; sess.cooldownUntilMs = 0; }
        this.writeCompletedLeaseOutputsToBundleInTxn(job.scopedJobId, cur, att.connId);
        this.cleanupLeaseUploadsInTxn(cur.leaseId, false, commitNow);
        this.insertReceiptInTxn(cur.leaseId, job.scopedJobId, job.namespace, digest, commitNow);
        this.applyJobTerminalInTxn(job, "succeeded", null, cur.leaseId, digest, commitNow);
        this.releaseLeaseInTxn(cur.leaseId, commitNow);
      } else {
        this.cleanupLeaseUploadsInTxn(cur.leaseId, true, commitNow);
        armedRetry = this.endAttemptWithErrorInTxn(job.scopedJobId, errorInfo, { mode: "release" }, { leaseId: cur.leaseId, digest }, commitNow);
      }
      this.dispatchInTxn(commitNow, notifyJobs);
    });
    if (armedRetry) await this.refreshAlarm(commitNow);
    if (ws.readyState === WS_READY_STATE_OPEN) sendAttemptFinished(this, ws, pb.AttemptFinishedStatus.COMMITTED, "");
    for (const jid of notifyJobs) await this.notifyJobFollowers(jid);
    if (!armedRetry) await this.refreshAlarm(commitNow);
  },

  finishOutcomeError(this: NativeEngine, outcome: pb.FinishOutcome, tooLarge: boolean): StoredErrorInfo | null {
    if (outcome.case === "succeeded") return tooLarge ? { code: RUNTIME_CODES.OUTPUT_TOO_LARGE, message: `result exceeds the inline budget (${MAX_OBJECTS} objects, ${this.config.maxInlineObjectBytes} bytes per object, ${this.config.maxInlineTotalBytes} in total)`, retryable: false } : null;
    if (outcome.case === "failed") return { code: outcome.value.code, message: outcome.value.message, retryable: outcome.value.retryable };
    return { code: RUNTIME_CODES.CANCELLED, message: "worker cancelled the attempt", retryable: false };
  },

  async computeLiveLeaseOutcomeDigest(this: NativeEngine, lease: LeaseMem, error: StoredErrorInfo | null, nowMs: number): Promise<string> {
    if (error !== null) return outcomeDigest([], error);
    if (!lease.completedObjs.some((o) => o.kind === "segments")) {
      return outcomeDigest(lease.completedObjs.map((o) =>
        o.kind === "uri" ? { kind: "uri", uri: o.uri ?? "", metadata: o.metadata }
          : { kind: "inline", data: lease.inlineResultBlob.subarray(o.inlineOffset ?? 0, (o.inlineOffset ?? 0) + o.byteLen), metadata: o.metadata }), null);
    }
    const store = this.store, leaseId = lease.leaseId, connId = lease.attemptConnId!;
    const streamObjs: StreamingCanonicalObjectInput[] = lease.completedObjs.map((o, objIdx) => {
      if (o.kind === "uri") return { kind: "uri", uri: o.uri ?? "", metadata: o.metadata };
      if (o.kind === "inline") return { kind: "inline", data: lease.inlineResultBlob.subarray(o.inlineOffset ?? 0, (o.inlineOffset ?? 0) + o.byteLen), metadata: o.metadata };
      const segs = o.segments ?? [];
      return {
        kind: "inline_stream", byteLength: o.byteLen, metadata: o.metadata,
        chunks: (async function* () {
          for (const s of segs) {
            if (s.r2Key) yield await store.readR2Slice(s.r2Key, 0, s.byteLen, nowMs);
            else {
              const row = store.exec<{ blob: Uint8Array | null }>(`SELECT blob FROM native_upload_segments WHERE lease_id = ? AND attempt_conn_id = ? AND obj_index = ? AND seg_index = ?`, leaseId, connId, objIdx, s.segIndex)[0];
              yield row?.blob ? normalizeBlob(row.blob) : EMPTY_BYTES;
            }
          }
        })(),
      };
    });
    return await outcomeDigestStream(streamObjs, null);
  },

  writeCompletedLeaseOutputsToBundleInTxn(this: NativeEngine, scopedJobId: string, lease: LeaseMem, attemptConnId: number): void {
    if (!lease.completedObjs.length) return;
    const inlineParts: Uint8Array[] = [], entries: BundleManifestEntry[] = [];
    let inlineTotal = 0;
    for (let objIdx = 0; objIdx < lease.completedObjs.length; objIdx++) {
      const obj = lease.completedObjs[objIdx]!, meta = Object.keys(obj.metadata).length ? obj.metadata : undefined;
      if (obj.kind === "uri") entries.push({ t: "u", u: obj.uri ?? "", ...(meta ? { m: meta } : {}) });
      else if (obj.kind === "inline") {
        const sl = lease.inlineResultBlob.subarray(obj.inlineOffset ?? 0, (obj.inlineOffset ?? 0) + obj.byteLen);
        entries.push({ t: "i", o: inlineTotal, l: sl.byteLength, ...(meta ? { m: meta } : {}) });
        if (sl.byteLength) { inlineParts.push(sl); inlineTotal += sl.byteLength; }
      } else {
        const segRefs: SegmentSliceRef[] = [];
        for (const s of obj.segments ?? []) {
          if (s.r2Key) segRefs.push({ k: s.r2Key, o: 0, l: s.byteLen });
          else {
            const row = this.store.exec<{ blob: Uint8Array | null }>(`SELECT blob FROM native_upload_segments WHERE lease_id = ? AND attempt_conn_id = ? AND obj_index = ? AND seg_index = ?`, lease.leaseId, attemptConnId, objIdx, s.segIndex)[0];
            const b = row?.blob ? normalizeBlob(row.blob) : EMPTY_BYTES;
            segRefs.push({ o: inlineTotal, l: b.byteLength });
            if (b.byteLength) { inlineParts.push(b); inlineTotal += b.byteLength; }
          }
        }
        entries.push(segRefs.length === 1 && "k" in segRefs[0]!
          ? { t: "r2", k: segRefs[0]!.k, o: 0, l: obj.byteLen, ...(meta ? { m: meta } : {}) }
          : { t: "segs", l: obj.byteLen, s: segRefs, ...(meta ? { m: meta } : {}) });
      }
    }
    this.store.writeBundleRowsInTxn(scopedJobId, "output", [{ seq: 0, manifest: JSON.stringify(entries), packBlob: inlineTotal ? concatBytes(inlineParts, inlineTotal) : null }]);
  },

  async handleReplayAttemptMessage(this: NativeEngine, ws: NativeWebSocket, att: SocketAttachment, msg: Exclude<pb.AttemptUpVariant, { case: "open" }>, _nowMs: number): Promise<void> {
    const replay = this.replayStates.get(att.connId) as (typeof this.replayStates extends Map<number, infer V> ? V & { _replayChunks?: Uint8Array[][] } : never) | undefined;
    if (!replay) { sendAttemptFinished(this, ws, pb.AttemptFinishedStatus.FENCED, "replay state expired"); return; }

    if (msg.case === "frame") {
      if (msg.value.sequence > replay.lastFrameSeq) replay.lastFrameSeq = msg.value.sequence;
      sendAttemptAck(this, ws, replay.lastFrameSeq, replay.totalResultBytes);
      return;
    }
    if (msg.case === "result") {
      const c = msg.value, expected = replay.curObjIndex ?? replay.nextObjIndex;
      if (c.index !== expected) throw GrpcStatusError.invalidArgument(`result chunk for object ${c.index} while object ${expected} is expected`);
      if (c.uri.length > 0 && c.data.byteLength > 0) throw GrpcStatusError.invalidArgument("a URI result carries no data");
      if (replay.curObjIndex === null) {
        const mb = metadataByteLen(c.metadata);
        replay.totalResultBytes += BigInt(OBJECT_OVERHEAD + mb + utf8ByteLen(c.uri));
        if (replay.nextObjIndex >= MAX_OBJECTS || mb > MAX_METADATA_BYTES) replay.tooLarge = true;
        Object.assign(replay, { curObjIndex: c.index, curObjMeta: { ...c.metadata }, curObjUri: c.uri, curObjBytes: 0, curObjSha: c.uri.length === 0 ? new IncrementalSha256() : null });
      }
      replay.curObjBytes += c.data.byteLength; replay.totalResultBytes += BigInt(c.data.byteLength);
      if (replay.totalResultBytes > BigInt(this.config.maxInlineTotalBytes) || replay.curObjBytes > this.config.maxInlineObjectBytes) replay.tooLarge = true;
      if (!replay.tooLarge && c.uri.length === 0 && c.data.byteLength > 0) {
        replay._replayChunks ??= [];
        (replay._replayChunks[c.index] ??= []).push(new Uint8Array(c.data));
      }
      if (c.last) {
        if (!replay.tooLarge) replay.objectHashes.push(replay.curObjUri ? { kind: "uri", uri: replay.curObjUri, metadata: replay.curObjMeta } : { kind: "inline_prehashed", byteLen: replay.curObjBytes, sha256Bytes: EMPTY_BYTES, metadata: replay.curObjMeta });
        replay.curObjIndex = null; replay.nextObjIndex = c.index + 1;
      }
      sendAttemptAck(this, ws, replay.lastFrameSeq, replay.totalResultBytes);
      return;
    }

    if (replay.curObjIndex !== null) throw GrpcStatusError.invalidArgument("Finish arrived before the last result chunk");
    if (!msg.value.outcome) throw GrpcStatusError.invalidArgument("Finish requires an outcome");
    let err = this.finishOutcomeError(msg.value.outcome, replay.tooLarge);
    if (err && !err.code.length) err = { ...err, code: RUNTIME_CODES.WORKER_FAILED };
    const chunks = replay._replayChunks ?? [];
    const objs: CanonicalObjectInput[] = err === null ? replay.objectHashes.map((o, i) => (o.kind === "uri" ? { kind: "uri", uri: o.uri, metadata: o.metadata } : { kind: "inline_chunks", byteLength: o.byteLen, chunks: chunks[i] ?? [], metadata: o.metadata })) : [];
    const ok = outcomeDigest(objs, err) === replay.recordedDigest;
    this.replayStates.delete(att.connId);
    sendAttemptFinished(this, ws, ok ? pb.AttemptFinishedStatus.COMMITTED : pb.AttemptFinishedStatus.REJECTED, ok ? "" : "a different outcome was already recorded for this lease");
  },
};

export type AttemptHandlers = typeof attemptHandlers;
