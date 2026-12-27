// Client Invoke / Watch sockets and unary Submit / GetJob / Cancel / ListJobs RPCs plus job admission.

import { GrpcStatusError } from "./auth";
import { EVENT_OVERHEAD_BYTES, MAX_IDENTIFIER_BYTES, MAX_INTERFACE_BYTES, MAX_METADATA_BYTES, MAX_OBJECTS, WS_READY_STATE_OPEN, isValidInterfaceName, writeSocketAttachment, type NativeWebSocket, type SocketAttachment } from "./host";
import { encodeScopedId, mergeTraceHeaders, specHash } from "./identity";
import { decodeInlineAssignBundle, serializeSpecJson, splitU64, type DurabilityName, type JobStateName, type StoredObject, type StoredSpecMetadata } from "./store";
import { utf8ByteLen } from "./utf8";
import * as pb from "./proto";
import { INLINE_ASSIGN_CACHE_MAX_BYTES, JobRecord, metadataByteLen, protoStateToName, toNumberClamped, type JobMem, type WatcherMem } from "./engine-types";
import type { NativeEngine } from "./engine";

export const clientHandlers = {
  async handleInvokeSocketMessage(this: NativeEngine, ws: NativeWebSocket, att: SocketAttachment, bytes: Uint8Array, nowMs: number): Promise<void> {
    const req = pb.decodeInvokeRequest(bytes);
    if (att.handshakeDone === 0) {
      if (req.msg?.case !== "start") throw GrpcStatusError.invalidArgument("first invocation message must be Start");
      await this.handleInvokeStart(ws, att, req.msg.value, nowMs);
      return;
    }
    const job = this.jobs.get(att.id);
    if (!job || !job.streamingInput || job.inputEnded) throw GrpcStatusError.invalidArgument("unexpected invocation input message");

    if (req.msg?.case === "input") {
      const chunk = req.msg.value;
      if (chunk.data.byteLength > this.config.maxInlineObjectBytes) throw GrpcStatusError.invalidArgument(`streaming input chunk of ${chunk.data.byteLength} bytes exceeds ${this.config.maxInlineObjectBytes}`);
      if (metadataByteLen(chunk.metadata) > MAX_METADATA_BYTES) throw GrpcStatusError.invalidArgument("streaming input metadata is too large");
      const nextTotal = job.totalInputBytes + chunk.data.byteLength;
      if (nextTotal > this.config.maxInlineTotalBytes) throw GrpcStatusError.invalidArgument(`inputs and params total ${nextTotal} bytes, above ${this.config.maxInlineTotalBytes}`);
      if (this.totalInputBytesHeld + chunk.data.byteLength > this.config.maxPendingBytes) throw GrpcStatusError.resourceExhausted("input budget is exhausted");

      const ok = await this.store.appendStreamInputChunk(job.scopedJobId, chunk.data, chunk.metadata, nowMs, () => {
        const cur = this.jobs.get(job.scopedJobId);
        if (!cur || cur.callerConnId !== att.connId || cur.inputEnded || (cur.state !== "queued" && cur.state !== "running")) return false;
        cur.streamChunkCount++; cur.totalInputBytes += chunk.data.byteLength; this.totalInputBytesHeld += chunk.data.byteLength;
        this.store.exec(`UPDATE native_jobs SET stream_chunk_count = ?, total_input_bytes = ? WHERE scoped_job_id = ?`, cur.streamChunkCount, cur.totalInputBytes, cur.scopedJobId);
        return true;
      });
      if (ok && job.currentLeaseId) await this.pumpAttemptInputs(job.currentLeaseId);
      return;
    }
    if (req.msg?.case === "inputEnd") {
      this.store.transactionSync(() => {
        const cur = this.jobs.get(job.scopedJobId);
        if (!cur || cur.callerConnId !== att.connId) return;
        cur.inputEnded = true;
        this.store.exec(`UPDATE native_jobs SET input_ended = 1 WHERE scoped_job_id = ?`, cur.scopedJobId);
      });
      if (job.currentLeaseId) await this.pumpAttemptInputs(job.currentLeaseId);
      return;
    }
    throw GrpcStatusError.invalidArgument("unexpected invocation input message");
  },

  async admitEphemeralJob(this: NativeEngine, namespace: string, start: pb.InvokeStart, nowMs: number) {
    if (!start.spec) throw GrpcStatusError.invalidArgument("spec is required");
    const normalized = this.normalizeJobSpec(start.spec, "ephemeral");
    const usesLarge = this.specUsesMultiChunkOrR2(normalized.inputs, normalized.params, start.streamingInput);
    const estRetained = 4_096 + normalized.totalPayloadBytes;
    const shed = this.store.checkNewJobAdmission(nowMs, estRetained, usesLarge);
    if (shed !== null) throw GrpcStatusError.resourceExhausted(shed);
    this.checkQueueAndInputBudgets(namespace, normalized.spec.demand.interface, normalized.totalPayloadBytes);
    const rawJobId = crypto.randomUUID(), scopedJobId = encodeScopedId(namespace, rawJobId);
    const bundlePlan = await this.store.prepareObjectBundle(normalized.inputs, normalized.params, nowMs);
    if (usesLarge || bundlePlan.stagedUploads.length > 0) this.store.recordLargeJob(nowMs);
    return { rawJobId, scopedJobId, normalized, estRetained, bundlePlan };
  },

  async handleInvokeStart(this: NativeEngine, ws: NativeWebSocket, att: SocketAttachment, start: pb.InvokeStart, nowMs: number): Promise<void> {
    if (!start.spec) throw GrpcStatusError.invalidArgument("spec is required");
    const trace = this.pendingInvokeTraceHeaders.get(att.connId);
    if (trace) { this.pendingInvokeTraceHeaders.delete(att.connId); mergeTraceHeaders(start.spec.metadata, trace); }
    const { rawJobId, scopedJobId, normalized, estRetained, bundlePlan } = await this.admitEphemeralJob(att.namespace, start, nowMs);

    const notifyJobs = new Set<string>([scopedJobId]);
    let committed = false, createdJob: JobMem | null = null;
    this.store.transactionSync(() => {
      if (ws.readyState !== WS_READY_STATE_OPEN || !this.store.claimStagedUploadsInTxn(bundlePlan.stagedUploads)) return;
      writeSocketAttachment(ws, { ...att, id: scopedJobId, handshakeDone: 1, lastSeenAtMs: nowMs });
      createdJob = this.insertAcceptedJobInTxn({
        scopedJobId, rawJobId, namespace: att.namespace, durability: "ephemeral", specHash: "", spec: normalized.spec,
        maxAttempts: normalized.maxAttempts, totalInputBytes: normalized.totalPayloadBytes, retainedBytesEst: estRetained,
        callerConnId: att.connId, streamingInput: start.streamingInput, bundleRows: bundlePlan.rows, nowMs,
      });
      this.dispatchPairInTxn(att.namespace, normalized.spec.demand.interface, nowMs, notifyJobs);
      committed = true;
    });
    if (!committed) { await this.store.compensateUnpublishedUploads(bundlePlan.stagedUploads, nowMs); throw GrpcStatusError.unavailable("failed to commit InvokeStart"); }
    for (const jid of notifyJobs) await this.notifyJobFollowers(jid);
    await this.refreshAlarmForAddedJob(createdJob, nowMs);
  },

  async handleExecuteRpc(this: NativeEngine, namespace: string, start: pb.InvokeStart, signal: AbortSignal | undefined, nowMs: number): Promise<pb.ExecutionEventInput> {
    const { rawJobId, scopedJobId, normalized, estRetained, bundlePlan } = await this.admitEphemeralJob(namespace, start, nowMs);
    if (signal?.aborted) { await this.store.compensateUnpublishedUploads(bundlePlan.stagedUploads, nowMs); throw GrpcStatusError.unavailable("execution aborted before start"); }

    let resolveWaiter!: (ev: pb.ExecutionEventInput) => void, rejectWaiter!: (err: Error) => void;
    const waitPromise = new Promise<pb.ExecutionEventInput>((res, rej) => { resolveWaiter = res; rejectWaiter = rej; });
    this.executeWaiters.set(scopedJobId, { resolve: resolveWaiter, reject: rejectWaiter });

    const notifyJobs = new Set<string>([scopedJobId]);
    let committed = false, createdJob: JobMem | null = null;
    this.store.transactionSync(() => {
      if (!this.store.claimStagedUploadsInTxn(bundlePlan.stagedUploads)) return;
      createdJob = this.insertAcceptedJobInTxn({
        scopedJobId, rawJobId, namespace, durability: "ephemeral", specHash: "", spec: normalized.spec,
        maxAttempts: normalized.maxAttempts, totalInputBytes: normalized.totalPayloadBytes, retainedBytesEst: estRetained,
        callerConnId: null, streamingInput: false, bundleRows: bundlePlan.rows, nowMs,
      });
      this.dispatchPairInTxn(namespace, normalized.spec.demand.interface, nowMs, notifyJobs);
      committed = true;
    });
    if (!committed) {
      this.executeWaiters.delete(scopedJobId);
      await this.store.compensateUnpublishedUploads(bundlePlan.stagedUploads, nowMs);
      throw GrpcStatusError.unavailable("failed to commit execute request");
    }

    const onAbort = () => {
      const waiter = this.executeWaiters.get(scopedJobId);
      if (!waiter) return;
      this.executeWaiters.delete(scopedJobId);
      const cancelNow = this.host.nowMs(), job = this.jobs.get(scopedJobId);
      if (job && (job.state === "queued" || job.state === "running")) {
        const abortNotify = new Set<string>([scopedJobId]);
        this.store.transactionSync(() => { this.cancelJobInTxn(scopedJobId, "caller disconnected", cancelNow); this.dispatchInTxn(cancelNow, abortNotify); });
        for (const jid of abortNotify) void this.notifyJobFollowers(jid);
        void this.refreshAlarm(cancelNow);
      }
      waiter.reject(GrpcStatusError.unavailable("caller disconnected"));
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    try {
      for (const jid of notifyJobs) await this.notifyJobFollowers(jid);
      await this.refreshAlarmForAddedJob(createdJob, nowMs);
      return await waitPromise;
    } finally { signal?.removeEventListener("abort", onAbort); this.executeWaiters.delete(scopedJobId); }
  },

  async handleWatchSocketMessage(this: NativeEngine, ws: NativeWebSocket, att: SocketAttachment, bytes: Uint8Array, nowMs: number): Promise<void> {
    if (att.handshakeDone === 1) throw GrpcStatusError.invalidArgument("unexpected watch message");
    const req = pb.decodeWatchRequest(bytes);
    const scopedJobId = encodeScopedId(att.namespace, req.jobId);
    const job = this.jobs.get(scopedJobId);
    if (!job) throw GrpcStatusError.notFound(`job '${req.jobId}' does not exist`);
    if (req.afterSequence !== 0n && req.afterSequence < job.evictedThrough) throw GrpcStatusError.outOfRange(`cursor expired; oldest available sequence is ${job.evictedThrough + 1n}`);
    writeSocketAttachment(ws, { ...att, id: scopedJobId, handshakeDone: 1, lastSeenAtMs: nowMs });
    const w: WatcherMem = { watchConnId: att.connId, scopedJobId, rawJobId: job.rawJobId, namespace: att.namespace, afterSeq: req.afterSequence, deliveredSeq: req.afterSequence, finished: false };
    this.store.transactionSync(() => {
      this.watchers.set(att.connId, w);
      let set = this.watchersByJob.get(scopedJobId);
      if (!set) { set = new Set(); this.watchersByJob.set(scopedJobId, set); }
      set.add(att.connId);
      const a = splitU64(w.afterSeq), d = splitU64(w.deliveredSeq);
      this.store.exec(`INSERT INTO native_watchers (watch_conn_id, scoped_job_id, raw_job_id, namespace, after_seq_hi, after_seq_lo, delivered_seq_hi, delivered_seq_lo, finished) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0)`,
        att.connId, scopedJobId, job.rawJobId, att.namespace, a.hi, a.lo, d.hi, d.lo);
    });
    await this.deliverWatcherEvents(att.connId);
  },

  async handleSubmitRpc(this: NativeEngine, namespace: string, req: pb.SubmitRequest, nowMs: number): Promise<pb.SubmitResponse> {
    if (!req.spec) throw GrpcStatusError.invalidArgument("spec is required");
    if (req.conflictPolicy !== pb.ConflictPolicy.CONFLICT_POLICY_UNSPECIFIED && req.conflictPolicy !== pb.ConflictPolicy.FAIL && req.conflictPolicy !== pb.ConflictPolicy.USE_EXISTING) {
      throw GrpcStatusError.invalidArgument("unknown conflict policy");
    }
    const durability: DurabilityName = req.spec.policy?.durability === pb.Durability.EPHEMERAL ? "ephemeral" : "durable";
    const normalized = this.normalizeJobSpec(req.spec, durability);
    const requestedId = req.jobId.trim();
    if (requestedId && utf8ByteLen(requestedId) > MAX_IDENTIFIER_BYTES) throw GrpcStatusError.invalidArgument("job_id is too long");
    const computedHash = requestedId.length > 0 || durability === "durable" ? specHash(normalized.protoForHash, durability) : "";
    const rawJobId = requestedId || crypto.randomUUID(), scopedJobId = encodeScopedId(namespace, rawJobId);

    const existing = this.jobs.get(scopedJobId);
    if (existing) {
      this.checkSubmitConflict(rawJobId, existing.specHash, computedHash, req.conflictPolicy);
      return { job: await this.jobMemToProto(existing, false, nowMs), created: false };
    }
    const usesLarge = this.specUsesMultiChunkOrR2(normalized.inputs, normalized.params, false);
    const estRetained = 4_096 + (usesLarge ? 2_048 : normalized.totalPayloadBytes);
    const shed = this.store.checkNewJobAdmission(nowMs, estRetained, usesLarge);
    if (shed !== null) throw GrpcStatusError.resourceExhausted(shed);
    this.checkQueueAndInputBudgets(namespace, normalized.spec.demand.interface, normalized.totalPayloadBytes);
    const bundlePlan = await this.store.prepareObjectBundle(normalized.inputs, normalized.params, nowMs);
    if (usesLarge || bundlePlan.stagedUploads.length > 0) this.store.recordLargeJob(nowMs);

    const notifyJobs = new Set<string>();
    let raceExisting: JobMem | null = null, createdJob: JobMem | null = null;
    try {
      this.store.transactionSync(() => {
        const cur = this.jobs.get(scopedJobId);
        if (cur) { this.checkSubmitConflict(rawJobId, cur.specHash, computedHash, req.conflictPolicy); raceExisting = cur; return; }
        if (!this.store.claimStagedUploadsInTxn(bundlePlan.stagedUploads)) throw GrpcStatusError.unavailable("input staging expired; retry submission");
        createdJob = this.insertAcceptedJobInTxn({
          scopedJobId, rawJobId, namespace, durability, specHash: computedHash, spec: normalized.spec,
          maxAttempts: normalized.maxAttempts, totalInputBytes: normalized.totalPayloadBytes, retainedBytesEst: estRetained,
          callerConnId: null, streamingInput: false, bundleRows: bundlePlan.rows, nowMs,
        });
        this.dispatchPairInTxn(namespace, normalized.spec.demand.interface, nowMs, notifyJobs);
      });
    } catch (err) { await this.store.compensateUnpublishedUploads(bundlePlan.stagedUploads, nowMs); throw err; }

    if (raceExisting !== null) {
      await this.store.compensateUnpublishedUploads(bundlePlan.stagedUploads, nowMs);
      return { job: await this.jobMemToProto(raceExisting, false, nowMs), created: false };
    }
    for (const jid of notifyJobs) await this.notifyJobFollowers(jid);
    await this.refreshAlarmForAddedJob(createdJob, nowMs);
    return { job: await this.jobMemToProto(createdJob!, false, nowMs), created: true };
  },

  checkSubmitConflict(this: NativeEngine, rawJobId: string, existingHash: string, incomingHash: string, policy: pb.ConflictPolicy): void {
    if (!existingHash) throw GrpcStatusError.alreadyExists(`job '${rawJobId}' exists and was not created by an idempotent submission`);
    if (existingHash !== incomingHash) throw GrpcStatusError.alreadyExists(`job '${rawJobId}' exists with a different specification`);
    if (policy === pb.ConflictPolicy.FAIL) throw GrpcStatusError.alreadyExists(`job '${rawJobId}' already exists`);
  },

  async handleGetJobRpc(this: NativeEngine, namespace: string, req: pb.GetJobRequest, nowMs: number): Promise<pb.Job> {
    const job = this.jobs.get(encodeScopedId(namespace, req.jobId));
    if (!job) throw GrpcStatusError.notFound(`job '${req.jobId}' does not exist`);
    return await this.jobMemToProto(job, req.includeOutputs, nowMs);
  },

  async handleCancelRpc(this: NativeEngine, namespace: string, req: pb.CancelRequest, nowMs: number): Promise<pb.Job> {
    const scopedJobId = encodeScopedId(namespace, req.jobId);
    const job = this.jobs.get(scopedJobId);
    if (!job) throw GrpcStatusError.notFound(`job '${req.jobId}' does not exist`);
    if (job.state === "queued" || job.state === "running") {
      const notifyJobs = new Set<string>([scopedJobId]);
      this.store.transactionSync(() => { this.cancelJobInTxn(scopedJobId, req.reason.trim() || "cancelled", nowMs); this.dispatchInTxn(nowMs, notifyJobs); });
      for (const jid of notifyJobs) await this.notifyJobFollowers(jid);
      await this.refreshAlarm(nowMs);
    }
    return await this.jobMemToProto(job, false, nowMs);
  },

  handleListJobsRpc(this: NativeEngine, namespace: string, req: pb.ListJobsRequest, nowMs: number): pb.ListJobsResponse {
    const states: JobStateName[] = [];
    for (const s of req.states) {
      const n = protoStateToName(s);
      if (!n) throw GrpcStatusError.invalidArgument("unknown job state");
      if (!states.includes(n)) states.push(n);
    }
    let offset = 0;
    if (req.pageToken.trim()) {
      const n = Number(req.pageToken);
      if (!Number.isInteger(n) || n < 0) throw GrpcStatusError.invalidArgument("invalid page_token");
      offset = n;
    }
    const res = this.queryJobsInternal({ states, interfaceName: null, namespace, workerId: null, search: null, fromMs: null, toMs: null, limit: req.limit || 100, offset, histogramBuckets: 0 }, nowMs);
    return { jobs: res.matchedPage.map((j) => this.jobMemToProtoSyncWithoutOutputs(j)), nextPageToken: res.nextPageToken ?? "" };
  },

  normalizeJobSpec(this: NativeEngine, protoSpec: pb.JobSpec, durability: DurabilityName) {
    if (!protoSpec.demand) throw GrpcStatusError.invalidArgument("demand is required");
    const iface = protoSpec.demand.interface;
    if (!iface?.trim()) throw GrpcStatusError.invalidArgument("demand.interface is required");
    if (utf8ByteLen(iface) > MAX_INTERFACE_BYTES || !isValidInterfaceName(iface)) throw GrpcStatusError.invalidArgument(`demand.interface must be 1..=${MAX_INTERFACE_BYTES} bytes with no ASCII whitespace or control characters`);
    if (protoSpec.inputs.length > MAX_OBJECTS) throw GrpcStatusError.invalidArgument(`a job may carry at most ${MAX_OBJECTS} input objects`);

    let totalPayload = protoSpec.params.byteLength, inputMetaBytes = 0;
    const inputs: StoredObject[] = [];
    for (const inp of protoSpec.inputs) {
      if (!inp.body) throw GrpcStatusError.invalidArgument("object body is required");
      if (inp.body.case === "uri") {
        if (!inp.body.value.length) throw GrpcStatusError.invalidArgument("object URI must not be empty");
        const ub = utf8ByteLen(inp.body.value);
        if (ub > MAX_METADATA_BYTES) throw GrpcStatusError.invalidArgument(`object URI of ${ub} bytes exceeds ${MAX_METADATA_BYTES} bytes`);
        inputs.push({ kind: "uri", uri: inp.body.value, metadata: { ...inp.metadata } });
      } else {
        const len = inp.body.value.byteLength;
        if (len > this.config.maxInlineObjectBytes) throw GrpcStatusError.invalidArgument(`input object of ${len} bytes exceeds ${this.config.maxInlineObjectBytes} bytes`);
        totalPayload += len;
        inputs.push({ kind: "inline", data: inp.body.value, metadata: { ...inp.metadata } });
      }
      inputMetaBytes += metadataByteLen(inp.metadata);
    }
    if (protoSpec.params.byteLength > this.config.maxInlineObjectBytes) throw GrpcStatusError.invalidArgument(`params of ${protoSpec.params.byteLength} bytes exceeds ${this.config.maxInlineObjectBytes} bytes`);
    if (totalPayload > this.config.maxInlineTotalBytes) throw GrpcStatusError.invalidArgument(`inputs and params total ${totalPayload} bytes, above ${this.config.maxInlineTotalBytes}`);

    let capKeyBytes = 0;
    for (const [k, v] of Object.entries(protoSpec.demand.requiredCapacity)) {
      if (v < 0n) throw GrpcStatusError.invalidArgument("required capacity cannot be negative");
      capKeyBytes += utf8ByteLen(k);
    }
    const affinityKey = protoSpec.demand.affinityKey ?? "", fairnessKey = protoSpec.policy?.fairnessKey ?? "", concurrencyKey = protoSpec.policy?.concurrencyKey ?? "";
    const [aB, fB, cB] = [utf8ByteLen(affinityKey), utf8ByteLen(fairnessKey), utf8ByteLen(concurrencyKey)];
    if (aB > MAX_IDENTIFIER_BYTES || fB > MAX_IDENTIFIER_BYTES || cB > MAX_IDENTIFIER_BYTES) throw GrpcStatusError.invalidArgument(`routing keys (affinity_key, fairness_key, concurrency_key) must be at most ${MAX_IDENTIFIER_BYTES} bytes`);
    const totalMeta = utf8ByteLen(iface) + aB + fB + cB + metadataByteLen(protoSpec.metadata) + metadataByteLen(protoSpec.demand.requiredAttributes) + metadataByteLen(protoSpec.demand.preferredAttributes) + capKeyBytes + inputMetaBytes;
    if (totalMeta > MAX_METADATA_BYTES) throw GrpcStatusError.invalidArgument(`metadata and attributes total ${totalMeta} bytes, above ${MAX_METADATA_BYTES}`);

    const pol = protoSpec.policy;
    if (pol && pol.durability !== pb.Durability.DURABILITY_UNSPECIFIED && pol.durability !== pb.Durability.EPHEMERAL && pol.durability !== pb.Durability.DURABLE) throw GrpcStatusError.invalidArgument("unknown durability");
    const priority = Math.min(pol?.priority ?? 0, this.config.priorityLevels - 1);
    const maxAttempts = Math.min(Math.max(1, pol && pol.maxAttempts > 0 ? pol.maxAttempts : this.config.defaultMaxAttempts), this.config.maxAttemptsLimit);
    const policyMaxAttempts = pol && pol.maxAttempts > 0 ? pol.maxAttempts : null;
    const optDur = (v?: bigint) => (v && v > 0n ? toNumberClamped(v) : null);
    const qTo = optDur(pol?.queueTimeoutMs), eTo = optDur(pol?.executionTimeoutMs), tTo = optDur(pol?.totalTimeoutMs), sAfter = optDur(pol?.spilloverAfterMs);

    const spec: StoredSpecMetadata = {
      demand: { interface: iface, required_attributes: { ...protoSpec.demand.requiredAttributes }, preferred_attributes: { ...protoSpec.demand.preferredAttributes }, required_capacity: { ...protoSpec.demand.requiredCapacity }, affinity_key: affinityKey },
      policy: { durability, priority, queue_timeout_ms: qTo, execution_timeout_ms: eTo, total_timeout_ms: tTo, spillover_after_ms: sAfter, max_attempts: policyMaxAttempts, fairness_key: fairnessKey, concurrency_key: concurrencyKey },
      metadata: { ...protoSpec.metadata }, params_len: protoSpec.params.byteLength, input_count: inputs.length,
    };
    const protoForHash: pb.JobSpecInput = {
      demand: protoSpec.demand, inputs: protoSpec.inputs, params: protoSpec.params, metadata: protoSpec.metadata,
      policy: { durability: durability === "durable" ? pb.Durability.DURABLE : pb.Durability.EPHEMERAL, priority, queueTimeoutMs: qTo !== null ? BigInt(qTo) : 0n, executionTimeoutMs: eTo !== null ? BigInt(eTo) : 0n, totalTimeoutMs: tTo !== null ? BigInt(tTo) : 0n, spilloverAfterMs: sAfter !== null ? BigInt(sAfter) : 0n, maxAttempts: policyMaxAttempts ?? 0, fairnessKey, concurrencyKey },
    };
    return { spec, inputs, params: protoSpec.params, maxAttempts, totalPayloadBytes: totalPayload, protoForHash };
  },

  checkQueueAndInputBudgets(this: NativeEngine, namespace: string, iface: string, payloadBytes: number): void {
    if (this.activeJobs.size >= this.config.maxPendingJobs) throw GrpcStatusError.resourceExhausted("unfinished job limit reached");
    const maxQueue = this.config.interfaces[iface]?.maxQueue ?? this.config.defaultMaxQueue;
    if ((this.queues.get(namespace)?.get(iface)?.totalLen ?? 0) >= maxQueue) throw GrpcStatusError.resourceExhausted(`queue for interface '${iface}' is full`);
    if (this.totalInputBytesHeld + payloadBytes > this.config.maxPendingBytes) throw GrpcStatusError.resourceExhausted("input budget is exhausted");
  },

  insertAcceptedJobInTxn(this: NativeEngine, p: {
    scopedJobId: string; rawJobId: string; namespace: string; durability: DurabilityName; specHash: string;
    spec: StoredSpecMetadata; maxAttempts: number; totalInputBytes: number; retainedBytesEst: number;
    callerConnId: number | null; streamingInput: boolean; bundleRows: readonly { seq: number; manifest: string; packBlob: Uint8Array | null }[]; nowMs: number;
  }): JobMem {
    const acceptedSeq = (this.generation << 32n) + 1n;
    const qTo = p.spec.policy.queue_timeout_ms ?? this.config.interfaces[p.spec.demand.interface]?.queueTimeoutMs ?? null;
    const queueDeadlineMs = qTo !== null ? p.nowMs + qTo : null;
    const totalDeadlineMs = p.spec.policy.total_timeout_ms !== null ? p.nowMs + p.spec.policy.total_timeout_ms : null;
    const spilloverAtMs = Object.keys(p.spec.demand.preferred_attributes).length > 0 && p.spec.policy.spillover_after_ms !== null ? p.nowMs + p.spec.policy.spillover_after_ms : null;
    const qSeq = ++this.queueSeq;

    const job: JobMem = new JobRecord({
      scopedJobId: p.scopedJobId, rawJobId: p.rawJobId, namespace: p.namespace, interfaceName: p.spec.demand.interface, state: "queued",
      durability: p.durability, specHash: p.specHash, specParsed: p.spec, specRawJson: null, priority: p.spec.policy.priority,
      fairnessKey: p.spec.policy.fairness_key, concurrencyKey: p.spec.policy.concurrency_key, affinityKey: p.spec.demand.affinity_key,
      maxAttempts: p.maxAttempts, attemptCount: 0, createdAtMs: p.nowMs, updatedAtMs: p.nowMs, queuedSinceMs: p.nowMs, notBeforeMs: 0,
      queueDeadlineMs, totalDeadlineMs, spilloverAtMs, callerConnId: p.callerConnId, streamingInput: p.streamingInput,
      inputEnded: !p.streamingInput, streamChunkCount: 0, totalInputBytes: p.totalInputBytes, retainedBytesEst: p.retainedBytesEst,
      cancelRequested: null, error: null, winningLeaseId: null, resultDigest: null, lastAttemptId: null, lastWorkerId: null, currentLeaseId: null,
      failedWorkers: new Set(), rejectedSessions: new Set(), lastSequence: acceptedSeq, evictedThrough: 0n,
      primaryConsumed: p.callerConnId !== null ? 0n : null, queueSeq: qSeq, eventLogBytes: EVENT_OVERHEAD_BYTES, eventLogCount: 1,
      stalledSinceMs: null, inlineAssign: null,
      pendingEvents: p.callerConnId !== null ? [{ seq: acceptedSeq, attemptId: null, atMs: p.nowMs, kind: "accepted", meta: null, payload: null }] : null,
    });

    const lastS = splitU64(job.lastSequence), primS = job.primaryConsumed !== null ? splitU64(job.primaryConsumed) : null;
    this.store.exec(
      `INSERT INTO native_jobs (scoped_job_id, raw_job_id, namespace, interface_name, state, durability, spec_hash, spec_json, priority, fairness_key, concurrency_key, affinity_key, max_attempts, attempt_count, created_at_ms, updated_at_ms, queued_since_ms, not_before_ms, queue_deadline_ms, total_deadline_ms, spillover_at_ms, caller_conn_id, streaming_input, input_ended, stream_chunk_count, total_input_bytes, retained_bytes_est, cancel_requested, error_json, winning_lease_id, result_digest, last_attempt_id, last_worker_id, failed_workers_json, rejected_sessions_json, last_seq_hi, last_seq_lo, evicted_seq_hi, evicted_seq_lo, primary_seq_hi, primary_seq_lo, event_log_count, event_log_bytes)
       VALUES (?, ?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, 0, ?, ?, NULL, NULL, NULL, NULL, NULL, NULL, '[]', '[]', ?, ?, 0, 0, ?, ?, 1, ?)`,
      job.scopedJobId, job.rawJobId, job.namespace, job.interfaceName, job.durability, job.specHash, serializeSpecJson(job.spec),
      job.priority, job.fairnessKey, job.concurrencyKey, job.affinityKey, job.maxAttempts, job.createdAtMs, job.updatedAtMs, job.queuedSinceMs,
      job.queueDeadlineMs, job.totalDeadlineMs, job.spilloverAtMs, job.callerConnId, job.streamingInput ? 1 : 0, job.inputEnded ? 1 : 0,
      job.totalInputBytes, job.retainedBytesEst, lastS.hi, lastS.lo, primS ? primS.hi : null, primS ? primS.lo : null, EVENT_OVERHEAD_BYTES,
    );
    if (p.bundleRows.length > 0 && (p.spec.input_count > 0 || p.spec.params_len > 0)) this.store.writeBundleRowsInTxn(job.scopedJobId, "static_in", p.bundleRows);
    this.store.exec(`INSERT INTO native_job_events (scoped_job_id, seq_hi, seq_lo, attempt_id, at_ms, kind, meta_json, payload, size_bytes) VALUES (?, ?, ?, NULL, ?, 'accepted', NULL, NULL, ?)`, job.scopedJobId, lastS.hi, lastS.lo, p.nowMs, EVENT_OVERHEAD_BYTES);

    if (!job.streamingInput && job.totalInputBytes <= this.config.assignInlineLimit && p.bundleRows.length > 0 && this.inlineAssignCacheBytes + job.totalInputBytes <= INLINE_ASSIGN_CACHE_MAX_BYTES) {
      const dec = decodeInlineAssignBundle(p.bundleRows);
      if (dec !== null && dec.bytes <= this.config.assignInlineLimit) { job.inlineAssign = dec; this.inlineAssignCacheBytes += dec.bytes; }
    }
    this.jobs.set(job.scopedJobId, job); this.activeJobs.add(job.scopedJobId); this.syncJobTimerTracking(job);
    this.store.reservedRetainedBytes += job.retainedBytesEst; this.totalInputBytesHeld += job.totalInputBytes; this.totalEventBytesHeld += EVENT_OVERHEAD_BYTES;
    this.getOrCreateQueue(job.namespace, job.interfaceName).insert(this.config.priorityLevels, job.priority, job.fairnessKey, { seq: qSeq, scopedJobId: job.scopedJobId });
    this.committedBatches++; this.committedOps++;
    return job;
  },
};

export type ClientHandlers = typeof clientHandlers;
