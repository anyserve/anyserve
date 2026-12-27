// Shared in-memory structures, resolved configuration, and constants for the native engine.

import {
  DEFAULT_CANCEL_GRACE_MS, DEFAULT_CONSUMER_STALL_TIMEOUT_MS, DEFAULT_HEARTBEAT_INTERVAL_MS,
  DEFAULT_HEARTBEAT_TIMEOUT_MS, DEFAULT_INITIAL_BACKOFF_MS, DEFAULT_MAX_BACKOFF_MS,
  DEFAULT_RECEIPT_RETENTION_MS, DEFAULT_RECONNECT_GRACE_MS, DEFAULT_TERMINAL_RETENTION_MS,
  MAINTENANCE_BUCKET_MS, MAX_ATTEMPT_SOCKETS, MAX_INLINE_OBJECT_BYTES, MAX_INLINE_TOTAL_BYTES,
  MAX_INVOKE_SOCKETS, MAX_PENDING_HANDSHAKE_SOCKETS, MAX_SESSION_SOCKETS, MAX_WATCH_SOCKETS,
  PER_JOB_EVENT_CAP_BYTES, WELCOME_ASSIGN_INLINE_LIMIT, WELCOME_ATTEMPT_WINDOW_BYTES,
  WELCOME_MAX_CHUNK_BYTES, WELCOME_MAX_CONTROL_BYTES, type InterfacePolicyConfig, type NativeHost,
} from "./host";
import type { IncrementalSha256 } from "./identity";
import { joinU64, parseSpecJson, type CompletedAttemptObjectRef, type DurabilityName, type InlineAssignBundle, type JobStateName, type StoredErrorInfo, type StoredSpecMetadata } from "./store";
import { utf8ByteLen } from "./utf8";
import * as pb from "./proto";

export const RUNTIME_CODES = {
  QUEUE_TIMEOUT: "queue_timeout", EXECUTION_TIMEOUT: "execution_timeout", TOTAL_TIMEOUT: "total_timeout",
  CANCELLED: "cancelled", WORKER_FAILED: "worker_failed", WORKER_LOST: "worker_lost",
  WORKER_REJECTED: "worker_rejected", WORKER_PREEMPTED: "worker_preempted", ATTEMPTS_EXHAUSTED: "attempts_exhausted",
  OUTPUT_INTERRUPTED: "output_interrupted", OUTPUT_TOO_LARGE: "output_too_large",
  CONSUMER_STALLED: "consumer_stalled", RECOVERED: "control_plane_restarted",
} as const;

export const PROTOBUF_CONTENT_TYPE = "application/x-protobuf";
export const DEFAULT_FAIRNESS_KEY = "_default";
export const DISPATCH_SCAN = 256;
export const CONN_SEQ_BLOCK = 64;
export const INLINE_ASSIGN_CACHE_MAX_BYTES = 4_194_304;

export function metadataByteLen(m: Record<string, string>): number {
  let sum = 0;
  for (const k in m) sum += utf8ByteLen(k) + utf8ByteLen(m[k]!);
  return sum;
}

export const toNumberClamped = (v: bigint): number =>
  v <= 0n ? 0 : v > BigInt(Number.MAX_SAFE_INTEGER) ? Number.MAX_SAFE_INTEGER : Number(v);

export interface ResolvedEngineConfig {
  heartbeatIntervalMs: number; heartbeatTimeoutMs: number; reconnectGraceMs: number | null; cancelGraceMs: number;
  receiptRetentionMs: number; terminalRetentionMs: number; defaultInitialBackoffMs: number; defaultMaxBackoffMs: number;
  consumerStallTimeoutMs: number; maintenanceBucketMs: number; priorityLevels: number; defaultMaxAttempts: number;
  maxAttemptsLimit: number; defaultMaxQueue: number; defaultMaxInFlightPerKey: number | null; maxPendingJobs: number;
  maxTerminalJobs: number; maxPendingBytes: number; maxResultBytes: number; maxEventBytes: number;
  perJobEventCapBytes: number; eventLogMaxEvents: number; maxInlineObjectBytes: number; maxInlineTotalBytes: number;
  maxControlMessageBytes: number; maxChunkBytes: number; attemptWindowBytes: number; assignInlineLimit: number;
  maxSessionSockets: number; maxAttemptSockets: number; maxInvokeSockets: number; maxWatchSockets: number;
  maxPendingHandshakeSockets: number; interfaces: Record<string, InterfacePolicyConfig>;
}

export function resolveEngineConfig(host: NativeHost): ResolvedEngineConfig {
  const o = host.overrides ?? {};
  return {
    heartbeatIntervalMs: o.heartbeatIntervalMs ?? DEFAULT_HEARTBEAT_INTERVAL_MS,
    heartbeatTimeoutMs: o.heartbeatTimeoutMs ?? DEFAULT_HEARTBEAT_TIMEOUT_MS,
    reconnectGraceMs: o.reconnectGraceMs !== undefined ? o.reconnectGraceMs : DEFAULT_RECONNECT_GRACE_MS,
    cancelGraceMs: o.cancelGraceMs ?? DEFAULT_CANCEL_GRACE_MS,
    receiptRetentionMs: o.receiptRetentionMs ?? DEFAULT_RECEIPT_RETENTION_MS,
    terminalRetentionMs: o.terminalRetentionMs ?? DEFAULT_TERMINAL_RETENTION_MS,
    defaultInitialBackoffMs: o.defaultInitialBackoffMs ?? DEFAULT_INITIAL_BACKOFF_MS,
    defaultMaxBackoffMs: o.defaultMaxBackoffMs ?? DEFAULT_MAX_BACKOFF_MS,
    consumerStallTimeoutMs: o.consumerStallTimeoutMs ?? DEFAULT_CONSUMER_STALL_TIMEOUT_MS,
    maintenanceBucketMs: o.maintenanceBucketMs ?? MAINTENANCE_BUCKET_MS,
    priorityLevels: Math.max(1, o.priorityLevels ?? 4),
    defaultMaxAttempts: Math.max(1, o.defaultMaxAttempts ?? 3),
    maxAttemptsLimit: Math.max(1, o.maxAttemptsLimit ?? 20),
    defaultMaxQueue: Math.max(1, o.defaultMaxQueue ?? 2_000),
    defaultMaxInFlightPerKey: o.defaultMaxInFlightPerKey ?? null,
    maxPendingJobs: Math.max(1, o.maxPendingJobs ?? 2_000),
    maxTerminalJobs: Math.max(1, o.maxTerminalJobs ?? 3_000),
    maxPendingBytes: o.maxPendingBytes ?? 67_108_864,
    maxResultBytes: o.maxResultBytes ?? 67_108_864,
    maxEventBytes: o.maxEventBytes ?? 33_554_432,
    perJobEventCapBytes: o.perJobEventCapBytes ?? PER_JOB_EVENT_CAP_BYTES,
    eventLogMaxEvents: Math.max(2, o.eventLogMaxEvents ?? 8_192),
    maxInlineObjectBytes: o.maxInlineObjectBytes ?? MAX_INLINE_OBJECT_BYTES,
    maxInlineTotalBytes: o.maxInlineTotalBytes ?? MAX_INLINE_TOTAL_BYTES,
    maxControlMessageBytes: o.maxControlMessageBytes ?? WELCOME_MAX_CONTROL_BYTES,
    maxChunkBytes: o.maxChunkBytes ?? WELCOME_MAX_CHUNK_BYTES,
    attemptWindowBytes: o.attemptWindowBytes ?? WELCOME_ATTEMPT_WINDOW_BYTES,
    assignInlineLimit: o.assignInlineLimit ?? WELCOME_ASSIGN_INLINE_LIMIT,
    maxSessionSockets: o.maxSessionSockets ?? MAX_SESSION_SOCKETS,
    maxAttemptSockets: o.maxAttemptSockets ?? MAX_ATTEMPT_SOCKETS,
    maxInvokeSockets: o.maxInvokeSockets ?? MAX_INVOKE_SOCKETS,
    maxWatchSockets: o.maxWatchSockets ?? MAX_WATCH_SOCKETS,
    maxPendingHandshakeSockets: o.maxPendingHandshakeSockets ?? MAX_PENDING_HANDSHAKE_SOCKETS,
    interfaces: o.interfaces ?? {},
  };
}

export interface SessionMem {
  sessionId: string; workerId: string; namespace: string; pool: string; forcedPool: string | null;
  interfaces: string[]; attributes: Record<string, string>; metadata: Record<string, string>;
  totalCapacity: Record<string, bigint>; reservedCapacity: Record<string, bigint>; activeLeases: Set<string>;
  maxConcurrency: number; reportedFree: number; assignedSinceReport: number; draining: boolean; connected: boolean;
  currentConnId: number; connectedAtMs: number; lastSeenMs: number; graceDeadlineMs: number | null;
  consecutiveFailures: number; cooldownUntilMs: number; queued: number; running: number; utilization: number;
  customLoad: Record<string, number>; tokenJti: string | null; tokenExp: number | null;
}

export interface LeaseMem {
  leaseId: string; scopedJobId: string; rawJobId: string; namespace: string; attemptId: string; attemptNumber: number;
  sessionId: string; workerId: string; generation: bigint; reservedCapacity: Record<string, bigint>;
  startedAtMs: number; executionDeadlineMs: number | null; inputsViaAttempt: boolean; accepted: boolean;
  cancelling: boolean; cancelDeadlineMs: number | null; attemptConnId: number | null; lastFrameSeq: bigint;
  exposed: boolean; concurrencyCounted: boolean; inputStage: number; inputItemIdx: number; inputByteOff: number;
  inputSeq: bigint; curObjIndex: number | null; curObjMeta: Record<string, string>; curObjUri: string;
  curObjBytes: number; nextObjIndex: number; tailBytes: number; tailNextChunkSeq: number; nextSegIndex: number;
  totalResultBytes: number; ackedResultBytes: number; resultTooLarge: boolean;
  completedObjs: CompletedAttemptObjectRef[]; inlineResultBlob: Uint8Array;
}

export interface PendingJobEvent {
  seq: bigint; attemptId: string | null; atMs: number;
  kind: "accepted" | "assigned" | "output" | "progress" | "attempt_restarted" | "finished";
  meta: Record<string, unknown> | null; payload: Uint8Array | null;
}

export interface JobMem {
  scopedJobId: string; rawJobId: string; namespace: string; interfaceName: string; state: JobStateName;
  durability: DurabilityName; specHash: string; readonly spec: StoredSpecMetadata; priority: number;
  fairnessKey: string; concurrencyKey: string; affinityKey: string; maxAttempts: number; attemptCount: number;
  createdAtMs: number; updatedAtMs: number; queuedSinceMs: number; notBeforeMs: number;
  queueDeadlineMs: number | null; totalDeadlineMs: number | null; spilloverAtMs: number | null;
  callerConnId: number | null; streamingInput: boolean; inputEnded: boolean; streamChunkCount: number;
  totalInputBytes: number; retainedBytesEst: number; cancelRequested: string | null; error: StoredErrorInfo | null;
  winningLeaseId: string | null; resultDigest: string | null; lastAttemptId: string | null; lastWorkerId: string | null;
  currentLeaseId: string | null; failedWorkers: Set<string>; rejectedSessions: Set<string>; lastSequence: bigint;
  evictedThrough: bigint; primaryConsumed: bigint | null; queueSeq: bigint | null; eventLogBytes: number;
  eventLogCount: number; stalledSinceMs: number | null; inlineAssign: InlineAssignBundle | null;
  pendingEvents: PendingJobEvent[] | null;
}

export interface JobRecordInit extends Omit<JobMem, "spec" | "failedWorkers" | "rejectedSessions"> {
  specParsed: StoredSpecMetadata | null; specRawJson: string | null;
  failedWorkers?: Set<string>; rejectedSessions?: Set<string>;
}

export class JobRecord implements JobMem {
  scopedJobId!: string; rawJobId!: string; namespace!: string; interfaceName!: string; state!: JobStateName;
  durability!: DurabilityName; specHash!: string; priority!: number; fairnessKey!: string; concurrencyKey!: string;
  affinityKey!: string; maxAttempts!: number; attemptCount!: number; createdAtMs!: number; updatedAtMs!: number;
  queuedSinceMs!: number; notBeforeMs!: number; queueDeadlineMs!: number | null; totalDeadlineMs!: number | null;
  spilloverAtMs!: number | null; callerConnId!: number | null; streamingInput!: boolean; inputEnded!: boolean;
  streamChunkCount!: number; totalInputBytes!: number; retainedBytesEst!: number; cancelRequested!: string | null;
  error!: StoredErrorInfo | null; winningLeaseId!: string | null; resultDigest!: string | null;
  lastAttemptId!: string | null; lastWorkerId!: string | null; currentLeaseId!: string | null;
  lastSequence!: bigint; evictedThrough!: bigint; primaryConsumed!: bigint | null; queueSeq!: bigint | null;
  eventLogBytes!: number; eventLogCount!: number; stalledSinceMs!: number | null;
  inlineAssign!: InlineAssignBundle | null; pendingEvents!: PendingJobEvent[] | null;
  private specParsed: StoredSpecMetadata | null;
  private specRawJson: string | null;
  private _failedWorkers: Set<string> | null;
  private _failedWorkersRaw: string | null;
  private _rejectedSessions: Set<string> | null;
  private _rejectedSessionsRaw: string | null;

  constructor(init: JobRecordInit, fromRow?: false);
  constructor(row: Record<string, any>, fromRow: true);
  constructor(src: JobRecordInit | Record<string, any>, fromRow = false) {
    if (fromRow) {
      const r = src as Record<string, any>;
      Object.assign(this, {
        scopedJobId: r.scoped_job_id, rawJobId: r.raw_job_id, namespace: r.namespace, interfaceName: r.interface_name,
        state: r.state, durability: r.durability, specHash: r.spec_hash, priority: r.priority,
        fairnessKey: r.fairness_key, concurrencyKey: r.concurrency_key, affinityKey: r.affinity_key,
        maxAttempts: r.max_attempts, attemptCount: r.attempt_count, createdAtMs: r.created_at_ms, updatedAtMs: r.updated_at_ms,
        queuedSinceMs: r.queued_since_ms, notBeforeMs: r.not_before_ms, queueDeadlineMs: r.queue_deadline_ms ?? null,
        totalDeadlineMs: r.total_deadline_ms ?? null, spilloverAtMs: r.spillover_at_ms ?? null,
        callerConnId: r.caller_conn_id ?? null, streamingInput: r.streaming_input === 1, inputEnded: r.input_ended === 1,
        streamChunkCount: r.stream_chunk_count ?? 0, totalInputBytes: r.total_input_bytes ?? 0, retainedBytesEst: r.retained_bytes_est ?? 0,
        cancelRequested: r.cancel_requested ?? null, error: r.error_json ? JSON.parse(r.error_json) : null,
        winningLeaseId: r.winning_lease_id ?? null, resultDigest: r.result_digest ?? null,
        lastAttemptId: r.last_attempt_id ?? null, lastWorkerId: r.last_worker_id ?? null, currentLeaseId: null,
        lastSequence: joinU64(r.last_seq_hi, r.last_seq_lo), evictedThrough: joinU64(r.evicted_seq_hi, r.evicted_seq_lo),
        primaryConsumed: r.primary_seq_hi !== null ? joinU64(r.primary_seq_hi, r.primary_seq_lo) : null,
        queueSeq: null, eventLogBytes: r.event_log_bytes ?? 0, eventLogCount: r.event_log_count ?? 0,
        stalledSinceMs: null, inlineAssign: null, pendingEvents: null,
      });
      this.specParsed = null; this.specRawJson = r.spec_json;
      this._failedWorkers = null; this._failedWorkersRaw = r.failed_workers_json;
      this._rejectedSessions = null; this._rejectedSessionsRaw = r.rejected_sessions_json;
    } else {
      const { specParsed, specRawJson, failedWorkers, rejectedSessions, ...rest } = src as JobRecordInit;
      Object.assign(this, rest);
      this.specParsed = specParsed; this.specRawJson = specRawJson;
      this._failedWorkers = failedWorkers ?? null; this._failedWorkersRaw = failedWorkers ? null : "[]";
      this._rejectedSessions = rejectedSessions ?? null; this._rejectedSessionsRaw = rejectedSessions ? null : "[]";
    }
  }

  get spec(): StoredSpecMetadata {
    if (this.specParsed === null) { this.specParsed = parseSpecJson(this.specRawJson!); this.specRawJson = null; }
    return this.specParsed;
  }
  get failedWorkers(): Set<string> {
    if (this._failedWorkers === null) { const raw = this._failedWorkersRaw; this._failedWorkersRaw = null; this._failedWorkers = !raw || raw === "[]" ? new Set() : new Set(JSON.parse(raw) as string[]); }
    return this._failedWorkers;
  }
  get rejectedSessions(): Set<string> {
    if (this._rejectedSessions === null) { const raw = this._rejectedSessionsRaw; this._rejectedSessionsRaw = null; this._rejectedSessions = !raw || raw === "[]" ? new Set() : new Set(JSON.parse(raw) as string[]); }
    return this._rejectedSessions;
  }
  static fromDbRow = (r: Record<string, any>) => new JobRecord(r, true);
}

export interface WatcherMem { watchConnId: number; scopedJobId: string; rawJobId: string; namespace: string; afterSeq: bigint; deliveredSeq: bigint; finished: boolean }
export interface ReplayUploadState {
  leaseId: string; namespace: string; recordedDigest: string; lastFrameSeq: bigint; curObjIndex: number | null;
  curObjMeta: Record<string, string>; curObjUri: string; curObjBytes: number; curObjSha: IncrementalSha256 | null;
  nextObjIndex: number; totalResultBytes: bigint; tooLarge: boolean;
  objectHashes: Array<{ kind: "inline_prehashed"; byteLen: number; sha256Bytes: Uint8Array; metadata: Record<string, string> } | { kind: "uri"; uri: string; metadata: Record<string, string> }>;
}

const PROTO_TO_STATE: Partial<Record<pb.JobState, JobStateName>> = {
  [pb.JobState.QUEUED]: "queued", [pb.JobState.RUNNING]: "running", [pb.JobState.SUCCEEDED]: "succeeded",
  [pb.JobState.FAILED]: "failed", [pb.JobState.CANCELLED]: "cancelled",
};
const STATE_TO_PROTO: Record<JobStateName, pb.JobState> = {
  queued: pb.JobState.QUEUED, running: pb.JobState.RUNNING, succeeded: pb.JobState.SUCCEEDED,
  failed: pb.JobState.FAILED, cancelled: pb.JobState.CANCELLED,
};
export const protoStateToName = (s: pb.JobState): JobStateName | null => PROTO_TO_STATE[s] ?? null;
export const nameToProtoState = (s: JobStateName): pb.JobState => STATE_TO_PROTO[s];
