// Native DO SQLite + R2 storage layer.

import {
  BUNDLE_INLINE_MAX_BYTES, BUNDLE_MANIFEST_MAX_BYTES, DEFAULT_R2_RECONCILE_SAFETY_AGE_MS, DEFAULT_R2_STAGING_TTL_MS,
  PREVIEW_MAX_BYTES, QUOTA_HARD_DO_REQUESTS_PER_DAY, QUOTA_HARD_ROWS_READ_PER_DAY, QUOTA_HARD_ROW_WRITES_PER_DAY,
  QUOTA_MAX_DB_PLUS_RESERVED_BYTES, QUOTA_SOFT_DO_REQUESTS_PER_DAY, QUOTA_SOFT_LARGE_JOBS_PER_DAY,
  QUOTA_SOFT_R2_CLASS_A_PER_MONTH, QUOTA_SOFT_R2_CLASS_B_PER_MONTH, QUOTA_SOFT_ROWS_READ_PER_DAY,
  QUOTA_SOFT_ROW_WRITES_PER_DAY, R2_PACK_MAX_BYTES, type NativeDurableStorage, type NativeR2Bucket, type NativeRuntimeOverrides,
} from "./host";
import { utf8ByteLen } from "./utf8";

const utf8Enc = new TextEncoder();
const utf8Dec = new TextDecoder();
const EMPTY_BYTES = new Uint8Array(0);

export type JobStateName = "queued" | "running" | "succeeded" | "failed" | "cancelled";
export type DurabilityName = "durable" | "ephemeral";
export interface StoredErrorInfo { code: string; message: string; retryable: boolean }
export interface StoredObject { kind: "inline" | "uri"; data?: Uint8Array; uri?: string; metadata: Record<string, string> }
export interface StoredDemand { interface: string; required_attributes: Record<string, string>; preferred_attributes: Record<string, string>; required_capacity: Record<string, bigint>; affinity_key: string }
export interface StoredExecutionPolicy { durability: DurabilityName | null; priority: number; queue_timeout_ms: number | null; execution_timeout_ms: number | null; total_timeout_ms: number | null; spillover_after_ms: number | null; max_attempts: number | null; fairness_key: string; concurrency_key: string }
export interface StoredSpecMetadata { demand: StoredDemand; policy: StoredExecutionPolicy; metadata: Record<string, string>; params_len: number; input_count: number }
export type SegmentSliceRef = { k: string; o: number; l: number } | { o: number; l: number };
export type BundleManifestEntry =
  | { t: "i"; o: number; l: number; m?: Record<string, string> }
  | { t: "u"; u: string; m?: Record<string, string> }
  | { t: "r2"; k: string; o: number; l: number; m?: Record<string, string> }
  | { t: "segs"; l: number; s: SegmentSliceRef[]; m?: Record<string, string> }
  | { t: "p"; o: number; l: number }
  | { t: "pr2"; k: string; o: number; l: number };
export interface CompletedAttemptObjectRef { kind: "inline" | "uri" | "segments"; metadata: Record<string, string>; uri?: string; inlineOffset?: number; byteLen: number; segments?: Array<{ r2Key: string | null; segIndex: number; byteLen: number }> }
export interface ObjectPreviewData { kind: "inline" | "uri"; sizeBytes: number | null; uri: string | null; headBytes: Uint8Array | null; metadata: Record<string, string> }
export interface SplitU64 { hi: number; lo: number }
export interface InlineAssignInput { body: { case: "uri"; value: string } | { case: "inline"; value: Uint8Array }; metadata: Record<string, string> }
export interface InlineAssignBundle { inputs: InlineAssignInput[]; params: Uint8Array; bytes: number }
export interface QuotaSnapshot { dayUtc: string; monthUtc: string; doRequests: number; wsMessages: number; rowsWritten: number; rowsRead: number; r2ClassA: number; r2ClassB: number; largeJobs: number; databaseSizeBytes: number; reservedRetainedBytes: number }
export interface StagedR2Upload { uploadId: string; r2Key: string; byteLen: number }
export interface PreparedBundleRow { seq: number; manifest: string; packBlob: Uint8Array | null }
export interface StagedBundlePlan { rows: PreparedBundleRow[]; stagedUploads: StagedR2Upload[] }

export function splitU64(v: bigint): SplitU64 {
  const c = v < 0n ? 0n : v;
  return { hi: Number((c >> 32n) & 0xffffffffn), lo: Number(c & 0xffffffffn) };
}
export function joinU64(hi: number | null | undefined, lo: number | null | undefined): bigint {
  if (hi == null || lo == null) return 0n;
  return hi === 0 ? (lo === 0 ? 0n : BigInt(lo >>> 0)) : (BigInt(hi >>> 0) << 32n) | BigInt(lo >>> 0);
}
export function normalizeBlob(val: unknown): Uint8Array {
  if (val instanceof Uint8Array) return val;
  if (val instanceof ArrayBuffer) return new Uint8Array(val);
  if (ArrayBuffer.isView(val)) return new Uint8Array(val.buffer, val.byteOffset, val.byteLength);
  return typeof val === "string" ? utf8Enc.encode(val) : EMPTY_BYTES;
}

const metaBytes = (m: Record<string, string>) => { let s = 0; for (const k in m) s += utf8ByteLen(k) + utf8ByteLen(m[k]!); return s; };

export function decodeInlineAssignBundle(rows: Iterable<{ manifest: string; pack_blob?: unknown; packBlob?: Uint8Array | null }>): InlineAssignBundle | null {
  let bytes = 0, params: Uint8Array = EMPTY_BYTES;
  const inputs: InlineAssignInput[] = [];
  for (const r of rows) {
    const entries = JSON.parse(r.manifest) as BundleManifestEntry[];
    const raw = r.packBlob ?? r.pack_blob;
    const blob = raw ? normalizeBlob(raw) : EMPTY_BYTES;
    for (const e of entries) {
      if (e.t === "r2" || e.t === "pr2" || e.t === "segs") return null;
      if (e.t === "u") { const m = e.m ?? {}; bytes += utf8ByteLen(e.u) + metaBytes(m); inputs.push({ body: { case: "uri", value: e.u }, metadata: m }); }
      else if (e.t === "i") { const m = e.m ?? {}, sl = blob.slice(e.o, e.o + e.l); bytes += sl.byteLength + metaBytes(m); inputs.push({ body: { case: "inline", value: sl }, metadata: m }); }
      else if (e.t === "p") { params = blob.slice(e.o, e.o + e.l); bytes += params.byteLength; }
    }
  }
  return { inputs, params, bytes };
}

const durToRust = (ms: number | null) => (ms !== null && ms > 0 ? { secs: Math.floor(ms / 1000), nanos: (ms % 1000) * 1_000_000 } : null);
function parseDur(val: unknown): number | null {
  if (typeof val === "number" && Number.isFinite(val) && val > 0) return Math.trunc(val);
  if (val && typeof val === "object" && typeof (val as { secs?: unknown }).secs === "number") {
    const d = val as { secs: number; nanos?: number };
    const ms = d.secs * 1000 + Math.floor((d.nanos ?? 0) / 1_000_000);
    return ms > 0 ? ms : null;
  }
  return null;
}

export function serializeSpecJson(spec: StoredSpecMetadata): string {
  const cap: Record<string, number | string> = {};
  for (const [k, v] of Object.entries(spec.demand.required_capacity)) {
    cap[k] = v >= BigInt(Number.MIN_SAFE_INTEGER) && v <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(v) : v.toString();
  }
  return JSON.stringify({
    demand: { ...spec.demand, required_capacity: cap },
    policy: {
      durability: spec.policy.durability === "durable" ? "Durable" : spec.policy.durability === "ephemeral" ? "Ephemeral" : null,
      priority: spec.policy.priority, queue_timeout: durToRust(spec.policy.queue_timeout_ms),
      execution_timeout: durToRust(spec.policy.execution_timeout_ms), total_timeout: durToRust(spec.policy.total_timeout_ms),
      spillover_after: durToRust(spec.policy.spillover_after_ms), max_attempts: spec.policy.max_attempts,
      fairness_key: spec.policy.fairness_key, concurrency_key: spec.policy.concurrency_key,
    },
    metadata: spec.metadata, params_len: spec.params_len, input_count: spec.input_count,
  });
}

export function parseSpecJson(raw: string): StoredSpecMetadata {
  const p = JSON.parse(raw) as Record<string, any>, d = p.demand ?? {}, pol = p.policy ?? {}, cap: Record<string, bigint> = {};
  if (d.required_capacity && typeof d.required_capacity === "object") {
    for (const [k, v] of Object.entries(d.required_capacity)) {
      if (typeof v === "bigint") cap[k] = v;
      else if (typeof v === "number" && Number.isFinite(v)) cap[k] = BigInt(Math.trunc(v));
      else if (typeof v === "string" && v.trim()) cap[k] = BigInt(v.trim());
    }
  }
  const lowDur = typeof pol.durability === "string" ? pol.durability.toLowerCase() : "";
  return {
    demand: { interface: String(d.interface ?? ""), required_attributes: d.required_attributes ?? {}, preferred_attributes: d.preferred_attributes ?? {}, required_capacity: cap, affinity_key: String(d.affinity_key ?? "") },
    policy: {
      durability: lowDur === "durable" || lowDur === "ephemeral" ? lowDur : null,
      priority: typeof pol.priority === "number" ? pol.priority : 0,
      queue_timeout_ms: parseDur(pol.queue_timeout_ms) ?? parseDur(pol.queue_timeout),
      execution_timeout_ms: parseDur(pol.execution_timeout_ms) ?? parseDur(pol.execution_timeout),
      total_timeout_ms: parseDur(pol.total_timeout_ms) ?? parseDur(pol.total_timeout),
      spillover_after_ms: parseDur(pol.spillover_after_ms) ?? parseDur(pol.spillover_after),
      max_attempts: typeof pol.max_attempts === "number" && pol.max_attempts > 0 ? pol.max_attempts : null,
      fairness_key: String(pol.fairness_key ?? ""), concurrency_key: String(pol.concurrency_key ?? ""),
    },
    metadata: p.metadata ?? {}, params_len: typeof p.params_len === "number" ? p.params_len : 0, input_count: typeof p.input_count === "number" ? p.input_count : 0,
  };
}

export function serializeCapacityJson(cap: Record<string, bigint>): string {
  const keys = Object.keys(cap);
  return keys.length ? JSON.stringify(Object.fromEntries(keys.map((k) => [k, cap[k]!.toString()]))) : "{}";
}
export function parseCapacityJson(raw: string | null | undefined): Record<string, bigint> {
  if (!raw || raw === "{}") return {};
  const out: Record<string, bigint> = {};
  for (const [k, v] of Object.entries(JSON.parse(raw) as Record<string, unknown>)) {
    if (typeof v === "string") out[k] = BigInt(v); else if (typeof v === "number") out[k] = BigInt(Math.trunc(v));
  }
  return out;
}

const SCHEMA_STATEMENTS: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS native_runtime_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID`,
  `CREATE TABLE IF NOT EXISTS native_quota_meter (bucket_key TEXT PRIMARY KEY, day_utc TEXT NOT NULL, month_utc TEXT NOT NULL, do_requests INTEGER NOT NULL, ws_messages INTEGER NOT NULL, rows_written INTEGER NOT NULL, rows_read INTEGER NOT NULL, r2_class_a INTEGER NOT NULL, r2_class_b INTEGER NOT NULL, large_jobs INTEGER NOT NULL) WITHOUT ROWID`,
  `CREATE TABLE IF NOT EXISTS native_sessions (session_id TEXT PRIMARY KEY, worker_id TEXT NOT NULL, namespace TEXT NOT NULL, pool TEXT NOT NULL, forced_pool TEXT, interfaces_json TEXT NOT NULL, attributes_json TEXT NOT NULL, metadata_json TEXT NOT NULL, total_capacity_json TEXT NOT NULL, reserved_capacity_json TEXT NOT NULL, active_leases_json TEXT NOT NULL, max_concurrency INTEGER NOT NULL, reported_free INTEGER NOT NULL, assigned_since_report INTEGER NOT NULL, draining INTEGER NOT NULL, connected INTEGER NOT NULL, current_conn_id INTEGER NOT NULL, connected_at_ms INTEGER NOT NULL, last_seen_ms INTEGER NOT NULL, grace_deadline_ms INTEGER, consecutive_failures INTEGER NOT NULL, cooldown_until_ms INTEGER NOT NULL, queued INTEGER NOT NULL DEFAULT 0, running INTEGER NOT NULL DEFAULT 0, utilization REAL NOT NULL DEFAULT 0, token_jti TEXT, token_exp INTEGER) WITHOUT ROWID`,
  `CREATE TABLE IF NOT EXISTS native_jobs (scoped_job_id TEXT PRIMARY KEY, raw_job_id TEXT NOT NULL, namespace TEXT NOT NULL, interface_name TEXT NOT NULL, state TEXT NOT NULL, durability TEXT NOT NULL, spec_hash TEXT NOT NULL, spec_json TEXT NOT NULL, priority INTEGER NOT NULL, fairness_key TEXT NOT NULL, concurrency_key TEXT NOT NULL, affinity_key TEXT NOT NULL, max_attempts INTEGER NOT NULL, attempt_count INTEGER NOT NULL, created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL, queued_since_ms INTEGER NOT NULL, not_before_ms INTEGER NOT NULL, queue_deadline_ms INTEGER, total_deadline_ms INTEGER, spillover_at_ms INTEGER, caller_conn_id INTEGER, streaming_input INTEGER NOT NULL, input_ended INTEGER NOT NULL, stream_chunk_count INTEGER NOT NULL DEFAULT 0, total_input_bytes INTEGER NOT NULL DEFAULT 0, retained_bytes_est INTEGER NOT NULL DEFAULT 0, cancel_requested TEXT, error_json TEXT, winning_lease_id TEXT, result_digest TEXT, last_attempt_id TEXT, last_worker_id TEXT, failed_workers_json TEXT NOT NULL, rejected_sessions_json TEXT NOT NULL, last_seq_hi INTEGER NOT NULL, last_seq_lo INTEGER NOT NULL, evicted_seq_hi INTEGER NOT NULL, evicted_seq_lo INTEGER NOT NULL, primary_seq_hi INTEGER, primary_seq_lo INTEGER, event_log_count INTEGER NOT NULL DEFAULT 0, event_log_bytes INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID`,
  `CREATE INDEX IF NOT EXISTS idx_native_jobs_state ON native_jobs(namespace, state, updated_at_ms DESC, scoped_job_id ASC)`,
  `CREATE INDEX IF NOT EXISTS idx_native_jobs_created ON native_jobs(namespace, created_at_ms DESC, scoped_job_id DESC)`,
  `CREATE INDEX IF NOT EXISTS idx_native_jobs_winner ON native_jobs(winning_lease_id) WHERE winning_lease_id IS NOT NULL`,
  `CREATE TABLE IF NOT EXISTS native_active_leases (lease_id TEXT PRIMARY KEY, scoped_job_id TEXT NOT NULL, raw_job_id TEXT NOT NULL, namespace TEXT NOT NULL, attempt_id TEXT NOT NULL, attempt_number INTEGER NOT NULL, session_id TEXT NOT NULL, worker_id TEXT NOT NULL, generation_text TEXT NOT NULL, reserved_capacity_json TEXT NOT NULL, started_at_ms INTEGER NOT NULL, execution_deadline_ms INTEGER, inputs_via_attempt INTEGER NOT NULL, accepted INTEGER NOT NULL, cancelling INTEGER NOT NULL, cancel_deadline_ms INTEGER, attempt_conn_id INTEGER, last_frame_seq_hi INTEGER NOT NULL, last_frame_seq_lo INTEGER NOT NULL, exposed INTEGER NOT NULL, concurrency_counted INTEGER NOT NULL, input_stage INTEGER NOT NULL, input_item_idx INTEGER NOT NULL, input_byte_off INTEGER NOT NULL, input_seq_hi INTEGER NOT NULL, input_seq_lo INTEGER NOT NULL, cur_obj_index INTEGER, cur_obj_meta_json TEXT, cur_obj_uri TEXT, cur_obj_bytes INTEGER NOT NULL DEFAULT 0, next_obj_index INTEGER NOT NULL DEFAULT 0, tail_bytes INTEGER NOT NULL DEFAULT 0, tail_next_chunk_seq INTEGER NOT NULL DEFAULT 0, next_seg_index INTEGER NOT NULL DEFAULT 0, total_result_bytes INTEGER NOT NULL DEFAULT 0, acked_result_bytes INTEGER NOT NULL DEFAULT 0, result_too_large INTEGER NOT NULL DEFAULT 0, completed_objs_json TEXT NOT NULL DEFAULT '[]', inline_result_blob BLOB) WITHOUT ROWID`,
  `CREATE TABLE IF NOT EXISTS native_object_bundles (scoped_job_id TEXT NOT NULL, role TEXT NOT NULL, seq INTEGER NOT NULL, manifest TEXT NOT NULL, pack_blob BLOB, PRIMARY KEY (scoped_job_id, role, seq)) WITHOUT ROWID`,
  `CREATE TABLE IF NOT EXISTS native_upload_tail (lease_id TEXT NOT NULL, attempt_conn_id INTEGER NOT NULL, obj_index INTEGER NOT NULL, chunk_seq INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY (lease_id, attempt_conn_id, obj_index, chunk_seq)) WITHOUT ROWID`,
  `CREATE TABLE IF NOT EXISTS native_upload_segments (lease_id TEXT NOT NULL, attempt_conn_id INTEGER NOT NULL, obj_index INTEGER NOT NULL, seg_index INTEGER NOT NULL, byte_len INTEGER NOT NULL, r2_key TEXT, blob BLOB, PRIMARY KEY (lease_id, attempt_conn_id, obj_index, seg_index)) WITHOUT ROWID`,
  `CREATE TABLE IF NOT EXISTS native_job_events (scoped_job_id TEXT NOT NULL, seq_hi INTEGER NOT NULL, seq_lo INTEGER NOT NULL, attempt_id TEXT, at_ms INTEGER NOT NULL, kind TEXT NOT NULL, meta_json TEXT, payload BLOB, size_bytes INTEGER NOT NULL, PRIMARY KEY (scoped_job_id, seq_hi, seq_lo)) WITHOUT ROWID`,
  `CREATE TABLE IF NOT EXISTS native_watchers (watch_conn_id INTEGER PRIMARY KEY, scoped_job_id TEXT NOT NULL, raw_job_id TEXT NOT NULL, namespace TEXT NOT NULL, after_seq_hi INTEGER NOT NULL, after_seq_lo INTEGER NOT NULL, delivered_seq_hi INTEGER NOT NULL, delivered_seq_lo INTEGER NOT NULL, finished INTEGER NOT NULL)`,
  `CREATE TABLE IF NOT EXISTS native_receipts (lease_id TEXT PRIMARY KEY, scoped_job_id TEXT NOT NULL, namespace TEXT NOT NULL, outcome_digest TEXT NOT NULL, created_at_ms INTEGER NOT NULL) WITHOUT ROWID`,
  `CREATE TABLE IF NOT EXISTS native_r2_gc (upload_id TEXT PRIMARY KEY, r2_key TEXT NOT NULL, state TEXT NOT NULL, expires_at_ms INTEGER NOT NULL, retry_after_ms INTEGER NOT NULL, created_at_ms INTEGER NOT NULL) WITHOUT ROWID`,
];

const METER_ROW_WRITE_BLOCK = 500;
const METER_REQUEST_BLOCK = 1_000;
const utcDayMonth = (ms: number) => { const iso = new Date(ms).toISOString(); return { dayUtc: iso.slice(0, 10), monthUtc: iso.slice(0, 7) }; };

export class NativeStore {
  readonly doId: string; readonly storage: NativeDurableStorage; readonly r2: NativeR2Bucket | null; readonly overrides: NativeRuntimeOverrides;
  private dayUtc = ""; private monthUtc = ""; private dayStartMs = -1; private dayEndMs = -1;
  private doRequests = 0; private wsMessages = 0; private wsMsgRem = 0; private rowsWritten = 0; private rowsRead = 0;
  private r2ClassA = 0; private r2ClassB = 0; private largeJobs = 0;
  private flushedRowsWritten = 0; private flushedDoRequests = 0; private inTxnDepth = 0; private flushingMeter = false; private pendingGcHint = false;
  bootRowsWritten = 0; bootRowsRead = 0; bootAlarmWrites = 0; bootR2ClassA = 0; bootR2ClassB = 0; reservedRetainedBytes = 0;

  constructor(doId: string, storage: NativeDurableStorage, r2: NativeR2Bucket | null, overrides?: NativeRuntimeOverrides) {
    this.doId = doId; this.storage = storage; this.r2 = r2; this.overrides = overrides ?? {};
  }

  r2BlobPrefix = () => `native/v1/${this.doId}/blobs/`;
  newR2BlobKey = () => `${this.r2BlobPrefix()}${crypto.randomUUID()}`;
  get databaseSizeBytes(): number { return this.storage.sql.databaseSize ?? 0; }

  initOrLoadMeta(nowMs: number) {
    const { dayUtc, monthUtc } = utcDayMonth(nowMs);
    this.dayUtc = dayUtc; this.monthUtc = monthUtc;
    this.dayStartMs = Math.floor(nowMs / 86_400_000) * 86_400_000; this.dayEndMs = this.dayStartMs + 86_400_000;
    let metaRows: Array<{ key: string; value: string }> | null = null;
    try { metaRows = this.exec<{ key: string; value: string }>(`SELECT key, value FROM native_runtime_meta`); } catch { metaRows = null; }
    const freshInit = !metaRows || metaRows.length === 0;
    if (freshInit) {
      this.transactionSync(() => {
        for (const ddl of SCHEMA_STATEMENTS) this.exec(ddl);
        for (const [k, v] of [["generation", "1"], ["conn_seq", "0"], ["queue_seq", "0"], ["schema_version", "3"]]) {
          this.exec(`INSERT OR IGNORE INTO native_runtime_meta (key, value) VALUES (?, ?)`, k, v);
        }
      });
      metaRows = this.exec<{ key: string; value: string }>(`SELECT key, value FROM native_runtime_meta`);
    }
    const meta = new Map(metaRows!.map((r) => [r.key, r.value]));
    let schemaVer = Number(meta.get("schema_version") ?? "1") || 1;
    let authRevocations: { version: number; revoked_jtis: string[] } | null = null;
    const rawRev = meta.get("auth_revocations");
    if (rawRev) {
      try {
        const p = JSON.parse(rawRev) as { version?: unknown; revoked_jtis?: unknown };
        if (typeof p?.version === "number" && Number.isFinite(p.version) && Array.isArray(p.revoked_jtis)) {
          authRevocations = { version: p.version, revoked_jtis: p.revoked_jtis.filter((j): j is string => typeof j === "string") };
        }
      } catch { /* ignore */ }
    }
    if (!freshInit && schemaVer < 2) {
      const cols = new Set(this.exec<{ name: string }>(`PRAGMA table_info(native_sessions)`).map((c) => c.name));
      this.transactionSync(() => {
        if (!cols.has("token_jti")) this.exec(`ALTER TABLE native_sessions ADD COLUMN token_jti TEXT`);
        if (!cols.has("token_exp")) this.exec(`ALTER TABLE native_sessions ADD COLUMN token_exp INTEGER`);
        this.setMeta("schema_version", "2");
      });
      schemaVer = 2;
    }
    if (!freshInit && schemaVer < 3) {
      const cols = new Set(this.exec<{ name: string }>(`PRAGMA table_info(native_jobs)`).map((c) => c.name));
      this.transactionSync(() => {
        if (!cols.has("event_log_count")) this.exec(`ALTER TABLE native_jobs ADD COLUMN event_log_count INTEGER NOT NULL DEFAULT 0`);
        if (!cols.has("event_log_bytes")) this.exec(`ALTER TABLE native_jobs ADD COLUMN event_log_bytes INTEGER NOT NULL DEFAULT 0`);
        this.exec(`UPDATE native_jobs SET event_log_count = COALESCE((SELECT COUNT(*) FROM native_job_events e WHERE e.scoped_job_id = native_jobs.scoped_job_id), 0), event_log_bytes = COALESCE((SELECT SUM(size_bytes) FROM native_job_events e WHERE e.scoped_job_id = native_jobs.scoped_job_id), 0)`);
        this.setMeta("schema_version", "3");
      });
    }

    const m = this.exec<{ day_utc: string; month_utc: string; do_requests: number; ws_messages: number; rows_written: number; rows_read: number; r2_class_a: number; r2_class_b: number; large_jobs: number }>(`SELECT * FROM native_quota_meter WHERE bucket_key = 'current'`)[0];
    if (m) {
      if (m.day_utc === dayUtc) { this.doRequests = m.do_requests; this.wsMessages = m.ws_messages; this.rowsWritten = m.rows_written; this.rowsRead = m.rows_read; this.largeJobs = m.large_jobs; }
      if (m.month_utc === monthUtc) { this.r2ClassA = m.r2_class_a; this.r2ClassB = m.r2_class_b; }
      this.flushedRowsWritten = this.rowsWritten; this.flushedDoRequests = this.doRequests;
    }
    if (!freshInit && this.r2) this.pendingGcHint = true;
    return { generation: BigInt(meta.get("generation") ?? "1"), connSeq: Number(meta.get("conn_seq") ?? "0"), queueSeq: BigInt(meta.get("queue_seq") ?? "0"), freshInit, authRevocations };
  }

  rolloverQuotaClock(nowMs: number): void {
    if (nowMs >= this.dayStartMs && nowMs < this.dayEndMs) return;
    const { dayUtc, monthUtc } = utcDayMonth(nowMs);
    this.dayStartMs = Math.floor(nowMs / 86_400_000) * 86_400_000; this.dayEndMs = this.dayStartMs + 86_400_000;
    if (dayUtc !== this.dayUtc) { this.dayUtc = dayUtc; this.doRequests = this.wsMessages = this.wsMsgRem = this.rowsWritten = this.rowsRead = this.largeJobs = this.flushedRowsWritten = this.flushedDoRequests = 0; }
    if (monthUtc !== this.monthUtc) { this.monthUtc = monthUtc; this.r2ClassA = this.r2ClassB = 0; }
  }

  recordHttpOrAlarmRequest(nowMs: number) { this.rolloverQuotaClock(nowMs); this.doRequests++; }
  recordWsInboundMessage(nowMs: number) { this.rolloverQuotaClock(nowMs); this.wsMessages++; if (++this.wsMsgRem >= 20) { this.wsMsgRem -= 20; this.doRequests++; } }
  recordAlarmSet(nowMs: number) { this.rolloverQuotaClock(nowMs); this.rowsWritten++; this.bootRowsWritten++; this.bootAlarmWrites++; }
  recordR2ClassA(nowMs: number, n = 1) { this.rolloverQuotaClock(nowMs); this.r2ClassA += n; this.bootR2ClassA += n; }
  recordR2ClassB(nowMs: number, n = 1) { this.rolloverQuotaClock(nowMs); this.r2ClassB += n; this.bootR2ClassB += n; }
  recordLargeJob(nowMs: number) { this.rolloverQuotaClock(nowMs); this.largeJobs++; }

  quotaSnapshot(nowMs: number): QuotaSnapshot {
    this.rolloverQuotaClock(nowMs);
    return { dayUtc: this.dayUtc, monthUtc: this.monthUtc, doRequests: this.doRequests, wsMessages: this.wsMessages, rowsWritten: this.rowsWritten, rowsRead: this.rowsRead, r2ClassA: this.r2ClassA, r2ClassB: this.r2ClassB, largeJobs: this.largeJobs, databaseSizeBytes: this.databaseSizeBytes, reservedRetainedBytes: this.reservedRetainedBytes };
  }

  checkNewJobAdmission(nowMs: number, estRetained: number, usesLarge: boolean): string | null {
    this.rolloverQuotaClock(nowMs);
    const o = this.overrides;
    const sw = o.quotaSoftRowWritesPerDay ?? QUOTA_SOFT_ROW_WRITES_PER_DAY;
    if (this.rowsWritten >= sw) return `daily SQLite row-write admission cap reached (${this.rowsWritten}/${sw}); shedding new load to preserve headroom for accepted jobs`;
    const sd = o.quotaSoftDoRequestsPerDay ?? QUOTA_SOFT_DO_REQUESTS_PER_DAY;
    if (this.doRequests >= sd) return `daily DO request admission cap reached (${this.doRequests}/${sd})`;
    const sr = o.quotaSoftRowsReadPerDay ?? QUOTA_SOFT_ROWS_READ_PER_DAY;
    if (this.rowsRead >= sr) return `daily SQLite row-read admission cap reached (${this.rowsRead}/${sr})`;
    const maxBytes = o.quotaMaxDbPlusReservedBytes ?? QUOTA_MAX_DB_PLUS_RESERVED_BYTES;
    const proj = this.databaseSizeBytes + this.reservedRetainedBytes + estRetained;
    if (proj > maxBytes) return `DO SQLite storage + reserved retained budget exceeded (${proj} > ${maxBytes} bytes)`;
    if (usesLarge) {
      const sl = o.quotaSoftLargeJobsPerDay ?? QUOTA_SOFT_LARGE_JOBS_PER_DAY;
      if (this.largeJobs >= sl) return `daily large/multi-chunk job admission cap reached (${this.largeJobs}/${sl})`;
      const sa = o.quotaSoftR2ClassAPerMonth ?? QUOTA_SOFT_R2_CLASS_A_PER_MONTH;
      if (this.r2ClassA >= sa) return `monthly R2 Class A admission cap reached (${this.r2ClassA}/${sa})`;
    }
    const sb = o.quotaSoftR2ClassBPerMonth ?? QUOTA_SOFT_R2_CLASS_B_PER_MONTH;
    return this.r2ClassB >= sb ? `monthly R2 Class B admission cap reached (${this.r2ClassB}/${sb})` : null;
  }

  checkReadAdmission(nowMs: number): string | null {
    this.rolloverQuotaClock(nowMs);
    const hd = this.overrides.quotaHardDoRequestsPerDay ?? QUOTA_HARD_DO_REQUESTS_PER_DAY;
    if (this.doRequests >= hd) return `daily DO request ceiling reached (${this.doRequests}/${hd})`;
    const hr = this.overrides.quotaHardRowsReadPerDay ?? QUOTA_HARD_ROWS_READ_PER_DAY;
    return this.rowsRead >= hr ? `daily SQLite row-read ceiling reached (${this.rowsRead}/${hr})` : null;
  }

  checkHardWriteCeiling(nowMs: number): string | null {
    this.rolloverQuotaClock(nowMs);
    const hw = this.overrides.quotaHardRowWritesPerDay ?? QUOTA_HARD_ROW_WRITES_PER_DAY;
    return this.rowsWritten >= hw ? `daily SQLite hard row-write ceiling reached (${this.rowsWritten}/${hw})` : null;
  }

  exec<T extends Record<string, any> = Record<string, any>>(query: string, ...bindings: unknown[]): T[] {
    const cur = this.storage.sql.exec<T>(query, ...bindings), arr = cur.toArray();
    const rr = typeof cur.rowsRead === "number" ? cur.rowsRead : arr.length, rw = typeof cur.rowsWritten === "number" ? cur.rowsWritten : 0;
    this.rowsRead += rr; this.rowsWritten += rw; this.bootRowsRead += rr; this.bootRowsWritten += rw;
    return arr;
  }

  transactionSync<T>(fn: () => T): T {
    if (this.inTxnDepth > 0) return fn();
    this.inTxnDepth++;
    const before = this.rowsWritten;
    try {
      return this.storage.transactionSync(() => {
        const res = fn();
        if (this.rowsWritten > before && !this.flushingMeter && (this.rowsWritten - this.flushedRowsWritten >= METER_ROW_WRITE_BLOCK || this.doRequests - this.flushedDoRequests >= METER_REQUEST_BLOCK)) {
          this.flushQuotaMeterInTxn();
        }
        return res;
      });
    } finally { this.inTxnDepth--; }
  }

  flushQuotaMeterInTxn(): void {
    this.flushingMeter = true;
    try {
      this.exec(
        `INSERT INTO native_quota_meter (bucket_key, day_utc, month_utc, do_requests, ws_messages, rows_written, rows_read, r2_class_a, r2_class_b, large_jobs) VALUES ('current', ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(bucket_key) DO UPDATE SET day_utc=excluded.day_utc, month_utc=excluded.month_utc, do_requests=excluded.do_requests, ws_messages=excluded.ws_messages, rows_written=excluded.rows_written, rows_read=excluded.rows_read, r2_class_a=excluded.r2_class_a, r2_class_b=excluded.r2_class_b, large_jobs=excluded.large_jobs`,
        this.dayUtc, this.monthUtc, this.doRequests, this.wsMessages, this.rowsWritten + 1, this.rowsRead, this.r2ClassA, this.r2ClassB, this.largeJobs,
      );
      this.flushedRowsWritten = this.rowsWritten; this.flushedDoRequests = this.doRequests;
    } finally { this.flushingMeter = false; }
  }

  setMeta(key: string, value: string): void {
    this.exec(`INSERT INTO native_runtime_meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`, key, value);
  }

  // ---------- R2 Staging & CAS Garbage Collection ----------

  async stageR2Blob(bytes: Uint8Array, nowMs: number): Promise<StagedR2Upload> {
    if (!this.r2) throw new Error("R2 bucket binding ANYSERVE_R2 is unavailable");
    const uploadId = crypto.randomUUID(), r2Key = this.newR2BlobKey();
    const expiresAtMs = nowMs + (this.overrides.r2StagingTtlMs ?? DEFAULT_R2_STAGING_TTL_MS);
    this.transactionSync(() => {
      this.exec(`INSERT INTO native_r2_gc (upload_id, r2_key, state, expires_at_ms, retry_after_ms, created_at_ms) VALUES (?, ?, 'staging', ?, 0, ?)`, uploadId, r2Key, expiresAtMs, nowMs);
      this.pendingGcHint = true;
    });
    try { this.recordR2ClassA(nowMs, 1); await this.r2.put(r2Key, bytes); }
    catch (err) {
      this.transactionSync(() => this.exec(`UPDATE native_r2_gc SET state = 'pending_delete', retry_after_ms = ? WHERE upload_id = ? AND state = 'staging'`, nowMs, uploadId));
      throw err;
    }
    return { uploadId, r2Key, byteLen: bytes.byteLength };
  }

  claimStagedUploadsInTxn(uploads: readonly StagedR2Upload[]): boolean {
    for (const u of uploads) {
      if (!this.exec<{ upload_id: string }>(`DELETE FROM native_r2_gc WHERE upload_id = ? AND state = 'staging' RETURNING upload_id`, u.uploadId).length) return false;
    }
    return true;
  }

  async compensateUnpublishedUploads(uploads: readonly StagedR2Upload[], nowMs: number): Promise<void> {
    if (!this.r2 || !uploads.length) return;
    for (const u of uploads) {
      this.transactionSync(() => this.exec(`DELETE FROM native_r2_gc WHERE upload_id = ? AND state = 'staging'`, u.uploadId));
      try { await this.r2.delete(u.r2Key); }
      catch { this.transactionSync(() => this.queuePendingDeleteInTxn([u.r2Key], nowMs)); }
    }
  }

  queuePendingDeleteInTxn(r2Keys: readonly string[], nowMs: number): void {
    for (const key of r2Keys) {
      if (!key) continue;
      this.exec(`INSERT INTO native_r2_gc (upload_id, r2_key, state, expires_at_ms, retry_after_ms, created_at_ms) VALUES (?, ?, 'pending_delete', ?, ?, ?)`, crypto.randomUUID(), key, nowMs, nowMs, nowMs);
      this.pendingGcHint = true;
    }
  }

  nextR2GcDueMs(): number | null {
    if (!this.pendingGcHint || !this.r2) return null;
    const due = this.exec<{ due_ms: number | null }>(`SELECT MIN(CASE WHEN state = 'staging' THEN expires_at_ms ELSE retry_after_ms END) AS due_ms FROM native_r2_gc`)[0]?.due_ms ?? null;
    if (due === null) this.pendingGcHint = false;
    return due;
  }

  async sweepR2Gc(nowMs: number, batchLimit = 64): Promise<number> {
    if (!this.r2) return 0;
    const cands = this.exec<{ upload_id: string; r2_key: string; state: string }>(
      `SELECT upload_id, r2_key, state FROM native_r2_gc WHERE (state = 'staging' AND expires_at_ms <= ?) OR (state IN ('pending_delete', 'deleting') AND retry_after_ms <= ?) LIMIT ?`,
      nowMs, nowMs, batchLimit,
    );
    if (!cands.length) return 0;
    const claimed: Array<{ uploadId: string; r2Key: string }> = [];
    this.transactionSync(() => {
      for (const c of cands) {
        const sql = c.state === "staging"
          ? `UPDATE native_r2_gc SET state = 'deleting', retry_after_ms = ? WHERE upload_id = ? AND state = 'staging' AND expires_at_ms <= ? RETURNING upload_id, r2_key`
          : `UPDATE native_r2_gc SET state = 'deleting', retry_after_ms = ? WHERE upload_id = ? AND state IN ('pending_delete', 'deleting') AND retry_after_ms <= ? RETURNING upload_id, r2_key`;
        const hit = this.exec<{ upload_id: string; r2_key: string }>(sql, nowMs + 30_000, c.upload_id, nowMs)[0];
        if (hit) claimed.push({ uploadId: hit.upload_id, r2Key: hit.r2_key });
      }
    });
    let deleted = 0;
    for (const item of claimed) {
      try {
        await this.r2.delete(item.r2Key);
        this.transactionSync(() => this.exec(`DELETE FROM native_r2_gc WHERE upload_id = ?`, item.uploadId));
        deleted++;
      } catch {
        this.transactionSync(() => this.exec(`UPDATE native_r2_gc SET state = 'pending_delete', retry_after_ms = ? WHERE upload_id = ?`, nowMs + 15_000, item.uploadId));
      }
    }
    return deleted;
  }

  collectAllReferencedR2KeysSync(): Set<string> {
    const keys = new Set<string>();
    for (const r of this.exec<{ manifest: string }>(`SELECT manifest FROM native_object_bundles`)) for (const k of extractR2KeysFromManifest(r.manifest)) keys.add(k);
    for (const r of this.exec<{ r2_key: string | null }>(`SELECT r2_key FROM native_upload_segments WHERE r2_key IS NOT NULL`)) if (r.r2_key) keys.add(r.r2_key);
    for (const r of this.exec<{ r2_key: string }>(`SELECT r2_key FROM native_r2_gc WHERE state = 'staging'`)) keys.add(r.r2_key);
    return keys;
  }

  async reconcileR2Prefix(nowMs: number, opts?: { cursor?: string; pageLimit?: number; maxPages?: number }): Promise<{ deletedKeys: string[]; nextCursor?: string }> {
    if (!this.r2 || typeof this.r2.list !== "function") return { deletedKeys: [] };
    const prefix = this.r2BlobPrefix(), safety = this.overrides.r2ReconcileSafetyAgeMs ?? DEFAULT_R2_RECONCILE_SAFETY_AGE_MS;
    let cursor = opts?.cursor;
    const deletedKeys: string[] = [];
    for (let page = 0; page < (opts?.maxPages ?? 4); page++) {
      this.recordR2ClassA(nowMs, 1);
      const listed = await this.r2.list({ prefix, cursor, limit: opts?.pageLimit ?? 100 });
      const reachable = this.collectAllReferencedR2KeysSync();
      const del = listed.objects.filter((o) => o.key.startsWith(prefix) && !reachable.has(o.key) && nowMs - (o.uploaded instanceof Date ? o.uploaded.getTime() : 0) >= safety).map((o) => o.key);
      if (del.length) { await this.r2.delete(del); deletedKeys.push(...del); }
      if (!listed.truncated || !listed.cursor) { cursor = undefined; break; }
      cursor = listed.cursor;
    }
    return { deletedKeys, nextCursor: cursor };
  }

  // ---------- Packed Object Bundles ----------

  async prepareObjectBundle(objects: readonly StoredObject[], params: Uint8Array | null, nowMs: number): Promise<StagedBundlePlan> {
    let totalInline = params?.byteLength ?? 0;
    for (const o of objects) if (o.kind === "inline" && o.data) totalInline += o.data.byteLength;

    if (totalInline <= BUNDLE_INLINE_MAX_BYTES) {
      const packBlob = new Uint8Array(totalInline), entries: BundleManifestEntry[] = [];
      let off = 0;
      for (const o of objects) {
        const meta = Object.keys(o.metadata).length ? o.metadata : undefined;
        if (o.kind === "uri") entries.push({ t: "u", u: o.uri ?? "", ...(meta ? { m: meta } : {}) });
        else {
          const d = o.data ?? EMPTY_BYTES;
          if (d.byteLength) packBlob.set(d, off);
          entries.push({ t: "i", o: off, l: d.byteLength, ...(meta ? { m: meta } : {}) });
          off += d.byteLength;
        }
      }
      if (params?.byteLength) { packBlob.set(params, off); entries.push({ t: "p", o: off, l: params.byteLength }); }
      const manifest = JSON.stringify(entries), mLen = utf8ByteLen(manifest);
      if (mLen <= BUNDLE_MANIFEST_MAX_BYTES && mLen + packBlob.byteLength <= BUNDLE_INLINE_MAX_BYTES) {
        return { rows: [{ seq: 0, manifest, packBlob: packBlob.byteLength ? packBlob : null }], stagedUploads: [] };
      }
    }

    const stagedUploads: StagedR2Upload[] = [];
    try {
      if (!this.r2) return { rows: packInlineMultiRows(objects, params), stagedUploads: [] };
      const allEntries: BundleManifestEntry[] = [];
      let parts: Array<{ idx: number; isParams: boolean; data: Uint8Array; meta?: Record<string, string> }> = [];
      let pendingBytes = 0;

      const flushToR2 = async () => {
        if (!parts.length) return;
        const up = await this.stageR2Blob(concatBytes(parts.map((p) => p.data), pendingBytes), nowMs);
        stagedUploads.push(up);
        let o = 0;
        for (const p of parts) {
          allEntries[p.idx] = p.isParams ? { t: "pr2", k: up.r2Key, o, l: p.data.byteLength } : { t: "r2", k: up.r2Key, o, l: p.data.byteLength, ...(p.meta ? { m: p.meta } : {}) };
          o += p.data.byteLength;
        }
        parts = []; pendingBytes = 0;
      };

      const addData = async (data: Uint8Array, isParams: boolean, meta?: Record<string, string>) => {
        if (data.byteLength > BUNDLE_INLINE_MAX_BYTES) {
          await flushToR2();
          const up = await this.stageR2Blob(data, nowMs);
          stagedUploads.push(up);
          allEntries.push(isParams ? { t: "pr2", k: up.r2Key, o: 0, l: data.byteLength } : { t: "r2", k: up.r2Key, o: 0, l: data.byteLength, ...(meta ? { m: meta } : {}) });
          return;
        }
        if (pendingBytes + data.byteLength > R2_PACK_MAX_BYTES) await flushToR2();
        const idx = allEntries.length;
        allEntries.push(isParams ? { t: "p", o: 0, l: 0 } : { t: "i", o: 0, l: 0 });
        parts.push({ idx, isParams, data, meta });
        pendingBytes += data.byteLength;
      };

      for (const o of objects) {
        const meta = Object.keys(o.metadata).length ? o.metadata : undefined;
        if (o.kind === "uri") { allEntries.push({ t: "u", u: o.uri ?? "", ...(meta ? { m: meta } : {}) }); continue; }
        const d = o.data ?? EMPTY_BYTES;
        if (!d.byteLength) allEntries.push({ t: "i", o: 0, l: 0, ...(meta ? { m: meta } : {}) });
        else await addData(d, false, meta);
      }
      if (params?.byteLength) await addData(params, true);

      let trailingBlob: Uint8Array | null = null;
      if (parts.length) {
        const est = utf8ByteLen(JSON.stringify(allEntries)) + 64 * parts.length;
        if (pendingBytes <= BUNDLE_INLINE_MAX_BYTES && est <= BUNDLE_MANIFEST_MAX_BYTES && est + pendingBytes <= BUNDLE_INLINE_MAX_BYTES) {
          trailingBlob = concatBytes(parts.map((p) => p.data), pendingBytes);
          let o = 0;
          for (const p of parts) {
            allEntries[p.idx] = p.isParams ? { t: "p", o, l: p.data.byteLength } : { t: "i", o, l: p.data.byteLength, ...(p.meta ? { m: p.meta } : {}) };
            o += p.data.byteLength;
          }
        } else await flushToR2();
      }
      return { rows: splitManifestRows(allEntries, trailingBlob), stagedUploads };
    } catch (err) { await this.compensateUnpublishedUploads(stagedUploads, nowMs); throw err; }
  }

  writeBundleRowsInTxn(scopedJobId: string, role: "static_in" | "stream_in" | "output", rows: readonly PreparedBundleRow[]): void {
    for (const r of rows) {
      this.exec(`INSERT INTO native_object_bundles (scoped_job_id, role, seq, manifest, pack_blob) VALUES (?, ?, ?, ?, ?)`, scopedJobId, role, r.seq, r.manifest, r.packBlob);
    }
  }

  async appendStreamInputChunk(scopedJobId: string, data: Uint8Array, metadata: Record<string, string>, nowMs: number, guardInTxn: () => boolean): Promise<boolean> {
    const meta = Object.keys(metadata).length ? metadata : undefined;
    if (data.byteLength > BUNDLE_INLINE_MAX_BYTES && this.r2) {
      const staged = await this.stageR2Blob(data, nowMs);
      let ok = false;
      this.transactionSync(() => {
        if (!guardInTxn() || !this.claimStagedUploadsInTxn([staged])) return;
        const last = this.exec<{ seq: number }>(`SELECT seq FROM native_object_bundles WHERE scoped_job_id = ? AND role = 'stream_in' ORDER BY seq DESC LIMIT 1`, scopedJobId)[0];
        const entry: BundleManifestEntry = { t: "r2", k: staged.r2Key, o: 0, l: data.byteLength, ...(meta ? { m: meta } : {}) };
        this.exec(`INSERT INTO native_object_bundles (scoped_job_id, role, seq, manifest, pack_blob) VALUES (?, 'stream_in', ?, ?, NULL)`, scopedJobId, last ? last.seq + 1 : 0, JSON.stringify([entry]));
        ok = true;
      });
      if (!ok) { await this.compensateUnpublishedUploads([staged], nowMs); return false; }
      return true;
    }
    return this.transactionSync(() => {
      if (!guardInTxn()) return false;
      const last = this.exec<{ seq: number; manifest: string; pack_blob: Uint8Array | null }>(`SELECT seq, manifest, pack_blob FROM native_object_bundles WHERE scoped_job_id = ? AND role = 'stream_in' ORDER BY seq DESC LIMIT 1`, scopedJobId)[0];
      if (last) {
        const entries = JSON.parse(last.manifest) as BundleManifestEntry[];
        const prev = last.pack_blob ? normalizeBlob(last.pack_blob) : EMPTY_BYTES;
        entries.push({ t: "i", o: prev.byteLength, l: data.byteLength, ...(meta ? { m: meta } : {}) });
        const mStr = JSON.stringify(entries), mLen = utf8ByteLen(mStr), bLen = prev.byteLength + data.byteLength;
        if (mLen <= BUNDLE_MANIFEST_MAX_BYTES && mLen + bLen <= BUNDLE_INLINE_MAX_BYTES) {
          this.exec(`UPDATE native_object_bundles SET manifest = ?, pack_blob = ? WHERE scoped_job_id = ? AND role = 'stream_in' AND seq = ?`, mStr, bLen ? concatBytes([prev, data], bLen) : null, scopedJobId, last.seq);
          return true;
        }
      }
      const entry: BundleManifestEntry = { t: "i", o: 0, l: data.byteLength, ...(meta ? { m: meta } : {}) };
      this.exec(`INSERT INTO native_object_bundles (scoped_job_id, role, seq, manifest, pack_blob) VALUES (?, 'stream_in', ?, ?, ?)`, scopedJobId, last ? last.seq + 1 : 0, JSON.stringify([entry]), data.byteLength ? data : null);
      return true;
    });
  }

  readBundleManifestsSync(scopedJobId: string, role: "static_in" | "stream_in" | "output") {
    return this.exec<{ seq: number; manifest: string }>(`SELECT seq, manifest FROM native_object_bundles WHERE scoped_job_id = ? AND role = ? ORDER BY seq ASC`, scopedJobId, role)
      .map((r) => ({ seq: r.seq, entries: JSON.parse(r.manifest) as BundleManifestEntry[] }));
  }

  readInlinePackSliceSync(scopedJobId: string, role: "static_in" | "stream_in" | "output", seq: number, off: number, len: number): Uint8Array {
    if (len <= 0) return EMPTY_BYTES;
    const row = this.exec<{ sub: Uint8Array | null }>(`SELECT SUBSTR(pack_blob, ?, ?) AS sub FROM native_object_bundles WHERE scoped_job_id = ? AND role = ? AND seq = ?`, off + 1, len, scopedJobId, role, seq)[0];
    return row?.sub ? normalizeBlob(row.sub) : EMPTY_BYTES;
  }

  async readR2Slice(r2Key: string, offset: number, length: number, nowMs: number): Promise<Uint8Array> {
    if (length <= 0) return EMPTY_BYTES;
    if (!this.r2) throw new Error(`R2 bucket unavailable while reading ${r2Key}`);
    this.recordR2ClassB(nowMs, 1);
    const body = await this.r2.get(r2Key, { range: { offset, length } });
    if (!body) throw new Error(`Missing R2 blob: ${r2Key}`);
    return new Uint8Array(await body.arrayBuffer());
  }

  async readEntrySlice(scopedJobId: string, role: "static_in" | "stream_in" | "output", seq: number, entry: BundleManifestEntry, off: number, maxLen: number, nowMs: number): Promise<Uint8Array> {
    if (entry.t === "u" || off >= entry.l || maxLen <= 0) return EMPTY_BYTES;
    const want = Math.min(maxLen, entry.l - off);
    if (entry.t === "i" || entry.t === "p") return this.readInlinePackSliceSync(scopedJobId, role, seq, entry.o + off, want);
    if (entry.t === "r2" || entry.t === "pr2") return await this.readR2Slice(entry.k, entry.o + off, want, nowMs);
    const out = new Uint8Array(want);
    let written = 0, cur = 0;
    const targetEnd = off + want;
    for (const seg of entry.s) {
      const sStart = cur, sEnd = cur + seg.l; cur = sEnd;
      if (sEnd <= off) continue;
      if (sStart >= targetEnd) break;
      const sOff = Math.max(sStart, off) - sStart, sWant = Math.min(sEnd, targetEnd) - Math.max(sStart, off);
      const piece = "k" in seg ? await this.readR2Slice(seg.k, seg.o + sOff, sWant, nowMs) : this.readInlinePackSliceSync(scopedJobId, role, seq, seg.o + sOff, sWant);
      out.set(piece, written); written += piece.byteLength;
    }
    return written === want ? out : out.subarray(0, written);
  }

  async loadBundleObjects(scopedJobId: string, role: "static_in" | "stream_in" | "output", nowMs: number): Promise<{ objects: StoredObject[]; params: Uint8Array }> {
    const rows = this.exec<{ seq: number; manifest: string; pack_blob: Uint8Array | null }>(`SELECT seq, manifest, pack_blob FROM native_object_bundles WHERE scoped_job_id = ? AND role = ? ORDER BY seq ASC`, scopedJobId, role);
    const objects: StoredObject[] = [];
    let params: Uint8Array = EMPTY_BYTES, cachedKey: string | null = null, cachedBuf: Uint8Array | null = null;
    for (const row of rows) {
      const entries = JSON.parse(row.manifest) as BundleManifestEntry[];
      const blob = row.pack_blob ? normalizeBlob(row.pack_blob) : EMPTY_BYTES;
      const counts = new Map<string, number>();
      for (const e of entries) if (e.t === "r2" || e.t === "pr2") counts.set(e.k, (counts.get(e.k) ?? 0) + 1);
      for (const e of entries) {
        if (e.t === "u") objects.push({ kind: "uri", uri: e.u, metadata: e.m ?? {} });
        else if (e.t === "i") objects.push({ kind: "inline", data: blob.slice(e.o, e.o + e.l), metadata: e.m ?? {} });
        else if (e.t === "p") params = blob.slice(e.o, e.o + e.l);
        else if (e.t === "r2" || e.t === "pr2") {
          let data: Uint8Array;
          if ((counts.get(e.k) ?? 0) > 1) {
            if (cachedKey !== e.k) {
              if (!this.r2) throw new Error(`R2 unavailable reading pack ${e.k}`);
              this.recordR2ClassB(nowMs, 1);
              const full = await this.r2.get(e.k);
              if (!full) throw new Error(`Missing R2 pack ${e.k}`);
              cachedKey = e.k; cachedBuf = new Uint8Array(await full.arrayBuffer());
            }
            data = cachedBuf!.slice(e.o, e.o + e.l);
          } else data = await this.readR2Slice(e.k, e.o, e.l, nowMs);
          if (e.t === "pr2") params = data; else objects.push({ kind: "inline", data, metadata: e.m ?? {} });
        } else {
          const buf = new Uint8Array(e.l); let pos = 0;
          for (const s of e.s) { const p = "k" in s ? await this.readR2Slice(s.k, s.o, s.l, nowMs) : blob.slice(s.o, s.o + s.l); buf.set(p, pos); pos += p.byteLength; }
          objects.push({ kind: "inline", data: buf, metadata: e.m ?? {} });
        }
      }
    }
    return { objects, params };
  }

  async loadBundlePreviews(scopedJobId: string, role: "static_in" | "output", nowMs: number, limit = PREVIEW_MAX_BYTES) {
    const previews: ObjectPreviewData[] = [];
    let paramsSizeBytes = 0, paramsHead: Uint8Array | null = null;
    for (const { seq, entries } of this.readBundleManifestsSync(scopedJobId, role)) {
      for (const e of entries) {
        if (e.t === "u") { previews.push({ kind: "uri", sizeBytes: null, uri: e.u, headBytes: null, metadata: e.m ?? {} }); continue; }
        const head = await this.readEntrySlice(scopedJobId, role, seq, e, 0, Math.min(e.l, limit), nowMs);
        if (e.t === "p" || e.t === "pr2") { paramsSizeBytes = e.l; paramsHead = head; }
        else previews.push({ kind: "inline", sizeBytes: e.l, uri: null, headBytes: head, metadata: e.m ?? {} });
      }
    }
    return { previews, paramsSizeBytes, paramsHead };
  }
}

export function extractR2KeysFromManifest(manifestJson: string): string[] {
  const keys: string[] = [];
  try {
    for (const e of JSON.parse(manifestJson) as BundleManifestEntry[]) {
      if (e.t === "r2" || e.t === "pr2") keys.push(e.k);
      else if (e.t === "segs") for (const s of e.s) if ("k" in s) keys.push(s.k);
    }
  } catch { /* ignore */ }
  return keys;
}

function splitManifestRows(all: readonly BundleManifestEntry[], trailingBlob: Uint8Array | null): PreparedBundleRow[] {
  const full = JSON.stringify(all), fullLen = utf8ByteLen(full), blobLen = trailingBlob?.byteLength ?? 0;
  if (fullLen <= BUNDLE_MANIFEST_MAX_BYTES && fullLen + blobLen <= BUNDLE_INLINE_MAX_BYTES) return [{ seq: 0, manifest: full, packBlob: trailingBlob }];
  const rows: PreparedBundleRow[] = [];
  let cur: BundleManifestEntry[] = [], curBytes = 2, seq = 0;
  for (const e of all) {
    const eLen = utf8ByteLen(JSON.stringify(e)) + 1;
    const isIn = e.t === "i" || e.t === "p";
    if (cur.length && (curBytes + eLen > BUNDLE_MANIFEST_MAX_BYTES || (isIn && cur.some((x) => x.t !== "i" && x.t !== "p") && curBytes + eLen + blobLen > BUNDLE_INLINE_MAX_BYTES))) {
      rows.push({ seq: seq++, manifest: JSON.stringify(cur), packBlob: null }); cur = []; curBytes = 2;
    }
    cur.push(e); curBytes += eLen;
  }
  if (cur.length || !rows.length) rows.push({ seq: seq++, manifest: JSON.stringify(cur), packBlob: trailingBlob });
  return rows;
}

function packInlineMultiRows(objects: readonly StoredObject[], params: Uint8Array | null): PreparedBundleRow[] {
  const rows: PreparedBundleRow[] = [];
  let seq = 0, entries: BundleManifestEntry[] = [], parts: Uint8Array[] = [], blobBytes = 0, manBytes = 2;
  const flush = () => { if (!entries.length) return; rows.push({ seq: seq++, manifest: JSON.stringify(entries), packBlob: blobBytes ? concatBytes(parts, blobBytes) : null }); entries = []; parts = []; blobBytes = 0; manBytes = 2; };
  const pushItem = (entry: BundleManifestEntry, data: Uint8Array | null) => {
    const eLen = utf8ByteLen(JSON.stringify(entry)) + 1, dLen = data?.byteLength ?? 0;
    if (entries.length && (manBytes + eLen > BUNDLE_MANIFEST_MAX_BYTES || manBytes + eLen + blobBytes + dLen > BUNDLE_INLINE_MAX_BYTES)) { flush(); if ("o" in entry) entry.o = 0; }
    entries.push(entry); if (data && dLen) { parts.push(data); blobBytes += dLen; } manBytes += eLen;
  };
  for (const o of objects) {
    const meta = Object.keys(o.metadata).length ? o.metadata : undefined;
    if (o.kind === "uri") pushItem({ t: "u", u: o.uri ?? "", ...(meta ? { m: meta } : {}) }, null);
    else { const d = o.data ?? EMPTY_BYTES; pushItem({ t: "i", o: blobBytes, l: d.byteLength, ...(meta ? { m: meta } : {}) }, d); }
  }
  if (params?.byteLength) pushItem({ t: "p", o: blobBytes, l: params.byteLength }, params);
  if (entries.length || !rows.length) flush();
  return rows;
}

export function concatBytes(parts: readonly Uint8Array[], totalLen?: number): Uint8Array {
  const out = new Uint8Array(totalLen ?? parts.reduce((a, p) => a + p.byteLength, 0));
  let off = 0;
  for (const p of parts) { out.set(p, off); off += p.byteLength; }
  return out;
}

export function formatInlinePreview(headBytes: Uint8Array | null, limit = PREVIEW_MAX_BYTES): string | null {
  if (!headBytes?.byteLength) return null;
  const n = Math.min(512, headBytes.byteLength);
  let bin = 0;
  for (let i = 0; i < n; i++) { const b = headBytes[i]!; if (b <= 8 || b === 11 || b === 12 || (b >= 14 && b <= 31)) bin++; }
  return bin * 10 > n ? null : utf8Dec.decode(headBytes.subarray(0, Math.min(limit, headBytes.byteLength))).trim();
}
