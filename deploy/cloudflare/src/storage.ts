export const DEFAULT_R2_SPILL_THRESHOLD_BYTES = 1_048_576;
export const DEFAULT_PREVIEW_BYTES = 4_096;
export const MAX_SCAN_LIMIT = 251;
export const MAX_PURGE_BATCH_LIMIT = 500;
export const MAX_R2_DELETE_CHUNK = 1_000;
export const MAX_RECOVERED_WORKERS = 20_000;
const SQL_IN_CHUNK_SIZE = 50;

export type JobStateText = "queued" | "running" | "succeeded" | "failed" | "cancelled";

export interface WireObject {
  uri: string | null;
  data_b64: string | null;
  metadata: Record<string, string>;
}

export interface WireObjectPreview {
  uri: string | null;
  head_b64: string | null;
  size_bytes: number | null;
  metadata: Record<string, string>;
}

export interface WireStoredJob {
  job_id: string;
  namespace: string;
  state: JobStateText;
  spec_hash: string;
  spec_json: string;
  inputs: WireObject[];
  params_b64: string;
  attempt_count: number;
  max_attempts: number;
  created_at_ms: number;
  updated_at_ms: number;
  error_json: string | null;
  outputs: WireObject[];
  last_attempt_id: string | null;
  last_worker_id: string | null;
  failed_workers: string[];
}

export interface AcquireRequest { holder_id: string; lease_duration_ms: number }
export type AcquireResponse =
  | { acquired: false }
  | { acquired: true; term: number; active: WireStoredJob[]; workers: string[] };
export interface RenewRequest { holder_id: string; term: number; lease_duration_ms: number }
export interface RenewResponse { ok: boolean }
export interface RelinquishRequest { holder_id: string; term: number }
export interface RelinquishResponse { ok: boolean }

export type CommitOp =
  | {
      type: "accept";
      job_id: string;
      namespace: string;
      spec_hash: string;
      spec_json: string;
      inputs: WireObject[];
      params_b64: string;
      max_attempts: number;
      created_at_ms: number;
    }
  | {
      type: "attempt_start";
      job_id: string;
      attempt_number: number;
      at_ms: number;
      attempt_id: string | null;
      worker_id: string | null;
    }
  | {
      type: "terminal";
      job_id: string;
      state: "succeeded" | "failed" | "cancelled";
      outputs: WireObject[];
      error_json: string | null;
      attempt_id: string | null;
      worker_id: string | null;
      winning_lease_id: string | null;
      outcome_digest: string | null;
      at_ms: number;
    }
  | { type: "worker_upsert"; namespace: string; worker_id: string; record_json: string; updated_at_ms: number }
  | { type: "worker_forget"; namespace: string; worker_id: string }
  | { type: "probe" };

export interface CommitBatchRequest { holder_id: string; term: number; ops: CommitOp[] }
export interface CommitBatchResponse { outcome: "committed" | "fenced" | "rolled_back"; reason?: string }
export interface SpecHashRequest { job_id: string }
export interface SpecHashResponse { spec_hash: string | null }
export interface ReceiptRequest { lease_id: string }
export interface ReceiptResponse { receipt: { job_id: string; result_digest: string } | null }
export interface LoadJobRequest { job_id: string; include_inputs: boolean; include_outputs: boolean; max_output_bytes: number | null }
export interface LoadJobResponse { job: WireStoredJob | null; budget_exceeded: boolean; required_bytes: number }
export interface LoadJobPreviewRequest { job_id: string; preview_bytes?: number }
export interface LoadJobPreviewResponse {
  job: WireStoredJob | null;
  input_previews: WireObjectPreview[];
  params_head_b64: string;
  params_size_bytes: number;
  output_previews: WireObjectPreview[];
}
export interface ScanJobsRequest {
  from_ms: number;
  to_ms: number;
  before: { created_at_ms: number; job_id: string } | null;
  namespace: string | null;
  limit: number;
}
export interface ScanJobsResponse { jobs: WireStoredJob[] }
export interface PurgeRequest { holder_id: string; term: number; before_ms: number; batch_limit: number }
export interface PurgeResponse { fenced: boolean; deleted: number }

export interface SqlCursorLike<T extends Record<string, any> = Record<string, any>> {
  toArray(): T[];
  [Symbol.iterator]?(): IterableIterator<T>;
}
export interface SqlStorageLike {
  exec<T extends Record<string, any>>(query: string, ...bindings: any[]): SqlCursorLike<T>;
}
export interface DurableObjectStorageLike {
  sql: SqlStorageLike;
  transactionSync<T>(closure: () => T): T;
}
export interface R2ObjectBodyLike { arrayBuffer(): Promise<ArrayBuffer> }
export type R2RangeLike = { offset: number; length?: number } | { offset?: number; length: number };
export interface R2BucketLike {
  get(key: string, options?: { range?: R2RangeLike }): Promise<R2ObjectBodyLike | null>;
  put(key: string, value: ReadableStream | ArrayBuffer | ArrayBufferView | string | Blob | null): Promise<unknown>;
  delete(keys: string | string[]): Promise<void>;
}
export interface JournalStorageOptions {
  r2SpillThresholdBytes?: number;
  nowMs?: () => number;
  authSecret?: string;
}

const utf8Encoder = new TextEncoder();
const asciiDecoder = new TextDecoder("ascii");
const B64_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const B64_CODES = new Uint8Array(64);
const B64_DECODE = new Int16Array(256).fill(-1);
for (let i = 0; i < 64; i++) {
  const code = B64_ALPHABET.charCodeAt(i);
  B64_CODES[i] = code;
  B64_DECODE[code] = i;
}

export function encodeBase64(bytes: Uint8Array): string {
  const len = bytes.byteLength;
  if (len === 0) return "";
  const out = new Uint8Array(Math.ceil(len / 3) * 4);
  let oi = 0;
  let i = 0;
  const full = len - (len % 3);
  for (; i < full; i += 3) {
    const t = (bytes[i]! << 16) | (bytes[i + 1]! << 8) | bytes[i + 2]!;
    out[oi++] = B64_CODES[(t >> 18) & 0x3f]!;
    out[oi++] = B64_CODES[(t >> 12) & 0x3f]!;
    out[oi++] = B64_CODES[(t >> 6) & 0x3f]!;
    out[oi++] = B64_CODES[t & 0x3f]!;
  }
  if (i < len) {
    const b0 = bytes[i]!;
    const hasB1 = i + 1 < len;
    const b1 = hasB1 ? bytes[i + 1]! : 0;
    const t = (b0 << 16) | (b1 << 8);
    out[oi++] = B64_CODES[(t >> 18) & 0x3f]!;
    out[oi++] = B64_CODES[(t >> 12) & 0x3f]!;
    out[oi++] = hasB1 ? B64_CODES[(t >> 6) & 0x3f]! : 61;
    out[oi++] = 61;
  }
  return asciiDecoder.decode(out);
}

export function decodeBase64(input: string): Uint8Array {
  const cleaned = /\s/.test(input) ? input.replace(/\s+/g, "") : input;
  if (cleaned.length === 0) return new Uint8Array(0);
  if (cleaned.length % 4 !== 0) throw new BadRequestError("invalid base64 length");
  const padding = cleaned.endsWith("==") ? 2 : cleaned.endsWith("=") ? 1 : 0;
  const outLen = (cleaned.length / 4) * 3 - padding;
  const out = new Uint8Array(outLen);
  let oi = 0;
  for (let i = 0; i < cleaned.length; i += 4) {
    const c0 = cleaned.charCodeAt(i), c1 = cleaned.charCodeAt(i + 1);
    const c2 = cleaned.charCodeAt(i + 2), c3 = cleaned.charCodeAt(i + 3);
    const v0 = c0 < 256 ? B64_DECODE[c0]! : -1;
    const v1 = c1 < 256 ? B64_DECODE[c1]! : -1;
    const pad2 = c2 === 61, pad3 = c3 === 61;
    const v2 = pad2 ? 0 : c2 < 256 ? B64_DECODE[c2]! : -1;
    const v3 = pad3 ? 0 : c3 < 256 ? B64_DECODE[c3]! : -1;
    if (v0 < 0 || v1 < 0 || v2 < 0 || v3 < 0 || (pad2 && !pad3) || ((pad2 || pad3) && i + 4 !== cleaned.length)) {
      throw new BadRequestError("invalid base64 character");
    }
    const t = (v0 << 18) | (v1 << 12) | (v2 << 6) | v3;
    out[oi++] = (t >> 16) & 0xff;
    if (!pad2 && oi < outLen) out[oi++] = (t >> 8) & 0xff;
    if (!pad3 && oi < outLen) out[oi++] = t & 0xff;
  }
  return out;
}

export const objectR2Key = (jobId: string, role: "input" | "params" | "output", idx: number): string =>
  `jobs/${encodeURIComponent(jobId)}/${role}/${idx}`;

class BadRequestError extends Error {
  constructor(message: string) { super(message); this.name = "BadRequestError"; }
}
class RollbackError extends Error {
  constructor(message: string) { super(message); this.name = "RollbackError"; }
}

function toUint8Array(value: unknown): Uint8Array {
  if (value === null || value === undefined) return new Uint8Array(0);
  if (value instanceof Uint8Array) return value;
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (ArrayBuffer.isView(value)) return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  throw new Error(`expected binary BLOB value, got ${typeof value}`);
}

function parseMetadataJson(raw: string): Record<string, string> {
  const parsed: unknown = JSON.parse(raw);
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return {};
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(parsed)) out[k] = String(v);
  return out;
}

function normalizeMetadata(input: Record<string, string> | undefined | null): string {
  if (!input || typeof input !== "object" || Array.isArray(input)) return "{}";
  return Object.keys(input).length === 0 ? "{}" : JSON.stringify(input);
}

function constantTimeEqual(a: string, b: string): boolean {
  const aBytes = utf8Encoder.encode(a);
  const bBytes = utf8Encoder.encode(b);
  const maxLen = Math.max(aBytes.length, bBytes.length);
  let diff = aBytes.length ^ bBytes.length;
  for (let i = 0; i < maxLen; i++) diff |= (aBytes[i] ?? 0) ^ (bBytes[i] ?? 0);
  return diff === 0;
}

function assertNonEmptyString(v: unknown, field: string): string {
  if (typeof v !== "string" || v.length === 0) throw new BadRequestError(`${field} must be a non-empty string`);
  return v;
}
function assertString(v: unknown, field: string): string {
  if (typeof v !== "string") throw new BadRequestError(`${field} must be a string`);
  return v;
}
function assertNullableString(v: unknown, field: string): string | null {
  if (v === null || v === undefined) return null;
  if (typeof v !== "string") throw new BadRequestError(`${field} must be a string or null`);
  return v;
}
function assertNonNegativeInt(v: unknown, field: string): number {
  if (typeof v !== "number" || !Number.isFinite(v) || !Number.isInteger(v) || v < 0) {
    throw new BadRequestError(`${field} must be a non-negative integer`);
  }
  return v;
}
function assertPositiveInt(v: unknown, field: string): number {
  const n = assertNonNegativeInt(v, field);
  if (n <= 0) throw new BadRequestError(`${field} must be positive`);
  return n;
}

interface JobRow {
  job_id: string;
  namespace: string;
  state: JobStateText;
  spec_hash: string;
  spec_json: string;
  attempt_count: number;
  max_attempts: number;
  created_at_ms: number;
  updated_at_ms: number;
  error_json: string | null;
  last_attempt_id: string | null;
  last_worker_id: string | null;
}

interface ObjectRow {
  job_id: string;
  role: "input" | "params" | "output";
  idx: number;
  uri: string | null;
  content: unknown;
  r2_key: string | null;
  size_bytes: number | null;
  metadata_json: string;
}

interface PreviewObjectRow {
  role: "input" | "params" | "output";
  idx: number;
  uri: string | null;
  r2_key: string | null;
  size_bytes: number | null;
  head: unknown;
  metadata_json: string;
}

interface PreparedWireObject {
  idx: number;
  uri: string | null;
  bytes: Uint8Array | null;
  r2Key: string | null;
  sizeBytes: number | null;
  metadataJson: string;
}

type PreparedOp =
  | {
      type: "accept";
      jobId: string;
      namespace: string;
      specHash: string;
      specJson: string;
      inputs: PreparedWireObject[];
      paramsBytes: Uint8Array;
      paramsR2Key: string | null;
      maxAttempts: number;
      createdAtMs: number;
    }
  | {
      type: "attempt_start";
      jobId: string;
      attemptNumber: number;
      atMs: number;
      attemptId: string | null;
      workerId: string | null;
    }
  | {
      type: "terminal";
      jobId: string;
      state: "succeeded" | "failed" | "cancelled";
      outputs: PreparedWireObject[];
      errorJson: string | null;
      attemptId: string | null;
      workerId: string | null;
      winningLeaseId: string | null;
      outcomeDigest: string | null;
      atMs: number;
    }
  | { type: "worker_upsert"; namespace: string; workerId: string; recordJson: string; updatedAtMs: number }
  | { type: "worker_forget"; namespace: string; workerId: string }
  | { type: "probe" };

const SCHEMA_STATEMENTS: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS scheduler_lease (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    holder_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS journal_meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL)`,
  `INSERT OR IGNORE INTO journal_meta (key, value) VALUES ('schema_version', 1)`,
  `CREATE TABLE IF NOT EXISTS journal_jobs (
    job_id TEXT PRIMARY KEY,
    namespace TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
    spec_hash TEXT NOT NULL,
    spec_json TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    error_json TEXT,
    winning_lease_id TEXT,
    result_digest TEXT,
    last_attempt_id TEXT,
    last_worker_id TEXT
  )`,
  `CREATE INDEX IF NOT EXISTS journal_jobs_recovery ON journal_jobs(created_at_ms, job_id) WHERE state = 'queued'`,
  `CREATE UNIQUE INDEX IF NOT EXISTS journal_jobs_winner ON journal_jobs(winning_lease_id) WHERE winning_lease_id IS NOT NULL`,
  `CREATE INDEX IF NOT EXISTS journal_jobs_history ON journal_jobs(created_at_ms DESC, job_id DESC) WHERE state IN ('succeeded', 'failed', 'cancelled')`,
  `CREATE INDEX IF NOT EXISTS journal_jobs_ns_history ON journal_jobs(namespace, created_at_ms DESC, job_id DESC) WHERE state IN ('succeeded', 'failed', 'cancelled')`,
  `CREATE INDEX IF NOT EXISTS journal_jobs_retention ON journal_jobs(updated_at_ms) WHERE state IN ('succeeded', 'failed', 'cancelled')`,
  `CREATE TABLE IF NOT EXISTS journal_objects (
    job_id TEXT NOT NULL,
    role TEXT NOT NULL,
    idx INTEGER NOT NULL,
    uri TEXT,
    content BLOB,
    r2_key TEXT,
    size_bytes INTEGER,
    metadata_json TEXT NOT NULL,
    PRIMARY KEY (job_id, role, idx)
  )`,
  `CREATE TABLE IF NOT EXISTS journal_failed_workers (
    job_id TEXT NOT NULL,
    worker_id TEXT NOT NULL,
    PRIMARY KEY (job_id, worker_id)
  )`,
  `CREATE TABLE IF NOT EXISTS journal_workers (
    namespace TEXT NOT NULL,
    worker_id TEXT NOT NULL,
    record_json TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (namespace, worker_id)
  )`,
  `CREATE INDEX IF NOT EXISTS journal_workers_updated ON journal_workers(updated_at_ms DESC)`,
];

const JOB_SELECT_COLUMNS = `job_id, namespace, state, spec_hash, spec_json,
  attempt_count, max_attempts, created_at_ms, updated_at_ms, error_json,
  last_attempt_id, last_worker_id`;

const OBJECT_SELECT_COLUMNS = `job_id, role, idx, uri, content, r2_key, size_bytes, metadata_json`;

const EMPTY_PREVIEW_RESPONSE: LoadJobPreviewResponse = {
  job: null,
  input_previews: [],
  params_head_b64: "",
  params_size_bytes: 0,
  output_previews: [],
};

export class JournalStorage {
  private readonly storage: DurableObjectStorageLike;
  private readonly r2: R2BucketLike;
  private readonly r2SpillThresholdBytes: number;
  private readonly nowMs: () => number;
  private readonly authSecret: string | undefined;
  private schemaReady = false;

  constructor(storage: DurableObjectStorageLike, r2: R2BucketLike, options: JournalStorageOptions = {}) {
    this.storage = storage;
    this.r2 = r2;
    this.r2SpillThresholdBytes = options.r2SpillThresholdBytes ?? DEFAULT_R2_SPILL_THRESHOLD_BYTES;
    this.nowMs = options.nowMs ?? (() => Date.now());
    this.authSecret = options.authSecret && options.authSecret.length > 0 ? options.authSecret : undefined;
  }

  ensureSchema(): void {
    if (this.schemaReady) return;
    for (const stmt of SCHEMA_STATEMENTS) this.storage.sql.exec(stmt);
    this.schemaReady = true;
  }

  async handleRequest(request: Request): Promise<Response> {
    if (this.authSecret !== undefined) {
      const match = /^Bearer\s+(.+)$/i.exec((request.headers.get("authorization") ?? "").trim());
      if (!match || !constantTimeEqual(match[1]!, this.authSecret)) {
        return Response.json({ error: "unauthorized" }, { status: 401 });
      }
    }
    if (request.method !== "POST") return Response.json({ error: "method not allowed" }, { status: 405 });

    const pathname = new URL(request.url).pathname;
    let body: unknown;
    try {
      body = await request.json();
    } catch {
      return Response.json({ error: "invalid json body" }, { status: 400 });
    }
    if (!body || typeof body !== "object" || Array.isArray(body)) {
      return Response.json({ error: "json body must be an object" }, { status: 400 });
    }

    const raw = body as Record<string, unknown>;
    try {
      switch (pathname) {
        case "/v1/acquire": return Response.json(await this.acquire(raw));
        case "/v1/renew": return Response.json(this.renew(raw));
        case "/v1/relinquish": return Response.json(this.relinquish(raw));
        case "/v1/commit_batch": return Response.json(await this.commitBatch(raw));
        case "/v1/spec_hash": return Response.json(this.specHash(raw));
        case "/v1/receipt": return Response.json(this.receipt(raw));
        case "/v1/load_job": return Response.json(await this.loadJob(raw));
        case "/v1/load_job_preview": return Response.json(await this.loadJobPreview(raw));
        case "/v1/scan_jobs": return Response.json(this.scanJobs(raw));
        case "/v1/purge": return Response.json(await this.purge(raw));
        default: return Response.json({ error: "not found" }, { status: 404 });
      }
    } catch (error) {
      if (error instanceof BadRequestError) return Response.json({ error: error.message }, { status: 400 });
      return Response.json({ error: error instanceof Error ? error.message : String(error) }, { status: 500 });
    }
  }

  async acquire(raw: Record<string, unknown>): Promise<AcquireResponse> {
    const holderId = assertNonEmptyString(raw.holder_id, "holder_id");
    const leaseDurationMs = assertPositiveInt(raw.lease_duration_ms, "lease_duration_ms");
    this.ensureSchema();

    const syncResult = this.storage.transactionSync(() => {
      const now = this.nowMs();
      const leaseRows = this.storage.sql
        .exec<{ generation: number }>(
          `INSERT INTO scheduler_lease (id, holder_id, generation, expires_at_ms)
           VALUES (1, ?, 1, ?)
           ON CONFLICT(id) DO UPDATE SET
             holder_id = excluded.holder_id,
             generation = scheduler_lease.generation + 1,
             expires_at_ms = excluded.expires_at_ms
           WHERE scheduler_lease.expires_at_ms <= ?
           RETURNING generation`,
          holderId,
          now + leaseDurationMs,
          now,
        )
        .toArray();
      if (leaseRows.length !== 1) return null;

      const term = leaseRows[0]!.generation;
      const jobRows = this.storage.sql
        .exec<JobRow>(
          `SELECT ${JOB_SELECT_COLUMNS} FROM journal_jobs WHERE state = 'queued' ORDER BY created_at_ms ASC, job_id ASC`,
        )
        .toArray();

      const objectsByJob = new Map<string, ObjectRow[]>();
      const failedByJob = new Map<string, string[]>();
      if (jobRows.length > 0) {
        const allObjects = this.storage.sql
          .exec<ObjectRow>(
            `SELECT ${OBJECT_SELECT_COLUMNS}
             FROM journal_objects
             WHERE role IN ('input', 'params')
               AND job_id IN (SELECT job_id FROM journal_jobs WHERE state = 'queued')
             ORDER BY job_id ASC, role ASC, idx ASC`,
          )
          .toArray();
        for (const obj of allObjects) {
          let list = objectsByJob.get(obj.job_id);
          if (!list) { list = []; objectsByJob.set(obj.job_id, list); }
          list.push(obj);
        }

        const allFailed = this.storage.sql
          .exec<{ job_id: string; worker_id: string }>(
            `SELECT job_id, worker_id
             FROM journal_failed_workers
             WHERE job_id IN (SELECT job_id FROM journal_jobs WHERE state = 'queued')
             ORDER BY job_id ASC, worker_id ASC`,
          )
          .toArray();
        for (const fw of allFailed) {
          let list = failedByJob.get(fw.job_id);
          if (!list) { list = []; failedByJob.set(fw.job_id, list); }
          list.push(fw.worker_id);
        }
      }

      const workers = this.storage.sql
        .exec<{ record_json: string }>(
          `SELECT record_json FROM journal_workers ORDER BY updated_at_ms DESC LIMIT ?`,
          MAX_RECOVERED_WORKERS,
        )
        .toArray()
        .map((r) => r.record_json);

      return {
        term,
        jobs: jobRows.map((row) => ({
          row,
          objects: objectsByJob.get(row.job_id) ?? [],
          failedWorkers: failedByJob.get(row.job_id) ?? [],
        })),
        workers,
      };
    });

    if (syncResult === null) return { acquired: false };

    let fetchedFromR2 = false;
    const active: WireStoredJob[] = [];
    for (const item of syncResult.jobs) {
      const inputs: WireObject[] = [];
      let paramsB64 = "";
      for (const obj of item.objects) {
        if (obj.role === "input") {
          if (obj.r2_key !== null) fetchedFromR2 = true;
          inputs.push(await this.materializeWireObject(obj));
        } else if (obj.role === "params" && obj.idx === 0) {
          if (obj.r2_key !== null) fetchedFromR2 = true;
          paramsB64 = encodeBase64(await this.readObjectBytes(obj));
        }
      }
      active.push(this.toWireStoredJob(item.row, inputs, paramsB64, [], item.failedWorkers));
    }

    if (fetchedFromR2) {
      const stillValid = this.storage.transactionSync(() =>
        this.hasValidLeaseSync(holderId, syncResult.term, this.nowMs()),
      );
      if (!stillValid) return { acquired: false };
    }

    return { acquired: true, term: syncResult.term, active, workers: syncResult.workers };
  }

  renew(raw: Record<string, unknown>): RenewResponse {
    const holderId = assertNonEmptyString(raw.holder_id, "holder_id");
    const term = assertPositiveInt(raw.term, "term");
    const leaseDurationMs = assertPositiveInt(raw.lease_duration_ms, "lease_duration_ms");
    this.ensureSchema();
    const ok = this.storage.transactionSync(() => {
      const now = this.nowMs();
      return (
        this.storage.sql
          .exec<{ generation: number }>(
            `UPDATE scheduler_lease
             SET expires_at_ms = ?
             WHERE id = 1 AND holder_id = ? AND generation = ? AND expires_at_ms > ?
             RETURNING generation`,
            now + leaseDurationMs,
            holderId,
            term,
            now,
          )
          .toArray().length === 1
      );
    });
    return { ok };
  }

  relinquish(raw: Record<string, unknown>): RelinquishResponse {
    const holderId = assertNonEmptyString(raw.holder_id, "holder_id");
    const term = assertPositiveInt(raw.term, "term");
    this.ensureSchema();
    const ok = this.storage.transactionSync(() => {
      return (
        this.storage.sql
          .exec<{ generation: number }>(
            `UPDATE scheduler_lease
             SET expires_at_ms = ?
             WHERE id = 1 AND holder_id = ? AND generation = ?
             RETURNING generation`,
            this.nowMs(),
            holderId,
            term,
          )
          .toArray().length === 1
      );
    });
    return { ok };
  }

  async commitBatch(raw: Record<string, unknown>): Promise<CommitBatchResponse> {
    const holderId = assertNonEmptyString(raw.holder_id, "holder_id");
    const term = assertPositiveInt(raw.term, "term");
    if (!Array.isArray(raw.ops)) throw new BadRequestError("ops must be an array");
    this.ensureSchema();

    const preparedOps = this.prepareOps(raw.ops);

    // Pre-check lease and job eligibility synchronously before spilling payloads to R2.
    const preflight = this.storage.transactionSync(() => {
      if (!this.hasValidLeaseSync(holderId, term, this.nowMs())) {
        return { fenced: true as const, spillIndices: new Set<number>() };
      }
      const pendingQueued = new Set<string>();
      const spillIndices = new Set<number>();
      for (let i = 0; i < preparedOps.length; i++) {
        const op = preparedOps[i]!;
        if (op.type === "accept") {
          if (!this.isJobPresentSync(op.jobId) && !pendingQueued.has(op.jobId)) {
            pendingQueued.add(op.jobId);
            spillIndices.add(i);
          }
        } else if (op.type === "terminal") {
          const row = this.storage.sql
            .exec<{ state: string }>("SELECT state FROM journal_jobs WHERE job_id = ?", op.jobId)
            .toArray()[0];
          if (row?.state === "queued" || pendingQueued.has(op.jobId)) {
            pendingQueued.delete(op.jobId);
            spillIndices.add(i);
          }
        }
      }
      return { fenced: false as const, spillIndices };
    });

    if (preflight.fenced) {
      return { outcome: "fenced", reason: "scheduler lease expired or superseded" };
    }

    // Spill large inline payloads (> threshold) to R2 BEFORE transactionSync.
    const uploadedKeys: Array<{ key: string; jobId: string }> = [];
    for (let i = 0; i < preparedOps.length; i++) {
      if (!preflight.spillIndices.has(i)) continue;
      const op = preparedOps[i]!;
      if (op.type === "accept") {
        for (const obj of op.inputs) {
          if (obj.r2Key !== null && obj.bytes !== null) {
            await this.r2.put(obj.r2Key, obj.bytes);
            uploadedKeys.push({ key: obj.r2Key, jobId: op.jobId });
          }
        }
        if (op.paramsR2Key !== null) {
          await this.r2.put(op.paramsR2Key, op.paramsBytes);
          uploadedKeys.push({ key: op.paramsR2Key, jobId: op.jobId });
        }
      } else if (op.type === "terminal") {
        for (const obj of op.outputs) {
          if (obj.r2Key !== null && obj.bytes !== null) {
            await this.r2.put(obj.r2Key, obj.bytes);
            uploadedKeys.push({ key: obj.r2Key, jobId: op.jobId });
          }
        }
      }
    }

    // Commit strictly synchronously inside transactionSync.
    try {
      return this.storage.transactionSync((): CommitBatchResponse => {
        if (!this.hasValidLeaseSync(holderId, term, this.nowMs())) {
          return { outcome: "fenced", reason: "scheduler lease expired or superseded" };
        }
        for (const op of preparedOps) this.applyPreparedOpSync(op);
        return { outcome: "committed" };
      });
    } catch (error) {
      if (uploadedKeys.length > 0) {
        const orphanKeys = this.storage.transactionSync(() => {
          const present = new Map<string, boolean>();
          const toDelete: string[] = [];
          for (const item of uploadedKeys) {
            let exists = present.get(item.jobId);
            if (exists === undefined) {
              exists = this.isJobPresentSync(item.jobId);
              present.set(item.jobId, exists);
            }
            if (!exists) toDelete.push(item.key);
          }
          return toDelete;
        });
        await this.deleteR2KeysInChunks(orphanKeys);
      }
      return { outcome: "rolled_back", reason: error instanceof Error ? error.message : String(error) };
    }
  }

  specHash(raw: Record<string, unknown>): SpecHashResponse {
    const jobId = assertNonEmptyString(raw.job_id, "job_id");
    this.ensureSchema();
    const row = this.storage.sql
      .exec<{ spec_hash: string }>("SELECT spec_hash FROM journal_jobs WHERE job_id = ?", jobId)
      .toArray()[0];
    return { spec_hash: row?.spec_hash ?? null };
  }

  receipt(raw: Record<string, unknown>): ReceiptResponse {
    const leaseId = assertNonEmptyString(raw.lease_id, "lease_id");
    this.ensureSchema();
    const row = this.storage.sql
      .exec<{ job_id: string; result_digest: string }>(
        `SELECT job_id, result_digest FROM journal_jobs WHERE winning_lease_id = ? AND result_digest IS NOT NULL`,
        leaseId,
      )
      .toArray()[0];
    return { receipt: row ? { job_id: row.job_id, result_digest: row.result_digest } : null };
  }

  async loadJob(raw: Record<string, unknown>): Promise<LoadJobResponse> {
    const jobId = assertNonEmptyString(raw.job_id, "job_id");
    const includeInputs = Boolean(raw.include_inputs);
    const includeOutputs = Boolean(raw.include_outputs);
    const maxOutputBytes =
      raw.max_output_bytes === null || raw.max_output_bytes === undefined
        ? null
        : assertNonNegativeInt(raw.max_output_bytes, "max_output_bytes");
    this.ensureSchema();

    const snapshot = this.storage.transactionSync(() => {
      const row = this.storage.sql
        .exec<JobRow>(`SELECT ${JOB_SELECT_COLUMNS} FROM journal_jobs WHERE job_id = ?`, jobId)
        .toArray()[0];
      if (!row) return { kind: "missing" as const };
      const failedWorkers = this.loadFailedWorkersSync(jobId);

      let requiredBytes = 0;
      let outputRows: ObjectRow[] = [];
      if (includeOutputs && row.state === "succeeded") {
        const sumRow = this.storage.sql
          .exec<{ total_bytes: number }>(
            `SELECT COALESCE(SUM(size_bytes), 0) AS total_bytes FROM journal_objects WHERE job_id = ? AND role = 'output' AND uri IS NULL`,
            jobId,
          )
          .toArray()[0];
        requiredBytes = Number(sumRow?.total_bytes ?? 0);
        if (maxOutputBytes !== null && requiredBytes > maxOutputBytes) {
          return { kind: "budget_exceeded" as const, requiredBytes };
        }
        outputRows = this.storage.sql
          .exec<ObjectRow>(
            `SELECT ${OBJECT_SELECT_COLUMNS} FROM journal_objects WHERE job_id = ? AND role = 'output' ORDER BY idx ASC`,
            jobId,
          )
          .toArray();
      }

      let inputRows: ObjectRow[] = [];
      let paramsRow: ObjectRow | undefined;
      if (includeInputs) {
        const rows = this.storage.sql
          .exec<ObjectRow>(
            `SELECT ${OBJECT_SELECT_COLUMNS} FROM journal_objects WHERE job_id = ? AND role IN ('input', 'params') ORDER BY role ASC, idx ASC`,
            jobId,
          )
          .toArray();
        for (const r of rows) {
          if (r.role === "input") inputRows.push(r);
          else if (r.role === "params" && r.idx === 0) paramsRow = r;
        }
      }
      return { kind: "ok" as const, row, failedWorkers, requiredBytes, outputRows, inputRows, paramsRow };
    });

    if (snapshot.kind === "missing") return { job: null, budget_exceeded: false, required_bytes: 0 };
    if (snapshot.kind === "budget_exceeded") {
      return { job: null, budget_exceeded: true, required_bytes: snapshot.requiredBytes };
    }

    try {
      const inputs: WireObject[] = [];
      for (const obj of snapshot.inputRows) inputs.push(await this.materializeWireObject(obj));
      const paramsB64 = snapshot.paramsRow ? encodeBase64(await this.readObjectBytes(snapshot.paramsRow)) : "";
      const outputs: WireObject[] = [];
      for (const obj of snapshot.outputRows) outputs.push(await this.materializeWireObject(obj));
      return {
        job: this.toWireStoredJob(snapshot.row, inputs, paramsB64, outputs, snapshot.failedWorkers),
        budget_exceeded: false,
        required_bytes: snapshot.requiredBytes,
      };
    } catch (error) {
      if (!this.isJobPresentSync(jobId)) return { job: null, budget_exceeded: false, required_bytes: 0 };
      throw error;
    }
  }

  async loadJobPreview(raw: Record<string, unknown>): Promise<LoadJobPreviewResponse> {
    const jobId = assertNonEmptyString(raw.job_id, "job_id");
    const previewBytes =
      raw.preview_bytes === undefined || raw.preview_bytes === null
        ? DEFAULT_PREVIEW_BYTES
        : assertNonNegativeInt(raw.preview_bytes, "preview_bytes");
    this.ensureSchema();

    const snapshot = this.storage.transactionSync(() => {
      const row = this.storage.sql
        .exec<JobRow>(`SELECT ${JOB_SELECT_COLUMNS} FROM journal_jobs WHERE job_id = ?`, jobId)
        .toArray()[0];
      if (!row) return null;
      const failedWorkers = this.loadFailedWorkersSync(jobId);
      const objectRows = this.storage.sql
        .exec<PreviewObjectRow>(
          `SELECT role, idx, uri, r2_key, size_bytes, SUBSTR(content, 1, ?) AS head, metadata_json
           FROM journal_objects
           WHERE job_id = ?
           ORDER BY role ASC, idx ASC`,
          previewBytes,
          jobId,
        )
        .toArray();
      return { row, failedWorkers, objectRows };
    });

    if (snapshot === null) return { ...EMPTY_PREVIEW_RESPONSE, input_previews: [], output_previews: [] };

    const inputPreviews: WireObjectPreview[] = [];
    const outputPreviews: WireObjectPreview[] = [];
    let paramsHeadB64 = "";
    let paramsSizeBytes = 0;

    try {
      for (const obj of snapshot.objectRows) {
        if (obj.role === "params" && obj.idx === 0) {
          paramsSizeBytes = Number(obj.size_bytes ?? 0);
          paramsHeadB64 =
            previewBytes === 0
              ? ""
              : encodeBase64(obj.r2_key !== null ? await this.readR2Range(obj.r2_key, previewBytes) : toUint8Array(obj.head));
          continue;
        }
        const preview = await this.materializeWireObjectPreview(obj, previewBytes);
        if (obj.role === "input") inputPreviews.push(preview);
        else if (obj.role === "output") outputPreviews.push(preview);
      }
    } catch (error) {
      if (!this.isJobPresentSync(jobId)) return { ...EMPTY_PREVIEW_RESPONSE, input_previews: [], output_previews: [] };
      throw error;
    }

    return {
      job: this.toWireStoredJob(snapshot.row, [], "", [], snapshot.failedWorkers),
      input_previews: inputPreviews,
      params_head_b64: paramsHeadB64,
      params_size_bytes: paramsSizeBytes,
      output_previews: outputPreviews,
    };
  }

  scanJobs(raw: Record<string, unknown>): ScanJobsResponse {
    const fromMs = assertNonNegativeInt(raw.from_ms, "from_ms");
    const toMs = assertNonNegativeInt(raw.to_ms, "to_ms");
    const namespace = assertNullableString(raw.namespace, "namespace");
    const limit = Math.max(1, Math.min(MAX_SCAN_LIMIT, assertNonNegativeInt(raw.limit, "limit")));

    let before: { created_at_ms: number; job_id: string } | null = null;
    if (raw.before !== null && raw.before !== undefined) {
      if (typeof raw.before !== "object" || Array.isArray(raw.before)) {
        throw new BadRequestError("before must be an object or null");
      }
      const b = raw.before as Record<string, unknown>;
      before = {
        created_at_ms: assertNonNegativeInt(b.created_at_ms, "before.created_at_ms"),
        job_id: assertNonEmptyString(b.job_id, "before.job_id"),
      };
    }

    this.ensureSchema();
    const conditions = ["state IN ('succeeded', 'failed', 'cancelled')", "created_at_ms >= ?", "created_at_ms < ?"];
    const params: unknown[] = [fromMs, toMs];
    if (namespace !== null) { conditions.push("namespace = ?"); params.push(namespace); }
    if (before !== null) { conditions.push("(created_at_ms, job_id) < (?, ?)"); params.push(before.created_at_ms, before.job_id); }
    params.push(limit);

    const rows = this.storage.sql
      .exec<JobRow>(
        `SELECT ${JOB_SELECT_COLUMNS}
         FROM journal_jobs
         WHERE ${conditions.join(" AND ")}
         ORDER BY created_at_ms DESC, job_id DESC
         LIMIT ?`,
        ...params,
      )
      .toArray();
    return { jobs: rows.map((row) => this.toWireStoredJob(row, [], "", [], [])) };
  }

  async purge(raw: Record<string, unknown>): Promise<PurgeResponse> {
    const holderId = assertNonEmptyString(raw.holder_id, "holder_id");
    const term = assertPositiveInt(raw.term, "term");
    const beforeMs = assertNonNegativeInt(raw.before_ms, "before_ms");
    const batchLimit = Math.min(
      MAX_PURGE_BATCH_LIMIT,
      raw.batch_limit === undefined || raw.batch_limit === null
        ? MAX_PURGE_BATCH_LIMIT
        : assertPositiveInt(raw.batch_limit, "batch_limit"),
    );
    this.ensureSchema();

    const syncResult = this.storage.transactionSync(() => {
      if (!this.hasValidLeaseSync(holderId, term, this.nowMs())) {
        return { fenced: true, deleted: 0, r2Keys: [] as string[] };
      }
      const victims = this.storage.sql
        .exec<{ job_id: string }>(
          `SELECT job_id
           FROM journal_jobs
           WHERE state IN ('succeeded', 'failed', 'cancelled') AND updated_at_ms < ?
           ORDER BY updated_at_ms ASC, job_id ASC
           LIMIT ?`,
          beforeMs,
          batchLimit,
        )
        .toArray();
      if (victims.length === 0) return { fenced: false, deleted: 0, r2Keys: [] as string[] };

      const r2Keys: string[] = [];
      for (let i = 0; i < victims.length; i += SQL_IN_CHUNK_SIZE) {
        const ids = victims.slice(i, i + SQL_IN_CHUNK_SIZE).map((v) => v.job_id);
        const placeholders = ids.map(() => "?").join(",");
        const keyRows = this.storage.sql
          .exec<{ r2_key: string }>(
            `SELECT r2_key FROM journal_objects WHERE r2_key IS NOT NULL AND job_id IN (${placeholders})`,
            ...ids,
          )
          .toArray();
        for (const { r2_key } of keyRows) r2Keys.push(r2_key);
        this.storage.sql.exec(`DELETE FROM journal_objects WHERE job_id IN (${placeholders})`, ...ids);
        this.storage.sql.exec(`DELETE FROM journal_failed_workers WHERE job_id IN (${placeholders})`, ...ids);
        this.storage.sql.exec(`DELETE FROM journal_jobs WHERE job_id IN (${placeholders})`, ...ids);
      }
      return { fenced: false, deleted: victims.length, r2Keys };
    });

    if (syncResult.fenced) return { fenced: true, deleted: 0 };
    await this.deleteR2KeysInChunks(syncResult.r2Keys);
    return { fenced: false, deleted: syncResult.deleted };
  }

  private prepareOps(rawOps: unknown[]): PreparedOp[] {
    return rawOps.map((rawOp, idx) => {
      if (!rawOp || typeof rawOp !== "object" || Array.isArray(rawOp)) {
        throw new BadRequestError(`ops[${idx}] must be an object`);
      }
      const op = rawOp as Record<string, unknown>;
      const p = `ops[${idx}]`;
      const opType = assertNonEmptyString(op.type, `${p}.type`);
      switch (opType) {
        case "accept": {
          const jobId = assertNonEmptyString(op.job_id, `${p}.job_id`);
          if (!Array.isArray(op.inputs)) throw new BadRequestError(`${p}.inputs must be an array`);
          const paramsBytes = decodeBase64(assertString(op.params_b64 ?? "", `${p}.params_b64`));
          return {
            type: "accept",
            jobId,
            namespace: assertString(op.namespace, `${p}.namespace`),
            specHash: assertString(op.spec_hash, `${p}.spec_hash`),
            specJson: assertString(op.spec_json, `${p}.spec_json`),
            inputs: this.prepareWireObjects(jobId, "input", op.inputs, `${p}.inputs`),
            paramsBytes,
            paramsR2Key: paramsBytes.byteLength > this.r2SpillThresholdBytes ? objectR2Key(jobId, "params", 0) : null,
            maxAttempts: assertNonNegativeInt(op.max_attempts, `${p}.max_attempts`),
            createdAtMs: assertNonNegativeInt(op.created_at_ms, `${p}.created_at_ms`),
          };
        }
        case "attempt_start":
          return {
            type: "attempt_start",
            jobId: assertNonEmptyString(op.job_id, `${p}.job_id`),
            attemptNumber: assertPositiveInt(op.attempt_number, `${p}.attempt_number`),
            atMs: assertNonNegativeInt(op.at_ms, `${p}.at_ms`),
            attemptId: assertNullableString(op.attempt_id, `${p}.attempt_id`),
            workerId: assertNullableString(op.worker_id, `${p}.worker_id`),
          };
        case "terminal": {
          const jobId = assertNonEmptyString(op.job_id, `${p}.job_id`);
          const state = assertNonEmptyString(op.state, `${p}.state`);
          if (state !== "succeeded" && state !== "failed" && state !== "cancelled") {
            throw new BadRequestError(`${p}.state must be succeeded, failed, or cancelled`);
          }
          if (!Array.isArray(op.outputs)) throw new BadRequestError(`${p}.outputs must be an array`);
          return {
            type: "terminal",
            jobId,
            state,
            outputs: this.prepareWireObjects(jobId, "output", op.outputs, `${p}.outputs`),
            errorJson: assertNullableString(op.error_json, `${p}.error_json`),
            attemptId: assertNullableString(op.attempt_id, `${p}.attempt_id`),
            workerId: assertNullableString(op.worker_id, `${p}.worker_id`),
            winningLeaseId: assertNullableString(op.winning_lease_id, `${p}.winning_lease_id`),
            outcomeDigest: assertNullableString(op.outcome_digest, `${p}.outcome_digest`),
            atMs: assertNonNegativeInt(op.at_ms, `${p}.at_ms`),
          };
        }
        case "worker_upsert":
          return {
            type: "worker_upsert",
            namespace: assertNonEmptyString(op.namespace, `${p}.namespace`),
            workerId: assertNonEmptyString(op.worker_id, `${p}.worker_id`),
            recordJson: assertNonEmptyString(op.record_json, `${p}.record_json`),
            updatedAtMs: assertNonNegativeInt(op.updated_at_ms, `${p}.updated_at_ms`),
          };
        case "worker_forget":
          return {
            type: "worker_forget",
            namespace: assertNonEmptyString(op.namespace, `${p}.namespace`),
            workerId: assertNonEmptyString(op.worker_id, `${p}.worker_id`),
          };
        case "probe":
          return { type: "probe" };
        default:
          throw new BadRequestError(`unknown commit op type '${opType}'`);
      }
    });
  }

  private prepareWireObjects(
    jobId: string,
    role: "input" | "output",
    rawObjects: unknown[],
    fieldPath: string,
  ): PreparedWireObject[] {
    return rawObjects.map((rawObj, idx) => {
      if (!rawObj || typeof rawObj !== "object" || Array.isArray(rawObj)) {
        throw new BadRequestError(`${fieldPath}[${idx}] must be an object`);
      }
      const obj = rawObj as Record<string, unknown>;
      const uri = assertNullableString(obj.uri, `${fieldPath}[${idx}].uri`);
      const metadataJson = normalizeMetadata(obj.metadata as Record<string, string> | undefined);
      if (uri !== null) {
        return { idx, uri, bytes: null, r2Key: null, sizeBytes: null, metadataJson };
      }
      const dataB64 = assertNullableString(obj.data_b64, `${fieldPath}[${idx}].data_b64`);
      const bytes = decodeBase64(dataB64 ?? "");
      const r2Key = bytes.byteLength > this.r2SpillThresholdBytes ? objectR2Key(jobId, role, idx) : null;
      return { idx, uri: null, bytes, r2Key, sizeBytes: bytes.byteLength, metadataJson };
    });
  }

  private applyPreparedOpSync(op: PreparedOp): void {
    switch (op.type) {
      case "accept":
        this.storage.sql.exec(
          `INSERT INTO journal_jobs (
             job_id, namespace, state, spec_hash, spec_json,
             attempt_count, max_attempts, created_at_ms, updated_at_ms
           ) VALUES (?, ?, 'queued', ?, ?, 0, ?, ?, ?)`,
          op.jobId,
          op.namespace,
          op.specHash,
          op.specJson,
          op.maxAttempts,
          op.createdAtMs,
          op.createdAtMs,
        );
        for (const obj of op.inputs) this.insertObjectSync(op.jobId, "input", obj);
        if (op.paramsBytes.byteLength > 0) {
          this.storage.sql.exec(
            `INSERT INTO journal_objects (job_id, role, idx, uri, content, r2_key, size_bytes, metadata_json)
             VALUES (?, 'params', 0, NULL, ?, ?, ?, '{}')`,
            op.jobId,
            op.paramsR2Key === null ? op.paramsBytes : null,
            op.paramsR2Key,
            op.paramsBytes.byteLength,
          );
        }
        break;
      case "attempt_start": {
        const updated = this.storage.sql
          .exec<{ job_id: string }>(
            `UPDATE journal_jobs
             SET attempt_count = attempt_count + 1,
                 updated_at_ms = ?,
                 last_attempt_id = COALESCE(?, last_attempt_id),
                 last_worker_id = COALESCE(?, last_worker_id)
             WHERE job_id = ? AND state = 'queued'
             RETURNING job_id`,
            op.atMs,
            op.attemptId,
            op.workerId,
            op.jobId,
          )
          .toArray();
        if (updated.length !== 1) throw new RollbackError(`job '${op.jobId}' is not open in the journal`);
        if (op.workerId) {
          this.storage.sql.exec(
            `INSERT OR IGNORE INTO journal_failed_workers (job_id, worker_id) VALUES (?, ?)`,
            op.jobId,
            op.workerId,
          );
        }
        break;
      }
      case "terminal": {
        const updated = this.storage.sql
          .exec<{ job_id: string }>(
            `UPDATE journal_jobs
             SET state = ?, updated_at_ms = ?, error_json = ?,
                 winning_lease_id = ?, result_digest = ?,
                 last_attempt_id = ?, last_worker_id = ?
             WHERE job_id = ? AND state = 'queued'
             RETURNING job_id`,
            op.state,
            op.atMs,
            op.errorJson,
            op.winningLeaseId,
            op.outcomeDigest,
            op.attemptId,
            op.workerId,
            op.jobId,
          )
          .toArray();
        if (updated.length !== 1) throw new RollbackError(`job '${op.jobId}' is not open in the journal`);
        for (const obj of op.outputs) this.insertObjectSync(op.jobId, "output", obj);
        break;
      }
      case "worker_upsert":
        this.storage.sql.exec(
          `INSERT INTO journal_workers (namespace, worker_id, record_json, updated_at_ms)
           VALUES (?, ?, ?, ?)
           ON CONFLICT(namespace, worker_id) DO UPDATE SET
             record_json = excluded.record_json,
             updated_at_ms = excluded.updated_at_ms`,
          op.namespace,
          op.workerId,
          op.recordJson,
          op.updatedAtMs,
        );
        break;
      case "worker_forget":
        this.storage.sql.exec(
          `DELETE FROM journal_workers WHERE namespace = ? AND worker_id = ?`,
          op.namespace,
          op.workerId,
        );
        break;
      case "probe":
        this.storage.sql.exec("UPDATE journal_meta SET value = value WHERE key = 'schema_version'");
        break;
    }
  }

  private insertObjectSync(jobId: string, role: "input" | "output", obj: PreparedWireObject): void {
    this.storage.sql.exec(
      `INSERT INTO journal_objects (job_id, role, idx, uri, content, r2_key, size_bytes, metadata_json)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      jobId,
      role,
      obj.idx,
      obj.uri,
      obj.uri === null && obj.r2Key === null ? obj.bytes : null,
      obj.r2Key,
      obj.sizeBytes,
      obj.metadataJson,
    );
  }

  private isJobPresentSync(jobId: string): boolean {
    return this.storage.sql.exec<{ job_id: string }>("SELECT job_id FROM journal_jobs WHERE job_id = ?", jobId).toArray().length > 0;
  }

  private hasValidLeaseSync(holderId: string, term: number, nowMs: number): boolean {
    return (
      this.storage.sql
        .exec<{ ok: number }>(
          `SELECT 1 AS ok FROM scheduler_lease WHERE id = 1 AND holder_id = ? AND generation = ? AND expires_at_ms > ?`,
          holderId,
          term,
          nowMs,
        )
        .toArray().length === 1
    );
  }

  private loadFailedWorkersSync(jobId: string): string[] {
    return this.storage.sql
      .exec<{ worker_id: string }>("SELECT worker_id FROM journal_failed_workers WHERE job_id = ? ORDER BY worker_id ASC", jobId)
      .toArray()
      .map((r) => r.worker_id);
  }

  private async readObjectBytes(obj: ObjectRow): Promise<Uint8Array> {
    return obj.r2_key !== null ? await this.readR2Required(obj.r2_key) : toUint8Array(obj.content);
  }

  private async materializeWireObject(obj: ObjectRow): Promise<WireObject> {
    const metadata = parseMetadataJson(obj.metadata_json);
    if (obj.uri !== null) return { uri: obj.uri, data_b64: null, metadata };
    return { uri: null, data_b64: encodeBase64(await this.readObjectBytes(obj)), metadata };
  }

  private async materializeWireObjectPreview(obj: PreviewObjectRow, previewBytes: number): Promise<WireObjectPreview> {
    const metadata = parseMetadataJson(obj.metadata_json);
    if (obj.uri !== null) return { uri: obj.uri, head_b64: null, size_bytes: null, metadata };
    const headBytes =
      previewBytes === 0
        ? new Uint8Array(0)
        : obj.r2_key !== null
          ? await this.readR2Range(obj.r2_key, previewBytes)
          : toUint8Array(obj.head);
    return {
      uri: null,
      head_b64: encodeBase64(headBytes),
      size_bytes: Number(obj.size_bytes ?? headBytes.byteLength),
      metadata,
    };
  }

  private async readR2Required(key: string): Promise<Uint8Array> {
    const obj = await this.r2.get(key);
    if (!obj) throw new Error(`missing R2 journal object '${key}'`);
    return new Uint8Array(await obj.arrayBuffer());
  }

  private async readR2Range(key: string, length: number): Promise<Uint8Array> {
    if (length <= 0) return new Uint8Array(0);
    const obj = await this.r2.get(key, { range: { offset: 0, length } });
    if (!obj) throw new Error(`missing R2 journal object '${key}'`);
    const bytes = new Uint8Array(await obj.arrayBuffer());
    return bytes.byteLength > length ? bytes.subarray(0, length) : bytes;
  }

  private async deleteR2KeysInChunks(keys: string[]): Promise<void> {
    for (let i = 0; i < keys.length; i += MAX_R2_DELETE_CHUNK) {
      const chunk = keys.slice(i, i + MAX_R2_DELETE_CHUNK);
      if (chunk.length > 0) await this.r2.delete(chunk);
    }
  }

  private toWireStoredJob(
    row: JobRow,
    inputs: WireObject[],
    paramsB64: string,
    outputs: WireObject[],
    failedWorkers: string[],
  ): WireStoredJob {
    return {
      job_id: row.job_id,
      namespace: row.namespace,
      state: row.state,
      spec_hash: row.spec_hash,
      spec_json: row.spec_json,
      inputs,
      params_b64: paramsB64,
      attempt_count: Number(row.attempt_count),
      max_attempts: Number(row.max_attempts),
      created_at_ms: Number(row.created_at_ms),
      updated_at_ms: Number(row.updated_at_ms),
      error_json: row.error_json,
      outputs,
      last_attempt_id: row.last_attempt_id,
      last_worker_id: row.last_worker_id,
      failed_workers: failedWorkers,
    };
  }
}
