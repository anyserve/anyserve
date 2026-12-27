// Pure Web-standard host interfaces, limits, attachment codec, and IsolateMemoryBudget.

import { compareUtf8 } from "./identity";
import { utf8ByteLen } from "./utf8";

export const WS_MAX_ENCODED_BYTES = 33_554_432;
export const HTTP_MAX_BODY_BYTES = 67_108_864;
export const MAX_INLINE_OBJECT_BYTES = 8_388_608;
export const MAX_INLINE_TOTAL_BYTES = 25_165_824;
export const MAX_METADATA_BYTES = 32_768;
export const MAX_OBJECTS = 1_024;
export const MAX_IDENTIFIER_BYTES = 256;
export const MAX_INTERFACE_BYTES = 64;
export const WELCOME_MAX_CONTROL_BYTES = 262_144;
export const WELCOME_MAX_CHUNK_BYTES = 65_536;
export const WELCOME_ATTEMPT_WINDOW_BYTES = 4_194_304;
export const WELCOME_ASSIGN_INLINE_LIMIT = 65_536;
export const UPLOAD_SEGMENT_BYTES = 2_097_152;
export const UPLOAD_WINDOW_SLACK_THRESHOLD = 1_048_576;
export const INPUT_BATCH_MAX_BYTES = 1_048_576;
export const INPUT_BATCH_MAX_CHUNKS = 16;
export const BUNDLE_INLINE_MAX_BYTES = 524_288;
export const BUNDLE_MANIFEST_MAX_BYTES = 262_144;
export const R2_PACK_MAX_BYTES = 4_194_304;
export const PREVIEW_MAX_BYTES = 4_096;
export const ISOLATE_MEMORY_CAP_BYTES = 83_886_080;
export const LARGE_SEND_CAP_BYTES = 58_720_256;
export const LARGE_SEND_THRESHOLD_BYTES = 1_048_576;
export const R2_READ_BUFFER_BYTES = 2_097_152;
export const PER_JOB_EVENT_CAP_BYTES = 8_388_608;
export const EVENT_OVERHEAD_BYTES = 96;
export const ATTACHMENT_MAX_BYTES = 256;
export const LOAD_CUSTOM_MAX_ENTRIES = 64;
export const LOAD_CUSTOM_MAX_BYTES = 8_192;
export const MAX_SESSION_SOCKETS = 256;
export const MAX_ATTEMPT_SOCKETS = 256;
export const MAX_INVOKE_SOCKETS = 128;
export const MAX_WATCH_SOCKETS = 256;
export const MAX_PENDING_HANDSHAKE_SOCKETS = 64;
export const DEFAULT_HEARTBEAT_INTERVAL_MS = 30_000;
export const DEFAULT_HEARTBEAT_TIMEOUT_MS = 90_000;
export const DEFAULT_RECONNECT_GRACE_MS = 30_000;
export const DEFAULT_CANCEL_GRACE_MS = 15_000;
export const DEFAULT_RECEIPT_RETENTION_MS = 600_000;
export const DEFAULT_TERMINAL_RETENTION_MS = 86_400_000;
export const DEFAULT_INITIAL_BACKOFF_MS = 200;
export const DEFAULT_MAX_BACKOFF_MS = 10_000;
export const DEFAULT_CONSUMER_STALL_TIMEOUT_MS = 30_000;
export const MAINTENANCE_BUCKET_MS = 5_000;
export const DEFAULT_R2_STAGING_TTL_MS = 300_000;
export const DEFAULT_R2_RECONCILE_SAFETY_AGE_MS = 600_000;
export const QUOTA_SOFT_ROW_WRITES_PER_DAY = 90_000;
export const QUOTA_HARD_ROW_WRITES_PER_DAY = 100_000;
export const QUOTA_SOFT_DO_REQUESTS_PER_DAY = 90_000;
export const QUOTA_HARD_DO_REQUESTS_PER_DAY = 100_000;
export const QUOTA_SOFT_ROWS_READ_PER_DAY = 4_500_000;
export const QUOTA_HARD_ROWS_READ_PER_DAY = 5_000_000;
export const QUOTA_MAX_DB_PLUS_RESERVED_BYTES = 850 * 1024 * 1024;
export const QUOTA_SOFT_R2_CLASS_A_PER_MONTH = 900_000;
export const QUOTA_SOFT_R2_CLASS_B_PER_MONTH = 9_000_000;
export const QUOTA_SOFT_LARGE_JOBS_PER_DAY = 500;
export const WS_READY_STATE_OPEN = 1;
export const WS_READY_STATE_CLOSED = 3;

export type SocketKind = "session" | "attempt" | "invoke" | "watch";
export interface SocketAttachment { kind: SocketKind; connId: number; id: string; namespace: string; forcedPool: string | null; handshakeDone: 0 | 1; openedAtMs: number; lastSeenAtMs: number; queued: number; running: number; utilization: number; replay: 0 | 1 }
interface CompactAttachment { k: "s" | "a" | "i" | "w"; c: number; id: string; ns: string; fp?: string; h: 0 | 1; oa: number; ls: number; q?: number; r?: number; u?: number; rp?: 1 }

export function isValidInterfaceName(name: string): boolean {
  if (!name.length || utf8ByteLen(name) > MAX_INTERFACE_BYTES) return false;
  for (let i = 0; i < name.length; i++) { const c = name.charCodeAt(i); if (c <= 0x20 || c === 0x7f) return false; }
  return true;
}

const KIND_TO_C: Readonly<Record<SocketKind, CompactAttachment["k"]>> = { session: "s", attempt: "a", invoke: "i", watch: "w" };
const C_TO_KIND: Readonly<Record<string, SocketKind>> = { s: "session", a: "attempt", i: "invoke", w: "watch" };
const attachmentCache = new WeakMap<object, SocketAttachment>();

export function encodeCompactAttachment(att: SocketAttachment): CompactAttachment {
  const out: CompactAttachment = { k: KIND_TO_C[att.kind], c: att.connId, id: att.id, ns: att.namespace, h: att.handshakeDone, oa: att.openedAtMs, ls: att.lastSeenAtMs };
  if (att.forcedPool) out.fp = att.forcedPool;
  if (att.queued) out.q = att.queued;
  if (att.running) out.r = att.running;
  if (att.utilization) out.u = Math.round(att.utilization * 1_000_000) / 1_000_000;
  if (att.replay === 1) out.rp = 1;
  return out;
}

export function decodeCompactAttachment(raw: unknown): SocketAttachment | null {
  if (!raw || typeof raw !== "object") return null;
  const o = raw as Partial<CompactAttachment>;
  const kind = typeof o.k === "string" ? C_TO_KIND[o.k] : undefined;
  if (!kind || typeof o.c !== "number" || typeof o.id !== "string" || typeof o.ns !== "string") return null;
  return {
    kind, connId: o.c, id: o.id, namespace: o.ns, forcedPool: typeof o.fp === "string" ? o.fp : null,
    handshakeDone: o.h === 1 ? 1 : 0, openedAtMs: typeof o.oa === "number" ? o.oa : 0, lastSeenAtMs: typeof o.ls === "number" ? o.ls : 0,
    queued: typeof o.q === "number" ? o.q : 0, running: typeof o.r === "number" ? o.r : 0, utilization: typeof o.u === "number" ? o.u : 0, replay: o.rp === 1 ? 1 : 0,
  };
}

function isPlainAsciiJson(s: string): boolean {
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    if (c < 0x20 || c >= 0x7f || c === 0x22 || c === 0x5c) return false;
  }
  return true;
}

function isGuaranteedUnderAttachmentLimit(c: CompactAttachment): boolean {
  // Worst-case numeric + key punctuation overhead is <= 115 ASCII bytes.
  const strLen = c.id.length + c.ns.length + (c.fp ? c.fp.length : 0);
  return strLen <= 128 && isPlainAsciiJson(c.id) && isPlainAsciiJson(c.ns) && (!c.fp || isPlainAsciiJson(c.fp));
}

export function writeSocketAttachment(ws: NativeWebSocket, att: SocketAttachment): void {
  const compact = encodeCompactAttachment(att);
  if (!isGuaranteedUnderAttachmentLimit(compact)) {
    const bytes = utf8ByteLen(JSON.stringify(compact));
    if (bytes > ATTACHMENT_MAX_BYTES) throw new Error(`WebSocket attachment exceeds ${ATTACHMENT_MAX_BYTES} bytes (${bytes} bytes)`);
  }
  ws.serializeAttachment(compact);
  attachmentCache.set(ws, Object.freeze({
    kind: att.kind, connId: att.connId, id: att.id, namespace: att.namespace, forcedPool: compact.fp ?? null,
    handshakeDone: att.handshakeDone === 1 ? 1 : 0, openedAtMs: att.openedAtMs, lastSeenAtMs: att.lastSeenAtMs,
    queued: compact.q ?? 0, running: compact.r ?? 0, utilization: compact.u ?? 0, replay: att.replay === 1 ? 1 : 0,
  }));
}

export function readSocketAttachment(ws: NativeWebSocket): SocketAttachment | null {
  const cached = attachmentCache.get(ws);
  if (cached) return cached;
  const decoded = decodeCompactAttachment(ws.deserializeAttachment());
  if (decoded) attachmentCache.set(ws, Object.freeze(decoded));
  return decoded;
}

export const compareUtf8Strings = compareUtf8;

export function boundCustomLoad(raw: ReadonlyMap<string, number> | Record<string, number> | undefined | null): { custom: Record<string, number>; dropped: number } {
  if (!raw) return { custom: {}, dropped: 0 };
  const entries: Array<[string, number]> = raw instanceof Map ? [...raw.entries()] : Object.entries(raw);
  if (entries.length === 0) return { custom: {}, dropped: 0 };
  entries.sort(([a], [b]) => compareUtf8(a, b));
  const custom: Record<string, number> = {};
  let kept = 0, used = 0, dropped = 0;
  for (const [k, v] of entries) {
    const eb = utf8ByteLen(k) + 8;
    if (!Number.isFinite(v) || kept >= LOAD_CUSTOM_MAX_ENTRIES || used + eb > LOAD_CUSTOM_MAX_BYTES) { dropped++; continue; }
    custom[k] = v; kept++; used += eb;
  }
  return { custom, dropped };
}

export interface NativeSqlCursor<T extends Record<string, any> = Record<string, any>> { toArray(): T[]; readonly rowsRead?: number; readonly rowsWritten?: number; [Symbol.iterator]?(): IterableIterator<T> }
export interface NativeSqlStorage { exec<T extends Record<string, any> = Record<string, any>>(query: string, ...bindings: unknown[]): NativeSqlCursor<T>; readonly databaseSize?: number }
export interface NativeDurableStorage { readonly sql: NativeSqlStorage; transactionSync<T>(closure: () => T): T }
export type NativeR2Range = { offset: number; length?: number } | { offset?: number; length: number };
export interface NativeR2ObjectBody { arrayBuffer(): Promise<ArrayBuffer> }
export interface NativeR2ListedObject { key: string; size: number; uploaded: Date }
export interface NativeR2ListResult { objects: NativeR2ListedObject[]; truncated: boolean; cursor?: string }
export interface NativeR2Bucket {
  get(key: string, options?: { range?: NativeR2Range }): Promise<NativeR2ObjectBody | null>;
  put(key: string, value: ReadableStream | ArrayBuffer | ArrayBufferView | string | Blob | null): Promise<unknown>;
  delete(keys: string | string[]): Promise<void>;
  list?(options?: { prefix?: string; cursor?: string; limit?: number }): Promise<NativeR2ListResult>;
}
export interface NativeWebSocket { send(message: ArrayBuffer | ArrayBufferView | string): void; close(code?: number, reason?: string): void; serializeAttachment(attachment: unknown): void; deserializeAttachment(): unknown; readonly readyState: number; readonly bufferedAmount: number }
export interface NativeWebSocketPairResult { client: unknown; server: NativeWebSocket; toUpgradeResponse(headers?: HeadersInit): Response }
export interface PoolTierConfig { pool: string; spilloverAfterMs: number; reconnectGraceMs: number | null }
export interface InterfacePolicyConfig { maxQueue: number | null; queueTimeoutMs: number | null; maxInFlightPerKey: number | null; poolTiers: PoolTierConfig[] }
export interface NativeRuntimeOverrides {
  heartbeatIntervalMs?: number; heartbeatTimeoutMs?: number; reconnectGraceMs?: number | null; cancelGraceMs?: number;
  receiptRetentionMs?: number; terminalRetentionMs?: number; defaultInitialBackoffMs?: number; defaultMaxBackoffMs?: number;
  consumerStallTimeoutMs?: number; maintenanceBucketMs?: number; priorityLevels?: number; defaultMaxAttempts?: number;
  maxAttemptsLimit?: number; defaultMaxQueue?: number; defaultMaxInFlightPerKey?: number | null; maxPendingJobs?: number;
  maxTerminalJobs?: number; maxPendingBytes?: number; maxResultBytes?: number; maxEventBytes?: number;
  perJobEventCapBytes?: number; eventLogMaxEvents?: number; maxInlineObjectBytes?: number; maxInlineTotalBytes?: number;
  maxControlMessageBytes?: number; maxChunkBytes?: number; attemptWindowBytes?: number; assignInlineLimit?: number;
  maxSessionSockets?: number; maxAttemptSockets?: number; maxInvokeSockets?: number; maxWatchSockets?: number;
  maxPendingHandshakeSockets?: number; r2StagingTtlMs?: number; r2ReconcileSafetyAgeMs?: number;
  isolateMemoryCapBytes?: number; largeSendCapBytes?: number; largeSendThresholdBytes?: number;
  quotaSoftRowWritesPerDay?: number; quotaHardRowWritesPerDay?: number; quotaSoftDoRequestsPerDay?: number;
  quotaHardDoRequestsPerDay?: number; quotaSoftRowsReadPerDay?: number; quotaHardRowsReadPerDay?: number;
  quotaMaxDbPlusReservedBytes?: number; quotaSoftR2ClassAPerMonth?: number; quotaSoftR2ClassBPerMonth?: number;
  quotaSoftLargeJobsPerDay?: number; interfaces?: Record<string, InterfacePolicyConfig>;
}
export interface NativeEnvConfig {
  ANYSERVE_CLIENT_TOKENS?: string; ANYSERVE_WORKER_TOKENS?: string; ANYSERVE_SCOPED_TOKENS?: string;
  ANYSERVE_TOKEN_SIGNING_KEY?: string; ANYSERVE_AUTH_REVOCATION_URL?: string; ANYSERVE_AUTH_REVOCATION_POLL_INTERVAL_MS?: string;
  ANYSERVE_CONSOLE_AUTH_PORTAL_URL?: string; ANYSERVE_MEMORY_LIMIT_MB?: string; ANYSERVE_PUBLIC_ENDPOINT?: string;
  ANYSERVE_CONSOLE_POLL_MS?: string; ANYSERVE_ALLOWED_ORIGINS?: string; ANYSERVE_RUNTIME_OVERRIDES_JSON?: string;
}
export interface NativeHost {
  readonly doId: string; readonly storage: NativeDurableStorage; readonly r2: NativeR2Bucket | null;
  readonly env: NativeEnvConfig; readonly overrides?: NativeRuntimeOverrides;
  acceptWebSocket(ws: NativeWebSocket, tags?: string[]): void; getWebSockets(tag?: string): NativeWebSocket[];
  createWebSocketPair(): NativeWebSocketPairResult; nowMs(): number;
  setAlarm(scheduledTimeMs: number): Promise<void>; getAlarm(): Promise<number | null>;
  deleteAlarm?(): Promise<void>; nextConstructorRun?(): number;
}
export interface OutboundSendReservation { completeSend(): void; abort(): void }

export class IsolateMemoryBudget {
  readonly isolateCapBytes: number;
  readonly largeSendCapBytes: number;
  readonly largeSendThresholdBytes: number;
  private inFlightTotal = 0;
  private inFlightLarge = 0;
  private readonly socketQueues = new Map<NativeWebSocket, { total: number; large: number }>();
  private readonly waiters: Array<{ total: number; large: number; isLarge: boolean; resolve: () => void }> = [];
  peakIsolateBytes = 0; peakLargeSendBytes = 0; peakBufferedAmount = 0; largeSendWaitCount = 0; waitCount = 0;

  constructor(opts?: { isolateCapBytes?: number; largeSendCapBytes?: number; largeSendThresholdBytes?: number }) {
    this.isolateCapBytes = opts?.isolateCapBytes ?? ISOLATE_MEMORY_CAP_BYTES;
    this.largeSendCapBytes = opts?.largeSendCapBytes ?? LARGE_SEND_CAP_BYTES;
    this.largeSendThresholdBytes = opts?.largeSendThresholdBytes ?? LARGE_SEND_THRESHOLD_BYTES;
  }

  get currentIsolateBytes(): number { this.refreshSockets(); return this.inFlightTotal; }
  get currentLargeSendBytes(): number { this.refreshSockets(); return this.inFlightLarge; }
  get pendingWaiters(): number { return this.waiters.length; }

  private recordPeaks(): void {
    if (this.inFlightTotal > this.peakIsolateBytes) this.peakIsolateBytes = this.inFlightTotal;
    if (this.inFlightLarge > this.peakLargeSendBytes) this.peakLargeSendBytes = this.inFlightLarge;
  }

  private canFit(total: number, large: number, isLarge: boolean): boolean {
    return this.inFlightTotal + total <= this.isolateCapBytes && (!isLarge || this.inFlightLarge + large <= this.largeSendCapBytes);
  }

  private wakeWaiters(): void {
    while (this.waiters.length > 0 && this.canFit(this.waiters[0]!.total, this.waiters[0]!.large, this.waiters[0]!.isLarge)) {
      const h = this.waiters.shift()!;
      this.inFlightTotal += h.total; this.inFlightLarge += h.large; this.recordPeaks(); h.resolve();
    }
  }

  refreshSockets(): void {
    let freed = false;
    for (const [ws, e] of this.socketQueues) {
      const buf = ws.readyState === WS_READY_STATE_OPEN ? Math.max(0, ws.bufferedAmount) : 0;
      if (buf > this.peakBufferedAmount) this.peakBufferedAmount = buf;
      if (buf === 0) {
        this.inFlightTotal = Math.max(0, this.inFlightTotal - e.total);
        this.inFlightLarge = Math.max(0, this.inFlightLarge - e.large);
        this.socketQueues.delete(ws); freed = true;
      } else if (buf < e.total) {
        this.inFlightTotal = Math.max(0, this.inFlightTotal - (e.total - buf));
        e.total = buf;
        if (e.large > buf) { this.inFlightLarge = Math.max(0, this.inFlightLarge - (e.large - buf)); e.large = buf; }
        freed = true;
      }
    }
    if (freed) this.wakeWaiters();
  }

  releaseSocket(ws: NativeWebSocket): void {
    const e = this.socketQueues.get(ws);
    if (!e) return;
    this.inFlightTotal = Math.max(0, this.inFlightTotal - e.total);
    this.inFlightLarge = Math.max(0, this.inFlightLarge - e.large);
    this.socketQueues.delete(ws);
    this.wakeWaiters();
  }

  reserveBufferSync(bytes: number): { release(): void } | null {
    this.refreshSockets();
    if (bytes <= 0) return { release: () => {} };
    if (this.inFlightTotal + bytes > this.isolateCapBytes) return null;
    this.inFlightTotal += bytes; this.recordPeaks();
    let released = false;
    return { release: () => { if (!released) { released = true; this.inFlightTotal = Math.max(0, this.inFlightTotal - bytes); this.wakeWaiters(); } } };
  }

  tryAcquireOutboundSync(ws: NativeWebSocket, encodedLen: number): OutboundSendReservation | null {
    this.refreshSockets();
    const isLarge = encodedLen > this.largeSendThresholdBytes, total = 2 * encodedLen, large = isLarge ? total : 0;
    if (!this.canFit(total, large, isLarge)) return null;
    this.inFlightTotal += total; this.inFlightLarge += large; this.recordPeaks();
    return this.buildHandle(ws, encodedLen, total, large, isLarge);
  }

  async acquireOutboundSend(ws: NativeWebSocket, encodedLen: number, r2ReadBuf = 0): Promise<OutboundSendReservation> {
    this.refreshSockets();
    const isLarge = encodedLen > this.largeSendThresholdBytes, total = 2 * encodedLen + r2ReadBuf, large = isLarge ? 2 * encodedLen : 0;
    if (total > this.isolateCapBytes || (isLarge && large > this.largeSendCapBytes)) throw new Error(`Outbound frame of ${encodedLen} bytes exceeds isolate memory budget`);
    if (this.waiters.length === 0 && this.canFit(total, large, isLarge)) {
      this.inFlightTotal += total; this.inFlightLarge += large; this.recordPeaks();
    } else {
      this.waitCount++;
      if (isLarge && this.inFlightLarge + large > this.largeSendCapBytes) this.largeSendWaitCount++;
      await new Promise<void>((resolve) => this.waiters.push({ total, large, isLarge, resolve }));
    }
    return this.buildHandle(ws, encodedLen, total, large, isLarge);
  }

  private buildHandle(ws: NativeWebSocket, encodedLen: number, totalRes: number, largeRes: number, isLarge: boolean): OutboundSendReservation {
    let settled = false;
    return {
      completeSend: () => {
        if (settled) return; settled = true;
        const buf = Math.max(0, ws.bufferedAmount);
        if (buf > this.peakBufferedAmount) this.peakBufferedAmount = buf;
        this.inFlightTotal = Math.max(0, this.inFlightTotal - totalRes);
        this.inFlightLarge = Math.max(0, this.inFlightLarge - largeRes);
        if (ws.readyState === WS_READY_STATE_OPEN && buf > 0) {
          const prev = this.socketQueues.get(ws);
          if (prev) { this.inFlightTotal = Math.max(0, this.inFlightTotal - prev.total); this.inFlightLarge = Math.max(0, this.inFlightLarge - prev.large); }
          const total = Math.max(buf, encodedLen);
          const large = isLarge ? Math.max(prev?.large ?? 0, Math.min(total, encodedLen)) : (prev?.large ?? 0);
          this.socketQueues.set(ws, { total, large });
          this.inFlightTotal += total; this.inFlightLarge += large; this.recordPeaks();
        }
        this.wakeWaiters();
      },
      abort: () => {
        if (settled) return; settled = true;
        this.inFlightTotal = Math.max(0, this.inFlightTotal - totalRes);
        this.inFlightLarge = Math.max(0, this.inFlightLarge - largeRes);
        this.wakeWaiters();
      },
    };
  }
}
