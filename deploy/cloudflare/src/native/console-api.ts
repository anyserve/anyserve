// Management & Console HTTP API for AnyserveNativeDO.

import { GRPC_CODE_HEADER, GrpcCode, GrpcStatusError, type AuthPolicy, type Principal } from "./auth";
import { DEFAULT_NAMESPACE, encodeScopedId, validateNamespaceSafe } from "./engine";
import { MAX_IDENTIFIER_BYTES, MAX_INTERFACE_BYTES, PREVIEW_MAX_BYTES, isValidInterfaceName, type InterfacePolicyConfig, type NativeEnvConfig } from "./host";
import { formatInlinePreview, type DurabilityName, type JobStateName, type ObjectPreviewData, type StoredDemand, type StoredErrorInfo, type StoredExecutionPolicy } from "./store";
import { utf8ByteLen } from "./utf8";

export interface ConsoleJobSummaryData {
  job_id: string; namespace: string; state: JobStateName; durability: DurabilityName; interface_name: string;
  source: string | null; created_at_ms: number; updated_at_ms: number; duration_ms: number | null;
  current_attempt_id: string | null; latest_worker_id: string | null; attempt_count: number;
  last_error: string | null; error_code: string | null; error_retryable: boolean | null; metadata: Record<string, string>;
}
export interface ConsoleEventItem {
  sequence: number; attemptId: string | null; atMs: number;
  kind: "accepted" | "assigned" | "output" | "progress" | "attempt_restarted" | "finished";
  payloadSizeBytes: number; payloadHead?: Uint8Array; payloadMeta?: Record<string, string>;
  workerId?: string; previousAttemptId?: string; reasonMessage?: string; terminalState?: JobStateName; terminalErrorMessage?: string | null;
}
export interface ConsoleWorkerData {
  session_id: string; worker_id: string; namespace: string; pool: string; healthy: boolean; interfaces: string[];
  attributes: Record<string, string>; total_capacity: Record<string, number>; max_concurrency: number;
  active_leases: number; free_slots: number; utilization: number;
  load: { queued: number; running: number; utilization: number; custom: Record<string, number> };
  connected: boolean; draining: boolean; connected_at_ms: number; last_seen_at_ms: number;
}
export interface ConsoleJobDetailResult {
  summary: ConsoleJobSummaryData; demand: StoredDemand | null; policy: StoredExecutionPolicy | null;
  paramsSizeBytes: number | null; paramsHead: Uint8Array | null;
  inputPreviews: ObjectPreviewData[]; outputPreviews: ObjectPreviewData[];
  events: ConsoleEventItem[]; latestWorker: ConsoleWorkerData | null;
}
export interface ConsoleJobsQuery { states: JobStateName[]; interfaceName: string | null; namespace: string | null; workerId: string | null; search: string | null; fromMs: number | null; toMs: number | null; limit: number; offset: number; histogramBuckets: number }
export interface ConsoleHistogramBucket { start_ms: number; end_ms: number; active: number; succeeded: number; failed: number; cancelled: number }
export interface ConsoleHistogram { start_ms: number; end_ms: number; bucket_ms: number; buckets: ConsoleHistogramBucket[] }
export interface ConsoleJobsQueryResult { jobs: ConsoleJobSummaryData[]; total: number; next_page_token: string | null; histogram: ConsoleHistogram | null }
export interface ConsoleAnalyticsScan { archived: boolean; fromMs: number; toMs: number; limit: number; before: { createdAtMs: number; cursorId: string } | null; namespace: string | null }
export interface ConsoleAnalyticsResult { jobs: ConsoleJobSummaryData[]; next_cursor: string | null }
export interface ConsoleOverviewSnapshot {
  live: boolean; ready: boolean; journalMessage: string | null; generation: number; bootId: string; constructorRuns: number;
  droppedCustomLoadEntries: number; retainedJobs: number; sessions: number; maxSessions: number; priorityLevels: number;
  defaultMaxAttempts: number; heartbeatIntervalMs: number; heartbeatTimeoutMs: number; reconnectGraceMs: number | null;
  inputBytes: number; maxPendingBytes: number; resultBytes: number; maxResultBytes: number; eventBytes: number; maxEventBytes: number;
  committedBatches: number; committedOps: number; queued: number; running: number; succeeded: number; failed: number; cancelled: number;
  workersRollup: { total: number; healthy: number; draining: number; unavailable: number; active_leases: number; total_capacity: Record<string, number>; last_seen_at_ms: number | null };
  interfaces: Array<{ name: string; queued: number; running: number; oldest_queued_age_ms: number; sessions: number; free_slots: number; policy: InterfacePolicyConfig | null }>;
  pools: Array<{ namespace: string; interface: string; pool: string; sessions: number; free_slots: number; active_leases: number; desired_additional_slots: number }>;
  quotaDayUtc: string; quotaMonthUtc: string; quotaRowsWritten: number; quotaRowsRead: number; quotaDoRequests: number;
  quotaWsMessages: number; quotaR2ClassA: number; quotaR2ClassB: number; quotaLargeJobs: number; databaseSizeBytes: number; reservedRetainedBytes: number;
}
export interface AdminResetResult { generation: number; reset_at_ms: number; fenced_leases: number; requeued_jobs: number; failed_jobs: number; cancelled_jobs: number }
export interface ConsoleBackend {
  readonly auth: AuthPolicy; readonly env: NativeEnvConfig;
  getHealth(): { live: boolean; ready: boolean; message: string | null };
  getOverviewSnapshot(nowMs: number, namespace?: string): ConsoleOverviewSnapshot;
  queryJobsForConsole(query: ConsoleJobsQuery, nowMs: number): ConsoleJobsQueryResult;
  getJobDetailForConsole(namespace: string, rawJobId: string, nowMs: number): Promise<ConsoleJobDetailResult | null>;
  cancelJobForConsole(namespace: string, rawJobId: string, reason: string, nowMs: number): Promise<ConsoleJobSummaryData | null>;
  scanAnalyticsJobsForConsole(scan: ConsoleAnalyticsScan, nowMs: number): ConsoleAnalyticsResult;
  listWorkersForConsole(nowMs: number): ConsoleWorkerData[];
  drainWorkerForConsole(sessionId: string, scopeNamespace: string | null, nowMs: number): boolean;
  adminReset(nowMs: number): Promise<AdminResetResult>;
}

export function safeHttpUrl(raw?: string | null): string | null {
  const t = raw?.trim();
  if (!t) return null;
  try { const u = new URL(t); return u.protocol === "https:" || u.protocol === "http:" ? u.href : null; } catch { return null; }
}

const parseAllowedOrigins = (env: NativeEnvConfig) => new Set((env.ANYSERVE_ALLOWED_ORIGINS ?? "").split(",").map((s) => s.trim()).filter(Boolean));
export const hasAllowedOrigins = (env: NativeEnvConfig) => parseAllowedOrigins(env).size > 0;

export function withCorsHeaders(req: Request, res: Response, env: NativeEnvConfig): Response {
  const allowed = parseAllowedOrigins(env);
  if (!allowed.size) return res;
  const h = new Headers(res.headers);
  h.set("Vary", "Origin");
  const origin = req.headers.get("Origin");
  if (origin && allowed.has(origin)) {
    h.set("Access-Control-Allow-Origin", origin);
    if (req.method.toUpperCase() === "OPTIONS") {
      h.set("Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS");
      h.set("Access-Control-Allow-Headers", "Accept, Content-Type, Authorization, x-anyserve-namespace, traceparent, tracestate, baggage, x-request-id");
    } else h.set("Access-Control-Expose-Headers", GRPC_CODE_HEADER);
  }
  return new Response(res.body, { status: res.status, statusText: res.statusText, headers: h });
}

const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json; charset=utf-8" } });
const apiErr = (status: number, message: string) => json({ error: { message } }, status);
const authErr = (err: unknown) =>
  err instanceof GrpcStatusError
    ? err.code === GrpcCode.PermissionDenied ? json({ error: err.message }, 403)
      : err.code === GrpcCode.InvalidArgument ? apiErr(400, err.message) : json({ error: err.message }, 401)
    : json({ error: "unauthorized" }, 401);

export const resolvePublicEndpoint = (req: Request, env: NativeEnvConfig) => env.ANYSERVE_PUBLIC_ENDPOINT?.trim() || `wss://${new URL(req.url).host}`;
export const resolveRecommendedPollMs = (env: NativeEnvConfig) => {
  const raw = env.ANYSERVE_CONSOLE_POLL_MS?.trim();
  const n = raw ? Number(raw) : NaN;
  return Number.isFinite(n) && n >= 0 ? Math.trunc(n) : 10_000;
};

const optFilter = (raw: string | null) => raw?.trim() || null;
const VALID_STATES = new Set<JobStateName>(["queued", "running", "succeeded", "failed", "cancelled"]);
function parseStatesParam(raw: string | null): JobStateName[] | string {
  const out: JobStateName[] = [];
  for (const part of (raw ?? "").split(",")) {
    const t = part.trim() as JobStateName;
    if (!t) continue;
    if (!VALID_STATES.has(t)) return `unsupported state filter '${t}'`;
    if (!out.includes(t)) out.push(t);
  }
  return out;
}
const parseOptUint = (raw: string | null): number | null | "invalid" => {
  if (!raw?.trim()) return null;
  const n = Number(raw);
  return Number.isInteger(n) && n >= 0 ? n : "invalid";
};
const clamp = (n: number, lo: number, hi: number) => Math.max(lo, Math.min(hi, n));
const metaVal = (m: Record<string, string>, k: string) => (m[k]?.trim() ? m[k]! : null);
const durFromMs = (ms: number | null) => (ms !== null && ms > 0 ? { secs: Math.floor(ms / 1000), nanos: (ms % 1000) * 1_000_000 } : null);
const escProm = (v: string) => v.replace(/\\/g, "\\\\").replace(/\n/g, "\\n").replace(/"/g, '\\"');

function redactDirectUri(uri: string): string {
  if (!uri.startsWith("anyserve+iroh://")) return uri;
  const rest = uri.slice("anyserve+iroh://".length);
  const fragIdx = rest.indexOf("#");
  const withoutFrag = fragIdx >= 0 ? rest.slice(0, fragIdx) : rest;
  const frag = fragIdx >= 0 ? rest.slice(fragIdx) : "";
  const queryIdx = withoutFrag.indexOf("?");
  const authPath = queryIdx >= 0 ? withoutFrag.slice(0, queryIdx) : withoutFrag;
  const query = queryIdx >= 0 ? withoutFrag.slice(queryIdx + 1) : null;
  const slashIdx = authPath.indexOf("/");
  const redactedPath = slashIdx >= 0 && slashIdx < authPath.length - 1 ? `${authPath.slice(0, slashIdx)}/[redacted]` : authPath;
  const redactedQuery = query ? query.split("&").map((p) => (p.startsWith("addr=") ? "addr=[redacted]" : p)).join("&") : null;
  return `anyserve+iroh://${redactedPath}${redactedQuery ? `?${redactedQuery}` : ""}${frag}`;
}

function redactMetadata(meta: Record<string, string>): Record<string, string> {
  let needsRedaction = false;
  for (const k in meta) {
    if (meta[k]!.startsWith("anyserve+iroh://")) { needsRedaction = true; break; }
  }
  if (!needsRedaction) return meta;
  const out: Record<string, string> = {};
  for (const k in meta) {
    const v = meta[k]!;
    out[k] = v.startsWith("anyserve+iroh://") ? redactDirectUri(v) : v;
  }
  return out;
}

export function buildJobSummary(p: {
  jobId: string; namespace: string; state: JobStateName; durability: DurabilityName; interfaceName: string;
  createdAtMs: number; updatedAtMs: number; currentAttemptId: string | null; latestWorkerId: string | null;
  attemptCount: number; error: StoredErrorInfo | null; metadata: Record<string, string>;
}): ConsoleJobSummaryData {
  const term = p.state === "succeeded" || p.state === "failed" || p.state === "cancelled";
  const metadata = redactMetadata(p.metadata);
  return {
    job_id: p.jobId, namespace: p.namespace, state: p.state, durability: p.durability, interface_name: p.interfaceName,
    source: metaVal(metadata, "source"), created_at_ms: p.createdAtMs, updated_at_ms: p.updatedAtMs,
    duration_ms: term ? Math.max(0, p.updatedAtMs - p.createdAtMs) : null,
    current_attempt_id: p.currentAttemptId, latest_worker_id: p.latestWorkerId, attempt_count: p.attemptCount,
    last_error: p.error?.message ?? null, error_code: p.error?.code ?? null, error_retryable: p.error?.retryable ?? null, metadata,
  };
}

export function renderPrometheusMetrics(s: ConsoleOverviewSnapshot): string {
  const lines: string[] = [];
  const metric = (name: string, type: "gauge" | "counter", help: string, samples: string[]) => {
    lines.push(`# HELP ${name} ${help}`, `# TYPE ${name} ${type}`, ...samples);
  };
  metric("anyserve_runtime_ready", "gauge", "Whether the runtime accepts new work.", [`anyserve_runtime_ready ${s.ready ? 1 : 0}`]);
  metric("anyserve_jobs", "gauge", "Jobs currently retained in memory, by state.", [
    `anyserve_jobs{state="queued"} ${s.queued}`, `anyserve_jobs{state="running"} ${s.running}`,
    `anyserve_jobs{state="succeeded"} ${s.succeeded}`, `anyserve_jobs{state="failed"} ${s.failed}`, `anyserve_jobs{state="cancelled"} ${s.cancelled}`,
  ]);
  metric("anyserve_live_workers", "gauge", "Connected, non-draining workers.", [`anyserve_live_workers ${s.workersRollup.healthy}`]);
  metric("anyserve_sessions", "gauge", "Retained worker sessions, including reconnect grace.", [`anyserve_sessions ${s.sessions}`]);
  metric("anyserve_active_leases", "gauge", "Active worker leases, including reconnect grace.", [`anyserve_active_leases ${s.workersRollup.active_leases}`]);
  lines.push(
    "# HELP anyserve_budget_bytes Bytes currently reserved in each shared Runtime budget.", "# TYPE anyserve_budget_bytes gauge",
    "# HELP anyserve_budget_limit_bytes Configured byte limit for each shared Runtime budget.", "# TYPE anyserve_budget_limit_bytes gauge",
    `anyserve_budget_bytes{budget="input"} ${s.inputBytes}`, `anyserve_budget_limit_bytes{budget="input"} ${s.maxPendingBytes}`,
    `anyserve_budget_bytes{budget="result"} ${s.resultBytes}`, `anyserve_budget_limit_bytes{budget="result"} ${s.maxResultBytes}`,
    `anyserve_budget_bytes{budget="event"} ${s.eventBytes}`, `anyserve_budget_limit_bytes{budget="event"} ${s.maxEventBytes}`,
    "# HELP anyserve_interface_jobs Queued or running jobs retained per interface.", "# TYPE anyserve_interface_jobs gauge",
    "# HELP anyserve_interface_oldest_queue_age_seconds Age in seconds of the oldest queued job per interface.", "# TYPE anyserve_interface_oldest_queue_age_seconds gauge",
    "# HELP anyserve_interface_sessions Retained sessions, including reconnect grace.", "# TYPE anyserve_interface_sessions gauge",
    "# HELP anyserve_interface_free_slots Available execution slots per interface.", "# TYPE anyserve_interface_free_slots gauge",
  );
  for (const i of s.interfaces) {
    const e = escProm(i.name);
    lines.push(
      `anyserve_interface_jobs{interface="${e}",state="queued"} ${i.queued}`, `anyserve_interface_jobs{interface="${e}",state="running"} ${i.running}`,
      `anyserve_interface_oldest_queue_age_seconds{interface="${e}"} ${i.oldest_queued_age_ms / 1000}`,
      `anyserve_interface_sessions{interface="${e}"} ${i.sessions}`, `anyserve_interface_free_slots{interface="${e}"} ${i.free_slots}`,
    );
  }
  if (s.pools.length > 0) {
    lines.push(
      "# HELP anyserve_pool_sessions Retained worker sessions per pool.", "# TYPE anyserve_pool_sessions gauge",
      "# HELP anyserve_pool_free_slots Available execution slots per pool.", "# TYPE anyserve_pool_free_slots gauge",
      "# HELP anyserve_pool_active_leases Active execution leases per pool.", "# TYPE anyserve_pool_active_leases gauge",
      "# HELP anyserve_pool_desired_additional_slots Additional slots needed per pool.", "# TYPE anyserve_pool_desired_additional_slots gauge",
    );
    for (const p of s.pools) {
      const l = `namespace="${escProm(p.namespace)}",interface="${escProm(p.interface)}",pool="${escProm(p.pool)}"`;
      lines.push(`anyserve_pool_sessions{${l}} ${p.sessions}`, `anyserve_pool_free_slots{${l}} ${p.free_slots}`, `anyserve_pool_active_leases{${l}} ${p.active_leases}`, `anyserve_pool_desired_additional_slots{${l}} ${p.desired_additional_slots}`);
    }
  }
  const scalars: Array<[string, "gauge" | "counter", string, number]> = [
    ["anyserve_native_constructor_runs", "counter", "Durable Object constructor runs.", s.constructorRuns],
    ["anyserve_native_dropped_custom_load_entries_total", "counter", "Dropped custom heartbeat load entries.", s.droppedCustomLoadEntries],
    ["anyserve_native_quota_rows_written", "gauge", "Daily SQLite rows written.", s.quotaRowsWritten],
    ["anyserve_native_quota_rows_read", "gauge", "Daily SQLite rows read.", s.quotaRowsRead],
    ["anyserve_native_quota_do_requests", "gauge", "Daily DO requests.", s.quotaDoRequests],
    ["anyserve_native_quota_ws_messages", "gauge", "Daily inbound WebSocket messages.", s.quotaWsMessages],
    ["anyserve_native_quota_r2_class_a", "gauge", "Monthly R2 Class A ops.", s.quotaR2ClassA],
    ["anyserve_native_quota_r2_class_b", "gauge", "Monthly R2 Class B ops.", s.quotaR2ClassB],
    ["anyserve_native_quota_large_jobs", "gauge", "Daily large jobs.", s.quotaLargeJobs],
    ["anyserve_native_database_size_bytes", "gauge", "DO SQLite database size in bytes.", s.databaseSizeBytes],
    ["anyserve_native_reserved_retained_bytes", "gauge", "Reserved retained SQLite bytes.", s.reservedRetainedBytes],
  ];
  for (const [n, t, h, v] of scalars) metric(n, t, h, [`${n} ${v}`]);
  metric("anyserve_native_boot_info", "gauge", "Current DO boot id.", [`anyserve_native_boot_info{boot_id="${escProm(s.bootId)}"} 1`]);
  lines.push("");
  return lines.join("\n");
}

export async function handleConsoleOrHealthRequest(req: Request, backend: ConsoleBackend, nowMs: number): Promise<Response | null> {
  const url = new URL(req.url), path = url.pathname, method = req.method.toUpperCase();
  const isKnown = path === "/healthz" || path === "/readyz" || path === "/metrics" || path === "/api" || path.startsWith("/api/");
  if (method === "OPTIONS" && hasAllowedOrigins(backend.env)) return withCorsHeaders(req, new Response(null, { status: 204 }), backend.env);
  if (!isKnown) return null;

  const wrap = (res: Response) => withCorsHeaders(req, res, backend.env);
  if (path === "/healthz" && method === "GET") return wrap(new Response(null, { status: backend.getHealth().live ? 204 : 503 }));
  if (path === "/readyz" && method === "GET") return wrap(new Response(null, { status: backend.getHealth().ready ? 204 : 503 }));
  if (path === "/api/info" && method === "GET") {
    return wrap(json({ auth_enabled: backend.auth.isEnabled(), auth_portal_url: safeHttpUrl(backend.env.ANYSERVE_CONSOLE_AUTH_PORTAL_URL), public_endpoint: resolvePublicEndpoint(req, backend.env), grpc_enabled: false }));
  }

  let principal: Principal | null = null;
  try {
    if (path === "/metrics" || path === "/api/admin/reset") await backend.auth.authorizeOperatorHeaders(req.headers);
    else principal = await backend.auth.authorizeConsoleHeaders(req.headers);
  } catch (err) { return wrap(authErr(err)); }

  return wrap(await dispatchRoute(req, url, path, method, backend, principal, nowMs));
}

function resolveNs(principal: Principal | null, raw: string | null, allowAll: boolean, fallbackDefault: boolean): { ns: string | null } | { err: Response } {
  const req = optFilter(raw);
  if (req !== null && !validateNamespaceSafe(req)) return { err: apiErr(400, "namespace must be 1..=64 ASCII characters in [a-zA-Z0-9._-]") };
  if (principal && !principal.isOperator) {
    if (req !== null && !(allowAll && req.toLowerCase() === "all") && req !== principal.namespace) {
      return { err: authErr(GrpcStatusError.permissionDenied("token cannot access another namespace")) };
    }
    return { ns: principal.namespace };
  }
  return { ns: req ?? (fallbackDefault ? DEFAULT_NAMESPACE : null) };
}

async function dispatchRoute(req: Request, url: URL, path: string, method: string, backend: ConsoleBackend, principal: Principal | null, nowMs: number): Promise<Response> {
  if (path === "/metrics" && method === "GET") {
    return new Response(renderPrometheusMetrics(backend.getOverviewSnapshot(nowMs)), { status: 200, headers: { "Content-Type": "text/plain; version=0.0.4" } });
  }
  if (path === "/api/admin/reset" && method === "POST") return json(await backend.adminReset(nowMs));

  if (path === "/api/overview" && method === "GET") {
    const isOp = principal?.isOperator ?? true;
    const s = backend.getOverviewSnapshot(nowMs, isOp ? undefined : principal?.namespace);
    const body: Record<string, unknown> = {
      runtime: { code: "memory_plus_cloudflare", label: "Memory + Cloudflare DO", journal: "cloudflare" },
      health: { live: s.live, ready: s.ready, journal: { status: s.journalMessage ? "unavailable" : "healthy", message: isOp ? s.journalMessage : null } },
      control_plane: {
        grpc_enabled: false, grpc_listen: isOp ? "disabled" : "", grpc_tls_enabled: false, console_listen: isOp ? "cloudflare-native-do" : "",
        public_endpoint: resolvePublicEndpoint(req, backend.env), auth_portal_url: safeHttpUrl(backend.env.ANYSERVE_CONSOLE_AUTH_PORTAL_URL),
        auth_enabled: backend.auth.isEnabled(), generation: s.generation, retained_jobs: s.retainedJobs, sessions: s.sessions,
        max_sessions: isOp ? s.maxSessions : 0, priority_levels: s.priorityLevels, default_max_attempts: s.defaultMaxAttempts,
        heartbeat_interval_ms: s.heartbeatIntervalMs, heartbeat_timeout_ms: s.heartbeatTimeoutMs, reconnect_grace_ms: s.reconnectGraceMs,
        recommended_poll_ms: resolveRecommendedPollMs(backend.env), boot_id: isOp ? s.bootId : "", constructor_runs: isOp ? s.constructorRuns : 0,
      },
      budgets: isOp
        ? { input_bytes: s.inputBytes, max_pending_bytes: s.maxPendingBytes, result_bytes: s.resultBytes, max_result_bytes: s.maxResultBytes, event_bytes: s.eventBytes, max_event_bytes: s.maxEventBytes }
        : { input_bytes: 0, max_pending_bytes: 0, result_bytes: 0, max_result_bytes: 0, event_bytes: 0, max_event_bytes: 0 },
      journal_stats: isOp ? { pending_ops: 0, committed_batches: s.committedBatches, committed_ops: s.committedOps, last_batch_size: 1, last_commit_micros: 0 } : null,
      queue: { queued: s.queued, running: s.running, active: s.queued + s.running },
      history: { succeeded: s.succeeded, failed: s.failed, cancelled: s.cancelled, total: s.succeeded + s.failed + s.cancelled },
      workers: s.workersRollup,
      interfaces: s.interfaces.map((i) => ({
        name: i.name, queued: i.queued, running: i.running, oldest_queued_age_ms: i.oldest_queued_age_ms, sessions: i.sessions, free_slots: i.free_slots,
        policy: isOp && i.policy ? { max_queue: i.policy.maxQueue, queue_timeout_ms: i.policy.queueTimeoutMs, max_in_flight_per_key: i.policy.maxInFlightPerKey, pool_tiers: i.policy.poolTiers.map((t) => ({ pool: t.pool, spillover_after_ms: t.spilloverAfterMs, reconnect_grace_ms: t.reconnectGraceMs })) } : null,
      })),
      pools: s.pools, refreshed_at_ms: nowMs,
    };
    if (backend.auth.isEnabled() && principal) body.scope = { is_operator: principal.isOperator, namespace: principal.namespace, subject: principal.subject };
    if (isOp) body.quota = { day_utc: s.quotaDayUtc, month_utc: s.quotaMonthUtc, do_requests: s.quotaDoRequests, ws_messages: s.quotaWsMessages, rows_written: s.quotaRowsWritten, rows_read: s.quotaRowsRead, r2_class_a: s.quotaR2ClassA, r2_class_b: s.quotaR2ClassB, large_jobs: s.quotaLargeJobs, database_size_bytes: s.databaseSizeBytes, reserved_retained_bytes: s.reservedRetainedBytes };
    return json(body);
  }

  if (path === "/api/workers" && method === "GET") {
    const all = backend.listWorkersForConsole(nowMs);
    const workers = principal && !principal.isOperator ? all.filter((w) => w.namespace === principal.namespace) : all;
    return json({ workers, total: workers.length, healthy: workers.filter((w) => w.healthy).length, draining: workers.filter((w) => w.draining).length, disconnected: workers.filter((w) => !w.connected).length });
  }

  const drainM = /^\/api\/workers\/([^/]+)\/drain$/.exec(path);
  if (drainM && method === "POST") {
    let sid: string;
    try { sid = decodeURIComponent(drainM[1]!); } catch { return apiErr(400, "invalid session_id encoding"); }
    if (!backend.drainWorkerForConsole(sid, principal && !principal.isOperator ? principal.namespace : null, nowMs)) return apiErr(404, `worker session '${sid}' does not exist`);
    return json({ session_id: sid, draining: true });
  }

  if (path === "/api/jobs" && method === "GET") {
    const states = parseStatesParam(url.searchParams.get("states"));
    if (typeof states === "string") return apiErr(400, states);
    const search = optFilter(url.searchParams.get("q"));
    if (search && utf8ByteLen(search) > 256) return apiErr(400, "search query exceeds 256 bytes");
    const [rFrom, rTo, rWin, rBkt, rLim, rOff] = ["from_ms", "to_ms", "window_ms", "buckets", "limit", "offset"].map((k) => parseOptUint(url.searchParams.get(k)));
    if ([rFrom, rTo, rWin, rBkt, rLim, rOff].includes("invalid")) return apiErr(400, "invalid numeric query parameter");
    if (rWin === 0) return apiErr(400, "window_ms must be positive");
    let fromMs = rFrom as number | null, toMs = rTo as number | null;
    if (fromMs !== null || toMs !== null) { if (fromMs !== null && toMs !== null && fromMs >= toMs) return apiErr(400, "from_ms must be less than to_ms"); }
    else if (rWin !== null) {
      const step = clamp(Math.floor((rWin as number) / clamp((rBkt as number | null) ?? 32, 8, 96)), 1_000, 60_000);
      toMs = (Math.floor(nowMs / step) + 1) * step;
      fromMs = Math.max(0, toMs - (rWin as number));
    }
    const pageToken = optFilter(url.searchParams.get("page_token")) ?? ((rOff as number | null) ? String(rOff) : null);
    let offset = 0;
    if (pageToken !== null) { const n = Number(pageToken); if (!Number.isInteger(n) || n < 0) return apiErr(400, "invalid page_token"); offset = n; }
    const nsRes = resolveNs(principal, url.searchParams.get("namespace"), true, false);
    if ("err" in nsRes) return nsRes.err;
    const rawW = optFilter(url.searchParams.get("worker"));
    const rawI = optFilter(url.searchParams.get("interface"));
    const ifaceFilter = rawI && rawI.toLowerCase() !== "all" ? rawI : null;
    if (ifaceFilter !== null && !isValidInterfaceName(ifaceFilter)) return apiErr(400, `interface must be 1..=${MAX_INTERFACE_BYTES} bytes with no ASCII whitespace or control characters`);
    const res = backend.queryJobsForConsole({ states, interfaceName: ifaceFilter, namespace: nsRes.ns, workerId: rawW && rawW.toLowerCase() !== "all" ? rawW : null, search, fromMs, toMs, limit: clamp((rLim as number | null) ?? 50, 1, 200), offset, histogramBuckets: (rBkt as number | null) ?? 0 }, nowMs);
    return json({ jobs: res.jobs, total: res.total, next_page_token: res.next_page_token, ...(res.histogram !== null ? { histogram: res.histogram } : {}) });
  }

  if (path === "/api/analytics/jobs" && method === "GET") {
    const src = url.searchParams.get("source");
    if (src !== "archive" && src !== "retained") return apiErr(400, "source must be 'archive' or 'retained'");
    const fromMs = parseOptUint(url.searchParams.get("from_ms")), toMs = parseOptUint(url.searchParams.get("to_ms")), rLim = parseOptUint(url.searchParams.get("limit"));
    if (typeof fromMs !== "number" || typeof toMs !== "number" || rLim === "invalid") return apiErr(400, "from_ms and to_ms are required");
    if (fromMs >= toMs || toMs - fromMs > 31 * 86_400_000) return apiErr(400, "choose a time range of at most 31 days");
    const nsRes = resolveNs(principal, url.searchParams.get("namespace"), false, false);
    if ("err" in nsRes) return nsRes.err;
    let before: { createdAtMs: number; cursorId: string } | null = null;
    const cursorRaw = optFilter(url.searchParams.get("cursor"));
    if (cursorRaw) {
      if (cursorRaw.length > 2048) return apiErr(400, "invalid metadata cursor");
      let p: unknown;
      try { p = JSON.parse(cursorRaw); } catch { return apiErr(400, "invalid metadata cursor"); }
      if (!Array.isArray(p) || p.length !== 2 || typeof p[0] !== "number" || !Number.isInteger(p[0]) || typeof p[1] !== "string") return apiErr(400, "invalid metadata cursor");
      if (p[0] < fromMs || p[0] >= toMs || !p[1].length || p[1].length > (nsRes.ns !== null ? MAX_IDENTIFIER_BYTES : MAX_IDENTIFIER_BYTES + 70)) return apiErr(400, "metadata cursor is outside the time range");
      before = { createdAtMs: p[0], cursorId: p[1] };
    }
    return json(backend.scanAnalyticsJobsForConsole({ archived: src === "archive", fromMs, toMs, limit: clamp(rLim ?? 250, 1, 250), before, namespace: nsRes.ns }, nowMs));
  }

  const cancelM = /^\/api\/jobs\/([^/]+)\/cancel$/.exec(path);
  const detailM = !cancelM ? /^\/api\/jobs\/([^/]+)$/.exec(path) : null;
  if ((cancelM && method === "POST") || (detailM && method === "GET")) {
    let rawId: string;
    try { rawId = decodeURIComponent((cancelM ?? detailM)![1]!); } catch { return apiErr(400, "invalid job_id encoding"); }
    const nsRes = resolveNs(principal, url.searchParams.get("namespace"), false, true);
    if ("err" in nsRes) return nsRes.err;
    if (cancelM) {
      const job = await backend.cancelJobForConsole(nsRes.ns!, rawId, "cancelled from console", nowMs);
      return job ? json({ job }) : apiErr(404, `job '${rawId}' does not exist`);
    }
    const detail = await backend.getJobDetailForConsole(nsRes.ns!, rawId, nowMs);
    return detail ? json(formatJobDetailResponse(detail)) : apiErr(404, `job '${rawId}' does not exist`);
  }

  return apiErr(404, `not found: ${method} ${path}`);
}

function formatObjectPreview(p: ObjectPreviewData) {
  const metadata = redactMetadata(p.metadata);
  if (p.kind === "uri") return { kind: "uri" as const, size_bytes: null, uri: p.uri ? redactDirectUri(p.uri) : p.uri, content_type: metaVal(metadata, "content_type"), preview: null, truncated: false, metadata };
  const size = p.sizeBytes ?? 0;
  return { kind: "inline" as const, size_bytes: size, uri: null, content_type: metaVal(metadata, "content_type"), preview: formatInlinePreview(p.headBytes, PREVIEW_MAX_BYTES), truncated: size > PREVIEW_MAX_BYTES, metadata };
}

function formatJobDetailResponse(d: ConsoleJobDetailResult) {
  const attempts: Array<{ attempt_id: string; state: "assigned" | "restarted" | "succeeded" | "failed" | "cancelled"; worker_id: string; created_at_ms: number; finished_at_ms: number | null; duration_ms: number | null; last_error: string | null }> = [];
  for (const ev of d.events) {
    if (ev.kind === "assigned" && ev.attemptId) attempts.push({ attempt_id: ev.attemptId, state: "assigned", worker_id: ev.workerId ?? "", created_at_ms: ev.atMs, finished_at_ms: null, duration_ms: null, last_error: null });
    else if (ev.kind === "attempt_restarted" && ev.previousAttemptId) {
      const a = [...attempts].reverse().find((x) => x.attempt_id === ev.previousAttemptId);
      if (a) { a.state = "restarted"; a.finished_at_ms = ev.atMs; a.duration_ms = Math.max(0, ev.atMs - a.created_at_ms); a.last_error = ev.reasonMessage ?? null; }
    } else if (ev.kind === "finished" && ev.attemptId && ev.terminalState) {
      const a = [...attempts].reverse().find((x) => x.attempt_id === ev.attemptId);
      if (a) {
        if (ev.terminalState === "succeeded" || ev.terminalState === "failed" || ev.terminalState === "cancelled") a.state = ev.terminalState;
        a.finished_at_ms = ev.atMs; a.duration_ms = Math.max(0, ev.atMs - a.created_at_ms); a.last_error = ev.terminalErrorMessage ?? null;
      }
    }
  }
  let outSize = 0, outBufLen = 0, outCt: string | null = null;
  const outChunks: Uint8Array[] = [];
  const addPiece = (head: Uint8Array | null | undefined, meta: Record<string, string>, orig: number) => {
    outSize += orig;
    if (outCt === null) outCt = metaVal(meta, "content_type");
    const rem = PREVIEW_MAX_BYTES - outBufLen;
    if (rem > 0 && head?.byteLength) { const sl = head.subarray(0, Math.min(head.byteLength, rem)); outChunks.push(sl); outBufLen += sl.byteLength; }
  };
  const outEvents = d.events.filter((e) => e.kind === "output");
  if (outEvents.length) for (const e of outEvents) addPiece(e.payloadHead, e.payloadMeta ?? {}, e.payloadSizeBytes);
  else for (const op of d.outputPreviews) if (op.kind === "inline") addPiece(op.headBytes, op.metadata, op.sizeBytes ?? (op.headBytes?.byteLength ?? 0));

  let outputPreview = null;
  if (outSize > 0) {
    const merged = new Uint8Array(outBufLen);
    let pos = 0;
    for (const c of outChunks) { merged.set(c, pos); pos += c.byteLength; }
    outputPreview = { size_bytes: outSize, content_type: outCt, preview: formatInlinePreview(merged, PREVIEW_MAX_BYTES), truncated: outSize > PREVIEW_MAX_BYTES };
  }

  return {
    job: {
      ...d.summary,
      demand: d.demand ? { interface: d.demand.interface, required_attributes: d.demand.required_attributes, preferred_attributes: d.demand.preferred_attributes, required_capacity: Object.fromEntries(Object.entries(d.demand.required_capacity).map(([k, v]) => [k, Number(v)])), affinity_key: d.demand.affinity_key } : null,
      policy: d.policy ? { priority: d.policy.priority, max_attempts: d.policy.max_attempts, durability: d.policy.durability === "durable" ? "Durable" : d.policy.durability === "ephemeral" ? "Ephemeral" : null, queue_timeout: durFromMs(d.policy.queue_timeout_ms), execution_timeout: durFromMs(d.policy.execution_timeout_ms), total_timeout: durFromMs(d.policy.total_timeout_ms), spillover_after: durFromMs(d.policy.spillover_after_ms), fairness_key: d.policy.fairness_key, concurrency_key: d.policy.concurrency_key } : null,
      params_size_bytes: d.paramsSizeBytes, params_preview: formatInlinePreview(d.paramsHead, PREVIEW_MAX_BYTES),
      params_truncated: d.paramsSizeBytes !== null && d.paramsSizeBytes > PREVIEW_MAX_BYTES,
      output_preview: outputPreview, inputs: d.inputPreviews.map(formatObjectPreview), outputs: d.outputPreviews.map(formatObjectPreview),
    },
    attempts,
    events: d.events.map((e) => ({ sequence: e.sequence, kind: e.kind, created_at_ms: e.atMs, payload_size_bytes: e.payloadSizeBytes, ...(e.attemptId ? { attempt_id: e.attemptId } : {}) })),
    history_incomplete: attempts.length < d.summary.attempt_count || (d.events.length > 0 && d.events[0]!.kind !== "accepted"),
    latest_worker: d.latestWorker,
  };
}

export const formatAnalyticsNextCursor = (last: ConsoleJobSummaryData | undefined, hasMore: boolean, nsFilter: string | null): string | null =>
  hasMore && last ? JSON.stringify([last.created_at_ms, nsFilter !== null ? last.job_id : encodeScopedId(last.namespace, last.job_id)]) : null;
