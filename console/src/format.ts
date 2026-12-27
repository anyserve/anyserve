import type { JobDetailResponse, JobsHistogram, JobSummary, PoolSummary, RustDuration, WorkerSummary } from "./types";
import { isOfflineWorker } from "./types";

const timeFormatter = new Intl.DateTimeFormat(undefined, { month: "short", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });
const shortTimeFormatter = new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });
const dateTimeAxisFormatter = new Intl.DateTimeFormat(undefined, { month: "short", day: "2-digit", hour: "2-digit", minute: "2-digit", hour12: false });
const numberFormatter = new Intl.NumberFormat();

export const sortJobs = (jobs: JobSummary[]): JobSummary[] => [...jobs].sort((a, b) => b.updated_at_ms - a.updated_at_ms);

export function sortWorkers(workers: WorkerSummary[]): WorkerSummary[] {
  return [...workers].sort((a, b) => {
    const aOff = isOfflineWorker(a), bOff = isOfflineWorker(b);
    if (aOff !== bOff) return Number(aOff) - Number(bOff);
    if (a.healthy !== b.healthy) return Number(b.healthy) - Number(a.healthy);
    if (a.connected !== b.connected) return Number(b.connected) - Number(a.connected);
    return b.last_seen_at_ms - a.last_seen_at_ms;
  });
}

const TIME_CACHE_LIMIT = 1_024;
const timestampSecondCache = new Map<number, [string, string]>();
const shortTimeSecondCache = new Map<number, string>();
const dateTimeAxisMinuteCache = new Map<number, string>();

function cachedLookup<V>(cache: Map<number, V>, key: number, compute: () => V): V {
  let v = cache.get(key);
  if (v === undefined) {
    v = compute();
    if (cache.size >= TIME_CACHE_LIMIT) cache.clear();
    cache.set(key, v);
  }
  return v;
}

export function formatTimestamp(value: number | null | undefined): string {
  if (!value) return "N/A";
  const sec = Math.floor(value / 1_000);
  const [before, after] = cachedLookup(timestampSecondCache, sec, () => {
    let b = "", a = "", seen = false;
    for (const part of timeFormatter.formatToParts(new Date(sec * 1_000))) {
      if (!seen) { b += part.value; if (part.type === "second") seen = true; } else a += part.value;
    }
    return [b, a] as [string, string];
  });
  const ms = ((value % 1_000) + 1_000) % 1_000;
  return `${before}.${ms < 10 ? `00${ms}` : ms < 100 ? `0${ms}` : ms}${after}`;
}

const formatSecondShort = (value: number): string => {
  const sec = Math.floor(value / 1_000);
  return cachedLookup(shortTimeSecondCache, sec, () => shortTimeFormatter.format(new Date(sec * 1_000)));
};

export const formatShortTime = (value: number | null | undefined): string => (value ? formatSecondShort(value) : "—");

export function formatAxisTime(value: number, spanMs: number): string {
  if (!Number.isFinite(value)) return "—";
  if (spanMs <= 6 * 3_600_000) return formatSecondShort(value);
  const min = Math.floor(value / 60_000);
  return cachedLookup(dateTimeAxisMinuteCache, min, () => dateTimeAxisFormatter.format(new Date(min * 60_000)));
}

export function toDatetimeLocal(ms: number): string {
  const d = new Date(ms);
  const p = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}T${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

export function fromDatetimeLocal(raw: string): number | null {
  const trimmed = raw.trim();
  if (!trimmed) return null;
  const parsed = Date.parse(trimmed);
  return Number.isFinite(parsed) ? parsed : null;
}

export function formatDuration(value: number | null | undefined): string {
  if (value == null) return "N/A";
  if (value < 1_000) return `${value} ms`;
  const s = value / 1_000;
  return s < 60 ? `${s.toFixed(1)} s` : `${Math.floor(s / 60)}m ${(s % 60).toFixed(0)}s`;
}

export const formatRustDuration = (v: RustDuration | null | undefined): string =>
  v ? formatDuration(Math.round(v.secs * 1_000 + v.nanos / 1_000_000)) : "Default";

export const formatMicros = (v: number | null | undefined): string =>
  v == null ? "N/A" : v < 1_000 ? `${formatNumber(v)} µs` : `${(v / 1_000).toFixed(2)} ms`;

export function formatBytes(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return "N/A";
  if (v < 1024) return `${v} B`;
  const kib = v / 1024;
  if (kib < 1024) return `${kib.toFixed(1)} KiB`;
  const mib = kib / 1024;
  return mib < 1024 ? `${mib.toFixed(1)} MiB` : `${(mib / 1024).toFixed(2)} GiB`;
}

export function formatPercent(ratio: number | null | undefined): string {
  if (ratio == null || !Number.isFinite(ratio)) return "0%";
  const pct = Math.max(0, Math.min(100, ratio * 100));
  return pct >= 10 || pct === 0 ? `${Math.round(pct)}%` : `${pct.toFixed(1)}%`;
}

export const budgetPercent = (used: number, max: number): number =>
  !Number.isFinite(used) || !Number.isFinite(max) || max <= 0 ? 0 : Math.max(0, Math.min(100, (used / max) * 100));

export const formatNumber = (v: number): string => numberFormatter.format(v);

export const formatCapacityMap = (v: Record<string, string | number>): string => {
  const entries = Object.entries(v);
  return entries.length === 0 ? "N/A" : entries.map(([k, val]) => `${k}:${val}`).join(" ");
};

export const formatPool = (pool: string | null | undefined): string => pool?.trim() || "default";
export const poolKey = (p: Pick<PoolSummary, "namespace" | "interface" | "pool">): string => `${p.namespace}::${p.interface}::${p.pool}`;

export const toSelectOptions = (values: Iterable<string>, allLabel: string): Array<{ value: string; label: string }> => [
  { value: "all", label: allLabel },
  ...Array.from(new Set(values)).sort().map((value) => ({ value, label: value })),
];

export const sameJobs = (a: JobSummary[], b: JobSummary[]): boolean =>
  a.length === b.length && a.every((x, i) => x.job_id === b[i]!.job_id && x.state === b[i]!.state && x.updated_at_ms === b[i]!.updated_at_ms && x.attempt_count === b[i]!.attempt_count && x.latest_worker_id === b[i]!.latest_worker_id);

export const sameWorkers = (a: WorkerSummary[], b: WorkerSummary[]): boolean =>
  a.length === b.length && a.every((x, i) => {
    const y = b[i]!;
    return x.worker_id === y.worker_id && x.namespace === y.namespace && x.session_id === y.session_id && x.state === y.state && x.healthy === y.healthy && x.draining === y.draining && x.connected === y.connected && x.active_leases === y.active_leases && x.last_seen_at_ms === y.last_seen_at_ms && x.offline_since_ms === y.offline_since_ms && x.offline_reason === y.offline_reason;
  });

export const sameHistogram = (a: JobsHistogram | null, b: JobsHistogram | null): boolean =>
  a === b || (Boolean(a && b) && a!.start_ms === b!.start_ms && a!.end_ms === b!.end_ms && a!.buckets.length === b!.buckets.length &&
    a!.buckets.every((x, i) => { const y = b!.buckets[i]!; return x.start_ms === y.start_ms && x.active === y.active && x.succeeded === y.succeeded && x.failed === y.failed && x.cancelled === y.cancelled; }));

export function formatObjectMeta(v: { size_bytes: number | null; metadata: Record<string, string> }): string {
  const parts: string[] = [];
  if (v.size_bytes != null) parts.push(`${formatNumber(v.size_bytes)} B`);
  const meta = Object.entries(v.metadata).filter(([k]) => k !== "content_type").map(([k, val]) => `${k}:${val}`);
  if (meta.length > 0) parts.push(meta.join(" "));
  return parts.join(" · ") || "No metadata";
}

export function latestAttemptWorker(detail: JobDetailResponse): string | null {
  for (let i = detail.attempts.length - 1; i >= 0; i -= 1) if (detail.attempts[i]?.worker_id) return detail.attempts[i]!.worker_id;
  return null;
}

export const asErrorMessage = (error: unknown): string => (error instanceof Error ? error.message : "Unknown error");

/** Redacts capability token path segments and `addr=` IP candidates in `anyserve+iroh://` URIs. */
export function redactDirectUri(uri: string): string {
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

function formatJsonValue(value: unknown, indent = 0): string {
  if (Array.isArray(value)) {
    if (value.length === 0) return "[]";
    if (value.every((v) => v === null || typeof v !== "object")) {
      return value.length <= 16 ? `[${value.map((v) => JSON.stringify(v)).join(", ")}]` : `[${value.slice(0, 12).map((v) => JSON.stringify(v)).join(", ")}, … (${value.length} items)]`;
    }
    const pad = "  ".repeat(indent + 1);
    return `[\n${value.map((v) => `${pad}${formatJsonValue(v, indent + 1)}`).join(",\n")}\n${"  ".repeat(indent)}]`;
  }
  if (value && typeof value === "object") {
    const entries = Object.entries(value as Record<string, unknown>);
    if (entries.length === 0) return "{}";
    const pad = "  ".repeat(indent + 1);
    return `{\n${entries.map(([k, v]) => `${pad}${JSON.stringify(k)}: ${formatJsonValue(v, indent + 1)}`).join(",\n")}\n${"  ".repeat(indent)}}`;
  }
  return JSON.stringify(value);
}

export interface FormattedPreview { text: string; streamText?: string; frameCount?: number; kind?: "json" | "sse" }

export function formatPayloadPreview(raw: string, contentType?: string | null): FormattedPreview {
  const trimmed = raw.trim();
  const lines = trimmed.split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
  const sseLines = lines.filter((l) => l.startsWith("data:"));
  if (sseLines.length > 0 && sseLines.length >= lines.length / 2) {
    let tokens = "";
    for (const line of sseLines) {
      const payload = line.slice(5).trim();
      if (!payload || payload === "[DONE]") continue;
      try {
        const chunk = JSON.parse(payload) as { choices?: Array<{ delta?: { content?: string }; text?: string }> };
        for (const c of chunk.choices ?? []) tokens += c.delta?.content ?? c.text ?? "";
      } catch { /* trailing partial frame */ }
    }
    return { text: sseLines.join("\n"), streamText: tokens || undefined, frameCount: sseLines.length, kind: "sse" };
  }
  if (contentType?.includes("json") || trimmed.startsWith("{") || trimmed.startsWith("[")) {
    try { return { text: formatJsonValue(JSON.parse(trimmed)), kind: "json" }; } catch { /* preserve raw */ }
  }
  return { text: raw };
}
