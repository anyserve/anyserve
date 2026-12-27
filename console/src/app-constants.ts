import type { JobState, OverviewResponse } from "./types";

export type ConsoleTab = "overview" | "jobs" | "interfaces" | "pools" | "workers" | "explore" | "playground" | "settings";
export type JobScope = "all" | "queue" | "history";
export type JobStatusFilter = "all" | JobState;
export type TimePreset = "all" | "5m" | "15m" | "1h" | "6h" | "24h" | "custom";
export type Theme = "light" | "dark";
export type ThemeMode = "system" | "light" | "dark";
export type PollPreset = "live" | "2s" | "5s" | "10s" | "paused";

export interface TimeFilterState { preset: TimePreset; fromMs: number | null; toMs: number | null }
export interface PaneStat { label: string; value: number | string; state?: JobStatusFilter; active?: boolean; tone?: "ok" | "warn" | "danger" }

export const POLL_PRESET_MS: Record<PollPreset, number | null> = { live: null, "2s": 2_000, "5s": 5_000, "10s": 10_000, paused: 0 };
export const PROJECT_GITHUB_URL = "https://github.com/anyserve/anyserve";
export const PROJECT_DOCS_URL = "https://anyserve.github.io/anyserve/";
export const PROJECT_RELEASES_URL = "https://github.com/anyserve/anyserve/releases";
export const PROJECT_INSTALL_SH_URL = "https://anyserve.github.io/anyserve/install.sh";
export const PROJECT_INSTALL_PS1_URL = "https://anyserve.github.io/anyserve/install.ps1";

export const DEFAULT_TIME_FILTER: TimeFilterState = { preset: "all", fromMs: null, toMs: null };
export const VALID_JOB_STATES: readonly JobState[] = ["queued", "running", "succeeded", "failed", "cancelled"];
export const QUEUE_STATES: JobState[] = ["queued", "running"];
export const HISTORY_STATES: JobState[] = ["succeeded", "failed", "cancelled"];
export const ALL_JOB_STATES: JobState[] = [];

export const TAB_PATHS: Record<ConsoleTab, string> = {
  overview: "/", jobs: "/jobs", interfaces: "/interfaces", pools: "/pools",
  workers: "/workers", explore: "/explore", playground: "/playground", settings: "/settings",
};
export const JOB_SCOPE_PATHS: Record<JobScope, string> = { all: "/jobs", queue: "/queue", history: "/history" };
export const OVERVIEW_POLL_MS = 1_000;
export const JOBS_ACTIVE_POLL_MS = 800;
export const JOBS_HISTORY_POLL_MS = 2_000;
export const DETAIL_POLL_MS = 1_000;
export const WORKERS_POLL_MS = 2_000;

export const routePath = (tab: ConsoleTab, scope: JobScope): string => (tab === "jobs" ? JOB_SCOPE_PATHS[scope] : TAB_PATHS[tab]);

export function routeFromPathname(rawPathname: string): { tab: ConsoleTab; jobScope?: JobScope } {
  const pathname = rawPathname.replace(/\/+$/, "") || "/";
  if (pathname === "/queue") return { tab: "jobs", jobScope: "queue" };
  if (pathname === "/history") return { tab: "jobs", jobScope: "history" };
  if (pathname === "/jobs") return { tab: "jobs", jobScope: "all" };
  const match = (Object.entries(TAB_PATHS) as Array<[ConsoleTab, string]>).find(([, p]) => pathname === p);
  return { tab: match?.[0] ?? "overview" };
}

export interface ParsedConsoleUrl {
  tab: ConsoleTab; jobScope: JobScope; status: JobStatusFilter; iface: string; ns: string; worker: string; q: string;
  time: TimeFilterState; pinnedJobId: string | null; selectedInterface: string | null; selectedPoolKey: string | null; selectedWorkerId: string | null;
}

const VALID_TIME_PRESETS = new Set<string>(["all", "5m", "15m", "1h", "6h", "24h"]);

export function parseUrlState(pathname: string, search: string): ParsedConsoleUrl {
  const route = routeFromPathname(pathname);
  let jobScope: JobScope = route.jobScope ?? "all";
  const p = new URLSearchParams(search);
  const rawState = p.get("state");
  const status: JobStatusFilter = rawState && (VALID_JOB_STATES as readonly string[]).includes(rawState) ? (rawState as JobState) : "all";
  if (status !== "all" && ((jobScope === "queue" && !QUEUE_STATES.includes(status)) || (jobScope === "history" && !HISTORY_STATES.includes(status)))) {
    jobScope = "all";
  }
  const rawTime = p.get("time");
  const parseDigits = (k: string) => (/^\d+$/.test(p.get(k) ?? "") ? Number(p.get(k)) : null);
  const fromMs = parseDigits("from"), toMs = parseDigits("to");
  let time = DEFAULT_TIME_FILTER;
  if (fromMs != null && toMs != null && fromMs < toMs && (rawTime === "custom" || !rawTime)) time = { preset: "custom", fromMs, toMs };
  else if (rawTime && VALID_TIME_PRESETS.has(rawTime)) time = { preset: rawTime as TimePreset, fromMs: null, toMs: null };
  return {
    tab: route.tab, jobScope, status,
    iface: p.get("iface")?.trim() || "all",
    ns: p.get("ns")?.trim() || "all",
    worker: p.get("worker")?.trim() || "all",
    q: p.get("q") ?? "",
    time,
    pinnedJobId: p.get("job")?.trim() || null,
    selectedInterface: route.tab === "interfaces" ? p.get("iface")?.trim() || null : null,
    selectedPoolKey: route.tab === "pools" ? p.get("pool")?.trim() || null : null,
    selectedWorkerId: route.tab === "workers" ? p.get("worker")?.trim() || null : null,
  };
}

export function buildUrlSearch(input: {
  tab: ConsoleTab; status: JobStatusFilter; iface: string; ns: string; worker: string; q: string;
  time: TimeFilterState; pinnedJobId: string | null; selectedInterface: string | null; selectedPoolKey: string | null; selectedWorkerId: string | null;
}): string {
  const p = new URLSearchParams();
  if (input.tab === "jobs") {
    if (input.status !== "all") p.set("state", input.status);
    if (input.iface !== "all") p.set("iface", input.iface);
    if (input.ns !== "all") p.set("ns", input.ns);
    if (input.worker !== "all") p.set("worker", input.worker);
    if (input.q.trim()) p.set("q", input.q.trim());
    if (input.time.preset === "custom" && input.time.fromMs != null && input.time.toMs != null) {
      p.set("time", "custom"); p.set("from", String(input.time.fromMs)); p.set("to", String(input.time.toMs));
    } else if (input.time.preset !== "all") p.set("time", input.time.preset);
    if (input.pinnedJobId) p.set("job", input.pinnedJobId);
  } else if (input.tab === "interfaces" && input.selectedInterface) p.set("iface", input.selectedInterface);
  else if (input.tab === "pools" && input.selectedPoolKey) p.set("pool", input.selectedPoolKey);
  else if (input.tab === "workers" && input.selectedWorkerId) p.set("worker", input.selectedWorkerId);
  const qs = p.toString();
  return qs ? `?${qs}` : "";
}

export const scopeMap = (scope: JobScope, id: string | null): Record<JobScope, string | null> => ({
  all: scope === "all" ? id : null, queue: scope === "queue" ? id : null, history: scope === "history" ? id : null,
});

export const resolveEffectiveStates = (scope: JobScope, status: JobStatusFilter): JobState[] =>
  status !== "all" ? [status] : scope === "queue" ? QUEUE_STATES : scope === "history" ? HISTORY_STATES : ALL_JOB_STATES;

export function buildJobStats(scope: JobScope, status: JobStatusFilter, overview: OverviewResponse | null): PaneStat[] {
  const q = overview?.queue, h = overview?.history;
  const stat = (label: string, value: number, state: JobStatusFilter, tone?: PaneStat["tone"]): PaneStat => ({
    label, value, state, active: status === state, ...(tone ? { tone } : {}),
  });
  if (scope === "queue") return [stat("Active", q?.active ?? 0, "all"), stat("Queued", q?.queued ?? 0, "queued", "warn"), stat("Running", q?.running ?? 0, "running", "warn")];
  const outcomes = [stat("Succeeded", h?.succeeded ?? 0, "succeeded", "ok"), stat("Failed", h?.failed ?? 0, "failed", "danger"), stat("Cancelled", h?.cancelled ?? 0, "cancelled", "danger")];
  return scope === "history"
    ? [...outcomes, stat("Total", h?.total ?? 0, "all")]
    : [stat("Queued", q?.queued ?? 0, "queued", "warn"), stat("Running", q?.running ?? 0, "running", "warn"), ...outcomes];
}
