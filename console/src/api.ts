import type {
  AnalyticsResponse, AnalyticsSource, CancelJobResponse, InfoResponse, JobDetailResponse,
  JobsResponse, OverviewResponse, RuntimeSettings, SettingsResponse, WorkersResponse,
} from "./types";

const apiBase = (import.meta.env.VITE_CONSOLE_API_BASE_URL ?? "").replace(/\/$/, "");
const tokenKey = "anyserve.console.token";

export class AuthenticationError extends Error {}
export class AuthorizationError extends Error {}

export function safeHttpUrl(raw?: string | null): string | null {
  const trimmed = raw?.trim();
  if (!trimmed) return null;
  try {
    const url = new URL(trimmed, typeof window !== "undefined" ? window.location.origin : "http://localhost");
    return url.protocol === "https:" || url.protocol === "http:" ? url.href : null;
  } catch { return null; }
}

export const setConsoleToken = (token: string): void => sessionStorage.setItem(tokenKey, token.trim());
export const getConsoleToken = (): string | null => { try { return sessionStorage.getItem(tokenKey); } catch { return null; } };
export const clearConsoleToken = (): void => { try { sessionStorage.removeItem(tokenKey); } catch { /* ignore */ } };
export const hasConsoleToken = (): boolean => Boolean(getConsoleToken()?.trim());

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const token = getConsoleToken();
  const response = await fetch(apiBase ? `${apiBase}${path}` : path, {
    ...init,
    headers: { Accept: "application/json", ...(token ? { Authorization: `Bearer ${token}` } : {}), ...(init?.headers ?? {}) },
  });
  if (!response.ok) {
    let message = `${response.status} ${response.statusText}`;
    try {
      const payload = (await response.json()) as { error?: string | { message?: string } };
      if (typeof payload.error === "string") message = payload.error;
      else if (payload.error?.message) message = payload.error.message;
    } catch { /* ignore non-JSON error bodies */ }
    if (response.status === 401) throw new AuthenticationError(message);
    if (response.status === 403) throw new AuthorizationError(message);
    throw new Error(message);
  }
  return response.status === 204 ? (undefined as T) : ((await response.json()) as T);
}

const withNamespace = (path: string, namespace?: string): string => {
  const ns = namespace?.trim();
  return ns && ns !== "default" ? `${path}?namespace=${encodeURIComponent(ns)}` : path;
};

export interface GuestStatusResponse { guest_enabled: boolean; guest_ttl_secs?: number }
export interface GuestSandboxResponse { namespace: string; client_token: string; worker_token: string; expires_at: number; ttl_secs: number }

function sameOriginAuthPath(authPortalUrl: string | null | undefined, path: string): string | null {
  const safe = safeHttpUrl(authPortalUrl);
  if (!safe || typeof window === "undefined") return null;
  try {
    const portal = new URL(safe);
    return portal.origin === window.location.origin ? `${portal.origin}${path}` : null;
  } catch { return null; }
}

export async function fetchGuestStatus(authPortalUrl: string | null | undefined, signal?: AbortSignal): Promise<GuestStatusResponse> {
  const url = sameOriginAuthPath(authPortalUrl, "/auth/api/me");
  if (!url) return { guest_enabled: false };
  try {
    const resp = await fetch(url, { signal, headers: { Accept: "application/json" } });
    if (!resp.ok) return { guest_enabled: false };
    const body = (await resp.json()) as { guest_enabled?: boolean; guest_ttl_secs?: number };
    return { guest_enabled: Boolean(body.guest_enabled), guest_ttl_secs: typeof body.guest_ttl_secs === "number" ? body.guest_ttl_secs : undefined };
  } catch { return { guest_enabled: false }; }
}

export async function createGuestSandbox(authPortalUrl: string | null | undefined): Promise<GuestSandboxResponse> {
  const url = sameOriginAuthPath(authPortalUrl, "/auth/api/guest");
  if (!url) throw new Error("Guest sandbox is only available when the auth portal shares the Console origin.");
  const resp = await fetch(url, { method: "POST", headers: { Accept: "application/json", "X-Requested-With": "fetch" } });
  const body = (await resp.json().catch(() => ({}))) as Partial<GuestSandboxResponse> & { error?: string };
  if (!resp.ok) throw new Error(body.error || `${resp.status} ${resp.statusText}`);
  if (!body.client_token || !body.worker_token || !body.namespace) throw new Error("Invalid guest sandbox response from auth portal");
  return body as GuestSandboxResponse;
}

export interface JobsQueryFilters {
  interface?: string; namespace?: string; worker?: string; q?: string;
  windowMs?: number; fromMs?: number; toMs?: number; buckets?: number;
}

export const getOverview = (signal?: AbortSignal): Promise<OverviewResponse> => request("/api/overview", { signal });
export const fetchInfo = (signal?: AbortSignal): Promise<InfoResponse> => request("/api/info", { signal });

export function getJobs(states: string[], limit = 50, offset: number | string = 0, signal?: AbortSignal, filters?: JobsQueryFilters): Promise<JobsResponse> {
  const params = new URLSearchParams();
  if (states.length > 0) params.set("states", states.join(","));
  params.set("limit", String(limit));
  params.set(typeof offset === "string" ? "page_token" : "offset", String(offset));
  const setFilter = (k: string, v?: string) => { const t = v?.trim(); if (t && t !== "all") params.set(k, t); };
  setFilter("interface", filters?.interface);
  setFilter("namespace", filters?.namespace);
  setFilter("worker", filters?.worker);
  if (filters?.q?.trim()) params.set("q", filters.q.trim());
  if (filters?.fromMs != null) params.set("from_ms", String(filters.fromMs));
  if (filters?.toMs != null) params.set("to_ms", String(filters.toMs));
  if (filters?.windowMs != null && filters.fromMs == null && filters.toMs == null) params.set("window_ms", String(filters.windowMs));
  if (filters?.buckets != null && filters.buckets > 0) params.set("buckets", String(filters.buckets));
  return request(`/api/jobs?${params}`, { signal });
}

export function getAnalyticsJobs(source: AnalyticsSource, fromMs: number, toMs: number, limit: number, cursor: string | null, signal: AbortSignal, namespace?: string): Promise<AnalyticsResponse> {
  const params = new URLSearchParams({ source, from_ms: String(fromMs), to_ms: String(toMs), limit: String(limit) });
  if (cursor) params.set("cursor", cursor);
  if (namespace?.trim()) params.set("namespace", namespace.trim());
  return request(`/api/analytics/jobs?${params}`, { signal });
}

export const getJob = (jobId: string, signal?: AbortSignal, namespace?: string): Promise<JobDetailResponse> =>
  request(withNamespace(`/api/jobs/${encodeURIComponent(jobId)}`, namespace), { signal });
export const cancelJob = (jobId: string, namespace?: string): Promise<CancelJobResponse> =>
  request(withNamespace(`/api/jobs/${encodeURIComponent(jobId)}/cancel`, namespace), { method: "POST" });
export const getWorkers = (signal?: AbortSignal): Promise<WorkersResponse> => request("/api/workers", { signal });
export const drainWorker = (sessionId: string): Promise<{ session_id: string; draining: boolean }> =>
  request(`/api/workers/${encodeURIComponent(sessionId)}/drain`, { method: "POST" });
export const forgetWorker = (workerId: string, namespace?: string): Promise<{ worker_id: string; namespace: string; forgotten: boolean }> =>
  request(withNamespace(`/api/workers/${encodeURIComponent(workerId)}/forget`, namespace), { method: "POST" });
export const getSettings = (signal?: AbortSignal): Promise<SettingsResponse> => request("/api/settings", { signal });
export const updateSettings = (settings: RuntimeSettings): Promise<SettingsResponse> =>
  request("/api/settings", { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify(settings) });
export const resetSettings = (): Promise<SettingsResponse> => request("/api/settings/reset", { method: "POST" });
