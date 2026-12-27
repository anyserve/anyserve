import { useCallback, useEffect, useMemo, useState, type ReactNode } from "react";

import { AuthenticationError, AuthorizationError, getSettings, resetSettings, safeHttpUrl, updateSettings } from "./api";
import { PROJECT_DOCS_URL, PROJECT_GITHUB_URL, PROJECT_INSTALL_PS1_URL, PROJECT_INSTALL_SH_URL, PROJECT_RELEASES_URL, type PollPreset, type ThemeMode } from "./app-constants";
import { deriveEndpoint } from "./ConnectWorkerModal";
import { asErrorMessage } from "./format";
import { IconBook, IconExternalLink, IconGitHub, IconKey, IconPlus, IconRotateCcw, IconTrash } from "./icons";
import { CopyButton, PanelHeader } from "./pane-tables";
import type { InterfacePolicySettings, OverviewResponse, PoolTierSettings, RuntimeSettings, SettingsResponse } from "./types";

interface SettingsPaneProps {
  overview: OverviewResponse | null;
  authPortalUrl?: string | null;
  themeMode: ThemeMode;
  onThemeModeChange: (mode: ThemeMode) => void;
  pollPreset: PollPreset;
  onPollPresetChange: (preset: PollPreset) => void;
  authenticated: boolean;
  onDisconnect: () => void;
  onOpenConnect: () => void;
  onSettingsApplied: () => void;
  onAuthenticationError: (err: unknown) => void;
}

const POLL_OPTIONS: Array<{ id: PollPreset; label: string }> = [
  { id: "live", label: "Live" }, { id: "2s", label: "2s" }, { id: "5s", label: "5s" }, { id: "10s", label: "10s" }, { id: "paused", label: "Paused" },
];
const THEME_OPTIONS: Array<{ id: ThemeMode; label: string }> = [
  { id: "system", label: "System" }, { id: "light", label: "Light" }, { id: "dark", label: "Dark" },
];

const parsePositiveInt = (raw: string, fallback: number, allowZero = false): number => {
  const n = Number(raw);
  return Number.isFinite(n) ? Math.max(allowZero ? 0 : 1, Math.trunc(n)) : fallback;
};
const parseOptionalInt = (raw: string, allowZero = false): number | null => {
  const trimmed = raw.trim();
  if (!trimmed) return null;
  const n = Number(trimmed);
  return Number.isFinite(n) ? Math.max(allowZero ? 0 : 1, Math.trunc(n)) : null;
};
const cloneSettings = (s: RuntimeSettings): RuntimeSettings => structuredClone(s);

function SettingRow({ id, label, hint, children }: { id?: string; label: string; hint: string; children: ReactNode }) {
  return (
    <div className="settings-row">
      <div className="settings-row__info">
        {id ? <label className="settings-row__label" htmlFor={id}>{label}</label> : <div className="settings-row__label">{label}</div>}
        <div className="settings-row__hint">{hint}</div>
      </div>
      <div className="settings-row__control">{children}</div>
    </div>
  );
}

type NumericSettingKey = Exclude<keyof RuntimeSettings, "interfaces">;
interface SingleNumSpec {
  id: string; label: string; hint: string; key: NumericSettingKey;
  min: number; max: number; step?: number; allowZero?: boolean; optional?: boolean; placeholder?: string;
}

export function SettingsPane({
  overview, authPortalUrl, themeMode, onThemeModeChange, pollPreset, onPollPresetChange,
  authenticated, onDisconnect, onOpenConnect, onSettingsApplied, onAuthenticationError,
}: SettingsPaneProps) {
  const isOperator = overview != null && (!overview.scope || overview.scope.is_operator);
  const endpoint = deriveEndpoint(overview?.control_plane);
  const safePortalUrl = safeHttpUrl(authPortalUrl);

  const [serverData, setServerData] = useState<SettingsResponse | null>(null);
  const [draft, setDraft] = useState<RuntimeSettings | null>(null);
  const [loading, setLoading] = useState(false);
  const [unsupported, setUnsupported] = useState(false);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [savedNotice, setSavedNotice] = useState<string | null>(null);
  const [newIfaceName, setNewIfaceName] = useState("");
  const [ifaceError, setIfaceError] = useState<string | null>(null);

  const loadSettings = useCallback(async (signal?: AbortSignal) => {
    if (!isOperator) { setServerData(null); setDraft(null); setUnsupported(false); return; }
    setLoading(true); setError(null);
    try {
      const res = await getSettings(signal);
      if (signal?.aborted) return;
      setServerData(res); setDraft(cloneSettings(res.settings)); setUnsupported(false);
    } catch (err) {
      if (signal?.aborted) return;
      if (err instanceof AuthenticationError) { onAuthenticationError(err); return; }
      if (err instanceof AuthorizationError) { setServerData(null); setDraft(null); return; }
      const msg = asErrorMessage(err);
      if (/404|Not Found/i.test(msg)) { setUnsupported(true); setError(null); } else setError(msg);
    } finally { if (!signal?.aborted) setLoading(false); }
  }, [isOperator, onAuthenticationError]);

  useEffect(() => {
    const ctrl = new AbortController();
    void loadSettings(ctrl.signal);
    return () => ctrl.abort();
  }, [loadSettings]);

  const isDirty = useMemo(() => Boolean(draft && serverData && JSON.stringify(draft) !== JSON.stringify(serverData.settings)), [draft, serverData]);

  const patchDraft = (updater: (cur: RuntimeSettings) => RuntimeSettings) => {
    setSavedNotice(null); setError(null);
    setDraft((cur) => (cur ? updater(cur) : cur));
  };

  const applyMutation = async (run: () => Promise<SettingsResponse>, notice: (res: SettingsResponse) => string) => {
    if (saving) return;
    setSaving(true); setError(null); setSavedNotice(null);
    try {
      const res = await run();
      setServerData(res); setDraft(cloneSettings(res.settings)); setSavedNotice(notice(res));
      onSettingsApplied();
    } catch (err) {
      if (err instanceof AuthenticationError) { onAuthenticationError(err); return; }
      setError(asErrorMessage(err));
    } finally { setSaving(false); }
  };

  const handleSave = () => draft ? applyMutation(() => updateSettings(draft), (res) => res.persisted ? "Saved and persisted to disk." : "Applied live in memory.") : Promise.resolve();
  const handleReset = () => applyMutation(resetSettings, () => "Reset to server.toml startup defaults.");

  const handleAddInterface = () => {
    const trimmed = newIfaceName.trim();
    if (!trimmed) { setIfaceError("Enter an interface name such as demo.echo.v1."); return; }
    if (/\s/.test(trimmed) || trimmed.length > 64) { setIfaceError("Interface name must be 1–64 bytes with no whitespace."); return; }
    if (draft?.interfaces[trimmed]) { setIfaceError(`Interface '${trimmed}' already has a policy override.`); return; }
    setIfaceError(null); setNewIfaceName("");
    patchDraft((cur) => ({ ...cur, interfaces: { ...cur.interfaces, [trimmed]: { max_queue: null, queue_timeout_ms: null, max_in_flight_per_key: null, pool_tiers: [] } } }));
  };

  const updateInterfacePolicy = (iface: string, updater: (p: InterfacePolicySettings) => InterfacePolicySettings) =>
    patchDraft((cur) => cur.interfaces[iface] ? { ...cur, interfaces: { ...cur.interfaces, [iface]: updater(cur.interfaces[iface]!) } } : cur);

  const updateTier = (iface: string, idx: number, patch: (t: PoolTierSettings) => PoolTierSettings) =>
    updateInterfacePolicy(iface, (p) => ({ ...p, pool_tiers: p.pool_tiers.map((t, i) => (i === idx ? patch(t) : t)) }));

  const removeInterface = (iface: string) =>
    patchDraft((cur) => { const next = { ...cur.interfaces }; delete next[iface]; return { ...cur, interfaces: next }; });

  const ifaceNames = useMemo(() => Object.keys(draft?.interfaces ?? {}).sort(), [draft]);
  const maxAttemptsLimit = serverData?.limits.max_attempts_limit ?? 20;

  const renderNumRow = (spec: SingleNumSpec) => {
    if (!draft) return null;
    const val = draft[spec.key];
    return (
      <SettingRow key={spec.id} id={spec.id} label={spec.label} hint={spec.hint}>
        <input
          id={spec.id}
          type="number"
          min={spec.min}
          max={spec.max}
          step={spec.step}
          placeholder={spec.placeholder}
          className="settings-input"
          value={val ?? ""}
          onChange={(e) => patchDraft((c) => ({
            ...c,
            [spec.key]: spec.optional ? parseOptionalInt(e.target.value, spec.allowZero) : parsePositiveInt(e.target.value, Number(c[spec.key] ?? 0), spec.allowZero),
          }))}
        />
      </SettingRow>
    );
  };

  const renderPairRow = (id: string, label: string, hint: string, a: { aria: string; key: NumericSettingKey; min: number; max: number; step?: number }, b: { aria: string; key: NumericSettingKey; min: number; max: number; step?: number }) => {
    if (!draft) return null;
    return (
      <SettingRow id={id} label={label} hint={hint}>
        <div className="settings-pair">
          <input id={id} aria-label={a.aria} type="number" min={a.min} max={a.max} step={a.step} className="settings-input settings-input--sm" value={draft[a.key] ?? ""} onChange={(e) => patchDraft((c) => ({ ...c, [a.key]: parsePositiveInt(e.target.value, Number(c[a.key] ?? 0)) }))} />
          <span className="muted">/</span>
          <input aria-label={b.aria} type="number" min={b.min} max={b.max} step={b.step} className="settings-input settings-input--sm" value={draft[b.key] ?? ""} onChange={(e) => patchDraft((c) => ({ ...c, [b.key]: parsePositiveInt(e.target.value, Number(c[b.key] ?? 0)) }))} />
        </div>
      </SettingRow>
    );
  };

  const capacityRows: SingleNumSpec[] = [
    { id: "set-max-attempts", label: "Default max attempts", hint: `Attempts per job when not set by caller (1–${maxAttemptsLimit}).`, key: "default_max_attempts", min: 1, max: maxAttemptsLimit },
    { id: "set-max-queue", label: "Default max queue", hint: "Maximum queued jobs per interface unless overridden below.", key: "default_max_queue", min: 1, max: 1_000_000 },
    { id: "set-max-in-flight", label: "Default max in-flight / key", hint: "Concurrency cap per concurrency_key (leave blank for 1 when key is set).", key: "default_max_in_flight_per_key", min: 1, max: 1_000_000, optional: true, placeholder: "Unset" },
    { id: "set-max-pending", label: "Max pending jobs", hint: "Total unfinished jobs admitted across all interfaces.", key: "max_pending_jobs", min: 1, max: 1_000_000 },
    { id: "set-max-sessions", label: "Max worker sessions", hint: "Maximum concurrent connected or grace-period worker sessions.", key: "max_sessions", min: 1, max: 100_000 },
  ];
  const retentionRows: SingleNumSpec[] = [
    { id: "set-max-terminal", label: "Max retained terminal jobs", hint: "Completed jobs kept in memory for Overview / History (durable jobs remain in journal).", key: "max_terminal_jobs", min: 0, max: 1_000_000, allowZero: true },
    { id: "set-terminal-retention", label: "Terminal retention (seconds)", hint: "How long completed jobs stay in memory and survive restarts in Overview / History.", key: "terminal_retention_secs", min: 0, max: 31_536_000, allowZero: true },
  ];
  const timerRows: SingleNumSpec[] = [
    { id: "set-hb-interval", label: "Heartbeat interval (ms)", hint: "Interval advertised to newly connected workers (500–300000 ms).", key: "heartbeat_interval_ms", min: 500, max: 300_000, step: 500 },
    { id: "set-hb-timeout", label: "Heartbeat timeout (ms)", hint: "Silent worker disconnect timeout (must exceed heartbeat interval).", key: "heartbeat_timeout_ms", min: 1_000, max: 900_000, step: 1_000 },
    { id: "set-reconnect-grace", label: "Reconnect grace (ms)", hint: "Wait before rescheduling leases after worker disconnect (blank = heartbeat timeout).", key: "reconnect_grace_ms", min: 100, max: 900_000, step: 100, optional: true, placeholder: "Inherit timeout" },
  ];

  const installCmds = [
    `curl -fsSL ${PROJECT_INSTALL_SH_URL} | sh`,
    `irm ${PROJECT_INSTALL_PS1_URL} | iex`,
    "pip install anyserve-runtime",
  ];

  return (
    <div className="settings-page">
      <section className="panel">
        <PanelHeader
          title="Settings"
          meta={isOperator ? (serverData?.persisted ? "Live · Persisted" : serverData ? "Live · In-memory" : unsupported ? "Console preferences" : "Operator") : "Tenant preferences"}
          actions={draft && serverData ? (
            <div className="settings-header-actions">
              {serverData.modified ? (
                <button type="button" className="button button--sm" disabled={saving} onClick={() => void handleReset()} title="Restore startup server.toml defaults">
                  <IconRotateCcw /><span>Reset defaults</span>
                </button>
              ) : null}
              {isDirty ? (
                <button type="button" className="button button--sm" disabled={saving} onClick={() => { setDraft(cloneSettings(serverData.settings)); setError(null); }}>Discard</button>
              ) : null}
              <button type="button" className="button button--primary button--sm" disabled={!isDirty || saving} onClick={() => void handleSave()}>
                {saving ? "Saving…" : "Save changes"}
              </button>
            </div>
          ) : null}
        />

        <div className="settings-body">
          {error ? <div className="settings-alert settings-alert--error" role="alert">{error}</div> : null}
          {savedNotice ? <div className="settings-alert settings-alert--ok" role="status">{savedNotice}</div> : null}

          <div className="settings-section">
            <div className="settings-section__head">
              <h2>Appearance &amp; Console</h2>
              <p>Saved locally in this browser. Applies immediately without reconnecting.</p>
            </div>
            <div className="settings-card">
              <SettingRow label="Theme" hint="Switch between system preference, light, or dark appearance.">
                <div className="seg-control" role="radiogroup" aria-label="Theme mode">
                  {THEME_OPTIONS.map((opt) => (
                    <button key={opt.id} type="button" role="radio" aria-checked={themeMode === opt.id} className={`seg-control__btn${themeMode === opt.id ? " is-active" : ""}`} onClick={() => onThemeModeChange(opt.id)}>{opt.label}</button>
                  ))}
                </div>
              </SettingRow>
              <SettingRow label="Auto-refresh cadence" hint="How often Overview, Jobs, and Workers poll the control plane.">
                <div className="seg-control" role="radiogroup" aria-label="Auto-refresh cadence">
                  {POLL_OPTIONS.map((opt) => (
                    <button key={opt.id} type="button" role="radio" aria-checked={pollPreset === opt.id} className={`seg-control__btn${pollPreset === opt.id ? " is-active" : ""}`} onClick={() => onPollPresetChange(opt.id)}>{opt.label}</button>
                  ))}
                </div>
              </SettingRow>
            </div>
          </div>

          <div className="settings-section">
            <div className="settings-section__head">
              <h2>Runtime &amp; Scheduling</h2>
              <p>
                {!isOperator ? "Server-wide runtime configuration requires an operator token."
                  : unsupported ? "This control-plane backend does not expose live runtime settings; configure via environment or wrangler.jsonc."
                    : serverData?.persisted && serverData.storage_path ? `Changes apply immediately and persist to ${serverData.storage_path}.`
                      : "Changes apply immediately in memory until the server restarts."}
              </p>
            </div>

            {!isOperator ? (
              <div className="settings-card settings-card--note">
                Signed in as scoped tenant <code className="mono">{overview?.scope?.namespace}</code>. Global scheduling limits, timeouts, and interface policies are restricted to operator tokens.
              </div>
            ) : loading && !draft ? (
              <div className="settings-card settings-card--note">Loading runtime settings…</div>
            ) : draft ? (
              <>
                <div className="settings-card">{capacityRows.map(renderNumRow)}</div>
                <div className="settings-card">{retentionRows.map(renderNumRow)}</div>
                <div className="settings-card">
                  {timerRows.map(renderNumRow)}
                  {renderPairRow("set-backoff-init", "Initial / Max retry backoff (ms)", "Exponential backoff bounds between retryable attempt failures.", { aria: "Initial retry backoff ms", key: "default_initial_backoff_ms", min: 10, max: 60_000 }, { aria: "Max retry backoff ms", key: "default_max_backoff_ms", min: 10, max: 600_000 })}
                  {renderPairRow("set-stall-timeout", "Consumer stall / Cancel grace (ms)", "Timeouts for stalled Invoke readers and worker cancel acknowledgements.", { aria: "Consumer stall timeout ms", key: "consumer_stall_timeout_ms", min: 1000, max: 600_000, step: 1000 }, { aria: "Cancel grace ms", key: "cancel_grace_ms", min: 1000, max: 300_000, step: 1000 })}
                </div>

                <div className="settings-section">
                  <div className="settings-section__head">
                    <h2>Interface Routing Policies</h2>
                    <p>Per-interface queue caps, timeouts, and pool tier spillover or fast failover grace.</p>
                  </div>
                  <div className="settings-card">
                    <div className="settings-add-row">
                      <input type="text" className="settings-input settings-input--grow mono" placeholder="Interface name (e.g. demo.local_model.v1)" aria-label="New interface name" value={newIfaceName} onChange={(e) => { setNewIfaceName(e.target.value); setIfaceError(null); }} onKeyDown={(e) => { if (e.key === "Enter") { e.preventDefault(); handleAddInterface(); } }} />
                      <button type="button" className="button button--sm" onClick={handleAddInterface}><IconPlus /><span>Add policy</span></button>
                    </div>
                    {ifaceError ? <div className="settings-inline-err">{ifaceError}</div> : null}
                    {ifaceNames.length === 0 ? (
                      <div className="settings-empty-inline">No interface policy overrides configured. All interfaces use the global defaults above.</div>
                    ) : ifaceNames.map((iface) => {
                      const policy = draft.interfaces[iface]!;
                      const policyFields: Array<{ label: string; key: "max_queue" | "queue_timeout_ms" | "max_in_flight_per_key"; placeholder: string }> = [
                        { label: "Max queue", key: "max_queue", placeholder: "Default" },
                        { label: "Queue timeout (ms)", key: "queue_timeout_ms", placeholder: "None" },
                        { label: "Max in-flight / key", key: "max_in_flight_per_key", placeholder: "Default" },
                      ];
                      return (
                        <div key={iface} className="settings-iface">
                          <div className="settings-iface__head">
                            <span className="mono settings-iface__name">{iface}</span>
                            <button type="button" className="button button--sm button--danger" aria-label={`Remove policy for ${iface}`} onClick={() => removeInterface(iface)}><IconTrash /><span>Remove</span></button>
                          </div>
                          <div className="settings-iface__grid">
                            {policyFields.map((f) => (
                              <label key={f.key} className="settings-mini-field">
                                <span>{f.label}</span>
                                <input type="number" min={1} placeholder={f.placeholder} className="settings-input settings-input--sm" value={policy[f.key] ?? ""} onChange={(e) => updateInterfacePolicy(iface, (p) => ({ ...p, [f.key]: parseOptionalInt(e.target.value) }))} />
                              </label>
                            ))}
                          </div>
                          <div className="settings-tiers">
                            <div className="settings-tiers__head">
                              <span>Pool tiers</span>
                              <button type="button" className="button button--sm" onClick={() => updateInterfacePolicy(iface, (p) => ({ ...p, pool_tiers: [...p.pool_tiers, { pool: p.pool_tiers.length === 0 ? "default" : "", spillover_after_ms: 0, reconnect_grace_ms: null }] }))}><IconPlus /><span>Add tier</span></button>
                            </div>
                            {policy.pool_tiers.map((tier: PoolTierSettings, idx: number) => (
                              <div key={`${iface}-tier-${idx}`} className="settings-tier-row">
                                <input type="text" placeholder='Pool ("" = default)' aria-label={`${iface} tier ${idx + 1} pool`} className="settings-input settings-input--sm mono" value={tier.pool} onChange={(e) => updateTier(iface, idx, (t) => ({ ...t, pool: e.target.value }))} />
                                <input type="number" min={0} placeholder="Spillover ms" aria-label={`${iface} tier ${idx + 1} spillover ms`} className="settings-input settings-input--sm" value={tier.spillover_after_ms} onChange={(e) => updateTier(iface, idx, (t) => ({ ...t, spillover_after_ms: parsePositiveInt(e.target.value, t.spillover_after_ms, true) }))} />
                                <input type="number" min={100} placeholder="Grace ms" aria-label={`${iface} tier ${idx + 1} reconnect grace ms`} className="settings-input settings-input--sm" value={tier.reconnect_grace_ms ?? ""} onChange={(e) => updateTier(iface, idx, (t) => ({ ...t, reconnect_grace_ms: parseOptionalInt(e.target.value) }))} />
                                <button type="button" className="icon-btn" aria-label={`Delete tier ${idx + 1}`} onClick={() => updateInterfacePolicy(iface, (p) => ({ ...p, pool_tiers: p.pool_tiers.filter((_, i) => i !== idx) }))}><IconTrash /></button>
                              </div>
                            ))}
                          </div>
                        </div>
                      );
                    })}
                  </div>
                </div>

                {serverData ? (
                  <div className="settings-section">
                    <div className="settings-section__head">
                      <h2>Effective server.toml</h2>
                      <p>{isDirty ? "Save changes above to refresh the exported TOML block." : "Copy into server.toml to version-control these settings."}</p>
                    </div>
                    <div className="settings-card settings-card--code">
                      <div className="snippet-card__head"><span className="mono">server.toml</span><CopyButton text={serverData.server_toml} /></div>
                      <pre className="code-block code-block--snippet">{serverData.server_toml}</pre>
                    </div>
                  </div>
                ) : null}
              </>
            ) : null}
          </div>

          <div className="settings-section">
            <div className="settings-section__head">
              <h2>Connection &amp; Project</h2>
              <p>Control plane endpoint, authentication scope, CLI install, and project links.</p>
            </div>
            <div className="settings-card">
              <SettingRow label="Endpoint" hint="Active gRPC / WebSocket endpoint for workers and clients.">
                <div className="settings-inline-value"><code className="mono">{endpoint}</code><CopyButton text={endpoint} /></div>
              </SettingRow>
              <SettingRow label="Runtime & Scope" hint="Journal backend and active token permissions.">
                <div className="settings-inline-value">
                  <span className="tag">{overview?.runtime.label ?? "Connecting"}</span>
                  <span className="tag mono">
                    {overview?.scope ? (overview.scope.is_operator ? "Operator" : `Tenant · ${overview.scope.namespace}`) : overview?.control_plane?.auth_enabled ? "Operator" : "Local (auth off)"}
                  </span>
                </div>
              </SettingRow>
              <SettingRow label="Session & Workers" hint="Open worker onboarding snippets, manage tokens, or switch token.">
                <div className="settings-inline-actions">
                  <button type="button" className="button button--sm" onClick={onOpenConnect}>Connect Worker</button>
                  {safePortalUrl ? <a className="button button--sm" href={safePortalUrl} target="_blank" rel="noopener noreferrer"><IconKey /><span>Token Portal</span></a> : null}
                  {authenticated ? <button type="button" className="button button--sm button--danger" onClick={onDisconnect}>Disconnect</button> : null}
                </div>
              </SettingRow>
              <SettingRow label="Project & Documentation" hint="Official docs, source repository, and release binaries.">
                <div className="settings-inline-actions">
                  <a className="button button--sm" href={PROJECT_DOCS_URL} target="_blank" rel="noopener noreferrer"><IconBook /><span>Docs</span><IconExternalLink /></a>
                  <a className="button button--sm" href={PROJECT_GITHUB_URL} target="_blank" rel="noopener noreferrer"><IconGitHub /><span>GitHub</span><IconExternalLink /></a>
                  <a className="button button--sm" href={PROJECT_RELEASES_URL} target="_blank" rel="noopener noreferrer"><span>Releases</span><IconExternalLink /></a>
                </div>
              </SettingRow>
              <SettingRow label="Quick CLI & SDK Install" hint="Install the anyserve binary or Python runtime SDK.">
                <div className="settings-install-stack">
                  {installCmds.map((cmd) => (
                    <div key={cmd} className="settings-install-cmd"><code className="mono">{cmd}</code><CopyButton text={cmd} /></div>
                  ))}
                </div>
              </SettingRow>
            </div>
          </div>
        </div>
      </section>
    </div>
  );
}
