import { memo, useMemo } from "react";

import { formatDuration, formatNumber, formatTimestamp } from "./format";
import { CopyButton } from "./pane-tables";
import type { JobDetailResponse, MetadataMap } from "./types";

export interface ParsedW3cTrace {
  traceparent: string;
  traceparentValid: boolean;
  version: string | null;
  traceId: string | null;
  parentSpanId: string | null;
  traceFlags: string | null;
  sampled: boolean | null;
  tracestate: string | null;
  baggage: string | null;
  requestId: string | null;
}

const TRACEPARENT_RE = /^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/;
const ALL_ZERO_RE = /^0+$/;

export function parseW3cTrace(metadata: MetadataMap): ParsedW3cTrace | null {
  const traceparent = metadata.traceparent?.trim() || "";
  const tracestate = metadata.tracestate?.trim() || null;
  const baggage = metadata.baggage?.trim() || null;
  const requestId = metadata["x-request-id"]?.trim() || null;
  const m = traceparent ? TRACEPARENT_RE.exec(traceparent) : null;
  const valid = Boolean(m && m[1] !== "ff" && !ALL_ZERO_RE.test(m[2]!) && !ALL_ZERO_RE.test(m[3]!));
  if (!valid && !tracestate && !requestId && !baggage) return null;
  return {
    traceparent,
    traceparentValid: valid,
    version: valid ? m![1]! : null,
    traceId: valid ? m![2]! : null,
    parentSpanId: valid ? m![3]! : null,
    traceFlags: valid ? m![4]! : null,
    sampled: valid ? (parseInt(m![4]!, 16) & 0x01) !== 0 : null,
    tracestate,
    baggage,
    requestId,
  };
}

export interface WaterfallMarker {
  key: string;
  kind: "output" | "progress";
  atMs: number;
  bytes: number;
  isTtfo: boolean;
  leftPct: number;
}

export interface WaterfallSpan {
  id: string;
  kind: "job" | "admit" | "queue_wait" | "requeue_wait" | "attempt";
  label: string;
  workerId: string | null;
  tone: "job" | "queue" | "overhead" | "running" | "succeeded" | "failed" | "cancelled" | "restarted";
  startMs: number;
  endMs: number;
  durationMs: number;
  handlerMs?: number | null;
  relayMs?: number | null;
  leftPct: number;
  widthPct: number;
  markers: WaterfallMarker[];
}

export interface ExecutionWaterfallModel {
  originMs: number;
  endMs: number;
  totalMs: number;
  admitMs: number;
  queueMs: number;
  execMs: number;
  handlerMs: number | null;
  relayMs: number | null;
  anyserveOverheadMs: number;
  overheadExact: boolean;
  ttfoMs: number | null;
  retries: number;
  spans: WaterfallSpan[];
}

function clampTrackRange(startMs: number, endMs: number, originMs: number, trackSpanMs: number) {
  const leftPct = Math.min(98.5, Math.max(0, ((startMs - originMs) / trackSpanMs) * 100));
  const widthPct = Math.min(100 - leftPct, Math.max(1.5, ((Math.max(startMs, endMs) - startMs) / trackSpanMs) * 100));
  return { leftPct, widthPct };
}

const attemptTone = (state: string): WaterfallSpan["tone"] =>
  state === "succeeded" || state === "failed" || state === "cancelled" || state === "restarted" ? state : "running";

export function buildExecutionWaterfall(detail: JobDetailResponse): ExecutionWaterfallModel | null {
  const { job, attempts, events } = detail;
  let originMs = Number.isFinite(job.created_at_ms) ? job.created_at_ms : Infinity;
  let rawEndMs = Number.isFinite(job.updated_at_ms) ? job.updated_at_ms : -Infinity;
  let firstOutput: (typeof events)[number] | undefined;
  let acceptedEvent: (typeof events)[number] | undefined;

  for (const e of events) {
    if (Number.isFinite(e.created_at_ms)) {
      if (e.created_at_ms < originMs) originMs = e.created_at_ms;
      if (e.created_at_ms > rawEndMs) rawEndMs = e.created_at_ms;
    }
    if (!firstOutput && e.kind === "output") firstOutput = e;
    if (!acceptedEvent && e.kind === "accepted") acceptedEvent = e;
  }
  for (const a of attempts) {
    if (Number.isFinite(a.created_at_ms) && a.created_at_ms < originMs) originMs = a.created_at_ms;
    const end = a.finished_at_ms ?? a.created_at_ms;
    if (Number.isFinite(end) && end > rawEndMs) rawEndMs = end;
  }
  if (!Number.isFinite(originMs)) return null;
  rawEndMs = Math.max(originMs, rawEndMs);

  const totalMs = Math.max(0, rawEndMs - originMs);
  const trackSpanMs = Math.max(1, totalMs);
  const ttfoMs = firstOutput ? Math.max(0, firstOutput.created_at_ms - originMs) : null;
  const retries = Math.max(0, attempts.length - 1);

  const pushSpan = (
    spans: WaterfallSpan[],
    id: string, kind: WaterfallSpan["kind"], label: string, tone: WaterfallSpan["tone"],
    startMs: number, endMs: number, durationMs: number,
    extra?: Partial<Pick<WaterfallSpan, "workerId" | "handlerMs" | "relayMs" | "markers">>,
  ) => {
    const { leftPct, widthPct } = clampTrackRange(startMs, endMs, originMs, trackSpanMs);
    spans.push({ id, kind, label, workerId: null, tone, startMs, endMs, durationMs, leftPct, widthPct, markers: [], ...extra });
  };

  const spans: WaterfallSpan[] = [];
  pushSpan(spans, "job", "job", `job · ${job.interface_name}`, job.state === "queued" ? "queue" : attemptTone(job.state), originMs, rawEndMs, totalMs);

  const acceptedAtMs = acceptedEvent ? Math.max(originMs, acceptedEvent.created_at_ms) : originMs;
  const admitMs = Math.max(0, acceptedAtMs - originMs);
  let queueMs = 0;
  let execMs = 0;
  let handlerSumMs = 0;
  let relaySumMs = 0;
  let measuredAttempts = 0;

  if (admitMs > 0) pushSpan(spans, "admit", "admit", "anyserve · admit", "overhead", originMs, acceptedAtMs, admitMs);

  if (attempts.length === 0) {
    queueMs = Math.max(0, rawEndMs - acceptedAtMs);
    pushSpan(spans, "queue-0", "queue_wait", "queue wait", "queue", acceptedAtMs, rawEndMs, queueMs);
  } else {
    const firstStart = Math.max(acceptedAtMs, attempts[0]!.created_at_ms);
    queueMs = Math.max(0, firstStart - acceptedAtMs);
    pushSpan(spans, "queue-0", "queue_wait", "queue wait", "queue", acceptedAtMs, firstStart, queueMs);

    // O(A + E) marker grouping by attempt_id (falling back to timestamp containment).
    const attemptIdxById = new Map<string, number>();
    const markersByAttempt: WaterfallMarker[][] = attempts.map((a, idx) => { attemptIdxById.set(a.attempt_id, idx); return []; });
    for (const ev of events) {
      if (ev.kind !== "output" && ev.kind !== "progress") continue;
      let idx = ev.attempt_id ? (attemptIdxById.get(ev.attempt_id) ?? -1) : -1;
      if (idx === -1) {
        for (let i = attempts.length - 1; i >= 0; i--) {
          const a = attempts[i]!;
          if (ev.created_at_ms >= a.created_at_ms && ev.created_at_ms <= (a.finished_at_ms ?? rawEndMs)) { idx = i; break; }
        }
      }
      if (idx !== -1) {
        markersByAttempt[idx]!.push({
          key: String(ev.sequence), kind: ev.kind, atMs: ev.created_at_ms, bytes: ev.payload_size_bytes,
          isTtfo: firstOutput != null && ev.sequence === firstOutput.sequence,
          leftPct: Math.min(99.5, Math.max(0.5, ((ev.created_at_ms - originMs) / trackSpanMs) * 100)),
        });
      }
    }

    for (let i = 0; i < attempts.length; i++) {
      const a = attempts[i]!;
      if (i > 0) {
        const prevEnd = attempts[i - 1]!.finished_at_ms ?? a.created_at_ms;
        if (a.created_at_ms > prevEnd) {
          const gapMs = a.created_at_ms - prevEnd;
          queueMs += gapMs;
          pushSpan(spans, `requeue-${i}`, "requeue_wait", `retry #${i} queue`, "queue", prevEnd, a.created_at_ms, gapMs);
        }
      }
      const aEnd = Math.max(a.created_at_ms, a.finished_at_ms ?? rawEndMs);
      const aDur = a.duration_ms ?? Math.max(0, aEnd - a.created_at_ms);
      execMs += aDur;
      let handlerMs: number | null = null;
      let relayMs: number | null = null;
      if (a.handler_duration_ms != null && Number.isFinite(a.handler_duration_ms)) {
        handlerMs = Math.min(aDur, Math.max(0, a.handler_duration_ms));
        relayMs = Math.max(0, aDur - handlerMs);
        handlerSumMs += handlerMs;
        relaySumMs += relayMs;
        measuredAttempts += 1;
      }
      pushSpan(spans, `attempt-${a.attempt_id}`, "attempt", `attempt #${i + 1}`, attemptTone(a.state), a.created_at_ms, aEnd, aDur, {
        workerId: a.worker_id || null, handlerMs, relayMs, markers: markersByAttempt[i]!,
      });
    }
  }

  const lastAttemptEnd = attempts.length > 0 ? (attempts[attempts.length - 1]!.finished_at_ms ?? rawEndMs) : rawEndMs;
  const overheadExact = attempts.length > 0 && measuredAttempts === attempts.length;
  return {
    originMs, endMs: rawEndMs, totalMs, admitMs, queueMs, execMs,
    handlerMs: overheadExact ? handlerSumMs : null,
    relayMs: overheadExact ? relaySumMs : null,
    anyserveOverheadMs: overheadExact ? Math.max(0, totalMs - handlerSumMs) : admitMs + queueMs + Math.max(0, rawEndMs - lastAttemptEnd),
    overheadExact, ttfoMs, retries, spans,
  };
}

export interface ParsedTransportInfo {
  requested: "webrtc" | "relay"; actual: "p2p" | "relay" | "pending";
  p2pBytes: number | null; relayedPayloadBytes: number | null; iceMs: number | null; fallbackReason: string | null;
}
export interface ParsedDirectTransfer { path: "direct" | "relay"; bytes: number | null; stream: boolean }

const parseNonNegativeInt = (raw?: string): number | null => {
  if (!raw) return null;
  const n = Number(raw);
  return Number.isFinite(n) && n >= 0 ? Math.round(n) : null;
};
const formatByteCount = (bytes: number) =>
  bytes < 1024 ? `${bytes} B` : bytes < 1024 * 1024 ? `${(bytes / 1024).toFixed(1)} KB` : `${(bytes / (1024 * 1024)).toFixed(2)} MB`;

export function parseJobTransport(detail: JobDetailResponse): ParsedTransportInfo | null {
  for (const out of detail.job.outputs) {
    const actual = out.metadata["anyserve.transport_actual"]?.trim();
    if (actual === "p2p" || actual === "relay") {
      return {
        requested: detail.job.metadata["anyserve.transport"] === "webrtc" ? "webrtc" : "relay",
        actual,
        p2pBytes: parseNonNegativeInt(out.metadata["anyserve.p2p_bytes"]),
        relayedPayloadBytes: parseNonNegativeInt(out.metadata["anyserve.relayed_payload_bytes"]),
        iceMs: parseNonNegativeInt(out.metadata["anyserve.ice_ms"]),
        fallbackReason: out.metadata["anyserve.fallback_reason"]?.trim() || null,
      };
    }
  }
  return detail.job.metadata["anyserve.transport"] === "webrtc"
    ? { requested: "webrtc", actual: "pending", p2pBytes: null, relayedPayloadBytes: null, iceMs: null, fallbackReason: null }
    : null;
}

export function parseDirectTransfer(detail: JobDetailResponse): ParsedDirectTransfer | null {
  for (const out of detail.job.outputs) {
    const path = out.metadata["anyserve.direct_path"]?.trim();
    if (path === "direct" || path === "relay") {
      return {
        path,
        bytes: parseNonNegativeInt(out.metadata["anyserve.direct_bytes"]),
        stream: out.metadata["anyserve.direct_stream"] === "1" || detail.job.metadata["anyserve.direct_stream"] === "1",
      };
    }
  }
  return null;
}

export const ExecutionWaterfall = memo(function ExecutionWaterfall({
  detail, onOpenWorker, onFilterTrace,
}: { detail: JobDetailResponse; onOpenWorker?: (workerId: string) => void; onFilterTrace?: (traceId: string) => void }) {
  const trace = useMemo(() => parseW3cTrace(detail.job.metadata), [detail.job.metadata]);
  const transport = useMemo(() => parseJobTransport(detail), [detail]);
  const directTransfer = useMemo(() => parseDirectTransfer(detail), [detail]);
  const model = useMemo(() => buildExecutionWaterfall(detail), [detail]);
  if (!trace && !model) return null;

  return (
    <div className="waterfall-block">
      {trace ? (
        <div className="trace-banner">
          <div className="trace-banner__row">
            {trace.traceparentValid && trace.traceId ? (
              <>
                <span className="trace-banner__label">Trace</span>
                {onFilterTrace ? (
                  <button type="button" className="entity-link mono trace-banner__id" title={`Filter jobs with trace ${trace.traceId}`} onClick={() => onFilterTrace(trace.traceId!)}>{trace.traceId}</button>
                ) : <span className="mono trace-banner__id" title={trace.traceId}>{trace.traceId}</span>}
                {trace.parentSpanId ? <span className="tag mono" title={`Parent span ${trace.parentSpanId}`}>span {trace.parentSpanId}</span> : null}
                <span className={`tag ${trace.sampled ? "tag--ok" : ""}`}>{trace.sampled ? "sampled" : "unsampled"}</span>
                <CopyButton text={trace.traceparent} label="traceparent" resetKey={`${detail.job.job_id}:tp`} />
              </>
            ) : null}
            {trace.requestId ? <span className="tag mono" title={`x-request-id: ${trace.requestId}`}>req {trace.requestId}</span> : null}
            {trace.tracestate ? <span className="tag mono" title={`tracestate: ${trace.tracestate}`}>tracestate</span> : null}
          </div>
        </div>
      ) : null}

      {model ? (
        <div className="waterfall">
          <div className="waterfall__summary">
            <span className="waterfall__metric">Total <strong>{formatDuration(model.totalMs)}</strong></span>
            <span
              className="waterfall__metric waterfall__metric--overhead"
              title={model.overheadExact
                ? `AnyServe added latency: admit ${formatDuration(model.admitMs)} · queue ${formatDuration(model.queueMs)} · relay & RTT ${formatDuration(model.relayMs ?? 0)}`
                : `AnyServe control-plane overhead: admit ${formatDuration(model.admitMs)} · queue ${formatDuration(model.queueMs)} (upgrade worker SDK to separate relay RTT from handler exec)`}
            >
              AnyServe <strong>+{formatDuration(model.anyserveOverheadMs)}</strong>
            </span>
            <span className="waterfall__metric">Queue <strong>{formatDuration(model.queueMs)}</strong></span>
            {model.handlerMs != null ? (
              <span className="waterfall__metric" title={`Worker handler execution across ${model.spans.filter((s) => s.kind === "attempt").length} attempt(s)`}>
                Handler <strong>{formatDuration(model.handlerMs)}</strong>
              </span>
            ) : (
              <span className="waterfall__metric">Exec <strong>{formatDuration(model.execMs)}</strong></span>
            )}
            {model.ttfoMs != null ? <span className="waterfall__metric">TTFO <strong>{formatDuration(model.ttfoMs)}</strong></span> : null}
            {model.retries > 0 ? <span className="waterfall__metric">Retries <strong>{formatNumber(model.retries)}</strong></span> : null}
            {transport?.actual === "p2p" ? (
              <span className="waterfall__metric waterfall__metric--p2p" title={`Worker-reported WebRTC P2P DataChannel transfer (${transport.p2pBytes != null ? formatByteCount(transport.p2pBytes) : "direct"}, ${transport.relayedPayloadBytes ?? 0} B payload relayed; worker-reported metadata, not server-audited${transport.iceMs != null ? `, ICE ${formatDuration(transport.iceMs)}` : ""})`}>
                Data plane <strong>WebRTC P2P</strong>
                {transport.p2pBytes != null ? ` · ${formatByteCount(transport.p2pBytes)} (worker-reported)` : ""}
                {transport.iceMs != null ? ` · ICE ${formatDuration(transport.iceMs)}` : ""}
              </span>
            ) : transport?.actual === "relay" && transport.fallbackReason ? (
              <span className="waterfall__metric waterfall__metric--warn" title={`WebRTC fell back to WebSocket relay (${transport.fallbackReason})`}>
                Data plane <strong>WS Relay</strong> (fallback: {transport.fallbackReason})
              </span>
            ) : transport?.actual === "pending" ? (
              <span className="waterfall__metric">Data plane <strong>WebRTC signaling…</strong></span>
            ) : null}
            {directTransfer ? (
              <span
                className={`waterfall__metric ${directTransfer.path === "direct" ? "waterfall__metric--p2p" : "waterfall__metric--warn"}`}
                title={`SDK-reported iroh ${directTransfer.stream ? "full-duplex P2P stream" : "direct data-plane transfer"} (${directTransfer.path}${directTransfer.bytes != null ? `, ${formatByteCount(directTransfer.bytes)}` : ""}; SDK-reported metadata, not server-audited)`}
              >
                Data plane <strong>{directTransfer.path === "direct" ? "iroh direct" : "iroh relay"}{directTransfer.stream ? " · stream" : ""}</strong>
                {directTransfer.bytes != null ? ` · ${formatByteCount(directTransfer.bytes)} (SDK-reported)` : " (SDK-reported)"}
              </span>
            ) : null}
          </div>

          <div className="waterfall__rows" role="list" aria-label="Execution waterfall">
            {model.spans.map((span) => {
              const splitAttempt = span.kind === "attempt" && span.handlerMs != null && span.relayMs != null && span.durationMs > 0;
              const relaySharePct = splitAttempt ? (span.relayMs! / span.durationMs) * 100 : 0;
              const trackTitle = splitAttempt
                ? `${span.label} · ${formatDuration(span.durationMs)} (handler ${formatDuration(span.handlerMs!)} · anyserve relay ${formatDuration(span.relayMs!)})`
                : `${span.label} · ${formatDuration(span.durationMs)} (${formatTimestamp(span.startMs)} → ${formatTimestamp(span.endMs)})`;
              return (
                <div key={span.id} className="waterfall__row" role="listitem">
                  <div className="waterfall__label">
                    <span className="waterfall__span-name" title={span.label}>{span.label}</span>
                    {span.workerId ? (onOpenWorker ? (
                      <button type="button" className="entity-link mono waterfall__worker" title={`Open worker ${span.workerId}`} onClick={() => onOpenWorker(span.workerId!)}>{span.workerId}</button>
                    ) : <span className="mono waterfall__worker">{span.workerId}</span>) : null}
                    {span.kind === "attempt" && span.handlerMs != null && span.relayMs != null ? (
                      <span className="mono waterfall__submeta" title={trackTitle}>handler {formatDuration(span.handlerMs)} · relay {formatDuration(span.relayMs)}</span>
                    ) : null}
                  </div>
                  <div className="waterfall__track" title={trackTitle}>
                    {splitAttempt ? (
                      <div className="waterfall__bar waterfall__bar--split" style={{ left: `${span.leftPct.toFixed(2)}%`, width: `${span.widthPct.toFixed(2)}%` }}>
                        {span.relayMs! > 0 ? <div className="waterfall__bar-seg waterfall__bar-seg--overhead" style={{ width: `${relaySharePct.toFixed(2)}%` }} /> : null}
                        {span.handlerMs! > 0 ? <div className={`waterfall__bar-seg waterfall__bar-seg--${span.tone}`} style={{ width: `${(100 - relaySharePct).toFixed(2)}%` }} /> : null}
                      </div>
                    ) : (
                      <div className={`waterfall__bar waterfall__bar--${span.tone}`} style={{ left: `${span.leftPct.toFixed(2)}%`, width: `${span.widthPct.toFixed(2)}%` }} />
                    )}
                    {span.markers.map((marker) => (
                      <span
                        key={marker.key}
                        className={`waterfall__marker waterfall__marker--${marker.kind}${marker.isTtfo ? " waterfall__marker--ttfo" : ""}`}
                        style={{ left: `${marker.leftPct.toFixed(2)}%` }}
                        title={`${marker.isTtfo ? "TTFO · " : ""}${marker.kind} at +${formatDuration(Math.max(0, marker.atMs - model.originMs))} (${formatNumber(marker.bytes)} B)`}
                      />
                    ))}
                  </div>
                  <div className="waterfall__dur num">{formatDuration(span.durationMs)}</div>
                </div>
              );
            })}
          </div>
        </div>
      ) : null}
    </div>
  );
});
