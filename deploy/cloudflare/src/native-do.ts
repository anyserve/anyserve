import { DurableObject } from "cloudflare:workers";
import type { Env } from "./env";
import { NativeEngine } from "./native/engine";
import type { NativeEnvConfig, NativeHost, NativeR2Bucket, NativeRuntimeOverrides, NativeWebSocket } from "./native/host";

export interface NativeWorkerEnv extends Env, NativeEnvConfig {}
const constructorRunsByDoId = new Map<string, number>();

function parseOverrides(raw?: string): NativeRuntimeOverrides | undefined {
  const t = raw?.trim();
  if (!t) return undefined;
  const parsed = JSON.parse(t) as unknown;
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error("ANYSERVE_RUNTIME_OVERRIDES_JSON must be a JSON object");
  return parsed as NativeRuntimeOverrides;
}

/** Cloudflare Workers Free native Durable Object control plane (Hibernatable WebSockets + DO SQLite + R2). */
export class AnyserveNativeDO extends DurableObject<NativeWorkerEnv> {
  private readonly engine: NativeEngine;

  constructor(ctx: DurableObjectState, env: NativeWorkerEnv) {
    super(ctx, env);
    const doId = ctx.id.toString();
    const host: NativeHost = {
      doId,
      storage: { sql: ctx.storage.sql, transactionSync: <T>(fn: () => T) => ctx.storage.transactionSync(fn) },
      r2: (env.ANYSERVE_R2 as unknown as NativeR2Bucket | undefined) ?? null,
      env,
      overrides: parseOverrides(env.ANYSERVE_RUNTIME_OVERRIDES_JSON),
      acceptWebSocket: (ws, tags) => ctx.acceptWebSocket(ws as unknown as WebSocket, tags),
      getWebSockets: (tag) => ctx.getWebSockets(tag) as unknown as NativeWebSocket[],
      createWebSocketPair: () => {
        const [client, server] = Object.values(new WebSocketPair()) as [WebSocket, WebSocket];
        return { client, server: server as unknown as NativeWebSocket, toUpgradeResponse: (headers) => new Response(null, { status: 101, headers, webSocket: client }) };
      },
      nowMs: () => Date.now(),
      setAlarm: (ms) => ctx.storage.setAlarm(ms),
      getAlarm: () => ctx.storage.getAlarm(),
      deleteAlarm: () => ctx.storage.deleteAlarm(),
      nextConstructorRun: () => { const n = (constructorRunsByDoId.get(doId) ?? 0) + 1; constructorRunsByDoId.set(doId, n); return n; },
    };
    this.engine = new NativeEngine(host);
  }

  override async fetch(req: Request): Promise<Response> {
    return await this.engine.fetch(req);
  }

  override async webSocketMessage(ws: WebSocket, msg: string | ArrayBuffer): Promise<void> {
    await this.engine.webSocketMessage(ws as unknown as NativeWebSocket, msg);
  }

  override async webSocketClose(ws: WebSocket, code: number, reason: string, wasClean: boolean): Promise<void> {
    await this.engine.webSocketClose(ws as unknown as NativeWebSocket, code, reason, wasClean);
  }

  override async webSocketError(ws: WebSocket, _err: unknown): Promise<void> {
    await this.engine.webSocketClose(ws as unknown as NativeWebSocket, 1006, "websocket error", false);
  }

  override async alarm(): Promise<void> {
    await this.engine.alarm();
  }
}
