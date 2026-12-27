// Zero-external-dependency Node 24 HTTP + RFC 6455 WebSocket Native Gateway.

import { createHash } from "node:crypto";
import { mkdirSync, readFileSync } from "node:fs";
import { STATUS_CODES, createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { registerHooks, stripTypeScriptTypes } from "node:module";
import type { Socket } from "node:net";
import { dirname } from "node:path";
import { DatabaseSync, type SQLInputValue, type StatementSync } from "node:sqlite";
import type { Duplex } from "node:stream";
import { fileURLToPath } from "node:url";

import type { NativeEngine } from "./native/engine";
import type { NativeDurableStorage, NativeEnvConfig, NativeHost, NativeR2Bucket, NativeR2ListResult, NativeR2ObjectBody, NativeR2Range, NativeRuntimeOverrides, NativeSqlCursor, NativeWebSocket, NativeWebSocketPairResult } from "./native/host";

const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const WS_MAX_MESSAGE_BYTES = 33_554_432;
const ATTACHMENT_LIMIT_BYTES = 256;
const SQL_MAX_QUERY_BYTES = 100 * 1024;
const SQL_MAX_BOUND_PARAMS = 100;
const SQL_MAX_VALUE_BYTES = 2 * 1024 * 1024;
const READY_STATE_OPEN = 1, READY_STATE_CLOSED = 3;
const OP_CONT = 0x0, OP_TEXT = 0x1, OP_BIN = 0x2, OP_CLOSE = 0x8, OP_PING = 0x9, OP_PONG = 0xa;
const utf8Enc = new TextEncoder(), utf8FatalDec = new TextDecoder("utf-8", { fatal: true });

let hooksInstalled = false;
function ensureNodeTsHooks(): void {
  if (hooksInstalled || "__vitest_worker__" in globalThis) { hooksInstalled = true; return; }
  hooksInstalled = true;
  registerHooks({
    resolve(spec, ctx, next) {
      if (spec === "cloudflare:workers") return { url: "data:text/javascript,export class DurableObject { constructor(ctx, env) { this.ctx = ctx; this.env = env; } }", shortCircuit: true };
      try { return next(spec, ctx); }
      catch (err) {
        if ((spec.startsWith("./") || spec.startsWith("../")) && !spec.endsWith(".ts") && !spec.endsWith(".js")) return next(`${spec}.ts`, ctx);
        throw err;
      }
    },
    load(url, ctx, next) {
      if (url.startsWith("file://") && url.endsWith(".ts")) return { format: "module", source: stripTypeScriptTypes(readFileSync(fileURLToPath(url), "utf8"), { mode: "transform", sourceUrl: url }), shortCircuit: true };
      return next(url, ctx);
    },
  });
}

// ---------- Node SQLite Storage Adapter ----------

interface CachedSql { stmt: StatementSync | null; isSelect: boolean; isReturning: boolean; isDdl: boolean; indexFactor: number }

export class NodeNativeSqliteStorage implements NativeDurableStorage {
  readonly db: DatabaseSync;
  private spSeq = 0;
  private readonly cache = new Map<string, CachedSql>();
  private readonly pageCountStmt: StatementSync;
  private readonly pageSizeStmt: StatementSync;
  totalRowsWritten = 0; totalRowsRead = 0;
  readonly sql: { exec: <T extends Record<string, unknown> = Record<string, unknown>>(q: string, ...b: unknown[]) => NativeSqlCursor<T>; readonly databaseSize: number };

  constructor(db: DatabaseSync) {
    this.db = db;
    this.pageCountStmt = db.prepare("PRAGMA page_count");
    this.pageSizeStmt = db.prepare("PRAGMA page_size");
    const self = this;
    this.sql = {
      exec: <T extends Record<string, unknown> = Record<string, unknown>>(q: string, ...b: unknown[]) => self.execInternal<T>(q, b),
      get databaseSize(): number {
        return Number((self.pageCountStmt.get() as { page_count?: number } | undefined)?.page_count ?? 0) *
          Number((self.pageSizeStmt.get() as { page_size?: number } | undefined)?.page_size ?? 4096);
      },
    };
  }

  private prep(query: string): CachedSql {
    const hit = this.cache.get(query);
    if (hit) return hit;
    if (Buffer.byteLength(query, "utf8") > SQL_MAX_QUERY_BYTES) throw new Error(`Cloudflare DO SQLite limit exceeded: SQL bytes (max ${SQL_MAX_QUERY_BYTES})`);
    const t = query.trim(), u = t.toUpperCase();
    const isSelect = u.startsWith("SELECT") || u.startsWith("PRAGMA");
    const isReturning = !isSelect && /\bRETURNING\b/i.test(t);
    const isDdl = !isSelect && (u.startsWith("CREATE ") || u.startsWith("DROP ") || u.startsWith("ALTER "));
    let indexFactor = 0;
    if (!isSelect && !isDdl && /\bnative_jobs\b/i.test(t)) {
      if (u.startsWith("INSERT") || u.startsWith("DELETE")) indexFactor = 2;
      else if (u.startsWith("UPDATE")) {
        if (/\bstate\s*=/i.test(t) || /\bupdated_at_ms\s*=/i.test(t)) indexFactor++;
        if (/\bwinning_lease_id\s*=/i.test(t)) indexFactor++;
      }
    }
    const entry: CachedSql = { stmt: isDdl ? null : this.db.prepare(query), isSelect, isReturning, isDdl, indexFactor };
    if (!isDdl && this.cache.size < 256) this.cache.set(query, entry);
    return entry;
  }

  private execInternal<T extends Record<string, unknown>>(query: string, bindings: unknown[]): NativeSqlCursor<T> {
    if (bindings.length > SQL_MAX_BOUND_PARAMS) throw new Error(`Cloudflare DO SQLite limit exceeded: ${bindings.length} bound parameters (max ${SQL_MAX_BOUND_PARAMS})`);
    const meta = this.prep(query);
    if (meta.isDdl) { this.cache.clear(); this.db.exec(query); this.totalRowsWritten++; return { toArray: () => [], rowsRead: 0, rowsWritten: 1 }; }
    const norm: SQLInputValue[] = bindings.map((b) => {
      if (b === undefined || b === null) return null;
      if (typeof b === "number" || typeof b === "bigint") return b;
      if (typeof b === "string") {
        if (b.length > SQL_MAX_VALUE_BYTES / 3 && Buffer.byteLength(b, "utf8") > SQL_MAX_VALUE_BYTES) throw new Error("SQLite TEXT binding exceeds 2 MiB DO row limit");
        return b;
      }
      const view = b instanceof Uint8Array ? b : b instanceof ArrayBuffer ? new Uint8Array(b) : ArrayBuffer.isView(b) ? new Uint8Array(b.buffer, b.byteOffset, b.byteLength) : null;
      if (!view) throw new TypeError(`Unsupported SQL binding type: ${typeof b}`);
      if (view.byteLength > SQL_MAX_VALUE_BYTES) throw new Error(`SQLite BLOB binding exceeds 2 MiB DO row limit (${view.byteLength} bytes)`);
      return view;
    });
    const stmt = meta.stmt!;
    let rows: T[] = [], changes = 0;
    if (meta.isSelect) rows = stmt.all(...norm) as T[];
    else if (meta.isReturning) { rows = stmt.all(...norm) as T[]; changes = rows.length; }
    else changes = Number(stmt.run(...norm).changes ?? 0);
    const rw = meta.isSelect ? 0 : changes * (1 + meta.indexFactor), rr = meta.isSelect ? Math.max(1, rows.length) : changes;
    this.totalRowsWritten += rw; this.totalRowsRead += rr;
    return { toArray: () => rows, rowsRead: rr, rowsWritten: rw, [Symbol.iterator]: () => rows[Symbol.iterator]() };
  }

  transactionSync<T>(fn: () => T): T {
    const sp = `sp_${++this.spSeq}`, saved = this.totalRowsWritten;
    this.db.exec(`SAVEPOINT ${sp}`);
    try {
      const res = fn();
      if (res != null && (typeof res === "object" || typeof res === "function") && typeof (res as { then?: unknown }).then === "function") throw new Error("transactionSync callback returned a Promise/thenable; async inside transactionSync is forbidden");
      this.db.exec(`RELEASE SAVEPOINT ${sp}`);
      return res;
    } catch (err) {
      try { this.db.exec(`ROLLBACK TO SAVEPOINT ${sp}`); this.db.exec(`RELEASE SAVEPOINT ${sp}`); } catch { /* ignore */ }
      this.totalRowsWritten = saved; throw err;
    }
  }
}

// ---------- In-Memory R2 Bucket ----------

export class InMemoryNativeR2Bucket implements NativeR2Bucket {
  readonly objects = new Map<string, { bytes: Uint8Array; uploadedAtMs: number }>();
  private readonly nowFn: () => number;
  putCount = 0; getCount = 0; rangeGetCount = 0; deleteCount = 0; listCount = 0;
  constructor(nowFn: () => number) { this.nowFn = nowFn; }
  get size(): number { return this.objects.size; }

  async put(key: string, value: ReadableStream | ArrayBuffer | ArrayBufferView | string | Blob | null): Promise<unknown> {
    let bytes: Uint8Array;
    if (value === null) bytes = new Uint8Array(0);
    else if (value instanceof Uint8Array) bytes = new Uint8Array(value);
    else if (value instanceof ArrayBuffer) bytes = new Uint8Array(value.slice(0));
    else if (ArrayBuffer.isView(value)) bytes = new Uint8Array(value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength));
    else if (typeof value === "string") bytes = utf8Enc.encode(value);
    else if (value instanceof Blob) bytes = new Uint8Array(await value.arrayBuffer());
    else bytes = new Uint8Array(await new Response(value).arrayBuffer());
    this.putCount++; this.objects.set(key, { bytes, uploadedAtMs: this.nowFn() });
    return { key, size: bytes.byteLength };
  }

  async get(key: string, opts?: { range?: NativeR2Range }): Promise<NativeR2ObjectBody | null> {
    this.getCount++;
    const e = this.objects.get(key);
    if (!e) return null;
    let sl = e.bytes;
    if (opts?.range) {
      this.rangeGetCount++;
      const off = Math.max(0, opts.range.offset ?? 0);
      const end = opts.range.length !== undefined ? Math.min(e.bytes.byteLength, off + Math.max(0, opts.range.length)) : e.bytes.byteLength;
      sl = e.bytes.subarray(off, end);
    }
    const copy = new Uint8Array(sl);
    return { arrayBuffer: async () => copy.buffer };
  }

  async delete(keys: string | string[]): Promise<void> {
    this.deleteCount++;
    for (const k of Array.isArray(keys) ? keys : [keys]) this.objects.delete(k);
  }

  async list(opts?: { prefix?: string; cursor?: string; limit?: number }): Promise<NativeR2ListResult> {
    this.listCount++;
    const pre = opts?.prefix ?? "", after = opts?.cursor, lim = opts?.limit ?? 1000;
    const sorted = [...this.objects.keys()].filter((k) => k.startsWith(pre) && (after === undefined || k > after)).sort();
    const page = sorted.slice(0, lim), truncated = page.length < sorted.length;
    return {
      objects: page.map((k) => { const o = this.objects.get(k)!; return { key: k, size: o.bytes.byteLength, uploaded: new Date(o.uploadedAtMs) }; }),
      truncated, cursor: truncated && page.length ? page[page.length - 1] : undefined,
    };
  }
}

// ---------- RFC 6455 Helpers & NodeServerWebSocket ----------

function unmaskInPlace(payload: Buffer, mask: Buffer): void {
  const m0 = mask[0]!, m1 = mask[1]!, m2 = mask[2]!, m3 = mask[3]!;
  if ((m0 | m1 | m2 | m3) === 0) return;
  for (let i = 0; i < payload.length; i++) payload[i] = payload[i]! ^ mask[i & 3]!;
}

function encodeWsHeader(opcode: number, len: number): Buffer {
  const b0 = 0x80 | (opcode & 0x0f);
  if (len < 126) return Buffer.from([b0, len]);
  if (len <= 0xffff) { const h = Buffer.allocUnsafe(4); h[0] = b0; h[1] = 126; h.writeUInt16BE(len, 2); return h; }
  const h = Buffer.allocUnsafe(10); h[0] = b0; h[1] = 127; h.writeUInt32BE(Math.floor(len / 4_294_967_296), 2); h.writeUInt32BE(len >>> 0, 6); return h;
}

const encodeWsCtrl = (op: number, body?: Uint8Array) => {
  const b = body ?? new Uint8Array(0), hdr = encodeWsHeader(op, b.byteLength);
  return b.byteLength ? Buffer.concat([hdr, Buffer.from(b.buffer, b.byteOffset, b.byteLength)]) : hdr;
};

function encodeCloseFrame(code?: number, reason?: string): Buffer {
  if (code === undefined) return encodeWsCtrl(OP_CLOSE);
  const rb = reason ? utf8Enc.encode(reason).subarray(0, 123) : new Uint8Array(0);
  const p = new Uint8Array(2 + rb.byteLength);
  p[0] = (code >>> 8) & 0xff; p[1] = code & 0xff; p.set(rb, 2);
  return encodeWsCtrl(OP_CLOSE, p);
}

const isValidCloseCode = (c: number) => c >= 1000 && c < 5000 && c !== 1004 && c !== 1005 && c !== 1006 && c !== 1015 && !(c >= 1016 && c < 3000);

class GatewayUpgradeResponse extends Response {
  readonly serverWebSocket: NodeServerWebSocket;
  readonly extraHeaders: Headers;
  constructor(ws: NodeServerWebSocket, headers?: HeadersInit) { super(null, { status: 200, headers }); this.serverWebSocket = ws; this.extraHeaders = new Headers(headers); }
  override get status(): number { return 101; }
}

class ChunkAccumulator {
  private chunks: Buffer[] = []; private total = 0;
  get length() { return this.total; }
  push(c: Buffer) { if (c.length) { this.chunks.push(c); this.total += c.length; } }
  peek(n: number): Buffer | null {
    if (this.total < n) return null;
    if (this.chunks[0]!.length >= n) return this.chunks[0]!;
    const out = Buffer.allocUnsafe(n);
    let cp = 0;
    for (const c of this.chunks) { const take = Math.min(c.length, n - cp); c.copy(out, cp, 0, take); cp += take; if (cp >= n) break; }
    return out;
  }
  consume(n: number): Buffer {
    if (!n) return Buffer.alloc(0);
    const f = this.chunks[0]!;
    if (f.length === n) { this.chunks.shift(); this.total -= n; return f; }
    if (f.length > n) { const s = f.subarray(0, n); this.chunks[0] = f.subarray(n); this.total -= n; return s; }
    const out = Buffer.allocUnsafe(n);
    let cp = 0;
    while (cp < n) {
      const h = this.chunks[0]!, need = n - cp;
      if (h.length <= need) { h.copy(out, cp); cp += h.length; this.chunks.shift(); }
      else { h.copy(out, cp, 0, need); this.chunks[0] = h.subarray(need); cp += need; }
    }
    this.total -= n; return out;
  }
  clear() { this.chunks = []; this.total = 0; }
}

export class NodeServerWebSocket implements NativeWebSocket {
  readyState = READY_STATE_OPEN; acceptedTags: string[] = [];
  private socket: Duplex | null = null;
  private attJson: string | null = null;
  private pendingBytes = 0;
  private preWrites: Array<{ hdr: Buffer; payload: Uint8Array; close?: boolean }> = [];
  private readonly rx = new ChunkAccumulator();
  private fragOp: number | null = null; private fragChunks: Buffer[] = []; private fragLen = 0;
  private closeSent = false; private peerClosed = false; private closeDelivered = false; private discarding = false;
  private destroyTimer: ReturnType<typeof setTimeout> | null = null;
  private readonly inbound: Array<{ type: "message"; data: Uint8Array | string } | { type: "close"; code: number; reason: string; wasClean: boolean }> = [];
  private readonly controller: NativeGatewayController;
  private pumping = false;

  constructor(controller: NativeGatewayController) { this.controller = controller; }
  get bufferedAmount() { return Math.max(this.pendingBytes, this.socket?.writableLength ?? 0); }

  serializeAttachment(att: unknown): void {
    const j = JSON.stringify(att), bl = Buffer.byteLength(j, "utf8");
    if (bl > ATTACHMENT_LIMIT_BYTES) throw new Error(`WebSocket attachment exceeds ${ATTACHMENT_LIMIT_BYTES} bytes (${bl} bytes)`);
    this.attJson = j;
  }
  deserializeAttachment(): unknown { return this.attJson === null ? null : JSON.parse(this.attJson); }

  send(msg: ArrayBuffer | ArrayBufferView | string): void {
    if (this.readyState !== READY_STATE_OPEN || this.closeSent) throw new Error("WebSocket is not open");
    const op = typeof msg === "string" ? OP_TEXT : OP_BIN;
    const payload = typeof msg === "string" ? utf8Enc.encode(msg) : msg instanceof Uint8Array ? msg : msg instanceof ArrayBuffer ? new Uint8Array(msg) : new Uint8Array(msg.buffer, msg.byteOffset, msg.byteLength);
    const hdr = encodeWsHeader(op, payload.byteLength);
    if (!this.socket) { this.pendingBytes += hdr.length + payload.byteLength; this.preWrites.push({ hdr, payload: new Uint8Array(payload) }); return; }
    this.writeFrame(hdr, payload);
  }

  close(code?: number, reason?: string): void {
    if (code === 1005 || code === 1006) throw new Error(`Application must never pass reserved close code ${code}`);
    if (this.readyState === READY_STATE_CLOSED) return;
    this.readyState = READY_STATE_CLOSED;
    if (this.closeSent) return;
    this.closeSent = true;
    const buf = encodeCloseFrame(code, reason);
    if (!this.socket) { this.preWrites.push({ hdr: buf, payload: new Uint8Array(0), close: true }); return; }
    this.endGracefully(buf);
  }

  attachTcpSocket(socket: Duplex, initial: Buffer[]): void {
    this.socket = socket;
    (socket as Socket).setNoDelay?.(true);
    socket.on("drain", () => this.controller.notifySocketDrain(this));
    socket.on("data", (c: Buffer) => { if (!this.discarding) { this.rx.push(c); this.parseFrames(); } });
    socket.on("end", () => {
      if (!this.peerClosed && !this.closeDelivered) {
        if (!this.closeSent) this.readyState = READY_STATE_CLOSED;
        this.enqueue({ type: "close", code: this.closeSent ? 1000 : 1006, reason: this.closeSent ? "" : "abnormal closure", wasClean: this.closeSent });
      }
    });
    socket.on("close", () => {
      this.clearTimer(); this.pendingBytes = 0; this.readyState = READY_STATE_CLOSED;
      if (!this.closeDelivered) { const clean = this.peerClosed || this.closeSent; this.enqueue({ type: "close", code: clean ? 1000 : 1006, reason: clean ? "" : "abnormal closure", wasClean: clean }); }
      this.controller.notifySocketDrain(this);
    });
    socket.on("error", () => { this.pendingBytes = 0; this.readyState = READY_STATE_CLOSED; if (!this.closeDelivered) this.enqueue({ type: "close", code: 1006, reason: "socket error", wasClean: false }); });

    const pre = this.preWrites; this.preWrites = []; this.pendingBytes = 0;
    for (const it of pre) { if (it.close) this.endGracefully(it.hdr); else this.writeFrame(it.hdr, it.payload); }
    for (const c of initial) if (c.length && !this.discarding) this.rx.push(c);
    if (this.rx.length && !this.discarding) this.parseFrames();
  }

  forceDestroyTcp() { this.clearTimer(); if (this.socket && !this.socket.destroyed) this.socket.destroy(); }
  private clearTimer() { if (this.destroyTimer) { clearTimeout(this.destroyTimer); this.destroyTimer = null; } }

  private writeFrame(hdr: Buffer, payload: Uint8Array): void {
    const s = this.socket;
    if (!s || s.destroyed || !s.writable) return;
    const total = hdr.length + payload.byteLength;
    this.pendingBytes += total;
    const done = () => { this.pendingBytes = Math.max(0, this.pendingBytes - total); this.controller.notifySocketDrain(this); };
    s.cork();
    if (!payload.byteLength) s.write(hdr, done);
    else { s.write(hdr); s.write(Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength), done); }
    s.uncork();
  }

  private endGracefully(closeFrame: Buffer): void {
    const s = this.socket;
    if (!s || s.destroyed) return;
    if (s.writable) s.end(closeFrame);
    s.once("finish", () => { this.clearTimer(); this.destroyTimer = setTimeout(() => { if (this.socket && !this.socket.destroyed) this.socket.destroy(); }, 2_000); this.destroyTimer.unref(); });
  }

  private failProtocol(code: number, reason: string, notify = code): void {
    this.discarding = true; this.rx.clear(); this.fragChunks = []; this.fragLen = 0; this.fragOp = null; this.readyState = READY_STATE_CLOSED;
    if (!this.closeSent) {
      this.closeSent = true;
      if (this.socket && !this.socket.destroyed && this.socket.writable) {
        this.socket.end(encodeCloseFrame(code, reason));
        this.clearTimer();
        this.destroyTimer = setTimeout(() => { if (this.socket && !this.socket.destroyed) this.socket.destroy(); }, 250);
        this.destroyTimer.unref();
      }
    }
    if (!this.closeDelivered) this.enqueue({ type: "close", code: notify, reason, wasClean: false });
  }

  private parseFrames(): void {
    while (!this.discarding && this.rx.length >= 2) {
      const h2 = this.rx.peek(2)!, b0 = h2[0]!, b1 = h2[1]!;
      const fin = (b0 & 0x80) !== 0, op = b0 & 0x0f, masked = (b1 & 0x80) !== 0, len7 = b1 & 0x7f;
      if ((b0 & 0x70) !== 0) { this.failProtocol(1002, "Unexpected RSV bits"); return; }
      if (!masked) { this.failProtocol(1002, "Client frames must be masked"); return; }
      const isCtrl = (op & 0x08) !== 0;
      if (isCtrl && (!fin || len7 > 125)) { this.failProtocol(1002, "Invalid WebSocket control frame"); return; }

      let hdrLen = 2, payLen = len7;
      if (len7 === 126) { const h4 = this.rx.peek(4); if (!h4) return; hdrLen = 4; payLen = h4.readUInt16BE(2); }
      else if (len7 === 127) {
        const h10 = this.rx.peek(10); if (!h10) return; hdrLen = 10;
        const hi = h10.readUInt32BE(2), lo = h10.readUInt32BE(6);
        if ((hi & 0x8000_0000) !== 0) { this.failProtocol(1002, "Invalid 64-bit WebSocket length"); return; }
        payLen = hi * 4_294_967_296 + lo;
      }
      if (!isCtrl && (op === OP_CONT ? this.fragLen : 0) + payLen > WS_MAX_MESSAGE_BYTES) { this.failProtocol(1009, "Message too big", 1009); return; }
      if (this.rx.length < hdrLen + 4 + payLen) return;

      this.rx.consume(hdrLen);
      const mask = this.rx.consume(4), pay = this.rx.consume(payLen);
      unmaskInPlace(pay, mask);

      if (op === OP_PING) { if (!this.closeSent && this.socket && !this.socket.destroyed && this.socket.writable) this.socket.write(encodeWsCtrl(OP_PONG, pay)); continue; }
      if (op === OP_PONG) continue;
      if (op === OP_CLOSE) {
        this.peerClosed = true;
        if (pay.length === 1) { this.failProtocol(1002, "Invalid 1-byte close payload", 1002); return; }
        let code = 1005, reason = "";
        if (pay.length >= 2) {
          code = pay.readUInt16BE(0);
          if (!isValidCloseCode(code)) { this.failProtocol(1002, "Invalid close code", 1002); return; }
          if (pay.length > 2) { try { reason = utf8FatalDec.decode(pay.subarray(2)); } catch { this.failProtocol(1007, "Invalid UTF-8 in close reason", 1007); return; } }
        }
        this.readyState = READY_STATE_CLOSED;
        if (!this.closeSent) { this.closeSent = true; this.endGracefully(code === 1005 ? encodeCloseFrame() : encodeCloseFrame(code)); }
        this.discarding = true; this.rx.clear();
        this.enqueue({ type: "close", code, reason, wasClean: true });
        return;
      }
      if (op === OP_BIN || op === OP_TEXT) {
        if (this.fragOp !== null) { this.failProtocol(1002, "Expected continuation frame"); return; }
        if (fin) this.deliver(op, pay); else { this.fragOp = op; this.fragChunks = [Buffer.from(pay)]; this.fragLen = pay.length; }
      } else if (op === OP_CONT) {
        if (this.fragOp === null) { this.failProtocol(1002, "Unexpected continuation frame"); return; }
        this.fragChunks.push(Buffer.from(pay)); this.fragLen += pay.length;
        if (fin) { const o = this.fragOp, buf = Buffer.concat(this.fragChunks, this.fragLen); this.fragOp = null; this.fragChunks = []; this.fragLen = 0; this.deliver(o, buf); }
      } else { this.failProtocol(1002, `Unsupported opcode ${op}`); return; }
    }
  }

  private deliver(op: number, buf: Buffer): void {
    if (op === OP_TEXT) { try { this.enqueue({ type: "message", data: utf8FatalDec.decode(buf) }); } catch { this.failProtocol(1007, "Invalid UTF-8 text frame", 1007); } }
    else { const c = new Uint8Array(buf.length); c.set(buf); this.enqueue({ type: "message", data: c }); }
  }

  private enqueue(item: { type: "message"; data: Uint8Array | string } | { type: "close"; code: number; reason: string; wasClean: boolean }) {
    if (item.type === "close") { if (this.closeDelivered) return; this.closeDelivered = true; }
    this.inbound.push(item);
    if (!this.pumping) void this.pump();
  }

  private async pump() {
    if (this.pumping) return; this.pumping = true;
    try {
      while (this.inbound.length) {
        const it = this.inbound.shift()!;
        if (it.type === "message") await this.controller.dispatchWsMessage(this, it.data);
        else await this.controller.dispatchWsClose(this, it.code, it.reason, it.wasClean);
      }
    } finally { this.pumping = false; }
  }
}

// ---------- Gateway Controller & Public Server ----------

class NativeGatewayController {
  private clockOffsetMs = 0; private scheduledAlarmMs: number | null = null;
  private alarmTimer: ReturnType<typeof setTimeout> | null = null; private ctorCount = 0;
  private readonly sockets = new Set<NodeServerWebSocket>();
  private readonly active = new Set<Promise<unknown>>();
  private hibChain: Promise<unknown> = Promise.resolve();
  private stopped = false;
  private readonly p: { doId: string; storage: NodeNativeSqliteStorage; r2: InMemoryNativeR2Bucket; env: NativeEnvConfig; overrides: NativeRuntimeOverrides; EngineClass: typeof NativeEngine };
  engine: NativeEngine;

  constructor(p: { doId: string; storage: NodeNativeSqliteStorage; r2: InMemoryNativeR2Bucket; env: NativeEnvConfig; overrides: NativeRuntimeOverrides; EngineClass: typeof NativeEngine }) {
    this.p = p;
    this.engine = this.instantiate();
  }

  nowMs = () => Date.now() + this.clockOffsetMs;
  get openWebSocketCount() { for (const ws of this.sockets) if (ws.readyState === READY_STATE_CLOSED) this.sockets.delete(ws); return this.sockets.size; }

  private instantiate(): NativeEngine {
    const host: NativeHost = {
      doId: this.p.doId, storage: this.p.storage, r2: this.p.r2, env: this.p.env, overrides: this.p.overrides,
      acceptWebSocket: (ws, tags) => { const n = ws as NodeServerWebSocket; n.acceptedTags = tags ? [...tags] : []; this.sockets.add(n); },
      getWebSockets: (tag) => [...this.sockets].filter((ws) => ws.readyState === READY_STATE_OPEN && (tag === undefined || ws.acceptedTags.includes(tag))),
      createWebSocketPair: () => { const s = new NodeServerWebSocket(this); return { client: s, server: s, toUpgradeResponse: (h) => new GatewayUpgradeResponse(s, h) }; },
      nowMs: this.nowMs,
      setAlarm: async (ms) => { this.scheduledAlarmMs = ms; this.armTimer(); },
      getAlarm: async () => this.scheduledAlarmMs,
      deleteAlarm: async () => { this.scheduledAlarmMs = null; this.clearTimer(); },
      nextConstructorRun: () => ++this.ctorCount,
    };
    return new this.p.EngineClass(host);
  }

  private clearTimer() { if (this.alarmTimer) { clearTimeout(this.alarmTimer); this.alarmTimer = null; } }
  private armTimer() {
    this.clearTimer();
    if (this.stopped || this.scheduledAlarmMs === null) return;
    this.alarmTimer = setTimeout(() => { this.alarmTimer = null; void this.fireTimer(); }, Math.max(0, this.scheduledAlarmMs - this.nowMs()));
    this.alarmTimer.unref();
  }
  private async track<T>(fn: () => Promise<T>): Promise<T> {
    await this.hibChain;
    const pr = fn(); this.active.add(pr);
    try { return await pr; } finally { this.active.delete(pr); }
  }
  private async fireTimer() {
    if (this.stopped || this.scheduledAlarmMs === null) return;
    if (this.scheduledAlarmMs > this.nowMs()) { this.armTimer(); return; }
    this.scheduledAlarmMs = null;
    await this.track(() => this.engine.alarm());
  }

  fetch = (req: Request) => this.track(() => this.engine.fetch(req));
  dispatchWsMessage = (ws: NodeServerWebSocket, data: Uint8Array | string) => this.stopped ? Promise.resolve() : this.track(() => (this.stopped ? Promise.resolve() : this.engine.webSocketMessage(ws, data)));
  dispatchWsClose = (ws: NodeServerWebSocket, code: number, reason: string, clean: boolean) => { this.sockets.delete(ws); return this.stopped ? Promise.resolve() : this.track(() => (this.stopped ? Promise.resolve() : this.engine.webSocketClose(ws, code, reason, clean))); };
  notifySocketDrain = (ws: NodeServerWebSocket) => { if (!this.stopped) this.engine.onSocketBufferDrain(ws); };

  async simulateHibernation() {
    const run = this.hibChain.then(async () => {
      while (this.active.size) await Promise.allSettled([...this.active]);
      const prev = this.engine.bootId;
      this.engine.dispose(); this.engine = this.instantiate(); this.armTimer();
      return { prev_boot_id: prev, boot_id: this.engine.bootId, constructor_runs: this.engine.constructorRuns, open_websockets: this.openWebSocketCount };
    });
    this.hibChain = run.catch(() => {});
    return await run;
  }

  async advanceClockAndFireAlarms(deltaMs: number) {
    const target = this.nowMs() + Math.max(0, Math.trunc(deltaMs));
    let fired = 0;
    while (this.scheduledAlarmMs !== null && this.scheduledAlarmMs <= target && fired < 100) {
      if (this.scheduledAlarmMs > this.nowMs()) this.clockOffsetMs += this.scheduledAlarmMs - this.nowMs();
      this.scheduledAlarmMs = null; this.clearTimer(); fired++;
      await this.track(() => this.engine.alarm());
    }
    if (target > this.nowMs()) this.clockOffsetMs += target - this.nowMs();
    this.armTimer();
    return { now_ms: this.nowMs(), alarms_fired: fired, boot_id: this.engine.bootId, constructor_runs: this.engine.constructorRuns };
  }

  async stop() {
    this.stopped = true; this.clearTimer(); this.engine.dispose();
    for (const ws of this.sockets) ws.forceDestroyTcp();
    this.sockets.clear();
    while (this.active.size) await Promise.allSettled([...this.active]);
  }
}

export interface NodeNativeGatewayOptions { dbPath?: string; doId?: string; host?: string; port?: number; env?: NativeEnvConfig; overrides?: NativeRuntimeOverrides; enableTestHooks?: boolean }
export interface NodeNativeGatewayHandle {
  server: Server; httpUrl: string; wsUrl: string; port: number; db: DatabaseSync;
  storage: NodeNativeSqliteStorage; r2: InMemoryNativeR2Bucket;
  simulateHibernation: () => Promise<{ prev_boot_id: string; boot_id: string; constructor_runs: number; open_websockets: number }>;
  advanceClock: (deltaMs: number) => Promise<{ now_ms: number; alarms_fired: number; boot_id: string; constructor_runs: number }>;
  getBootStats: () => { boot_id: string; constructor_runs: number; open_websockets: number };
  close: () => Promise<void>;
}

async function readBody(req: IncomingMessage): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const c of req) chunks.push(typeof c === "string" ? Buffer.from(c) : c);
  return Buffer.concat(chunks);
}
function webHeaders(req: IncomingMessage): Headers {
  const h = new Headers();
  for (const [k, v] of Object.entries(req.headers)) if (typeof v === "string") h.set(k, v); else if (Array.isArray(v)) h.set(k, v.join(", "));
  return h;
}
async function writeRawHttp(socket: Duplex, res: Response): Promise<void> {
  const body = Buffer.from(await res.arrayBuffer());
  const lines = [`HTTP/1.1 ${res.status} ${STATUS_CODES[res.status] ?? "Error"}`, "Connection: close", `Content-Length: ${body.length}`];
  res.headers.forEach((v, k) => { if (!["connection", "content-length", "transfer-encoding"].includes(k.toLowerCase())) lines.push(`${k}: ${v}`); });
  const head = Buffer.from(`${lines.join("\r\n")}\r\n\r\n`, "utf8");
  if (!socket.destroyed && socket.writable) socket.end(body.length ? Buffer.concat([head, body]) : head);
}
const writeBadReq = (s: Duplex, msg: string) => {
  const b = Buffer.from(msg, "utf8");
  if (!s.destroyed && s.writable) s.end(Buffer.concat([Buffer.from(`HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: ${b.length}\r\n\r\n`, "utf8"), b]));
};

export async function startNodeNativeGatewayServer(opts: NodeNativeGatewayOptions = {}): Promise<NodeNativeGatewayHandle> {
  ensureNodeTsHooks();
  const { NativeEngine: EngineClass } = await import("./native/engine");
  const dbPath = opts.dbPath ?? ":memory:";
  if (dbPath !== ":memory:") mkdirSync(dirname(dbPath), { recursive: true });
  const db = new DatabaseSync(dbPath), storage = new NodeNativeSqliteStorage(db);
  let ctrlRef: NativeGatewayController | null = null;
  const r2 = new InMemoryNativeR2Bucket(() => (ctrlRef ? ctrlRef.nowMs() : Date.now()));
  const env: NativeEnvConfig = {
    ANYSERVE_CLIENT_TOKENS: process.env.ANYSERVE_CLIENT_TOKENS, ANYSERVE_WORKER_TOKENS: process.env.ANYSERVE_WORKER_TOKENS,
    ANYSERVE_SCOPED_TOKENS: process.env.ANYSERVE_SCOPED_TOKENS, ANYSERVE_TOKEN_SIGNING_KEY: process.env.ANYSERVE_TOKEN_SIGNING_KEY,
    ANYSERVE_AUTH_REVOCATION_URL: process.env.ANYSERVE_AUTH_REVOCATION_URL, ANYSERVE_AUTH_REVOCATION_POLL_INTERVAL_MS: process.env.ANYSERVE_AUTH_REVOCATION_POLL_INTERVAL_MS,
    ANYSERVE_CONSOLE_AUTH_PORTAL_URL: process.env.ANYSERVE_CONSOLE_AUTH_PORTAL_URL, ANYSERVE_MEMORY_LIMIT_MB: process.env.ANYSERVE_MEMORY_LIMIT_MB,
    ANYSERVE_PUBLIC_ENDPOINT: process.env.ANYSERVE_PUBLIC_ENDPOINT, ANYSERVE_CONSOLE_POLL_MS: process.env.ANYSERVE_CONSOLE_POLL_MS,
    ANYSERVE_ALLOWED_ORIGINS: process.env.ANYSERVE_ALLOWED_ORIGINS, ...(opts.env ?? {}),
  };
  const envOv = process.env.ANYSERVE_RUNTIME_OVERRIDES_JSON ? (JSON.parse(process.env.ANYSERVE_RUNTIME_OVERRIDES_JSON) as NativeRuntimeOverrides) : {};
  const controller = new NativeGatewayController({ doId: opts.doId ?? process.env.ANYSERVE_DO_ID ?? "singleton-leader", storage, r2, env, overrides: { ...envOv, ...(opts.overrides ?? {}) }, EngineClass });
  ctrlRef = controller;

  const hooks = opts.enableTestHooks ?? (process.env.ANYSERVE_TEST_HOOKS === "1" || process.env.ANYSERVE_TEST_HOOKS === "true");
  const host = opts.host ?? "127.0.0.1";
  let port = opts.port ?? 0;
  const httpSockets = new Set<Socket>();

  const server = createServer(async (req, res) => {
    try {
      const url = new URL(req.url ?? "/", `http://${req.headers.host ?? `${host}:${port}`}`), method = (req.method ?? "GET").toUpperCase();
      if (hooks && url.pathname.startsWith("/__test/")) {
        const sendJson = (body: unknown) => { res.statusCode = 200; res.setHeader("content-type", "application/json"); res.end(JSON.stringify(body)); };
        if (url.pathname === "/__test/hibernate" && method === "POST") { await readBody(req); sendJson(await controller.simulateHibernation()); return; }
        if (url.pathname === "/__test/advance" && method === "POST") { const raw = await readBody(req); sendJson(await controller.advanceClockAndFireAlarms(Number(raw.length ? JSON.parse(raw.toString("utf8")).ms ?? 0 : 0))); return; }
        if (url.pathname === "/__test/stats" && method === "GET") { sendJson({ boot_id: controller.engine.bootId, constructor_runs: controller.engine.constructorRuns, open_websockets: controller.openWebSocketCount, r2_objects: r2.size, r2_put_count: r2.putCount, r2_get_count: r2.getCount, r2_range_get_count: r2.rangeGetCount, r2_delete_count: r2.deleteCount, sql_rows_written: storage.totalRowsWritten, sql_rows_read: storage.totalRowsRead }); return; }
      }
      const body = method === "GET" || method === "HEAD" ? undefined : new Uint8Array(await readBody(req));
      const webRes = await controller.fetch(new Request(url.toString(), { method, headers: webHeaders(req), body }));
      res.statusCode = webRes.status;
      webRes.headers.forEach((v, k) => res.setHeader(k, v));
      res.end(Buffer.from(await webRes.arrayBuffer()));
    } catch (err) {
      res.statusCode = 500; res.setHeader("content-type", "application/json"); res.end(JSON.stringify({ error: err instanceof Error ? err.message : String(err) }));
    }
  });

  server.on("connection", (s: Socket) => { s.setNoDelay(true); httpSockets.add(s); s.on("close", () => httpSockets.delete(s)); });
  server.on("upgrade", (req: IncomingMessage, socket: Duplex, head: Buffer) => {
    const early: Buffer[] = head.length ? [Buffer.from(head)] : [];
    const onData = (c: Buffer) => early.push(Buffer.from(c)), onErr = () => {};
    socket.on("data", onData); socket.on("error", onErr);
    void (async () => {
      try {
        const wsKey = typeof req.headers["sec-websocket-key"] === "string" ? req.headers["sec-websocket-key"].trim() : "";
        if (!wsKey || String(req.headers["sec-websocket-version"] ?? "").trim() !== "13") { socket.removeListener("data", onData); writeBadReq(socket, "Invalid Sec-WebSocket-Key or Sec-WebSocket-Version"); return; }
        const h = webHeaders(req); h.set("Upgrade", "websocket"); h.set("Connection", "Upgrade");
        const webRes = await controller.fetch(new Request(new URL(req.url ?? "/", `http://${req.headers.host ?? `${host}:${port}`}`).toString(), { method: req.method ?? "GET", headers: h }));
        socket.removeListener("data", onData);
        if (!(webRes instanceof GatewayUpgradeResponse)) { await writeRawHttp(socket, webRes); socket.removeListener("error", onErr); return; }
        if (socket.destroyed || !socket.writable) { socket.removeListener("error", onErr); await controller.dispatchWsClose(webRes.serverWebSocket, 1006, "client disconnected during upgrade", false); return; }
        const accept = createHash("sha1").update(wsKey + WS_GUID).digest("base64");
        const lines = ["HTTP/1.1 101 Switching Protocols", "Upgrade: websocket", "Connection: Upgrade", `Sec-WebSocket-Accept: ${accept}`];
        webRes.extraHeaders.forEach((v, k) => { if (!["upgrade", "connection", "sec-websocket-accept"].includes(k.toLowerCase())) lines.push(`${k}: ${v}`); });
        socket.write(`${lines.join("\r\n")}\r\n\r\n`);
        socket.removeListener("error", onErr);
        webRes.serverWebSocket.attachTcpSocket(socket, early);
      } catch (err) { socket.removeListener("data", onData); socket.removeListener("error", onErr); writeBadReq(socket, err instanceof Error ? err.message : String(err)); }
    })();
  });

  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(port, host, () => { server.removeListener("error", reject); resolve(); }); });
  const addr = server.address();
  if (!addr || typeof addr === "string") throw new Error("Unexpected server address format");
  port = addr.port;
  return {
    server, httpUrl: `http://${host}:${port}`, wsUrl: `ws://${host}:${port}`, port, db, storage, r2,
    simulateHibernation: () => controller.simulateHibernation(),
    advanceClock: (ms) => controller.advanceClockAndFireAlarms(ms),
    getBootStats: () => ({ boot_id: controller.engine.bootId, constructor_runs: controller.engine.constructorRuns, open_websockets: controller.openWebSocketCount }),
    close: async () => { await controller.stop(); for (const s of httpSockets) s.destroy(); httpSockets.clear(); await new Promise<void>((r) => server.close(() => r())); db.close(); },
  };
}

if (typeof process !== "undefined" && process.argv[1] && import.meta.url.endsWith(process.argv[1].replace(/\\/g, "/"))) {
  const handle = await startNodeNativeGatewayServer({ host: process.env.HOST ?? "127.0.0.1", port: Number(process.env.PORT ?? "8789"), dbPath: process.env.ANYSERVE_DEV_SQLITE ?? ":memory:" });
  console.log(`ANYSERVE_NATIVE_GATEWAY_LISTENING ${handle.httpUrl} ${handle.wsUrl}`);
  const stop = () => void handle.close().finally(() => process.exit(0));
  process.once("SIGTERM", stop); process.once("SIGINT", stop);
}
