/**
 * Bearer-token auth, HMAC signed tokens, revocations, namespace validation, and gRPC/HTTP status errors.
 * Mirrors `crates/anyserve-core/src/auth.rs` and `http_ws_service.rs`.
 */

import { DEFAULT_NAMESPACE, sha256Hex } from "./identity";

export { DEFAULT_NAMESPACE };
export const NAMESPACE_HEADER = "x-anyserve-namespace";
export const GRPC_CODE_HEADER = "x-anyserve-grpc-code";
export const SIGNED_TOKEN_PREFIX = "asv1.";
export const WS_SUBPROTOCOL_V2 = "anyserve.v2";
export const WS_BEARER_SUBPROTOCOL_PREFIX = "anyserve.bearer.";

const utf8Enc = new TextEncoder();
const utf8Dec = new TextDecoder();
const utf8FatalDec = new TextDecoder("utf-8", { fatal: true, ignoreBOM: false });
const NODE_INSPECT_CUSTOM = Symbol.for("nodejs.util.inspect.custom");

export interface SignedTokenClaims { jti: string; ns: string; role: string; sub: string; iat: number; exp?: number | null; fp?: string | null }
export interface RevocationSnapshot { version: number; revoked_jtis: string[] }

function base64UrlEncode(bytes: Uint8Array): string {
  let bin = "";
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]!);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

function base64UrlDecode(str: string): Uint8Array | null {
  if (!str || /[^A-Za-z0-9\-_]/.test(str)) return null;
  try {
    const bin = atob(str.replace(/-/g, "+").replace(/_/g, "/") + "===".slice((str.length + 3) % 4));
    const out = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
    return out;
  } catch { return null; }
}

const hmacKeys = new WeakMap<Uint8Array, Promise<CryptoKey>>();
async function hmacSha256(keyBytes: Uint8Array, data: Uint8Array): Promise<Uint8Array> {
  let key = hmacKeys.get(keyBytes);
  if (!key) {
    key = crypto.subtle.importKey("raw", Uint8Array.from(keyBytes), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
    hmacKeys.set(keyBytes, key);
  }
  return new Uint8Array(await crypto.subtle.sign("HMAC", await key, Uint8Array.from(data)));
}

export function internalRevocationBearer(key: Uint8Array): string {
  const pre = utf8Enc.encode("anyserve-internal-revocations:");
  const buf = new Uint8Array(pre.byteLength + key.byteLength);
  buf.set(pre, 0); buf.set(key, pre.byteLength);
  return sha256Hex(buf);
}

export async function signToken(keyBytes: Uint8Array, claims: SignedTokenClaims): Promise<string> {
  if (!keyBytes.byteLength) throw new Error("signing key must not be empty");
  if (!claims.jti?.trim()) throw new Error("token jti must not be empty");
  validateNamespace(claims.ns);
  if (claims.role !== Role.Client && claims.role !== Role.Worker) throw new Error("token role must be 'client' or 'worker'");
  const signingInput = `${SIGNED_TOKEN_PREFIX}${base64UrlEncode(utf8Enc.encode(JSON.stringify(claims)))}`;
  const mac = await hmacSha256(keyBytes, utf8Enc.encode(signingInput));
  return `${signingInput}.${base64UrlEncode(mac)}`;
}

export async function verifySignedToken(token: string, keys: readonly Uint8Array[], nowSecs = Math.floor(Date.now() / 1000)): Promise<SignedTokenClaims | null> {
  if (!keys.length || !token.startsWith(SIGNED_TOKEN_PREFIX)) return null;
  const body = token.slice(SIGNED_TOKEN_PREFIX.length), dot = body.indexOf(".");
  if (dot <= 0) return null;
  const payloadB64 = body.slice(0, dot), sigB64 = body.slice(dot + 1);
  if (sigB64.includes(".")) return null;
  const sig = base64UrlDecode(sigB64);
  if (!sig || sig.byteLength !== 32) return null;
  const signingBytes = utf8Enc.encode(`${SIGNED_TOKEN_PREFIX}${payloadB64}`);
  let ok = false;
  for (const key of keys) {
    if (!key.byteLength) continue;
    if (constantTimeEqualBytes(await hmacSha256(key, signingBytes), sig)) ok = true;
  }
  if (!ok) return null;
  const raw = base64UrlDecode(payloadB64);
  if (!raw) return null;
  let claims: SignedTokenClaims;
  try { claims = JSON.parse(utf8Dec.decode(raw)) as SignedTokenClaims; } catch { return null; }
  if (typeof claims?.jti !== "string" || !claims.jti.trim() || typeof claims.ns !== "string" || (claims.role !== Role.Client && claims.role !== Role.Worker) || typeof claims.sub !== "string") return null;
  try { validateNamespace(claims.ns); } catch { return null; }
  if (claims.fp != null && typeof claims.fp !== "string") return null;
  if (claims.exp != null && (typeof claims.exp !== "number" || !Number.isFinite(claims.exp) || nowSecs >= claims.exp)) return null;
  return claims;
}

export enum GrpcCode {
  Ok = 0, Cancelled = 1, Unknown = 2, InvalidArgument = 3, DeadlineExceeded = 4, NotFound = 5, AlreadyExists = 6,
  PermissionDenied = 7, ResourceExhausted = 8, FailedPrecondition = 9, Aborted = 10, OutOfRange = 11,
  Unimplemented = 12, Internal = 13, Unavailable = 14, DataLoss = 15, Unauthenticated = 16,
}

const HTTP_BY_GRPC: Partial<Record<number, number>> = {
  [GrpcCode.InvalidArgument]: 400, [GrpcCode.OutOfRange]: 400, [GrpcCode.Unauthenticated]: 401, [GrpcCode.PermissionDenied]: 403,
  [GrpcCode.NotFound]: 404, [GrpcCode.AlreadyExists]: 409, [GrpcCode.Aborted]: 409, [GrpcCode.FailedPrecondition]: 412,
  [GrpcCode.ResourceExhausted]: 429, [GrpcCode.Unimplemented]: 501, [GrpcCode.Unavailable]: 503, [GrpcCode.DeadlineExceeded]: 504,
};
export const httpStatusForGrpcCode = (code: GrpcCode | number): number => HTTP_BY_GRPC[code] ?? 500;

export class GrpcStatusError extends Error {
  readonly code: GrpcCode;
  constructor(code: GrpcCode, message: string) { super(message); this.name = "GrpcStatusError"; this.code = code; }
  get httpStatus(): number { return httpStatusForGrpcCode(this.code); }
  toResponse(extra?: HeadersInit): Response { return grpcErrorResponse(this.code, this.message, extra); }
  static invalidArgument = (m: string) => new GrpcStatusError(GrpcCode.InvalidArgument, m);
  static deadlineExceeded = (m: string) => new GrpcStatusError(GrpcCode.DeadlineExceeded, m);
  static notFound = (m: string) => new GrpcStatusError(GrpcCode.NotFound, m);
  static alreadyExists = (m: string) => new GrpcStatusError(GrpcCode.AlreadyExists, m);
  static permissionDenied = (m: string) => new GrpcStatusError(GrpcCode.PermissionDenied, m);
  static resourceExhausted = (m: string) => new GrpcStatusError(GrpcCode.ResourceExhausted, m);
  static failedPrecondition = (m: string) => new GrpcStatusError(GrpcCode.FailedPrecondition, m);
  static aborted = (m: string) => new GrpcStatusError(GrpcCode.Aborted, m);
  static outOfRange = (m: string) => new GrpcStatusError(GrpcCode.OutOfRange, m);
  static unimplemented = (m: string) => new GrpcStatusError(GrpcCode.Unimplemented, m);
  static internal = (m: string) => new GrpcStatusError(GrpcCode.Internal, m);
  static unavailable = (m: string) => new GrpcStatusError(GrpcCode.Unavailable, m);
  static unauthenticated = (m: string) => new GrpcStatusError(GrpcCode.Unauthenticated, m);
}

export function grpcErrorResponse(error: GrpcStatusError, extraHeaders?: HeadersInit): Response;
export function grpcErrorResponse(code: GrpcCode | number, message: string, extraHeaders?: HeadersInit): Response;
export function grpcErrorResponse(codeOrError: GrpcStatusError | GrpcCode | number, messageOrHeaders?: string | HeadersInit, maybeHeaders?: HeadersInit): Response {
  const isErr = codeOrError instanceof GrpcStatusError;
  const code = isErr ? codeOrError.code : codeOrError;
  const msg = isErr ? codeOrError.message : (messageOrHeaders as string);
  const headers = new Headers(isErr ? (messageOrHeaders as HeadersInit | undefined) : maybeHeaders);
  headers.set("content-type", "text/plain; charset=utf-8");
  headers.set(GRPC_CODE_HEADER, String(code | 0));
  return new Response(msg, { status: httpStatusForGrpcCode(code), headers });
}

const NS_RE = /^[a-zA-Z0-9._-]{1,64}$/;
export function validateNamespace(namespace: string): string {
  if (!NS_RE.test(namespace)) throw GrpcStatusError.invalidArgument("namespace must be 1..=64 ASCII characters in [a-zA-Z0-9._-]");
  return namespace;
}

export function constantTimeEqualBytes(a: Uint8Array, b: Uint8Array): boolean {
  let diff = a.byteLength ^ b.byteLength;
  const max = Math.max(a.byteLength, b.byteLength);
  for (let i = 0; i < max; i++) diff |= (i < a.byteLength ? a[i]! : 0) ^ (i < b.byteLength ? b[i]! : 0);
  return diff === 0;
}
export const constantTimeEqual = (a: string, b: string): boolean => constantTimeEqualBytes(utf8Enc.encode(a), utf8Enc.encode(b));

export const Role = { Client: "client", Worker: "worker" } as const;
export type Role = (typeof Role)[keyof typeof Role];
export interface Principal { namespace: string; role: Role; subject: string; forcedPool: string | null; isOperator: boolean; jti?: string | null; exp?: number | null }
export const defaultPrincipal = (): Principal => ({ namespace: DEFAULT_NAMESPACE, role: Role.Client, subject: "anonymous", forcedPool: null, isOperator: true });
export interface ScopedTokenInit { token: string; role: Role; namespace: string; subject?: string; forcedPool?: string | null; forced_pool?: string | null }
export interface ScopedTokenRedactedJSON { token: "[redacted]"; role: Role; namespace: string; subject: string; forcedPool: string | null }

export class ScopedToken {
  readonly #bytes: Uint8Array;
  readonly role: Role; readonly namespace: string; readonly subject: string; readonly forcedPool: string | null;
  constructor(init: ScopedTokenInit) {
    this.#bytes = utf8Enc.encode(init.token.trim());
    this.role = init.role;
    this.namespace = validateNamespace(init.namespace.trim());
    this.subject = init.subject?.trim() || `${init.role}-token`;
    this.forcedPool = (init.forcedPool ?? init.forced_pool ?? "").trim() || null;
  }
  get isNonEmpty(): boolean { return this.#bytes.byteLength > 0; }
  matchesBytes(cand: Uint8Array): boolean { return this.#bytes.byteLength > 0 && constantTimeEqualBytes(this.#bytes, cand); }
  toJSON(): ScopedTokenRedactedJSON { return { token: "[redacted]", role: this.role, namespace: this.namespace, subject: this.subject, forcedPool: this.forcedPool }; }
  toString(): string { return `ScopedToken { token: "[redacted]", role: ${this.role}, namespace: ${JSON.stringify(this.namespace)}, subject: ${JSON.stringify(this.subject)}, forced_pool: ${this.forcedPool === null ? "None" : `Some(${JSON.stringify(this.forcedPool)})`} }`; }
  [NODE_INSPECT_CUSTOM]() { return this.toString(); }
}

export interface AuthEnvLike {
  ANYSERVE_CLIENT_TOKENS?: string; ANYSERVE_WORKER_TOKENS?: string; ANYSERVE_SCOPED_TOKENS?: string;
  ANYSERVE_TOKEN_SIGNING_KEY?: string; ANYSERVE_AUTH_REVOCATION_URL?: string; ANYSERVE_AUTH_REVOCATION_POLL_INTERVAL_MS?: string;
}
export type HeaderBag = Headers | Record<string, string | readonly string[] | undefined> | Iterable<readonly [string, string]>;
export interface WsAuthResult { principal: Principal; selectedProtocol: string | null }
export interface AuthPolicyRedactedJSON { clientTokenCount: number; workerTokenCount: number; scopedTokens: ScopedTokenRedactedJSON[] }
export interface AuthPolicyOptions { signingKeys?: Iterable<string | Uint8Array>; revocationUrl?: string | null; revocationPollIntervalMs?: number }

function getHeader(headers: HeaderBag, lower: string): string | undefined {
  if (typeof Headers !== "undefined" && headers instanceof Headers) return headers.get(lower) ?? undefined;
  if (Symbol.iterator in headers) {
    for (const [k, v] of headers as Iterable<readonly [string, string]>) if (k.toLowerCase() === lower) return v;
    return undefined;
  }
  const rec = headers as Record<string, string | readonly string[] | undefined>;
  const pick = (v: string | readonly string[] | undefined) => (typeof v === "string" ? v : Array.isArray(v) ? v[0] : undefined);
  const direct = pick(rec[lower]);
  if (direct !== undefined) return direct;
  for (const k of Object.keys(rec)) if (k.toLowerCase() === lower) return pick(rec[k]);
  return undefined;
}

const extractBearer = (headers: HeaderBag): string | null => {
  const raw = getHeader(headers, "authorization");
  return raw && (raw.startsWith("Bearer ") || raw.startsWith("bearer ")) ? raw.slice(7).trim() : null;
};

function parseWsSubprotocols(headers: HeaderBag): { selectedProtocol: string | null; bearerToken: string | null } {
  let hasV2 = false, encoded: string | null = null;
  for (const part of (getHeader(headers, "sec-websocket-protocol") ?? "").split(",")) {
    const p = part.trim();
    if (p === WS_SUBPROTOCOL_V2) hasV2 = true;
    else if (p.startsWith(WS_BEARER_SUBPROTOCOL_PREFIX)) {
      if (encoded !== null) throw GrpcStatusError.invalidArgument("duplicate WebSocket bearer subprotocol");
      encoded = p.slice(WS_BEARER_SUBPROTOCOL_PREFIX.length);
    }
  }
  if (encoded === null) return { selectedProtocol: hasV2 ? WS_SUBPROTOCOL_V2 : null, bearerToken: null };
  if (getHeader(headers, "authorization") !== undefined) throw GrpcStatusError.invalidArgument("cannot supply both Authorization header and WebSocket bearer subprotocol");
  if (!hasV2) throw GrpcStatusError.invalidArgument("WebSocket bearer subprotocol requires 'anyserve.v2' subprotocol");
  const bytes = encoded.length && encoded.length % 4 !== 1 ? base64UrlDecode(encoded) : null;
  if (!bytes || base64UrlEncode(bytes) !== encoded) throw GrpcStatusError.invalidArgument("invalid WebSocket bearer subprotocol");
  let trimmed: string;
  try { trimmed = utf8FatalDec.decode(bytes).trim(); } catch { throw GrpcStatusError.invalidArgument("invalid WebSocket bearer subprotocol"); }
  if (!trimmed) throw GrpcStatusError.invalidArgument("invalid WebSocket bearer subprotocol");
  return { selectedProtocol: WS_SUBPROTOCOL_V2, bearerToken: trimmed };
}

const parseComma = (raw?: string) => (raw ? raw.split(",").map((s) => s.trim()).filter(Boolean) : []);
const dedupeTokens = (toks: Iterable<string>) => Array.from(new Set(Array.from(toks, (t) => t.trim()).filter(Boolean))).sort().map((t) => utf8Enc.encode(t));
const containsCT = (stored: readonly Uint8Array[], cand: Uint8Array) => {
  let hit = 0;
  for (let i = 0; i < stored.length; i++) if (constantTimeEqualBytes(stored[i]!, cand)) hit |= 1;
  return hit === 1;
};

export class AuthPolicy {
  #clientTokens: readonly Uint8Array[];
  #workerTokens: readonly Uint8Array[];
  #scopedTokens: readonly ScopedToken[];
  #signingKeys: readonly Uint8Array[];
  #revUrl: string | null;
  #revPollMs: number;
  #revokedJtis = new Set<string>();
  #revVersion = 0;
  #lastSyncMs = Number.NEGATIVE_INFINITY;
  #syncInFlight: Promise<boolean> | null = null;
  #nowMs: () => number = () => Date.now();
  #onRevUpdated: ((s: RevocationSnapshot) => void) | null = null;

  constructor(clientTokens: Iterable<string> = [], workerTokens: Iterable<string> = [], scopedTokens: Iterable<ScopedToken | ScopedTokenInit> = [], opts: AuthPolicyOptions = {}) {
    this.#clientTokens = dedupeTokens(clientTokens);
    this.#workerTokens = dedupeTokens(workerTokens);
    this.#scopedTokens = Array.from(scopedTokens, (x) => (x instanceof ScopedToken ? x : new ScopedToken(x))).filter((t) => t.isNonEmpty);
    this.#signingKeys = Array.from(opts.signingKeys ?? [], (k) => (typeof k === "string" ? utf8Enc.encode(k.trim()) : k)).filter((b) => b.byteLength > 0);
    this.#revUrl = opts.revocationUrl?.trim() || null;
    this.#revPollMs = Math.max(250, opts.revocationPollIntervalMs ?? 2_000);
  }

  static empty = () => new AuthPolicy();

  static fromEnv(env: AuthEnvLike): AuthPolicy {
    const scoped: ScopedToken[] = [];
    const raw = env.ANYSERVE_SCOPED_TOKENS?.trim();
    if (raw) {
      let parsed: unknown;
      try { parsed = JSON.parse(raw); } catch { throw new Error("ANYSERVE_SCOPED_TOKENS must be valid JSON"); }
      if (!Array.isArray(parsed)) throw new Error("ANYSERVE_SCOPED_TOKENS must be a JSON array");
      parsed.forEach((e: Record<string, unknown> | null, i) => {
        if (!e || typeof e !== "object") throw new Error(`ANYSERVE_SCOPED_TOKENS[${i}] must be a JSON object`);
        if (typeof e.token !== "string" || !e.token.trim()) throw new Error(`ANYSERVE_SCOPED_TOKENS[${i}].token must be a non-empty string`);
        const roleLow = typeof e.role === "string" ? e.role.trim().toLowerCase() : "";
        if (roleLow !== "client" && roleLow !== "worker") throw new Error(`unknown scoped_token role '${String(e.role)}' (expected client|worker)`);
        if (typeof e.namespace !== "string") throw new Error(`ANYSERVE_SCOPED_TOKENS[${i}].namespace must be a string`);
        const rawPool = e.forced_pool ?? e.forcedPool;
        scoped.push(new ScopedToken({ token: e.token, role: roleLow, namespace: e.namespace, subject: typeof e.subject === "string" ? e.subject : undefined, forcedPool: typeof rawPool === "string" ? rawPool : null }));
      });
    }
    const poll = Number(env.ANYSERVE_AUTH_REVOCATION_POLL_INTERVAL_MS);
    return new AuthPolicy(parseComma(env.ANYSERVE_CLIENT_TOKENS), parseComma(env.ANYSERVE_WORKER_TOKENS), scoped, {
      signingKeys: parseComma(env.ANYSERVE_TOKEN_SIGNING_KEY),
      revocationUrl: env.ANYSERVE_AUTH_REVOCATION_URL?.trim() || null,
      revocationPollIntervalMs: Number.isFinite(poll) && poll > 0 ? poll : 2_000,
    });
  }

  withScopedTokens(tokens: Iterable<ScopedToken | ScopedTokenInit>): AuthPolicy {
    const out = new AuthPolicy([], [], tokens, { signingKeys: this.#signingKeys, revocationUrl: this.#revUrl, revocationPollIntervalMs: this.#revPollMs });
    out.#clientTokens = this.#clientTokens; out.#workerTokens = this.#workerTokens;
    out.#revokedJtis = new Set(this.#revokedJtis); out.#revVersion = this.#revVersion;
    out.#lastSyncMs = this.#lastSyncMs; out.#nowMs = this.#nowMs; out.#onRevUpdated = this.#onRevUpdated;
    return out;
  }

  setClock(fn: () => number) { this.#nowMs = fn; }
  setRevocationListener(fn: ((s: RevocationSnapshot) => void) | null) { this.#onRevUpdated = fn; }
  hasRevocationPolling() { return this.#revUrl !== null && this.#signingKeys.length > 0; }
  revocationPollIntervalMs() { return this.#revPollMs; }
  isJtiRevoked(jti: string) { return this.#revokedJtis.has(jti); }
  revocationSnapshot(): RevocationSnapshot { return { version: this.#revVersion, revoked_jtis: [...this.#revokedJtis] }; }
  isEnabled() { return this.#clientTokens.length > 0 || this.#workerTokens.length > 0 || this.#scopedTokens.length > 0 || this.#signingKeys.length > 0; }

  applyRevocations(snap: RevocationSnapshot, notify = true): boolean {
    if (!snap || typeof snap.version !== "number" || !Number.isFinite(snap.version) || snap.version < this.#revVersion) return false;
    const next = new Set(Array.isArray(snap.revoked_jtis) ? snap.revoked_jtis.filter((j): j is string => typeof j === "string") : []);
    const changed = snap.version !== this.#revVersion || next.size !== this.#revokedJtis.size || [...next].some((j) => !this.#revokedJtis.has(j));
    this.#revVersion = snap.version; this.#revokedJtis = next;
    if (changed && notify) this.#onRevUpdated?.(this.revocationSnapshot());
    return changed;
  }

  async maybeSyncRevocations(nowMs = this.#nowMs()): Promise<boolean> {
    if (!this.#revUrl || !this.#signingKeys.length) return false;
    if (this.#syncInFlight) return await this.#syncInFlight;
    if (nowMs - this.#lastSyncMs < this.#revPollMs) return false;
    this.#syncInFlight = (async () => {
      try {
        const url = `${this.#revUrl}${this.#revUrl!.includes("?") ? "&" : "?"}since_version=${this.#revVersion}`;
        const resp = await fetch(url, { headers: { Authorization: `Bearer ${internalRevocationBearer(this.#signingKeys[0]!)}` }, signal: AbortSignal.timeout(5_000) });
        return resp.status === 200 ? this.applyRevocations((await resp.json()) as RevocationSnapshot) : false;
      } catch { return false; }
      finally { this.#lastSyncMs = nowMs; this.#syncInFlight = null; }
    })();
    return await this.#syncInFlight;
  }

  roleForToken = (cand: string): Role | null => this.principalForToken(cand)?.role ?? null;

  principalForToken(candidate: string): Principal | null {
    const bytes = utf8Enc.encode(candidate);
    let matched: Principal | null = null;
    for (const s of this.#scopedTokens) {
      if (s.matchesBytes(bytes) && matched === null) matched = { namespace: s.namespace, role: s.role, subject: s.subject, forcedPool: s.forcedPool, isOperator: false };
    }
    if (containsCT(this.#workerTokens, bytes) && matched === null) matched = { namespace: DEFAULT_NAMESPACE, role: Role.Worker, subject: "worker-token", forcedPool: null, isOperator: false };
    if (containsCT(this.#clientTokens, bytes) && matched === null) matched = { namespace: DEFAULT_NAMESPACE, role: Role.Client, subject: "client-token", forcedPool: null, isOperator: true };
    return matched;
  }

  async principalForTokenAsync(cand: string, nowSecs = Math.floor(this.#nowMs() / 1000)): Promise<Principal | null> {
    const hit = this.principalForToken(cand);
    if (hit) return hit;
    if (!cand.startsWith(SIGNED_TOKEN_PREFIX) || !this.#signingKeys.length) return null;
    const c = await verifySignedToken(cand, this.#signingKeys, nowSecs);
    if (!c) return null;
    await this.maybeSyncRevocations(nowSecs * 1000);
    return this.#revokedJtis.has(c.jti) ? null : { namespace: c.ns, role: c.role as Role, subject: c.sub, forcedPool: c.fp ?? null, isOperator: false, jti: c.jti, exp: c.exp ?? null };
  }

  #anon(role: Role, headers: HeaderBag): Principal {
    const rawNs = getHeader(headers, NAMESPACE_HEADER)?.trim();
    return { namespace: rawNs ? validateNamespace(rawNs) : DEFAULT_NAMESPACE, role, subject: "anonymous", forcedPool: null, isOperator: role === Role.Client };
  }

  async #auth(headers: HeaderBag, anonRole: Role, deny: (p: Principal) => string | null, overrideToken?: string | null): Promise<Principal> {
    if (!this.isEnabled()) return this.#anon(anonRole, headers);
    const tok = overrideToken ?? extractBearer(headers);
    const p = tok === null ? null : await this.principalForTokenAsync(tok);
    if (!p) throw GrpcStatusError.unauthenticated("missing or invalid bearer token");
    const reason = deny(p);
    if (reason !== null) throw GrpcStatusError.permissionDenied(reason);
    return p;
  }

  async #authWs(headers: HeaderBag, anonRole: Role, deny: (p: Principal) => string | null): Promise<WsAuthResult> {
    const { selectedProtocol, bearerToken } = parseWsSubprotocols(headers);
    return { principal: await this.#auth(headers, anonRole, deny, bearerToken), selectedProtocol };
  }

  verifyClientHeaders = (h: HeaderBag) => this.#auth(h, Role.Client, (p) => (p.role === Role.Client ? null : "worker token cannot be used for client requests"));
  verifyWorkerHeaders = (h: HeaderBag) => this.#auth(h, Role.Worker, (p) => (p.role === Role.Worker ? null : "client token cannot be used for worker requests"));
  verifyWsClientHeaders = (h: HeaderBag) => this.#authWs(h, Role.Client, (p) => (p.role === Role.Client ? null : "worker token cannot be used for client requests"));
  verifyWsWorkerHeaders = (h: HeaderBag) => this.#authWs(h, Role.Worker, (p) => (p.role === Role.Worker ? null : "client token cannot be used for worker requests"));
  authorizeOperatorHeaders = (h: HeaderBag) => this.#auth(h, Role.Client, (p) => (p.role === Role.Client && p.isOperator ? null : "management API requires an operator client token"));
  authorizeConsoleHeaders = (h: HeaderBag) => this.#auth(h, Role.Client, (p) => (p.role === Role.Client ? null : "worker token cannot access console API"));

  toJSON = (): AuthPolicyRedactedJSON => ({ clientTokenCount: this.#clientTokens.length, workerTokenCount: this.#workerTokens.length, scopedTokens: this.#scopedTokens.map((t) => t.toJSON()) });
  toString = () => `AuthPolicy { client_token_count: ${this.#clientTokens.length}, worker_token_count: ${this.#workerTokens.length}, scoped_tokens: [${this.#scopedTokens.map((t) => t.toString()).join(", ")}] }`;
  [NODE_INSPECT_CUSTOM]() { return this.toString(); }
}
