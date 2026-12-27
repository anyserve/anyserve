/**
 * Canonical fingerprints (`specHash` / `outcomeDigest`), scoped IDs, UTF-8 sorting, and incremental SHA-256.
 * Mirrors `crates/anyserve-core/src/runtime/identity.rs`.
 */

import { Durability, type ErrorInfoInput, type JobSpecInput, type ProtoObjectInput, utf8ByteLen } from "./proto";

export const DEFAULT_NAMESPACE = "default";
export const SCOPED_PREFIX = "@ns:";
export const OBJECT_OVERHEAD = 64;
export const IDENTITY_EXCLUDED_METADATA_KEYS = ["traceparent", "tracestate", "baggage", "x-request-id"] as const;
export const MAX_TRACE_HEADER_BYTES = 512;
export const OBJECT_SHA256_METADATA_KEY = "anyserve.sha256";
export const OBJECT_SIZE_METADATA_KEY = "anyserve.size_bytes";
export const JOB_SPEC_HASH_DOMAIN = "anyserve.job.v1";
export const OUTCOME_DIGEST_DOMAIN = "anyserve.result.v1";

const EXCLUDED_META: ReadonlySet<string> = new Set(IDENTITY_EXCLUDED_METADATA_KEYS);
const utf8Encoder = new TextEncoder();
const HEX = "0123456789abcdef";

export function extractTraceHeaders(headers: Headers): Record<string, string> {
  const out: Record<string, string> = {};
  for (const key of IDENTITY_EXCLUDED_METADATA_KEYS) {
    const t = headers.get(key)?.trim();
    if (t && utf8ByteLen(t) <= MAX_TRACE_HEADER_BYTES) out[key] = t;
  }
  return out;
}

export function mergeTraceHeaders(metadata: Record<string, string>, headers: Record<string, string>): void {
  for (const key of IDENTITY_EXCLUDED_METADATA_KEYS) {
    if (metadata[key]?.trim()) continue;
    const t = headers[key]?.trim();
    if (t && utf8ByteLen(t) <= MAX_TRACE_HEADER_BYTES) metadata[key] = t;
  }
}

export const encodeScopedId = (ns: string, rawJobId: string): string =>
  ns === DEFAULT_NAMESPACE && !rawJobId.startsWith(SCOPED_PREFIX) ? rawJobId : `${SCOPED_PREFIX}${ns}:${rawJobId}`;

export function decodeScopedId(scoped: string): [namespace: string, rawJobId: string] {
  if (scoped.startsWith(SCOPED_PREFIX)) {
    const rest = scoped.slice(SCOPED_PREFIX.length), i = rest.indexOf(":");
    if (i !== -1) return [rest.slice(0, i), rest.slice(i + 1)];
  }
  return [DEFAULT_NAMESPACE, scoped];
}

export function compareBytes(a: Uint8Array, b: Uint8Array): number {
  const min = Math.min(a.byteLength, b.byteLength);
  for (let i = 0; i < min; i++) { const d = a[i]! - b[i]!; if (d !== 0) return d; }
  return a.byteLength - b.byteLength;
}

export function compareUtf8(a: string, b: string): number {
  if (a === b) return 0;
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) {
    const ca = a.charCodeAt(i), cb = b.charCodeAt(i);
    if (ca === cb) continue;
    if (ca < 0x80 && cb < 0x80) return ca - cb;
    return compareBytes(utf8Encoder.encode(a), utf8Encoder.encode(b));
  }
  if (n > 0 && (a.charCodeAt(n - 1) & 0xfc00) === 0xd800) return compareBytes(utf8Encoder.encode(a), utf8Encoder.encode(b));
  return a.length - b.length;
}

export interface EncodedMapEntry<V> { key: string; keyBytes: Uint8Array; value: V }

export function sortMapByUtf8Bytes<V>(map: Record<string, V> | ReadonlyMap<string, V> | undefined): EncodedMapEntry<V>[] {
  if (!map) return [];
  const entries: EncodedMapEntry<V>[] = map instanceof Map
    ? Array.from(map.entries(), ([key, value]) => ({ key, keyBytes: utf8Encoder.encode(key), value }))
    : Object.keys(map as Record<string, V>).map((key) => ({ key, keyBytes: utf8Encoder.encode(key), value: (map as Record<string, V>)[key]! }));
  entries.sort((x, y) => compareBytes(x.keyBytes, y.keyBytes));
  return entries;
}

// ---------- Incremental FIPS 180-4 SHA-256 ----------

const SHA256_K = new Uint32Array([
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
  0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
  0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
  0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
  0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
  0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
]);

export function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.byteLength; i++) { const b = bytes[i]!; out += HEX[b >>> 4]! + HEX[b & 0xf]!; }
  return out;
}

export class IncrementalSha256 {
  private h = new Uint32Array([0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19]);
  private readonly block = new Uint8Array(64);
  private readonly w = new Uint32Array(64);
  private blockLen = 0;
  private totalBytes = 0;
  private finalized = false;

  update(data: Uint8Array): this {
    if (this.finalized) throw new Error("IncrementalSha256 already finalized");
    let off = 0, rem = data.byteLength;
    if (rem === 0) return this;
    this.totalBytes += rem;
    if (this.blockLen > 0) {
      const need = 64 - this.blockLen;
      if (rem < need) { this.block.set(data, this.blockLen); this.blockLen += rem; return this; }
      this.block.set(data.subarray(0, need), this.blockLen);
      this.compress(this.block, 0);
      this.blockLen = 0; off += need; rem -= need;
    }
    while (rem >= 64) { this.compress(data, off); off += 64; rem -= 64; }
    if (rem > 0) { this.block.set(data.subarray(off, off + rem), 0); this.blockLen = rem; }
    return this;
  }

  private compress(buf: Uint8Array, off: number): void {
    const w = this.w, H = this.h;
    for (let i = 0; i < 16; i++) { const j = off + i * 4; w[i] = ((buf[j]! << 24) | (buf[j + 1]! << 16) | (buf[j + 2]! << 8) | buf[j + 3]!) >>> 0; }
    for (let i = 16; i < 64; i++) {
      const w15 = w[i - 15]!, w2 = w[i - 2]!;
      const s0 = (((w15 >>> 7) | (w15 << 25)) ^ ((w15 >>> 18) | (w15 << 14)) ^ (w15 >>> 3)) >>> 0;
      const s1 = (((w2 >>> 17) | (w2 << 15)) ^ ((w2 >>> 19) | (w2 << 13)) ^ (w2 >>> 10)) >>> 0;
      w[i] = (w[i - 16]! + s0 + w[i - 7]! + s1) >>> 0;
    }
    let a = H[0]!, b = H[1]!, c = H[2]!, d = H[3]!, e = H[4]!, f = H[5]!, g = H[6]!, h = H[7]!;
    for (let i = 0; i < 64; i++) {
      const S1 = (((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7))) >>> 0;
      const t1 = (h + S1 + (((e & f) ^ (~e & g)) >>> 0) + SHA256_K[i]! + w[i]!) >>> 0;
      const S0 = (((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10))) >>> 0;
      const t2 = (S0 + (((a & b) ^ (a & c) ^ (b & c)) >>> 0)) >>> 0;
      h = g; g = f; f = e; e = (d + t1) >>> 0; d = c; c = b; b = a; a = (t1 + t2) >>> 0;
    }
    H[0] = (H[0]! + a) >>> 0; H[1] = (H[1]! + b) >>> 0; H[2] = (H[2]! + c) >>> 0; H[3] = (H[3]! + d) >>> 0;
    H[4] = (H[4]! + e) >>> 0; H[5] = (H[5]! + f) >>> 0; H[6] = (H[6]! + g) >>> 0; H[7] = (H[7]! + h) >>> 0;
  }

  digest(): Uint8Array {
    if (this.finalized) throw new Error("IncrementalSha256 already finalized");
    this.finalized = true;
    const totalBits = BigInt(this.totalBytes) << 3n;
    this.block[this.blockLen++] = 0x80;
    if (this.blockLen > 56) { this.block.fill(0, this.blockLen, 64); this.compress(this.block, 0); this.blockLen = 0; }
    this.block.fill(0, this.blockLen, 56);
    new DataView(this.block.buffer, this.block.byteOffset, 64).setBigUint64(56, totalBits, false);
    this.compress(this.block, 0);
    const out = new Uint8Array(32), dv = new DataView(out.buffer);
    for (let i = 0; i < 8; i++) dv.setUint32(i * 4, this.h[i]!, false);
    return out;
  }

  digestHex(): string { return bytesToHex(this.digest()); }
}

// ---------- Streaming SHA-256 Sink ----------

export interface AsyncSha256Sink { readonly usesDigestStream: boolean; update(chunk: Uint8Array): Promise<void>; digestHex(): Promise<string> }
export type ByteChunkSource = Uint8Array | Iterable<Uint8Array> | AsyncIterable<Uint8Array> | ReadableStream<Uint8Array>;

export function createAsyncSha256Sink(options?: { preferDigestStream?: boolean }): AsyncSha256Sink {
  const Ctor = (options?.preferDigestStream ?? true)
    ? (globalThis as unknown as { crypto?: { DigestStream?: new (alg: string) => WritableStream<BufferSource> & { readonly digest: Promise<ArrayBuffer> } } }).crypto?.DigestStream
    : undefined;
  if (typeof Ctor === "function") {
    const ds = new Ctor("SHA-256"), writer = ds.getWriter();
    return {
      usesDigestStream: true,
      async update(chunk) { if (chunk.byteLength > 0) await writer.write(chunk); },
      async digestHex() { await writer.close(); return bytesToHex(new Uint8Array(await ds.digest)); },
    };
  }
  const sha = new IncrementalSha256();
  return { usesDigestStream: false, async update(c) { sha.update(c); }, async digestHex() { return sha.digestHex(); } };
}

async function* iterateChunks(src: ByteChunkSource): AsyncGenerator<Uint8Array, void, undefined> {
  if (src instanceof Uint8Array) { if (src.byteLength > 0) yield src; return; }
  if (typeof ReadableStream !== "undefined" && src instanceof ReadableStream) {
    const r = src.getReader();
    try { while (true) { const { done, value } = await r.read(); if (done) break; if (value?.byteLength) yield value; } }
    finally { r.releaseLock(); }
    return;
  }
  if (Symbol.asyncIterator in src) { for await (const c of src as AsyncIterable<Uint8Array>) if (c.byteLength) yield c; return; }
  for (const c of src as Iterable<Uint8Array>) if (c.byteLength) yield c;
}

export async function sha256HexStream(source: ByteChunkSource, options?: { preferDigestStream?: boolean }): Promise<string> {
  const sink = createAsyncSha256Sink(options);
  for await (const chunk of iterateChunks(source)) await sink.update(chunk);
  return sink.digestHex();
}

export const sha256Hex = (data: Uint8Array | string): string =>
  new IncrementalSha256().update(typeof data === "string" ? utf8Encoder.encode(data) : data).digestHex();

// ---------- Canonical Fingerprints (`specHash` / `outcomeDigest`) ----------

export type CanonicalObjectInput =
  | ProtoObjectInput
  | { kind: "inline"; data: Uint8Array; metadata?: Record<string, string> }
  | { kind: "inline_chunks"; byteLength: number | bigint; chunks: readonly Uint8Array[]; metadata?: Record<string, string> }
  | { kind: "uri"; uri: string; metadata?: Record<string, string> };
export type StreamingCanonicalObjectInput = CanonicalObjectInput | { kind: "inline_stream"; byteLength: number | bigint; chunks: ByteChunkSource; metadata?: Record<string, string> };
export type ResolvedDurability = Durability.EPHEMERAL | Durability.DURABLE | "ephemeral" | "durable";
export interface StreamingJobSpecInput {
  demand?: JobSpecInput["demand"];
  inputs?: readonly StreamingCanonicalObjectInput[];
  params?: Uint8Array | { byteLength: number | bigint; chunks: ByteChunkSource };
  policy?: JobSpecInput["policy"];
  metadata?: Record<string, string>;
}

const u64Le = (v: bigint | number) => {
  const b = new Uint8Array(8);
  new DataView(b.buffer).setBigUint64(0, BigInt.asUintN(64, typeof v === "bigint" ? v : BigInt(v)), true);
  return b;
};

function durabilityLabel(d: ResolvedDurability): "ephemeral" | "durable" {
  if (d === Durability.EPHEMERAL || d === "ephemeral") return "ephemeral";
  if (d === Durability.DURABLE || d === "durable") return "durable";
  throw new Error(`Invalid resolved durability: ${String(d)}`);
}

type NormObj =
  | { kind: "inline"; byteLength: number | bigint; data?: Uint8Array; chunks?: ByteChunkSource; metadata?: Record<string, string> }
  | { kind: "uri"; uri: string; metadata?: Record<string, string> };

function normalizeObject(obj: StreamingCanonicalObjectInput): NormObj {
  if ("kind" in obj) {
    if (obj.kind === "inline") return { kind: "inline", data: obj.data, byteLength: obj.data.byteLength, metadata: obj.metadata };
    if (obj.kind === "inline_chunks" || obj.kind === "inline_stream") return { kind: "inline", chunks: obj.chunks, byteLength: obj.byteLength, metadata: obj.metadata };
    return { kind: "uri", uri: obj.uri, metadata: obj.metadata };
  }
  if (!obj.body) throw new Error("Object body is required for canonical hashing");
  return obj.body.case === "inline"
    ? { kind: "inline", data: obj.body.value, byteLength: obj.body.value.byteLength, metadata: obj.metadata }
    : { kind: "uri", uri: obj.body.value, metadata: obj.metadata };
}

class SyncCanonical {
  private readonly sha = new IncrementalSha256();
  private readonly u64Buf = new Uint8Array(8);
  private readonly u64Dv = new DataView(this.u64Buf.buffer);
  constructor(domain: string) { this.str(domain); }
  u64(v: bigint | number) { this.u64Dv.setBigUint64(0, BigInt.asUintN(64, typeof v === "bigint" ? v : BigInt(v)), true); this.sha.update(this.u64Buf); }
  bytes(v: Uint8Array) { this.u64(v.byteLength); this.sha.update(v); }
  str(v: string) { this.bytes(utf8Encoder.encode(v)); }
  strPre(kb: Uint8Array) { this.u64(kb.byteLength); this.sha.update(kb); }
  map(rec?: Record<string, string>, filter?: (k: string) => boolean) {
    const sorted = filter ? sortMapByUtf8Bytes(rec).filter((e) => filter(e.key)) : sortMapByUtf8Bytes(rec);
    this.u64(sorted.length);
    for (const e of sorted) { this.strPre(e.keyBytes); this.str(e.value); }
  }
  object(obj: CanonicalObjectInput) {
    const n = normalizeObject(obj);
    if (n.kind === "inline") {
      this.str("inline");
      if (n.chunks) {
        const exp = BigInt(n.byteLength);
        this.u64(exp);
        let act = 0n;
        for (const c of n.chunks as readonly Uint8Array[]) { act += BigInt(c.byteLength); this.sha.update(c); }
        if (act !== exp) throw new Error(`canonical inline object length mismatch: declared ${exp}, got ${act}`);
      } else this.bytes(n.data!);
      this.map(n.metadata);
    } else {
      const sha = n.metadata?.[OBJECT_SHA256_METADATA_KEY];
      if (sha) {
        this.str("uri_digest"); this.str(sha); this.str(n.metadata?.[OBJECT_SIZE_METADATA_KEY] ?? "");
        this.map(n.metadata, (k) => k !== OBJECT_SHA256_METADATA_KEY && k !== OBJECT_SIZE_METADATA_KEY);
      } else { this.str("uri"); this.str(n.uri); this.map(n.metadata); }
    }
  }
  finish() { return this.sha.digestHex(); }
}

class AsyncCanonical {
  private readonly sink: AsyncSha256Sink;
  constructor(opts?: { preferDigestStream?: boolean }) { this.sink = createAsyncSha256Sink(opts); }
  async u64(v: bigint | number) { await this.sink.update(u64Le(v)); }
  async bytes(v: Uint8Array) { await this.u64(v.byteLength); if (v.byteLength) await this.sink.update(v); }
  async str(v: string) { await this.bytes(utf8Encoder.encode(v)); }
  async strPre(kb: Uint8Array) { await this.u64(kb.byteLength); if (kb.byteLength) await this.sink.update(kb); }
  async map(rec?: Record<string, string>, filter?: (k: string) => boolean) {
    const sorted = filter ? sortMapByUtf8Bytes(rec).filter((e) => filter(e.key)) : sortMapByUtf8Bytes(rec);
    await this.u64(sorted.length);
    for (const e of sorted) { await this.strPre(e.keyBytes); await this.str(e.value); }
  }
  async streamLen(byteLen: number | bigint, src: ByteChunkSource) {
    const exp = BigInt(byteLen);
    await this.u64(exp);
    let act = 0n;
    for await (const c of iterateChunks(src)) { act += BigInt(c.byteLength); await this.sink.update(c); }
    if (act !== exp) throw new Error(`streaming canonical object length mismatch: declared ${exp}, got ${act}`);
  }
  async object(obj: StreamingCanonicalObjectInput) {
    const n = normalizeObject(obj);
    if (n.kind === "inline") {
      await this.str("inline");
      if (n.chunks) await this.streamLen(n.byteLength, n.chunks);
      else await this.bytes(n.data!);
      await this.map(n.metadata);
    } else {
      const sha = n.metadata?.[OBJECT_SHA256_METADATA_KEY];
      if (sha) {
        await this.str("uri_digest"); await this.str(sha); await this.str(n.metadata?.[OBJECT_SIZE_METADATA_KEY] ?? "");
        await this.map(n.metadata, (k) => k !== OBJECT_SHA256_METADATA_KEY && k !== OBJECT_SIZE_METADATA_KEY);
      } else { await this.str("uri"); await this.str(n.uri); await this.map(n.metadata); }
    }
  }
  finish() { return this.sink.digestHex(); }
}

export function specHash(spec: JobSpecInput, durability: ResolvedDurability): string {
  const h = new SyncCanonical(JOB_SPEC_HASH_DOMAIN);
  const d = spec.demand, p = spec.policy, caps = sortMapByUtf8Bytes(d?.requiredCapacity), ins = spec.inputs ?? [];
  h.str(d?.interface ?? ""); h.map(d?.requiredAttributes); h.map(d?.preferredAttributes);
  h.u64(caps.length); for (const e of caps) { h.strPre(e.keyBytes); h.u64(e.value); }
  h.u64(ins.length); for (const o of ins) h.object(o);
  h.bytes(spec.params ?? new Uint8Array(0));
  h.str(durabilityLabel(durability));
  h.u64((p?.priority ?? 0) >>> 0); h.u64(p?.queueTimeoutMs ?? 0n); h.u64(p?.executionTimeoutMs ?? 0n);
  h.u64(p?.totalTimeoutMs ?? 0n); h.u64(p?.spilloverAfterMs ?? 0n); h.u64((p?.maxAttempts ?? 0) >>> 0);
  h.map(spec.metadata, (k) => !EXCLUDED_META.has(k));
  return h.finish();
}

export function outcomeDigest(outputs: readonly CanonicalObjectInput[], error?: ErrorInfoInput | null): string {
  const h = new SyncCanonical(OUTCOME_DIGEST_DOMAIN);
  if (!error) { h.str("succeeded"); h.u64(outputs.length); for (const o of outputs) h.object(o); }
  else { h.str("failed"); h.str(error.code ?? ""); h.str(error.message ?? ""); h.u64(error.retryable ? 1n : 0n); }
  return h.finish();
}

export async function specHashStream(spec: StreamingJobSpecInput, durability: ResolvedDurability, opts?: { preferDigestStream?: boolean }): Promise<string> {
  const h = new AsyncCanonical(opts);
  await h.str(JOB_SPEC_HASH_DOMAIN);
  const d = spec.demand, p = spec.policy, caps = sortMapByUtf8Bytes(d?.requiredCapacity), ins = spec.inputs ?? [];
  await h.str(d?.interface ?? ""); await h.map(d?.requiredAttributes); await h.map(d?.preferredAttributes);
  await h.u64(caps.length); for (const e of caps) { await h.strPre(e.keyBytes); await h.u64(e.value); }
  await h.u64(ins.length); for (const o of ins) await h.object(o);
  if (!spec.params) await h.bytes(new Uint8Array(0));
  else if (spec.params instanceof Uint8Array) await h.bytes(spec.params);
  else await h.streamLen(spec.params.byteLength, spec.params.chunks);
  await h.str(durabilityLabel(durability));
  await h.u64((p?.priority ?? 0) >>> 0); await h.u64(p?.queueTimeoutMs ?? 0n); await h.u64(p?.executionTimeoutMs ?? 0n);
  await h.u64(p?.totalTimeoutMs ?? 0n); await h.u64(p?.spilloverAfterMs ?? 0n); await h.u64((p?.maxAttempts ?? 0) >>> 0);
  await h.map(spec.metadata, (k) => !EXCLUDED_META.has(k));
  return h.finish();
}

export async function outcomeDigestStream(outputs: readonly StreamingCanonicalObjectInput[], error?: ErrorInfoInput | null, opts?: { preferDigestStream?: boolean }): Promise<string> {
  const h = new AsyncCanonical(opts);
  await h.str(OUTCOME_DIGEST_DOMAIN);
  if (!error) { await h.str("succeeded"); await h.u64(outputs.length); for (const o of outputs) await h.object(o); }
  else { await h.str("failed"); await h.str(error.code ?? ""); await h.str(error.message ?? ""); await h.u64(error.retryable ? 1n : 0n); }
  return h.finish();
}

export function resultObjectAccountedBytes(params: { metadata?: Record<string, string>; uri?: string; dataByteLength?: number | bigint }): bigint {
  let metaBytes = 0n;
  if (params.metadata) for (const k in params.metadata) metaBytes += BigInt(utf8ByteLen(k) + utf8ByteLen(params.metadata[k]!));
  return BigInt(OBJECT_OVERHEAD) + metaBytes + (params.uri ? BigInt(utf8ByteLen(params.uri)) : 0n) + (params.dataByteLength !== undefined ? BigInt(params.dataByteLength) : 0n);
}
