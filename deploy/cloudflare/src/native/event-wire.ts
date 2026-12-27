// Single-buffer protobuf wire helpers for streaming large `ExecutionFinished` frames.

import { sortMapByUtf8Bytes } from "./identity";
import type { BundleManifestEntry } from "./store";
import { utf8ByteLen } from "./utf8";

const enc = new TextEncoder();

export const varintLen32 = (v: number): number => {
  const u = v >>> 0;
  return u < 0x80 ? 1 : u < 0x4000 ? 2 : u < 0x200000 ? 3 : u < 0x10000000 ? 4 : 5;
};

export function varintLen64(v: bigint): number {
  let u = BigInt.asUintN(64, v), n = 1;
  while (u >= 0x80n) { u >>= 7n; n += 1; }
  return n;
}

export function writeVarint32At(buf: Uint8Array, pos: number, v: number): number {
  let u = v >>> 0;
  while (u >= 0x80) { buf[pos++] = (u & 0x7f) | 0x80; u >>>= 7; }
  buf[pos++] = u;
  return pos;
}

export function writeVarint64At(buf: Uint8Array, pos: number, v: bigint): number {
  let u = BigInt.asUintN(64, v);
  while (u >= 0x80n) { buf[pos++] = Number(u & 0x7fn) | 0x80; u >>= 7n; }
  buf[pos++] = Number(u);
  return pos;
}

export const lenDelimitedSize = (tagBytes: number, bodyLen: number): number => tagBytes + varintLen32(bodyLen) + bodyLen;

export function stringMapEncodedSize(tagBytes: number, map?: Record<string, string>): number {
  if (!map) return 0;
  let total = 0;
  for (const e of sortMapByUtf8Bytes(map)) {
    const vLen = utf8ByteLen(e.value);
    total += lenDelimitedSize(tagBytes, (e.keyBytes.byteLength ? lenDelimitedSize(1, e.keyBytes.byteLength) : 0) + (vLen ? lenDelimitedSize(1, vLen) : 0));
  }
  return total;
}

export function writeStringMapAt(buf: Uint8Array, pos: number, fieldTag: number, map?: Record<string, string>): number {
  if (!map) return pos;
  for (const e of sortMapByUtf8Bytes(map)) {
    const vBytes = enc.encode(e.value);
    const entryLen = (e.keyBytes.byteLength ? lenDelimitedSize(1, e.keyBytes.byteLength) : 0) + (vBytes.byteLength ? lenDelimitedSize(1, vBytes.byteLength) : 0);
    pos = writeVarint32At(buf, writeVarint32At(buf, pos, fieldTag), entryLen);
    if (e.keyBytes.byteLength) { pos = writeVarint32At(buf, writeVarint32At(buf, pos, 0x0a), e.keyBytes.byteLength); buf.set(e.keyBytes, pos); pos += e.keyBytes.byteLength; }
    if (vBytes.byteLength) { pos = writeVarint32At(buf, writeVarint32At(buf, pos, 0x12), vBytes.byteLength); buf.set(vBytes, pos); pos += vBytes.byteLength; }
  }
  return pos;
}

export interface OutputManifestItemRef { seq: number; entry: BundleManifestEntry }

export const encodedObjectLenFromManifestEntry = (e: BundleManifestEntry): number =>
  e.t === "u" ? lenDelimitedSize(1, utf8ByteLen(e.u)) + stringMapEncodedSize(1, e.m) : lenDelimitedSize(1, e.l) + stringMapEncodedSize(1, "m" in e ? e.m : undefined);
