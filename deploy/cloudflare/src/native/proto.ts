/**
 * Zero-eval Protobuf v3 codec for `anyserve.v2` (`execution.proto`) + WS framing.
 * Runs identically in Cloudflare `workerd` and Node 24 with zero host-specific imports.
 */

const WIRE_VARINT = 0, WIRE_64BIT = 1, WIRE_LEN = 2, WIRE_32BIT = 5;
const utf8Encoder = new TextEncoder();
const fatalUtf8Decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: false });
const EMPTY_BYTES = new Uint8Array(0);
const EMPTY_OBJ = {};
const MAX_SAFE_BIG = 0x1fffffffffffffn;
const F64_BYTES = new Uint8Array(8);
const F64_VIEW = new DataView(F64_BYTES.buffer);

export class ProtoDecodeError extends Error {
  constructor(message: string) { super(message); this.name = "ProtoDecodeError"; }
}

export enum Durability { DURABILITY_UNSPECIFIED = 0, EPHEMERAL = 1, DURABLE = 2 }
export enum JobState { JOB_STATE_UNSPECIFIED = 0, QUEUED = 1, RUNNING = 2, SUCCEEDED = 3, FAILED = 4, CANCELLED = 5 }
export enum ConflictPolicy { CONFLICT_POLICY_UNSPECIFIED = 0, FAIL = 1, USE_EXISTING = 2 }
export enum AttemptFinishedStatus { STATUS_UNSPECIFIED = 0, COMMITTED = 1, FENCED = 2, REJECTED = 3 }
export { AttemptFinishedStatus as AttemptFinished_Status };

export type ObjectBody = { case: "inline"; value: Uint8Array } | { case: "uri"; value: string };
export interface ProtoObject { body?: ObjectBody; metadata: Record<string, string> }
export type { ProtoObject as Object };
export interface ProtoObjectInput { body?: ObjectBody; metadata?: Record<string, string> }
export type SegmentedObjectBody = { case: "inline"; value: Uint8Array | readonly Uint8Array[] } | { case: "uri"; value: string };
export interface SegmentedObjectInput { body?: SegmentedObjectBody; metadata?: Record<string, string> }

export interface Demand { interface: string; requiredAttributes: Record<string, string>; preferredAttributes: Record<string, string>; requiredCapacity: Record<string, bigint>; affinityKey: string }
export type DemandInput = Partial<Demand>;
export interface ExecutionPolicy { durability: Durability; priority: number; queueTimeoutMs: bigint; executionTimeoutMs: bigint; totalTimeoutMs: bigint; spilloverAfterMs: bigint; maxAttempts: number; fairnessKey: string; concurrencyKey: string }
export type ExecutionPolicyInput = Partial<ExecutionPolicy>;
export interface JobSpec { demand?: Demand; inputs: ProtoObject[]; params: Uint8Array; policy?: ExecutionPolicy; metadata: Record<string, string> }
export interface JobSpecInput { demand?: DemandInput; inputs?: readonly ProtoObjectInput[]; params?: Uint8Array; policy?: ExecutionPolicyInput; metadata?: Record<string, string> }
export interface ErrorInfo { code: string; message: string; retryable: boolean }
export type ErrorInfoInput = Partial<ErrorInfo>;
export interface Job { jobId: string; state: JobState; durability: Durability; interface: string; attemptCount: number; currentAttemptId: string; currentWorkerId: string; createdAtMs: bigint; updatedAtMs: bigint; error?: ErrorInfo; outputs: ProtoObject[]; metadata: Record<string, string>; specHash: string; namespace: string }
export interface JobInput extends Partial<Omit<Job, "error" | "outputs">> { error?: ErrorInfoInput; outputs?: readonly ProtoObjectInput[] }
export interface SubmitRequest { jobId: string; conflictPolicy: ConflictPolicy; spec?: JobSpec }
export interface SubmitRequestInput { jobId?: string; conflictPolicy?: ConflictPolicy; spec?: JobSpecInput }
export interface SubmitResponse { job?: Job; created: boolean }
export interface SubmitResponseInput { job?: JobInput; created?: boolean }
export interface InvokeStart { spec?: JobSpec; streamingInput: boolean }
export interface InvokeStartInput { spec?: JobSpecInput; streamingInput?: boolean }
export interface InputChunk { data: Uint8Array; metadata: Record<string, string> }
export type InputChunkInput = Partial<InputChunk>;
export interface InputEnd {}
export type InvokeRequestMsg = { case: "start"; value: InvokeStart } | { case: "input"; value: InputChunk } | { case: "inputEnd"; value: InputEnd };
export type InvokeRequestMsgInput = { case: "start"; value: InvokeStartInput } | { case: "input"; value: InputChunkInput } | { case: "inputEnd"; value?: InputEnd };
export interface InvokeRequest { msg?: InvokeRequestMsg }
export interface InvokeRequestInput { msg?: InvokeRequestMsgInput }
export interface Accepted {}
export interface Assigned { workerId: string; attemptNumber: number }
export type AssignedInput = Partial<Assigned>;
export interface Output { data: Uint8Array; metadata: Record<string, string>; progress: boolean }
export type OutputInput = Partial<Output>;
export interface AttemptRestarted { previousAttemptId: string; reason?: ErrorInfo }
export interface AttemptRestartedInput { previousAttemptId?: string; reason?: ErrorInfoInput }
export interface ExecutionFinished { state: JobState; outputs: ProtoObject[]; error?: ErrorInfo }
export interface ExecutionFinishedInput { state?: JobState; outputs?: readonly SegmentedObjectInput[]; error?: ErrorInfoInput }
export type ExecutionEventVariant =
  | { case: "accepted"; value: Accepted } | { case: "assigned"; value: Assigned } | { case: "output"; value: Output }
  | { case: "attemptRestarted"; value: AttemptRestarted } | { case: "finished"; value: ExecutionFinished };
export type ExecutionEventVariantInput =
  | { case: "accepted"; value?: Accepted } | { case: "assigned"; value: AssignedInput } | { case: "output"; value: OutputInput }
  | { case: "attemptRestarted"; value: AttemptRestartedInput } | { case: "finished"; value: ExecutionFinishedInput };
export interface ExecutionEvent { jobId: string; sequence: bigint; attemptId: string; atMs: bigint; event?: ExecutionEventVariant }
export interface ExecutionEventInput { jobId?: string; sequence?: bigint; attemptId?: string; atMs?: bigint; event?: ExecutionEventVariantInput }
export interface ExecutionFinishedFrameInput { jobId?: string; sequence?: bigint; attemptId?: string; atMs?: bigint; state?: JobState; outputs?: readonly SegmentedObjectInput[]; error?: ErrorInfoInput }
export interface WatchRequest { jobId: string; afterSequence: bigint }
export type WatchRequestInput = Partial<WatchRequest>;
export interface GetJobRequest { jobId: string; includeOutputs: boolean }
export type GetJobRequestInput = Partial<GetJobRequest>;
export interface CancelRequest { jobId: string; reason: string }
export type CancelRequestInput = Partial<CancelRequest>;
export interface ListJobsRequest { states: JobState[]; limit: number; pageToken: string }
export interface ListJobsRequestInput { states?: readonly JobState[]; limit?: number; pageToken?: string }
export interface ListJobsResponse { jobs: Job[]; nextPageToken: string }
export interface ListJobsResponseInput { jobs?: readonly JobInput[]; nextPageToken?: string }
export interface Hello { workerId: string; resumeSessionId: string; interfaces: string[]; attributes: Record<string, string>; totalCapacity: Record<string, bigint>; maxConcurrency: number; sdkVersion: string; heldLeaseIds: string[]; metadata: Record<string, string>; pool: string }
export interface HelloInput extends Partial<Omit<Hello, "interfaces" | "heldLeaseIds">> { interfaces?: readonly string[]; heldLeaseIds?: readonly string[] }
export interface Credit { freeSlots: number }
export type CreditInput = Partial<Credit>;
export interface Load { queued: number; running: number; utilization: number; custom: Record<string, number> }
export type LoadInput = Partial<Load>;
export interface Heartbeat { load?: Load }
export interface HeartbeatInput { load?: LoadInput }
export interface AssignReply { leaseId: string; accepted: boolean; rejectReason: string }
export type AssignReplyInput = Partial<AssignReply>;
export interface CancelAck { leaseId: string }
export type CancelAckInput = Partial<CancelAck>;
export interface Draining { preempting: boolean }
export type DrainingInput = Partial<Draining>;
export type WorkerMessageVariant =
  | { case: "hello"; value: Hello } | { case: "credit"; value: Credit } | { case: "heartbeat"; value: Heartbeat }
  | { case: "assignReply"; value: AssignReply } | { case: "cancelAck"; value: CancelAck } | { case: "draining"; value: Draining };
export type WorkerMessageVariantInput =
  | { case: "hello"; value: HelloInput } | { case: "credit"; value: CreditInput } | { case: "heartbeat"; value: HeartbeatInput }
  | { case: "assignReply"; value: AssignReplyInput } | { case: "cancelAck"; value: CancelAckInput } | { case: "draining"; value: DrainingInput };
export interface WorkerMessage { msg?: WorkerMessageVariant }
export interface WorkerMessageInput { msg?: WorkerMessageVariantInput }
export interface Limits { maxControlMessageBytes: number; maxChunkBytes: number; attemptWindowBytes: number; assignInlineLimit: number }
export type LimitsInput = Partial<Limits>;
export interface Welcome { sessionId: string; generation: bigint; heartbeatIntervalMs: number; heartbeatTimeoutMs: number; limits?: Limits; resumedLeaseIds: string[] }
export interface WelcomeInput extends Partial<Omit<Welcome, "limits" | "resumedLeaseIds">> { limits?: LimitsInput; resumedLeaseIds?: readonly string[] }
export interface Assign { leaseId: string; attemptId: string; jobId: string; attemptNumber: number; generation: bigint; interface: string; params: Uint8Array; reservedCapacity: Record<string, bigint>; metadata: Record<string, string>; inlineInputs: ProtoObject[]; inputsViaAttempt: boolean; streamingInput: boolean; executionDeadlineMs: bigint; totalDeadlineMs: bigint }
export interface AssignInput extends Partial<Omit<Assign, "inlineInputs">> { inlineInputs?: readonly ProtoObjectInput[] }
export interface Cancel { leaseId: string; reason: string }
export type CancelInput = Partial<Cancel>;
export interface Fence { leaseId: string; reason: string }
export type FenceInput = Partial<Fence>;
export interface Drain {}
export type ServerMessageVariant =
  | { case: "welcome"; value: Welcome } | { case: "assign"; value: Assign } | { case: "cancel"; value: Cancel }
  | { case: "fence"; value: Fence } | { case: "drain"; value: Drain };
export type ServerMessageVariantInput =
  | { case: "welcome"; value: WelcomeInput } | { case: "assign"; value: AssignInput } | { case: "cancel"; value: CancelInput }
  | { case: "fence"; value: FenceInput } | { case: "drain"; value?: Drain };
export interface ServerMessage { msg?: ServerMessageVariant }
export interface ServerMessageInput { msg?: ServerMessageVariantInput }
export interface AttemptOpen { leaseId: string; generation: bigint; resumeAfterSequence: bigint }
export type AttemptOpenInput = Partial<AttemptOpen>;
export interface Frame { sequence: bigint; data: Uint8Array; metadata: Record<string, string>; progress: boolean }
export type FrameInput = Partial<Frame>;
export interface ResultChunk { index: number; data: Uint8Array; last: boolean; metadata: Record<string, string>; uri: string }
export type ResultChunkInput = Partial<ResultChunk>;
export interface Succeeded {}
export interface Cancelled {}
export type FinishOutcome = { case: "succeeded"; value: Succeeded } | { case: "failed"; value: ErrorInfo } | { case: "cancelled"; value: Cancelled };
export type FinishOutcomeInput = { case: "succeeded"; value?: Succeeded } | { case: "failed"; value: ErrorInfoInput } | { case: "cancelled"; value?: Cancelled };
export interface Finish { outcome?: FinishOutcome; handlerDurationMs?: bigint }
export interface FinishInput { outcome?: FinishOutcomeInput; handlerDurationMs?: bigint }
export type AttemptUpVariant = { case: "open"; value: AttemptOpen } | { case: "frame"; value: Frame } | { case: "result"; value: ResultChunk } | { case: "finish"; value: Finish };
export type AttemptUpVariantInput = { case: "open"; value: AttemptOpenInput } | { case: "frame"; value: FrameInput } | { case: "result"; value: ResultChunkInput } | { case: "finish"; value: FinishInput };
export interface AttemptUp { msg?: AttemptUpVariant }
export interface AttemptUpInput { msg?: AttemptUpVariantInput }
export interface AttemptOpened { resumeFromSequence: bigint; terminalReplay: boolean }
export type AttemptOpenedInput = Partial<AttemptOpened>;
export interface InputData { sequence: bigint; data: Uint8Array; last: boolean; metadata: Record<string, string>; objectIndex?: number; uri: string; parameterChunk: boolean; objectEnd: boolean }
export type InputDataInput = Partial<InputData>;
export interface Ack { upToSequence: bigint; resultBytes: bigint }
export type AckInput = Partial<Ack>;
export interface AttemptFinished { status: AttemptFinishedStatus; reason: string }
export type AttemptFinishedInput = Partial<AttemptFinished>;
export type AttemptDownVariant = { case: "opened"; value: AttemptOpened } | { case: "input"; value: InputData } | { case: "ack"; value: Ack } | { case: "finished"; value: AttemptFinished };
export type AttemptDownVariantInput = { case: "opened"; value: AttemptOpenedInput } | { case: "input"; value: InputDataInput } | { case: "ack"; value: AckInput } | { case: "finished"; value: AttemptFinishedInput };
export interface AttemptDown { msg?: AttemptDownVariant }
export interface AttemptDownInput { msg?: AttemptDownVariantInput }

// ---------- Wire Primitives ----------

export function utf8ByteLen(str: string): number {
  const len = str.length;
  let bytes = len;
  for (let i = 0; i < len; i++) {
    const c = str.charCodeAt(i);
    if (c < 0x80) continue;
    if (c < 0x800) bytes += 1;
    else if (c >= 0xd800 && c <= 0xdbff && i + 1 < len && (str.charCodeAt(i + 1) & 0xfc00) === 0xdc00) { bytes += 2; i++; }
    else bytes += 2;
  }
  return bytes;
}

const varint32Len = (v: number): number => {
  const u = v >>> 0;
  return u < 0x80 ? 1 : u < 0x4000 ? 2 : u < 0x200000 ? 3 : u < 0x10000000 ? 4 : 5;
};

function varint64Len(v: bigint): number {
  if (v <= MAX_SAFE_BIG) {
    let n = Number(v), c = 1;
    while (n >= 0x80) { n = Math.floor(n / 128); c++; }
    return c;
  }
  let u = v >> 49n, c = 8;
  while (u >= 0x80n) { u >>= 7n; c++; }
  return c;
}

const tagLen = (no: number) => varint32Len(no << 3);
const lenTotal = (no: number, inner: number) => tagLen(no) + varint32Len(inner) + inner;
const enumVarintLen = (v: number) => ((v | 0) < 0 ? 10 : varint32Len(v));
const norm64 = (v: bigint | undefined): bigint => (!v ? 0n : v >= 0n && v <= MAX_SAFE_BIG ? v : BigInt.asUintN(64, v));
const strLen = (no: number, v?: string) => (v ? lenTotal(no, utf8ByteLen(v)) : 0);
const bytesLen = (no: number, v?: Uint8Array) => (v && v.byteLength ? lenTotal(no, v.byteLength) : 0);
const u32Len = (no: number, v?: number) => ((v ?? 0) >>> 0 ? tagLen(no) + varint32Len(v!) : 0);
const u64Len = (no: number, v?: bigint) => { const u = norm64(v); return u === 0n ? 0 : tagLen(no) + varint64Len(u); };
const boolLen = (no: number, v?: boolean) => (v ? tagLen(no) + 1 : 0);
const enumLen = (no: number, v?: number) => ((v ?? 0) | 0 ? tagLen(no) + enumVarintLen(v!) : 0);
const dblLen = (no: number, v?: number) => (v === undefined || v === 0 ? 0 : tagLen(no) + 8);
const rstrLen = (no: number, items?: readonly string[]) => {
  let n = 0;
  if (items) for (let i = 0; i < items.length; i++) n += lenTotal(no, utf8ByteLen(items[i]!));
  return n;
};
const renumLen = (no: number, items?: readonly number[]) => {
  if (!items?.length) return 0;
  let n = 0;
  for (let i = 0; i < items.length; i++) n += enumVarintLen(items[i]!);
  return lenTotal(no, n);
};
const mapValLen = (v: any, vk: number) => (vk === SMAP ? strLen(2, v) : vk === IMAP ? u64Len(2, v) : dblLen(2, v));
const mapLen = (no: number, map: Record<string, any> | undefined, vk: number) => {
  if (!map) return 0;
  let total = 0;
  for (const k in map) total += lenTotal(no, strLen(1, k) + mapValLen(map[k], vk));
  return total;
};
const segLen = (v: Uint8Array | readonly Uint8Array[]) => {
  if (v instanceof Uint8Array) return v.byteLength;
  let sum = 0;
  for (let i = 0; i < v.length; i++) sum += v[i]!.byteLength;
  return sum;
};

function compareBytesLex(a: Uint8Array, b: Uint8Array): number {
  const min = Math.min(a.byteLength, b.byteLength);
  for (let i = 0; i < min; i++) { const d = a[i]! - b[i]!; if (d !== 0) return d; }
  return a.byteLength - b.byteLength;
}

function sortedMapKeys(record: Record<string, unknown>): string[] {
  const keys = globalThis.Object.keys(record);
  if (keys.length <= 1) return keys;
  for (let i = 0; i < keys.length; i++) {
    const k = keys[i]!;
    for (let j = 0; j < k.length; j++) {
      if (k.charCodeAt(j) >= 0x80) {
        return keys.map((key) => ({ key, b: utf8Encoder.encode(key) })).sort((x, y) => compareBytesLex(x.b, y.b)).map((e) => e.key);
      }
    }
  }
  return keys.sort();
}

function setMapProp<V>(target: Record<string, V>, key: string, value: V): void {
  if (key === "__proto__") globalThis.Object.defineProperty(target, key, { value, enumerable: true, writable: true, configurable: true });
  else target[key] = value;
}

class ProtoWriter {
  readonly buf: Uint8Array;
  readonly lens: number[] | null;
  pos = 0;
  li = 0;

  constructor(size: number, lens: number[] | null) { this.buf = new Uint8Array(size); this.lens = lens; }

  v32(value: number): void {
    let u = value >>> 0;
    while (u >= 0x80) { this.buf[this.pos++] = (u & 0x7f) | 0x80; u >>>= 7; }
    this.buf[this.pos++] = u;
  }

  v64(value: bigint): void {
    if (value <= MAX_SAFE_BIG) {
      let n = Number(value);
      while (n >= 0x80) { this.buf[this.pos++] = (n % 128) | 0x80; n = Math.floor(n / 128); }
      this.buf[this.pos++] = n;
      return;
    }
    let u = value;
    while (u >= 0x80n) { this.buf[this.pos++] = Number(u & 0x7fn) | 0x80; u >>= 7n; }
    this.buf[this.pos++] = Number(u);
  }

  enumVal(v: number): void { const i = v | 0; if (i < 0) this.v64(BigInt.asUintN(64, BigInt(i))); else this.v32(i); }
  tag(no: number, wt: number): void { this.v32((no << 3) | wt); }
  hdr(no: number, len: number): void { this.v32((no << 3) | WIRE_LEN); this.v32(len); }
  raw(b: Uint8Array): void { if (b.byteLength) { this.buf.set(b, this.pos); this.pos += b.byteLength; } }
  u32(no: number, v?: number): void { const u = (v ?? 0) >>> 0; if (u) { this.tag(no, WIRE_VARINT); this.v32(u); } }
  u64(no: number, v?: bigint): void { const u = norm64(v); if (u) { this.tag(no, WIRE_VARINT); this.v64(u); } }
  bool(no: number, v?: boolean): void { if (v) { this.tag(no, WIRE_VARINT); this.buf[this.pos++] = 1; } }
  enm(no: number, v?: number): void { const i = (v ?? 0) | 0; if (i) { this.tag(no, WIRE_VARINT); this.enumVal(i); } }
  dbl(no: number, v?: number): void {
    if (v === undefined || v === 0) return;
    this.tag(no, WIRE_64BIT);
    F64_VIEW.setFloat64(0, v, true);
    this.buf.set(F64_BYTES, this.pos);
    this.pos += 8;
  }
  str(no: number, v?: string): void { if (v) this.astr(no, v); }
  astr(no: number, v: string): void {
    const n = v.length;
    if (n === 0) { this.hdr(no, 0); return; }
    this.v32((no << 3) | WIRE_LEN);
    if (n < 128) {
      const lenPos = this.pos;
      let p = lenPos + 1, i = 0;
      for (; i < n; i++) { const c = v.charCodeAt(i); if (c >= 0x80) break; this.buf[p++] = c; }
      if (i === n) { this.buf[lenPos] = n; this.pos = p; return; }
      this.pos = lenPos;
    }
    this.v32(utf8ByteLen(v));
    this.pos += utf8Encoder.encodeInto(v, this.buf.subarray(this.pos)).written;
  }
  bytes(no: number, v?: Uint8Array): void { if (v && v.byteLength) { this.hdr(no, v.byteLength); this.raw(v); } }
  abytes(no: number, v: Uint8Array | readonly Uint8Array[]): void {
    this.hdr(no, segLen(v));
    if (v instanceof Uint8Array) this.raw(v);
    else for (let i = 0; i < v.length; i++) this.raw(v[i]!);
  }
  rstr(no: number, items?: readonly string[]): void { if (items) for (let i = 0; i < items.length; i++) this.astr(no, items[i]!); }
  renum(no: number, items?: readonly number[]): void {
    if (!items?.length) return;
    let n = 0;
    for (let i = 0; i < items.length; i++) n += enumVarintLen(items[i]!);
    this.hdr(no, n);
    for (let i = 0; i < items.length; i++) this.enumVal(items[i]!);
  }
  map(no: number, map: Record<string, any> | undefined, vk: number): void {
    if (!map) return;
    const keys = sortedMapKeys(map);
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i]!, v = map[k];
      this.hdr(no, strLen(1, k) + mapValLen(v, vk));
      this.str(1, k);
      if (vk === SMAP) this.str(2, v);
      else if (vk === IMAP) this.u64(2, v);
      else this.dbl(2, v);
    }
  }
}

class ProtoReader {
  readonly buf: Uint8Array;
  pos = 0;
  fn = 0;
  wt = 0;
  constructor(buf: Uint8Array) { this.buf = buf; }

  readVarint64(end: number): bigint {
    const buf = this.buf;
    let p = this.pos;
    if (p >= end) throw new ProtoDecodeError("unexpected EOF while reading varint");
    let b = buf[p++]!;
    if (b < 0x80) { this.pos = p; return b === 0 ? 0n : BigInt(b); }
    let lo = b & 0x7f, shift = 7;
    while (shift < 28) {
      if (p >= end) throw new ProtoDecodeError("unexpected EOF while reading varint");
      b = buf[p++]!;
      lo |= (b & 0x7f) << shift;
      if (b < 0x80) { this.pos = p; return BigInt(lo); }
      shift += 7;
    }
    this.pos = p;
    let result = BigInt(lo);
    for (let i = 4; i < 10; i++) {
      if (this.pos >= end) throw new ProtoDecodeError("unexpected EOF while reading varint");
      b = buf[this.pos++]!;
      if (i === 9 && b > 0x01) throw new ProtoDecodeError("varint exceeds 64-bit integer range");
      result |= BigInt(b & 0x7f) << BigInt(i * 7);
      if ((b & 0x80) === 0) return result;
    }
    throw new ProtoDecodeError("varint exceeds 10 bytes");
  }

  readTag(end: number): void {
    const p = this.pos;
    let tag: number;
    if (p < end && this.buf[p]! < 0x80) { tag = this.buf[p]!; this.pos = p + 1; }
    else {
      const raw = this.readVarint64(end);
      if (raw > 0xffffffffn) throw new ProtoDecodeError("field tag exceeds 32 bits");
      tag = Number(raw) >>> 0;
    }
    const fn = tag >>> 3, wt = tag & 0x07;
    if (fn === 0) throw new ProtoDecodeError("invalid protobuf field number 0");
    if (wt !== WIRE_VARINT && wt !== WIRE_64BIT && wt !== WIRE_LEN && wt !== WIRE_32BIT) throw new ProtoDecodeError(`invalid protobuf wire type ${wt}`);
    this.fn = fn; this.wt = wt;
  }

  want(expected: number): void { if (this.wt !== expected) throw new ProtoDecodeError(`unexpected wire type ${this.wt} (expected ${expected})`); }

  readSubEnd(end: number): number {
    const p = this.pos;
    let len: number;
    if (p < end && this.buf[p]! < 0x80) { len = this.buf[p]!; this.pos = p + 1; }
    else {
      const len64 = this.readVarint64(end);
      if (len64 > BigInt(end - this.pos)) throw new ProtoDecodeError("length-delimited field exceeds buffer bounds");
      len = Number(len64);
    }
    if (len > end - this.pos) throw new ProtoDecodeError("length-delimited field exceeds buffer bounds");
    return this.pos + len;
  }

  readUint32(end: number): number {
    if (this.pos < end && this.buf[this.pos]! < 0x80) return this.buf[this.pos++]!;
    return Number(this.readVarint64(end) & 0xffffffffn) >>> 0;
  }
  readUint64(end: number): bigint { return this.readVarint64(end); }
  readInt64(end: number): bigint { return BigInt.asIntN(64, this.readVarint64(end)); }
  readEnum(end: number): number {
    if (this.pos < end && this.buf[this.pos]! < 0x80) return this.buf[this.pos++]!;
    return Number(BigInt.asIntN(32, this.readVarint64(end)));
  }
  readBool(end: number): boolean {
    if (this.pos < end && this.buf[this.pos]! < 0x80) return this.buf[this.pos++]! !== 0;
    return this.readVarint64(end) !== 0n;
  }
  readDouble(end: number): number {
    if (this.pos + 8 > end) throw new ProtoDecodeError("unexpected EOF while reading 64-bit double");
    F64_BYTES.set(this.buf.subarray(this.pos, this.pos + 8));
    this.pos += 8;
    return F64_VIEW.getFloat64(0, true);
  }
  readBytes(end: number): Uint8Array {
    const subEnd = this.readSubEnd(end);
    if (subEnd === this.pos) return EMPTY_BYTES;
    const out = this.buf.slice(this.pos, subEnd);
    this.pos = subEnd;
    return out;
  }
  readString(end: number): string {
    const subEnd = this.readSubEnd(end), start = this.pos;
    if (subEnd === start) return "";
    this.pos = subEnd;
    try { return fatalUtf8Decoder.decode(this.buf.subarray(start, subEnd)); }
    catch { throw new ProtoDecodeError("invalid UTF-8 in protobuf string field"); }
  }
  skipField(wt: number, end: number): void {
    if (wt === WIRE_VARINT) this.readVarint64(end);
    else if (wt === WIRE_64BIT) { if (this.pos + 8 > end) throw new ProtoDecodeError("unexpected EOF skipping 64-bit field"); this.pos += 8; }
    else if (wt === WIRE_LEN) this.pos = this.readSubEnd(end);
    else if (wt === WIRE_32BIT) { if (this.pos + 4 > end) throw new ProtoDecodeError("unexpected EOF skipping 32-bit field"); this.pos += 4; }
    else throw new ProtoDecodeError(`unsupported wire type ${wt}`);
  }
  readMapEntry(end: number, target: Record<string, any>, vk: number): void {
    const subEnd = this.readSubEnd(end);
    let key = "", val: any = vk === SMAP ? "" : vk === IMAP ? 0n : 0;
    while (this.pos < subEnd) {
      this.readTag(subEnd);
      if (this.fn === 1) { this.want(WIRE_LEN); key = this.readString(subEnd); }
      else if (this.fn === 2) {
        if (vk === SMAP) { this.want(WIRE_LEN); val = this.readString(subEnd); }
        else if (vk === IMAP) { this.want(WIRE_VARINT); val = this.readInt64(subEnd); }
        else { this.want(WIRE_64BIT); val = this.readDouble(subEnd); }
      } else this.skipField(this.wt, subEnd);
    }
    setMapProp(target, key, val);
  }
}

// ---------- Schema-driven codec ----------

const STR = 0, BYTES = 1, U32 = 2, U64 = 3, BOOL = 4, ENUM = 5, DBL = 6, RSTR = 7, SMAP = 8, IMAP = 9, DMAP = 10, MSG = 11, RMSG = 12, RENUM = 13, OPT32 = 14, ONEOF = 15, VARIANT = 16, OPT64 = 17;
const WIRE_OF = [2, 2, 0, 0, 0, 0, 1, 2, 2, 2, 2, 2, 2, 2, 0, 2, 2, 0];

interface Field { no: number; name: string; kind: number; sub: Schema | null; cases?: Record<string, Field>; case?: string }
interface Codec { len(m: any): number; write(w: ProtoWriter, m: any): void; read(r: ProtoReader, end: number, out?: any): any }
interface Schema { fields: Field[]; byNo: (Field | undefined)[]; tpl: Record<string, unknown>; containers: Field[]; c: Codec | null }
type FieldDef = [no: number, name: string, kind: number, sub?: Schema | [no: number, name: string, sub: Schema][]];

function def(defs: FieldDef[], c: Codec | null = null): Schema {
  const s: Schema = { fields: [], byNo: [], tpl: {}, containers: [], c };
  for (const [no, name, kind, sub] of defs) {
    if (kind === ONEOF) {
      const cases: Record<string, Field> = globalThis.Object.create(null);
      for (const [vno, vcase, vsub] of sub as [number, string, Schema][]) {
        cases[vcase] = s.byNo[vno] = { no: vno, name, kind: VARIANT, sub: vsub, case: vcase };
      }
      s.fields.push({ no, name, kind, sub: null, cases });
      continue;
    }
    const f: Field = { no, name, kind, sub: (sub as Schema | undefined) ?? null };
    s.fields.push(f);
    s.byNo[no] = f;
    if (kind === MSG || kind === OPT32 || kind === OPT64) continue;
    if (kind >= RSTR && kind <= RENUM) { s.tpl[name] = undefined; s.containers.push(f); }
    else s.tpl[name] = kind === STR ? "" : kind === BYTES ? EMPTY_BYTES : kind === U64 ? 0n : kind === BOOL ? false : 0;
  }
  return s;
}

function mk(s: Schema): any {
  const o: any = { ...s.tpl };
  for (const f of s.containers) o[f.name] = f.kind === RSTR || f.kind === RMSG || f.kind === RENUM ? [] : {};
  return o;
}

function lenSub(no: number, s: Schema, m: any, L: number[] | null): number {
  const slot = L ? (L.push(0), L.length - 1) : 0;
  const n = lenMsg(s, m, L);
  if (L) L[slot] = n;
  return lenTotal(no, n);
}

function writeSub(w: ProtoWriter, no: number, s: Schema, m: any): void {
  w.hdr(no, w.lens![w.li++]!);
  writeMsg(w, s, m);
}

function lenMsg(s: Schema, m: any, L: number[] | null): number {
  if (s.c) return s.c.len(m);
  let n = 0;
  for (let i = 0; i < s.fields.length; i++) {
    const f = s.fields[i]!, v = m[f.name];
    if (v === undefined) continue;
    const no = f.no;
    switch (f.kind) {
      case STR: n += strLen(no, v); break;
      case BYTES: n += bytesLen(no, v); break;
      case U32: n += u32Len(no, v); break;
      case U64: n += u64Len(no, v); break;
      case BOOL: n += boolLen(no, v); break;
      case ENUM: n += enumLen(no, v); break;
      case DBL: n += dblLen(no, v); break;
      case RSTR: n += rstrLen(no, v); break;
      case SMAP: case IMAP: case DMAP: n += mapLen(no, v, f.kind); break;
      case RENUM: n += renumLen(no, v); break;
      case OPT32: n += tagLen(no) + varint32Len(v >>> 0); break;
      case OPT64: n += tagLen(no) + varint64Len(norm64(v)); break;
      case MSG: n += lenSub(no, f.sub!, v, L); break;
      case RMSG: for (let j = 0; j < v.length; j++) n += lenSub(no, f.sub!, v[j], L); break;
      case ONEOF: { const vf = f.cases![v.case]; if (vf) n += lenSub(vf.no, vf.sub!, v.value ?? EMPTY_OBJ, L); break; }
    }
  }
  return n;
}

function writeMsg(w: ProtoWriter, s: Schema, m: any): void {
  if (s.c) return s.c.write(w, m);
  for (let i = 0; i < s.fields.length; i++) {
    const f = s.fields[i]!, v = m[f.name];
    if (v === undefined) continue;
    const no = f.no;
    switch (f.kind) {
      case STR: w.str(no, v); break;
      case BYTES: w.bytes(no, v); break;
      case U32: w.u32(no, v); break;
      case U64: w.u64(no, v); break;
      case BOOL: w.bool(no, v); break;
      case ENUM: w.enm(no, v); break;
      case DBL: w.dbl(no, v); break;
      case RSTR: w.rstr(no, v); break;
      case SMAP: case IMAP: case DMAP: w.map(no, v, f.kind); break;
      case RENUM: w.renum(no, v); break;
      case OPT32: w.tag(no, WIRE_VARINT); w.v32(v >>> 0); break;
      case OPT64: w.tag(no, WIRE_VARINT); w.v64(norm64(v)); break;
      case MSG: writeSub(w, no, f.sub!, v); break;
      case RMSG: for (let j = 0; j < v.length; j++) writeSub(w, no, f.sub!, v[j]); break;
      case ONEOF: { const vf = f.cases![v.case]; if (vf) writeSub(w, vf.no, vf.sub!, v.value ?? EMPTY_OBJ); break; }
    }
  }
}

function readMsg(s: Schema, r: ProtoReader, end: number, out?: any): any {
  if (s.c) return s.c.read(r, end, out);
  out ??= mk(s);
  while (r.pos < end) {
    r.readTag(end);
    const f = s.byNo[r.fn];
    if (!f) { r.skipField(r.wt, end); continue; }
    if (f.kind === RENUM) {
      if (r.wt === WIRE_LEN) { const se = r.readSubEnd(end); while (r.pos < se) out[f.name].push(r.readEnum(se)); }
      else if (r.wt === WIRE_VARINT) out[f.name].push(r.readEnum(end));
      else r.want(WIRE_LEN);
      continue;
    }
    r.want(WIRE_OF[f.kind]!);
    switch (f.kind) {
      case STR: out[f.name] = r.readString(end); break;
      case BYTES: out[f.name] = r.readBytes(end); break;
      case U32: case OPT32: out[f.name] = r.readUint32(end); break;
      case U64: case OPT64: out[f.name] = r.readUint64(end); break;
      case BOOL: out[f.name] = r.readBool(end); break;
      case ENUM: out[f.name] = r.readEnum(end); break;
      case DBL: out[f.name] = r.readDouble(end); break;
      case RSTR: out[f.name].push(r.readString(end)); break;
      case SMAP: case IMAP: case DMAP: r.readMapEntry(end, out[f.name], f.kind); break;
      case MSG: out[f.name] = readMsg(f.sub!, r, r.readSubEnd(end), out[f.name]); break;
      case RMSG: out[f.name].push(readMsg(f.sub!, r, r.readSubEnd(end))); break;
      case VARIANT: {
        const prev = out[f.name];
        out[f.name] = { case: f.case, value: readMsg(f.sub!, r, r.readSubEnd(end), prev?.case === f.case ? prev.value : undefined) };
        break;
      }
    }
  }
  return out;
}

function enc(s: Schema, m: any, prefix = -1): Uint8Array {
  const L = s.c ? null : [];
  const n = lenMsg(s, m, L);
  if (n === 0 && prefix < 0) return new Uint8Array(0);
  const w = new ProtoWriter(n + (prefix >= 0 ? 1 : 0), L);
  if (prefix >= 0) w.buf[w.pos++] = prefix;
  writeMsg(w, s, m);
  return w.buf;
}
const dec = (s: Schema, buf: Uint8Array): any => readMsg(s, new ProtoReader(buf), buf.byteLength);
type Triple<I, O> = [(m: I) => number, (m: I) => Uint8Array, (buf: Uint8Array) => O];
type EmptyTriple<O> = [(m?: O) => number, (m?: O) => Uint8Array, (buf: Uint8Array) => O];
const codec = <I, O>(s: Schema): Triple<I, O> => [(m) => lenMsg(s, m, null), (m) => enc(s, m), (b) => dec(s, b)];
const emptyCodec = <O>(s: Schema): EmptyTriple<O> => [(m?: O) => lenMsg(s, m ?? EMPTY_OBJ, null), (m?: O) => enc(s, m ?? EMPTY_OBJ), (b) => dec(s, b)];

const objectCodec: Codec = {
  len: (m: SegmentedObjectInput) => (!m.body ? 0 : m.body.case === "inline" ? lenTotal(1, segLen(m.body.value)) : lenTotal(2, utf8ByteLen(m.body.value))) + mapLen(3, m.metadata, SMAP),
  write(w, m: SegmentedObjectInput) {
    if (m.body) { if (m.body.case === "inline") w.abytes(1, m.body.value); else w.astr(2, m.body.value); }
    w.map(3, m.metadata, SMAP);
  },
  read(r, end, out: ProtoObject = { metadata: {} }) {
    while (r.pos < end) {
      r.readTag(end);
      if (r.fn === 1) { r.want(WIRE_LEN); out.body = { case: "inline", value: r.readBytes(end) }; }
      else if (r.fn === 2) { r.want(WIRE_LEN); out.body = { case: "uri", value: r.readString(end) }; }
      else if (r.fn === 3) { r.want(WIRE_LEN); r.readMapEntry(end, out.metadata, SMAP); }
      else r.skipField(r.wt, end);
    }
    return out;
  },
};

// ---------- Message schemas (matching execution.proto) ----------

const S_Empty = def([]);
const S_Object = def([], objectCodec);
const S_Demand = def([[1, "interface", STR], [2, "requiredAttributes", SMAP], [3, "preferredAttributes", SMAP], [4, "requiredCapacity", IMAP], [5, "affinityKey", STR]]);
const S_ExecutionPolicy = def([[1, "durability", ENUM], [2, "priority", U32], [3, "queueTimeoutMs", U64], [4, "executionTimeoutMs", U64], [5, "totalTimeoutMs", U64], [6, "spilloverAfterMs", U64], [7, "maxAttempts", U32], [8, "fairnessKey", STR], [9, "concurrencyKey", STR]]);
const S_JobSpec = def([[1, "demand", MSG, S_Demand], [2, "inputs", RMSG, S_Object], [3, "params", BYTES], [4, "policy", MSG, S_ExecutionPolicy], [5, "metadata", SMAP]]);
const S_ErrorInfo = def([[1, "code", STR], [2, "message", STR], [3, "retryable", BOOL]]);
const S_Job = def([[1, "jobId", STR], [2, "state", ENUM], [3, "durability", ENUM], [4, "interface", STR], [5, "attemptCount", U32], [6, "currentAttemptId", STR], [7, "currentWorkerId", STR], [8, "createdAtMs", U64], [9, "updatedAtMs", U64], [10, "error", MSG, S_ErrorInfo], [11, "outputs", RMSG, S_Object], [12, "metadata", SMAP], [13, "specHash", STR], [14, "namespace", STR]]);
const S_SubmitRequest = def([[1, "jobId", STR], [2, "conflictPolicy", ENUM], [3, "spec", MSG, S_JobSpec]]);
const S_SubmitResponse = def([[1, "job", MSG, S_Job], [2, "created", BOOL]]);
const S_InvokeStart = def([[1, "spec", MSG, S_JobSpec], [2, "streamingInput", BOOL]]);
const S_InputChunk = def([[1, "data", BYTES], [2, "metadata", SMAP]]);
const S_InvokeRequest = def([[0, "msg", ONEOF, [[1, "start", S_InvokeStart], [2, "input", S_InputChunk], [3, "inputEnd", S_Empty]]]]);
const S_Assigned = def([[1, "workerId", STR], [2, "attemptNumber", U32]]);
const S_Output = def([[1, "data", BYTES], [2, "metadata", SMAP], [3, "progress", BOOL]]);
const S_AttemptRestarted = def([[1, "previousAttemptId", STR], [2, "reason", MSG, S_ErrorInfo]]);
const S_ExecutionFinished = def([[1, "state", ENUM], [2, "outputs", RMSG, S_Object], [3, "error", MSG, S_ErrorInfo]]);
const S_ExecutionEvent = def([[1, "jobId", STR], [2, "sequence", U64], [3, "attemptId", STR], [4, "atMs", U64], [0, "event", ONEOF, [[10, "accepted", S_Empty], [11, "assigned", S_Assigned], [12, "output", S_Output], [13, "attemptRestarted", S_AttemptRestarted], [14, "finished", S_ExecutionFinished]]]]);
const S_WatchRequest = def([[1, "jobId", STR], [2, "afterSequence", U64]]);
const S_GetJobRequest = def([[1, "jobId", STR], [2, "includeOutputs", BOOL]]);
const S_CancelRequest = def([[1, "jobId", STR], [2, "reason", STR]]);
const S_ListJobsRequest = def([[1, "states", RENUM], [2, "limit", U32], [3, "pageToken", STR]]);
const S_ListJobsResponse = def([[1, "jobs", RMSG, S_Job], [2, "nextPageToken", STR]]);
const S_Hello = def([[1, "workerId", STR], [2, "resumeSessionId", STR], [3, "interfaces", RSTR], [4, "attributes", SMAP], [5, "totalCapacity", IMAP], [6, "maxConcurrency", U32], [7, "sdkVersion", STR], [8, "heldLeaseIds", RSTR], [9, "metadata", SMAP], [10, "pool", STR]]);
const S_Credit = def([[1, "freeSlots", U32]]);
const S_Load = def([[1, "queued", U32], [2, "running", U32], [3, "utilization", DBL], [4, "custom", DMAP]]);
const S_Heartbeat = def([[1, "load", MSG, S_Load]]);
const S_AssignReply = def([[1, "leaseId", STR], [2, "accepted", BOOL], [3, "rejectReason", STR]]);
const S_CancelAck = def([[1, "leaseId", STR]]);
const S_Draining = def([[1, "preempting", BOOL]]);
const S_WorkerMessage = def([[0, "msg", ONEOF, [[1, "hello", S_Hello], [2, "credit", S_Credit], [3, "heartbeat", S_Heartbeat], [4, "assignReply", S_AssignReply], [5, "cancelAck", S_CancelAck], [6, "draining", S_Draining]]]]);
const S_Limits = def([[1, "maxControlMessageBytes", U32], [2, "maxChunkBytes", U32], [3, "attemptWindowBytes", U32], [4, "assignInlineLimit", U32]]);
const S_Welcome = def([[1, "sessionId", STR], [2, "generation", U64], [3, "heartbeatIntervalMs", U32], [4, "heartbeatTimeoutMs", U32], [5, "limits", MSG, S_Limits], [6, "resumedLeaseIds", RSTR]]);
const S_Assign = def([[1, "leaseId", STR], [2, "attemptId", STR], [3, "jobId", STR], [4, "attemptNumber", U32], [5, "generation", U64], [6, "interface", STR], [7, "params", BYTES], [8, "reservedCapacity", IMAP], [9, "metadata", SMAP], [10, "inlineInputs", RMSG, S_Object], [11, "inputsViaAttempt", BOOL], [12, "streamingInput", BOOL], [13, "executionDeadlineMs", U64], [14, "totalDeadlineMs", U64]]);
const S_Cancel = def([[1, "leaseId", STR], [2, "reason", STR]]);
const S_ServerMessage = def([[0, "msg", ONEOF, [[1, "welcome", S_Welcome], [2, "assign", S_Assign], [3, "cancel", S_Cancel], [4, "fence", S_Cancel], [5, "drain", S_Empty]]]]);
const S_AttemptOpen = def([[1, "leaseId", STR], [2, "generation", U64], [3, "resumeAfterSequence", U64]]);
const S_Frame = def([[1, "sequence", U64], [2, "data", BYTES], [3, "metadata", SMAP], [4, "progress", BOOL]]);
const S_ResultChunk = def([[1, "index", U32], [2, "data", BYTES], [3, "last", BOOL], [4, "metadata", SMAP], [5, "uri", STR]]);
const S_Finish = def([[0, "outcome", ONEOF, [[1, "succeeded", S_Empty], [2, "failed", S_ErrorInfo], [3, "cancelled", S_Empty]]], [4, "handlerDurationMs", OPT64]]);
const S_AttemptUp = def([[0, "msg", ONEOF, [[1, "open", S_AttemptOpen], [2, "frame", S_Frame], [3, "result", S_ResultChunk], [5, "finish", S_Finish]]]]);
const S_AttemptOpened = def([[1, "resumeFromSequence", U64], [2, "terminalReplay", BOOL]]);
const S_InputData = def([[1, "sequence", U64], [2, "data", BYTES], [3, "last", BOOL], [4, "metadata", SMAP], [5, "objectIndex", OPT32], [6, "uri", STR], [7, "parameterChunk", BOOL], [8, "objectEnd", BOOL]]);
const S_Ack = def([[1, "upToSequence", U64], [2, "resultBytes", U64]]);
const S_AttemptFinished = def([[1, "status", ENUM], [2, "reason", STR]]);
const S_AttemptDown = def([[0, "msg", ONEOF, [[1, "opened", S_AttemptOpened], [2, "input", S_InputData], [3, "ack", S_Ack], [4, "finished", S_AttemptFinished]]]]);

// ---------- Public encode / decode API ----------

export const [encodedLenObject, encodeObject, decodeObject] = codec<ProtoObjectInput, ProtoObject>(S_Object);
export const [encodedLenDemand, encodeDemand, decodeDemand] = codec<DemandInput, Demand>(S_Demand);
export const [encodedLenExecutionPolicy, encodeExecutionPolicy, decodeExecutionPolicy] = codec<ExecutionPolicyInput, ExecutionPolicy>(S_ExecutionPolicy);
export const [encodedLenJobSpec, encodeJobSpec, decodeJobSpec] = codec<JobSpecInput, JobSpec>(S_JobSpec);
export const [encodedLenErrorInfo, encodeErrorInfo, decodeErrorInfo] = codec<ErrorInfoInput, ErrorInfo>(S_ErrorInfo);
export const [encodedLenJob, encodeJob, decodeJob] = codec<JobInput, Job>(S_Job);
export const [encodedLenSubmitRequest, encodeSubmitRequest, decodeSubmitRequest] = codec<SubmitRequestInput, SubmitRequest>(S_SubmitRequest);
export const [encodedLenSubmitResponse, encodeSubmitResponse, decodeSubmitResponse] = codec<SubmitResponseInput, SubmitResponse>(S_SubmitResponse);
export const [encodedLenInvokeStart, encodeInvokeStart, decodeInvokeStart] = codec<InvokeStartInput, InvokeStart>(S_InvokeStart);
export const [encodedLenInputChunk, encodeInputChunk, decodeInputChunk] = codec<InputChunkInput, InputChunk>(S_InputChunk);
export const [encodedLenInputEnd, encodeInputEnd, decodeInputEnd] = emptyCodec<InputEnd>(S_Empty);
export const [encodedLenInvokeRequest, encodeInvokeRequest, decodeInvokeRequest] = codec<InvokeRequestInput, InvokeRequest>(S_InvokeRequest);
export const [encodedLenAccepted, encodeAccepted, decodeAccepted] = emptyCodec<Accepted>(S_Empty);
export const [encodedLenAssigned, encodeAssigned, decodeAssigned] = codec<AssignedInput, Assigned>(S_Assigned);
export const [encodedLenOutput, encodeOutput, decodeOutput] = codec<OutputInput, Output>(S_Output);
export const [encodedLenAttemptRestarted, encodeAttemptRestarted, decodeAttemptRestarted] = codec<AttemptRestartedInput, AttemptRestarted>(S_AttemptRestarted);
export const [encodedLenExecutionFinished, encodeExecutionFinished, decodeExecutionFinished] = codec<ExecutionFinishedInput, ExecutionFinished>(S_ExecutionFinished);
export const [encodedLenExecutionEvent, encodeExecutionEvent, decodeExecutionEvent] = codec<ExecutionEventInput, ExecutionEvent>(S_ExecutionEvent);
export const [encodedLenWatchRequest, encodeWatchRequest, decodeWatchRequest] = codec<WatchRequestInput, WatchRequest>(S_WatchRequest);
export const [encodedLenGetJobRequest, encodeGetJobRequest, decodeGetJobRequest] = codec<GetJobRequestInput, GetJobRequest>(S_GetJobRequest);
export const [encodedLenCancelRequest, encodeCancelRequest, decodeCancelRequest] = codec<CancelRequestInput, CancelRequest>(S_CancelRequest);
export const [encodedLenListJobsRequest, encodeListJobsRequest, decodeListJobsRequest] = codec<ListJobsRequestInput, ListJobsRequest>(S_ListJobsRequest);
export const [encodedLenListJobsResponse, encodeListJobsResponse, decodeListJobsResponse] = codec<ListJobsResponseInput, ListJobsResponse>(S_ListJobsResponse);
export const [encodedLenHello, encodeHello, decodeHello] = codec<HelloInput, Hello>(S_Hello);
export const [encodedLenCredit, encodeCredit, decodeCredit] = codec<CreditInput, Credit>(S_Credit);
export const [encodedLenLoad, encodeLoad, decodeLoad] = codec<LoadInput, Load>(S_Load);
export const [encodedLenHeartbeat, encodeHeartbeat, decodeHeartbeat] = codec<HeartbeatInput, Heartbeat>(S_Heartbeat);
export const [encodedLenAssignReply, encodeAssignReply, decodeAssignReply] = codec<AssignReplyInput, AssignReply>(S_AssignReply);
export const [encodedLenCancelAck, encodeCancelAck, decodeCancelAck] = codec<CancelAckInput, CancelAck>(S_CancelAck);
export const [encodedLenDraining, encodeDraining, decodeDraining] = codec<DrainingInput, Draining>(S_Draining);
export const [encodedLenWorkerMessage, encodeWorkerMessage, decodeWorkerMessage] = codec<WorkerMessageInput, WorkerMessage>(S_WorkerMessage);
export const [encodedLenLimits, encodeLimits, decodeLimits] = codec<LimitsInput, Limits>(S_Limits);
export const [encodedLenWelcome, encodeWelcome, decodeWelcome] = codec<WelcomeInput, Welcome>(S_Welcome);
export const [encodedLenAssign, encodeAssign, decodeAssign] = codec<AssignInput, Assign>(S_Assign);
export const [encodedLenCancel, encodeCancel, decodeCancel] = codec<CancelInput, Cancel>(S_Cancel);
export const [encodedLenFence, encodeFence, decodeFence] = codec<FenceInput, Fence>(S_Cancel);
export const [encodedLenDrain, encodeDrain, decodeDrain] = emptyCodec<Drain>(S_Empty);
export const [encodedLenServerMessage, encodeServerMessage, decodeServerMessage] = codec<ServerMessageInput, ServerMessage>(S_ServerMessage);
export const [encodedLenAttemptOpen, encodeAttemptOpen, decodeAttemptOpen] = codec<AttemptOpenInput, AttemptOpen>(S_AttemptOpen);
export const [encodedLenFrame, encodeFrame, decodeFrame] = codec<FrameInput, Frame>(S_Frame);
export const [encodedLenResultChunk, encodeResultChunk, decodeResultChunk] = codec<ResultChunkInput, ResultChunk>(S_ResultChunk);
export const [encodedLenSucceeded, encodeSucceeded, decodeSucceeded] = emptyCodec<Succeeded>(S_Empty);
export const [encodedLenCancelled, encodeCancelled, decodeCancelled] = emptyCodec<Cancelled>(S_Empty);
export const [encodedLenFinish, encodeFinish, decodeFinish] = codec<FinishInput, Finish>(S_Finish);
export const [encodedLenAttemptUp, encodeAttemptUp, decodeAttemptUp] = codec<AttemptUpInput, AttemptUp>(S_AttemptUp);
export const [encodedLenAttemptOpened, encodeAttemptOpened, decodeAttemptOpened] = codec<AttemptOpenedInput, AttemptOpened>(S_AttemptOpened);
export const [encodedLenInputData, encodeInputData, decodeInputData] = codec<InputDataInput, InputData>(S_InputData);
export const [encodedLenAck, encodeAck, decodeAck] = codec<AckInput, Ack>(S_Ack);
export const [encodedLenAttemptFinished, encodeAttemptFinished, decodeAttemptFinished] = codec<AttemptFinishedInput, AttemptFinished>(S_AttemptFinished);
export const [encodedLenAttemptDown, encodeAttemptDown, decodeAttemptDown] = codec<AttemptDownInput, AttemptDown>(S_AttemptDown);

// ---------- WebSocket Downstream Framing ----------

export type WsFrame = { kind: "data"; payload: Uint8Array } | { kind: "error"; code: number; message: string };

export function encodeWsDataFrame(payload: Uint8Array): Uint8Array {
  const out = new Uint8Array(1 + payload.byteLength);
  out[0] = 0x00;
  out.set(payload, 1);
  return out;
}

export function encodeWsErrorFrame(code: number, message: string): Uint8Array {
  const msgBytes = utf8ByteLen(message);
  const out = new Uint8Array(2 + msgBytes);
  out[0] = 0x01;
  out[1] = code & 0xff;
  if (msgBytes > 0) utf8Encoder.encodeInto(message, out.subarray(2));
  return out;
}

export function decodeWsFrame(frame: Uint8Array): WsFrame {
  if (frame.byteLength < 1) throw new ProtoDecodeError("empty WebSocket frame");
  if (frame[0] === 0x00) return { kind: "data", payload: frame.subarray(1) };
  if (frame[0] === 0x01) {
    if (frame.byteLength < 2) throw new ProtoDecodeError("truncated WebSocket error frame");
    try { return { kind: "error", code: frame[1]!, message: fatalUtf8Decoder.decode(frame.subarray(2)) }; }
    catch { throw new ProtoDecodeError("invalid UTF-8 in WebSocket error frame"); }
  }
  throw new ProtoDecodeError(`unknown WebSocket frame tag 0x${frame[0]!.toString(16)}`);
}

const finishedFrameEvent = (i: ExecutionFinishedFrameInput): ExecutionEventInput =>
  ({ jobId: i.jobId, sequence: i.sequence, attemptId: i.attemptId, atMs: i.atMs, event: { case: "finished", value: { state: i.state, outputs: i.outputs, error: i.error } } });

export const encodedLenExecutionEventWsFrame = (event: ExecutionEventInput): number => 1 + encodedLenExecutionEvent(event);
export const encodeExecutionEventWsFrame = (event: ExecutionEventInput): Uint8Array => enc(S_ExecutionEvent, event, 0x00);
export const encodeServerMessageWsFrame = (msg: ServerMessageInput): Uint8Array => enc(S_ServerMessage, msg, 0x00);
export const encodeAttemptDownWsFrame = (msg: AttemptDownInput): Uint8Array => enc(S_AttemptDown, msg, 0x00);
export const encodedLenExecutionFinishedWsFrame = (input: ExecutionFinishedFrameInput): number => encodedLenExecutionEventWsFrame(finishedFrameEvent(input));
export const encodeExecutionFinishedWsFrame = (input: ExecutionFinishedFrameInput): Uint8Array => encodeExecutionEventWsFrame(finishedFrameEvent(input));
