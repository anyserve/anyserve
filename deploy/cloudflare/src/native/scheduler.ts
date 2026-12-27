// Pure scheduling primitives (mirrors machine.rs): fair priority queue, 64-bit xorshift/rendezvous, session selection.

import type { InterfacePolicyConfig, PoolTierConfig } from "./host";
import { DEFAULT_FAIRNESS_KEY, type JobMem, type SessionMem } from "./engine-types";

const utf8Enc = new TextEncoder();
const EMPTY_TIERS: readonly PoolTierConfig[] = [];
export const MASK_64 = 0xffff_ffff_ffff_ffffn;

export function nextRandom64(rng: { state: bigint }): bigint {
  let x = rng.state === 0n ? 0x9e37_79b9_7f4a_7c15n : rng.state & MASK_64;
  x = (x ^ (x >> 12n)) & MASK_64;
  x = (x ^ ((x << 25n) & MASK_64)) & MASK_64;
  x = (x ^ (x >> 27n)) & MASK_64;
  rng.state = x;
  return (x * 0x2545_f491_4f6c_dd1dn) & MASK_64;
}

const INV_2_32 = 1 / 4_294_967_296;
let hashOutHi = 0, hashOutLo = 0;

function fnvFeedLimbs(hi: number, lo: number, str: string): void {
  let h = hi, l = lo, ascii = true;
  for (let i = 0; i < str.length; i++) {
    const c = str.charCodeAt(i);
    if (c >= 0x80) { ascii = false; break; }
    l = (l ^ c) >>> 0;
    const p = l * 0x1b3, nl = p >>> 0;
    h = (Math.imul(h, 0x1b3) + ((l << 8) >>> 0) + (p - nl) * INV_2_32) >>> 0;
    l = nl;
  }
  if (!ascii) {
    h = hi; l = lo;
    const bytes = utf8Enc.encode(str);
    for (let i = 0; i < bytes.byteLength; i++) {
      l = (l ^ bytes[i]!) >>> 0;
      const p = l * 0x1b3, nl = p >>> 0;
      h = (Math.imul(h, 0x1b3) + ((l << 8) >>> 0) + (p - nl) * INV_2_32) >>> 0;
      l = nl;
    }
  }
  hashOutHi = h; hashOutLo = l;
}

function mulMix64(hi: number, lo: number, kHi: number, kLo: number): [number, number] {
  const a00 = lo & 0xffff, a16 = lo >>> 16, b00 = kLo & 0xffff, b16 = kLo >>> 16;
  const c00 = a00 * b00;
  let c16 = (c00 >>> 16) + a16 * b00;
  let c32 = c16 >>> 16;
  c16 = (c16 & 0xffff) + a00 * b16;
  c32 += c16 >>> 16;
  const outHi = (c32 + Math.imul(a16, b16) + Math.imul(hi, kLo) + Math.imul(lo, kHi)) >>> 0;
  return [outHi, ((c16 << 16) | (c00 & 0xffff)) >>> 0];
}

function rendezvousPrefix(affinityKey: string): [number, number] {
  fnvFeedLimbs(0xcbf29ce4, 0x84222325, affinityKey);
  const l = (hashOutLo ^ 0xff) >>> 0, p = l * 0x1b3, nl = p >>> 0;
  return [(Math.imul(hashOutHi, 0x1b3) + ((l << 8) >>> 0) + (p - nl) * INV_2_32) >>> 0, nl];
}

function rendezvousFromPrefix(pHi: number, pLo: number, workerId: string): void {
  fnvFeedLimbs(pHi, pLo, workerId);
  let hi = hashOutHi, lo = hashOutLo;
  lo = (lo ^ ((lo >>> 30) | (hi << 2))) >>> 0; hi = (hi ^ (hi >>> 30)) >>> 0;
  [hi, lo] = mulMix64(hi, lo, 0xbf58476d, 0x1ce4e5b9);
  lo = (lo ^ ((lo >>> 27) | (hi << 5))) >>> 0; hi = (hi ^ (hi >>> 27)) >>> 0;
  [hi, lo] = mulMix64(hi, lo, 0x94d049bb, 0x133111eb);
  hashOutLo = (lo ^ ((lo >>> 31) | (hi << 1))) >>> 0;
  hashOutHi = (hi ^ (hi >>> 31)) >>> 0;
}

export function rendezvousHash64(affinityKey: string, workerId: string): bigint {
  const [pHi, pLo] = rendezvousPrefix(affinityKey);
  rendezvousFromPrefix(pHi, pLo, workerId);
  return (BigInt(hashOutHi) << 32n) | BigInt(hashOutLo);
}

export interface QueueEntry { seq: bigint; scopedJobId: string }
interface FairSubqueue { items: Array<QueueEntry | undefined>; head: number; liveCount: number; posById: Map<string, number>; tailSeq: bigint; tailId: string }

function compactSubqueue(sub: FairSubqueue): void {
  const next: Array<QueueEntry | undefined> = new Array(sub.liveCount);
  sub.posById.clear();
  let w = 0;
  for (let i = sub.head; i < sub.items.length; i++) {
    const it = sub.items[i];
    if (it !== undefined) { next[w] = it; sub.posById.set(it.scopedJobId, w++); }
  }
  sub.items = next; sub.head = 0;
  if (w > 0) { sub.tailSeq = next[w - 1]!.seq; sub.tailId = next[w - 1]!.scopedJobId; }
}

export class FairPriorityQueue {
  private readonly levels: Array<{ ring: string[]; subqueues: Map<string, FairSubqueue>; count: number }> = [];
  totalLen = 0;

  insert(priorityLevels: number, rawPriority: number, fairnessKey: string, entry: QueueEntry): void {
    const num = Math.max(1, priorityLevels);
    while (this.levels.length < num) this.levels.push({ ring: [], subqueues: new Map(), count: 0 });
    const level = this.levels[Math.min(Math.max(0, rawPriority), num - 1)]!;
    const fkey = fairnessKey || DEFAULT_FAIRNESS_KEY;
    let sub = level.subqueues.get(fkey);
    if (!sub) {
      sub = { items: [], head: 0, liveCount: 0, posById: new Map(), tailSeq: 0n, tailId: "" };
      level.subqueues.set(fkey, sub); level.ring.push(fkey);
    }
    if (sub.posById.has(entry.scopedJobId)) return;
    if (sub.liveCount === 0 || entry.seq > sub.tailSeq || (entry.seq === sub.tailSeq && entry.scopedJobId > sub.tailId)) {
      sub.posById.set(entry.scopedJobId, sub.items.length);
      sub.items.push(entry);
      sub.tailSeq = entry.seq; sub.tailId = entry.scopedJobId;
    } else {
      if (sub.head > 0 || sub.liveCount !== sub.items.length) compactSubqueue(sub);
      let pos = sub.items.length;
      while (pos > 0 && (sub.items[pos - 1]!.seq > entry.seq || (sub.items[pos - 1]!.seq === entry.seq && sub.items[pos - 1]!.scopedJobId > entry.scopedJobId))) pos--;
      sub.items.splice(pos, 0, entry);
      for (let i = pos; i < sub.items.length; i++) sub.posById.set(sub.items[i]!.scopedJobId, i);
      const tail = sub.items[sub.items.length - 1]!;
      sub.tailSeq = tail.seq; sub.tailId = tail.scopedJobId;
    }
    sub.liveCount++; level.count++; this.totalLen++;
  }

  remove(rawPriority: number, fairnessKey: string, scopedJobId: string): boolean {
    if (!this.levels.length) return false;
    const level = this.levels[Math.min(Math.max(0, rawPriority), this.levels.length - 1)];
    const fkey = fairnessKey || DEFAULT_FAIRNESS_KEY;
    const sub = level?.subqueues.get(fkey);
    const pos = sub?.posById.get(scopedJobId);
    if (!level || !sub || pos === undefined) return false;
    sub.posById.delete(scopedJobId); sub.items[pos] = undefined;
    sub.liveCount--; level.count--; this.totalLen--;
    if (sub.liveCount === 0) {
      level.subqueues.delete(fkey);
      const ri = level.ring.indexOf(fkey);
      if (ri >= 0) level.ring.splice(ri, 1);
      return true;
    }
    if (pos === sub.head) while (sub.head < sub.items.length && sub.items[sub.head] === undefined) sub.head++;
    if (pos === sub.items.length - 1) {
      while (sub.items.length > sub.head && sub.items[sub.items.length - 1] === undefined) sub.items.pop();
      const tail = sub.items[sub.items.length - 1]!;
      sub.tailSeq = tail.seq; sub.tailId = tail.scopedJobId;
    }
    if (sub.items.length >= 64 && sub.liveCount * 2 <= sub.items.length) compactSubqueue(sub);
    return true;
  }

  rotateKeyToBack(rawPriority: number, fairnessKey: string): void {
    if (!this.levels.length) return;
    const level = this.levels[Math.min(Math.max(0, rawPriority), this.levels.length - 1)];
    if (level && level.ring.length > 1 && level.ring[0] === (fairnessKey || DEFAULT_FAIRNESS_KEY)) level.ring.push(level.ring.shift()!);
  }

  collectCandidates(limit: number): QueueEntry[] {
    const out: QueueEntry[] = [];
    for (let idx = this.levels.length - 1; idx >= 0 && out.length < limit; idx--) {
      const level = this.levels[idx]!;
      if (!level.count) continue;
      const cursors = level.ring.map((k) => level.subqueues.get(k)).filter((s): s is FairSubqueue => Boolean(s && s.liveCount > 0)).map((s) => ({ items: s.items, pos: s.head }));
      while (out.length < limit && cursors.length > 0) {
        let progressed = false;
        for (const c of cursors) {
          if (out.length >= limit) break;
          while (c.pos < c.items.length && c.items[c.pos] === undefined) c.pos++;
          if (c.pos < c.items.length) { out.push(c.items[c.pos++]!); progressed = true; }
        }
        if (!progressed) break;
      }
    }
    return out;
  }

  collectAllOrdered = (): QueueEntry[] => this.collectCandidates(this.totalLen || 1);
}

export interface SchedulerView {
  readonly sessions: ReadonlyMap<string, SessionMem>;
  readonly sessionsByInterface: ReadonlyMap<string, ReadonlyMap<string, ReadonlySet<string>>>;
  readonly rng: { state: bigint };
}

export function pickSessionForJob(view: SchedulerView, job: JobMem, policy: InterfacePolicyConfig | undefined, candidates: string[], nowMs: number): string | null {
  const demand = job.spec.demand, reqAttrs = demand.required_attributes, prefAttrs = demand.preferred_attributes;
  const prefCount = Object.keys(prefAttrs).length;
  const spillOpen = prefCount === 0 || job.spilloverAtMs === null || nowMs >= job.spilloverAtMs;
  const tiers = policy?.poolTiers ?? EMPTY_TIERS;
  const elapsedMs = Math.max(0, nowMs - job.queuedSinceMs);

  let best: SessionMem[] = [], bestHealthy = false, bestNotCooled = false, bestTierIdx = Number.MAX_SAFE_INTEGER, bestMatches = -1;
  for (const sid of candidates) {
    const s = view.sessions.get(sid);
    if (!s || sessionFreeSlots(s) === 0) continue;
    const tIdx = tiers.length ? tierIndexForSession(tiers, s.pool, elapsedMs) : 0;
    if (tIdx === null || !matchesRequiredAttributes(reqAttrs, s.attributes)) continue;
    let matches = 0;
    for (const k in prefAttrs) if (s.attributes[k] === prefAttrs[k]) matches++;
    if (prefCount > 0 && !spillOpen && matches < prefCount) continue;
    if (!sessionFitsCapacity(s, demand.required_capacity)) continue;

    const healthy = !job.failedWorkers.has(s.workerId) && !job.rejectedSessions.has(s.sessionId);
    const notCooled = s.cooldownUntilMs === 0 || nowMs >= s.cooldownUntilMs;
    const cmp = !best.length ? 1
      : healthy !== bestHealthy ? (healthy ? 1 : -1)
      : notCooled !== bestNotCooled ? (notCooled ? 1 : -1)
      : tIdx !== bestTierIdx ? (tIdx < bestTierIdx ? 1 : -1)
      : matches !== bestMatches ? (matches > bestMatches ? 1 : -1) : 0;
    if (cmp > 0) { best = [s]; bestHealthy = healthy; bestNotCooled = notCooled; bestTierIdx = tIdx; bestMatches = matches; }
    else if (cmp === 0) best.push(s);
  }
  if (!best.length) return null;

  if ((!bestHealthy || !bestNotCooled) && elapsedMs < 5_000) {
    for (const peerSid of view.sessionsByInterface.get(job.namespace)?.get(job.interfaceName) ?? []) {
      const p = view.sessions.get(peerSid);
      if (!p || !p.connected || p.draining) continue;
      if (tiers.length && tierIndexForSession(tiers, p.pool, elapsedMs) === null) continue;
      if (!matchesRequiredAttributes(reqAttrs, p.attributes)) continue;
      if (Object.entries(demand.required_capacity).some(([k, need]) => need > 0n && (p.totalCapacity[k] ?? 0n) < need)) continue;
      const better = !bestHealthy ? (!job.failedWorkers.has(p.workerId) && !job.rejectedSessions.has(p.sessionId)) : nowMs >= p.cooldownUntilMs;
      if (better) return null;
    }
  }
  if (best.length === 1) return best[0]!.sessionId;

  if (demand.affinity_key) {
    const [pHi, pLo] = rendezvousPrefix(demand.affinity_key);
    let winner: SessionMem | null = null, winHi = 0, winLo = 0;
    for (const c of best) {
      if (c.activeLeases.size / Math.max(1, c.maxConcurrency) >= 0.85) continue;
      rendezvousFromPrefix(pHi, pLo, c.workerId);
      const hHi = hashOutHi, hLo = hashOutLo;
      const better = !winner || hHi > winHi || (hHi === winHi && (hLo > winLo || (hLo === winLo && c.workerId > winner.workerId)));
      if (better) { winner = c; winHi = hHi; winLo = hLo; }
    }
    if (winner) return winner.sessionId;
  }

  const n = BigInt(best.length);
  const first = Number(nextRandom64(view.rng) % n);
  let second = Number(nextRandom64(view.rng) % (n - 1n));
  if (second >= first) second++;
  return sessionLoadScore(best[second]!) < sessionLoadScore(best[first]!) ? best[second]!.sessionId : best[first]!.sessionId;
}

export function tierIndexForSession(tiers: readonly PoolTierConfig[], pool: string, elapsedMs: number): number | null {
  if (!tiers.length) return 0;
  for (let i = 0; i < tiers.length; i++) if (tiers[i]!.pool === pool) return elapsedMs >= tiers[i]!.spilloverAfterMs ? i : null;
  return null;
}

export function matchesRequiredAttributes(req: Record<string, string>, actual: Record<string, string>): boolean {
  for (const k in req) if (actual[k] !== req[k]) return false;
  return true;
}

export const sessionLoadScore = (s: SessionMem): number => {
  const c = Math.max(1, s.maxConcurrency);
  return s.activeLeases.size / c + s.utilization * 0.5 + (s.queued / c) * 0.25;
};

export const sessionFreeSlots = (s: SessionMem): number =>
  !s.connected || s.draining ? 0 : Math.max(0, Math.min(s.maxConcurrency - s.activeLeases.size, s.reportedFree - s.assignedSinceReport));

export function sessionFitsCapacity(s: SessionMem, demand: Record<string, bigint>): boolean {
  for (const k in demand) {
    const need = demand[k]!;
    if (need <= 0n) continue;
    const total = s.totalCapacity[k];
    if (total === undefined || total - (s.reservedCapacity[k] ?? 0n) < need) return false;
  }
  return true;
}
