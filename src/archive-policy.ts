import { createHash } from "node:crypto";
import { archivePolicySchema, type ArchivePolicy } from "@uns-kit/core/uns/archive-policy.js";
import type { IUnsPacket } from "@uns-kit/core";

type Rule = ArchivePolicy | { mode: "publisher" };
type Storage = { archive?: Rule; dataGroups?: { name: string; archive?: Rule }[] };

/** Only trust a publisher on a route explicitly configured to do so. */
export function archiveHeartbeat(
  storage: Storage, packet: IUnsPacket, mode?: "append" | "dedup" | "window_replace",
): number | undefined {
  const { data, table } = packet.message;
  const sample = data ?? table;
  if (!sample || mode === "window_replace") return;
  // A pre-existing scalar route must never implicitly sample tables.
  if (table && (mode === "dedup" || !simplePoint(packet))) return;
  const group = storage.dataGroups?.find(g => g.name === sample.dataGroup);
  const rule = group?.archive ?? (data ? storage.archive : undefined);
  const policy = rule?.mode === "publisher"
    ? archivePolicySchema.safeParse(sample.archive).data
    : rule;
  if (policy?.mode === "onChange") return policy.heartbeatSeconds * 1000;
}

function simplePoint({ message }: IUnsPacket): boolean {
  const { data, table } = message;
  const point = data ?? table;
  return !!point && !(data && table) && table?.eventId == null && data?.foreignEventKey == null
    && !point.deleted && point.deletedAt == null && point.lastSeen == null
    && point.intervalStart == null && point.intervalEnd == null
    && point.windowStart == null && point.windowEnd == null && message.expiresAt == null
    && !("windowStart" in message) && !("windowEnd" in message);
}

// Retain a fixed-size signature even for wide tables. Column order and the
// packet's arrival time are immaterial. Values are compared without rounding.
function tableChange(packet: IUnsPacket, heartbeatMs: number, identity: unknown): string | undefined {
  const row = packet.message.table;
  if (!row) return;
  const names = Object.keys(row.columns).sort();
  if (!names.length) return;
  const cells = [];
  for (const name of names) {
    const { type, value, uom } = row.columns[name];
    if (value !== null && typeof value !== "string" && typeof value !== "boolean" && !Number.isFinite(value)) return;
    cells.push([name, type, value, uom]);
  }
  return createHash("sha256").update(JSON.stringify([cells, heartbeatMs, identity])).digest("hex");
}

type State = { change: string; saved: number; seen: number; confirmation?: Promise<void> };

/**
 * Keep at most one anchor per destination and signal. Restart and eviction
 * cost an extra row. A repeat shares the anchor's flush, but a new value can
 * join the same ILP batch without waiting for the previous flush.
 */
export class ArchiveSampler {
  private readonly last = new Map<string, State>();

  constructor(private readonly capacity = 32768) {}

  get empty(): boolean {
    return this.last.size === 0;
  }

  async write(
    key: string, packet: IUnsPacket, heartbeatMs: number | undefined,
    identity: unknown, persist: () => Promise<void>,
  ): Promise<void> {
    const data = packet.message.data;
    const at = Date.parse((data ?? packet.message.table)?.time ?? "");
    const prior = this.last.get(key);
    // Keep ambiguous timestamps, clear the comparison and re-anchor next time.
    if (!heartbeatMs || !simplePoint(packet) || !Number.isFinite(at) || (prior && at <= prior.seen)
        || (data && !(typeof data.value === "string" ? data.value.length <= 4096 : Number.isFinite(data.value)))) {
      this.last.delete(key);
      return persist();
    }

    const change = data
      ? JSON.stringify([data.value, data.valueType, data.uom, heartbeatMs, identity])
      : tableChange(packet, heartbeatMs, identity);
    if (change === undefined) {
      this.last.delete(key);
      return persist();
    }
    if (prior && prior.change === change && at - prior.saved < heartbeatMs) {
      prior.seen = at;
      // A failed anchor cannot justify skipping an accepted measurement.
      if (prior.confirmation) await prior.confirmation.catch(persist);
      return;
    }

    this.last.delete(key);
    if (this.last.size >= this.capacity) {
      const oldest = this.last.keys().next();
      if (!oldest.done) this.last.delete(oldest.value);
    }
    const state: State = { change, saved: at, seen: at, confirmation: persist() };
    this.last.set(key, state);
    try {
      await state.confirmation;
      delete state.confirmation;
    } catch (error) {
      if (this.last.get(key) === state) this.last.delete(key);
      throw error;
    }
  }
}
