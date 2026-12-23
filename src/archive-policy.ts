import { archivePolicySchema, type ArchivePolicy } from "@uns-kit/core/uns/archive-policy.js";
import type { IUnsPacket } from "@uns-kit/core";

type Rule = ArchivePolicy | { mode: "publisher" };
type Storage = { archive?: Rule; dataGroups?: { name: string; archive?: Rule }[] };

/** Only trust a publisher on a route explicitly configured to do so. */
export function archiveHeartbeat(storage: Storage, packet: IUnsPacket): number | undefined {
  const data = packet.message.data;
  if (!data || packet.message.table) return;
  const rule = storage.dataGroups?.find(g => g.name === data.dataGroup)?.archive ?? storage.archive;
  const policy = rule?.mode === "publisher" ? archivePolicySchema.safeParse(data.archive).data : rule;
  if (policy?.mode === "onChange") return policy.heartbeatSeconds * 1000;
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
    const at = Date.parse(data?.time ?? "");
    const prior = this.last.get(key);
    // Keep ambiguous timestamps, clear the comparison and re-anchor next time.
    if (!data || !heartbeatMs || !Number.isFinite(at) || (prior && at <= prior.seen)
        || data.deleted || data.deletedAt != null || data.foreignEventKey != null || data.lastSeen != null
        || data.intervalStart != null || data.intervalEnd != null || data.windowStart != null || data.windowEnd != null
        || "windowStart" in packet.message || "windowEnd" in packet.message
        || packet.message.expiresAt != null || (typeof data.value !== "number" && typeof data.value !== "string")
        || (typeof data.value === "string" && data.value.length > 4096)
        || (typeof data.value === "number" && !Number.isFinite(data.value))) {
      this.last.delete(key);
      return persist();
    }

    // eventId identifies the occurrence. Keep it on every persisted sample.
    const change = JSON.stringify([data.value, data.valueType, data.uom, heartbeatMs, identity]);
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
