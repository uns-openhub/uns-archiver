type Observed = { heartbeat: Record<"_data" | "_table", Map<string | null, number>>; data: Set<string | null>; table: Set<string | null> };

/** Only an authoritative registry removal retires a previously observed topic. */
export class TopicObservations {
  private readonly observed = new Map<string, Observed>();

  record(topic: string, kind: "data" | "table", group: string | null | undefined, heartbeatMs?: number): boolean {
    let entry = this.observed.get(topic);
    if (!entry) {
      entry = { heartbeat: { _data: new Map(), _table: new Map() }, data: new Set(), table: new Set() };
      this.observed.set(topic, entry);
    }
    const groups = entry[kind];
    const value = group ?? null;
    const intervals = entry.heartbeat[kind === "data" ? "_data" : "_table"];
    if (intervals.get(value) !== heartbeatMs) {
      if (heartbeatMs === undefined) intervals.delete(value);
      else intervals.set(value, heartbeatMs);
    } else if (groups.has(value)) return false;
    groups.add(value);
    return true;
  }

  heartbeat(topic: string, group: string | null, suffix: "_data" | "_table" = "_data"): number | undefined {
    return this.observed.get(topic)?.heartbeat[suffix].get(group);
  }

  groups(topic: string, suffix: "_data" | "_table"): Array<string | null> {
    return [...(this.observed.get(topic)?.[suffix === "_data" ? "data" : "table"] ?? [])];
  }

  reconcile(activeTopics: Iterable<string>): void {
    const active = new Set(activeTopics);
    for (const topic of this.observed.keys()) {
      if (!active.has(topic)) {
        this.observed.delete(topic);
      }
    }
  }

}
