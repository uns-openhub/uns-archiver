type Mode = "append" | "dedup" | "window_replace";
type Modes = { ingestMode?: Mode; ingestModeData?: Mode; ingestModeTable?: Mode };
type Storage = Modes & { dataGroups?: (Modes & { name: string })[] };
type Payload = { dataGroup?: string | null };

export function resolveIngestMode(
  storage: Storage | null | undefined,
  packet: { message?: { data?: Payload | null; table?: Payload | null } },
  deduplicateTableGroups?: readonly string[],
): Mode | undefined {
  const { data, table } = packet.message ?? {};
  const name = data?.dataGroup || table?.dataGroup;
  const group = name ? storage?.dataGroups?.find(g => g.name === name) : undefined;
  const dataMode = data ? group?.ingestModeData ?? storage?.ingestModeData : undefined;
  const tableMode = table ? group?.ingestModeTable ?? storage?.ingestModeTable : undefined;
  const mode = dataMode ?? tableMode ?? group?.ingestMode ?? storage?.ingestMode;

  // Preserve explicit group policies and soft-delete windows. Never sample or
  // change a point stream just because it shares a name with a table.
  if (!table || data || !name || mode === "window_replace" || group?.ingestModeTable || group?.ingestMode) return mode;
  const matches = deduplicateTableGroups?.some(pattern =>
    pattern.startsWith("*_")
      ? name.length >= pattern.length && name.endsWith(pattern.slice(1))
      : name === pattern,
  );
  return matches ? "dedup" : mode;
}
