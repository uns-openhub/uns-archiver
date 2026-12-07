import { TargetControlError } from "./target-journal.js";

type Query = (sql: string) => Promise<unknown[][]>;
type TargetState = { table: string; view: string; status: "available" | "ready" | "building" | "behind" | "incompatible"; reason?: string };

export class HistorianViews {
  constructor(private readonly query: Query, private readonly owns: (topic: string, table: string) => boolean,
    private readonly active: () => boolean) {}

  async inspect(topic: string, table: string, enable = false, persist?: () => void | Promise<void>): Promise<TargetState> {
    if (!/^[a-zA-Z_][a-zA-Z0-9_]{0,119}_data$/.test(table) || !this.owns(topic, table))
      throw new TargetControlError(404, "This signal and table are not mapped by this archiver.");
    const view = table + "_5m";
    const result = (status: TargetState["status"], reason?: string): TargetState =>
      ({table, view, status, ...(reason ? {reason} : {})});
    const base = (await this.query(`select designatedTimestamp,ttlValue from tables() where table_name='${table}'`))[0];
    const clock = base?.[0];
    if ((clock !== "time" && clock !== "timestamp") || base?.[1] !== 0)
      return result("incompatible","Requires a point table with designated time or timestamp and no TTL.");
    const cols = new Map((await this.query(`select "column",type from table_columns('${table}')`)).map(row=>[row[0],row[1]]));
    if (!["DOUBLE","FLOAT","INT","LONG","SHORT","BYTE"].includes(String(cols.get("numberValue"))))
      return result("incompatible","No numeric measurement column.");
    const dimensions = ["topic","asset","objectType","objectId","attribute","fullTopic"].filter(c=>cols.has(c));
    if (!dimensions.length) return result("incompatible","Missing signal identity.");
    const unit = ["numberValue_uom","numberValue_UOM","uom","unit"].find(c=>cols.has(c));
    const fields = [clock,...dimensions,"min(numberValue) lo","max(numberValue) hi","last(numberValue) v",
      ...(unit ? [`last(${unit}) unit`] : []),`last(${clock}) observed`];
    const select = (projection: string[]) => `select ${projection.join(",")} from ${table} sample by 5m`;
    const legacyDefinition = select(fields);
    const definition = select([...fields, "sum(cast(numberValue as double)) value_sum", "count(numberValue) value_count"]);
    const inspect = async (): Promise<TargetState> => {
      const row = (await this.query(`select m.base_table_name,m.view_sql,m.view_status,m.refresh_base_table_txn,m.base_table_txn,
        m.refresh_limit,v.ttlValue,w.suspended,w.writerTxn,w.sequencerTxn from materialized_views() m
        join tables() v on m.view_name=v.table_name join wal_tables() w on m.view_name=w.name where m.view_name='${view}'`))[0];
      if (!row) {
        const exists = (await this.query(`select table_name from tables() where table_name='${view}'`)).length;
        return exists ? result("incompatible","The view name is already in use.") : result("available");
      }
      const normalize = (s: unknown) => String(s).trim().replace(/\s+/g," ").replace(/\s*([(),])\s*/g,"$1").toLowerCase();
      const matches = [definition, legacyDefinition].some(candidate => normalize(row[1]) === normalize(candidate));
      if (row[0]!==table || !matches || row[5]!==0 || row[6]!==0 || row[7] || row[2]==="invalid")
        return result("incompatible","Check the existing view definition, retention and refresh status.");
      if (row[3]==null || Number(row[3])<0) return result("building");
      return result(row[2]==="valid" && row[3]===row[4] && row[8]===row[9] ? "ready" : "behind");
    };
    const state = await inspect();
    if (!enable || state.status === "incompatible") return state;
    if (!this.active() || !this.owns(topic,table)) throw new TargetControlError(409,"The active archiver or its target mapping changed.");
    await persist?.();
    if (!this.active() || !this.owns(topic, table)) throw new TargetControlError(409, "The active archiver or its target mapping changed.");
    if (state.status !== "available") return state;
    await this.query(`create materialized view if not exists ${view} as (${definition}) partition by day`);
    return inspect();
  }
}
