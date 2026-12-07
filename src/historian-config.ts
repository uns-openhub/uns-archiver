import { setTimeout as delay } from "node:timers/promises";
import { createHash } from "node:crypto";
import { TargetControlError } from "./target-journal.js";

type Rule = { topic: string; tablePrefix: string; fiveMinuteTables?: string[] };
type Query = (sql: string) => Promise<unknown[][]>;
const relation = "uns_archiver_historian_policy_v1";
const identifier = /^[a-zA-Z_][a-zA-Z0-9_]{0,119}_data$/;
const ruleKey = (rule: Rule) => createHash("sha256").update(JSON.stringify([rule.topic, rule.tablePrefix])).digest("hex");

/** Desired views follow their database across independent queues and controller moves. */
export class HistorianPolicy {
  private selections = new Map<string, Set<string>>();
  private serial: Promise<void> = Promise.resolve();
  constructor(private query: Query) {}

  tables(rule: Rule): Set<string> {
    return new Set([...(rule.fiveMinuteTables ?? []), ...(this.selections.get(ruleKey(rule)) ?? [])]);
  }

  private exclusive(work: () => Promise<void>) {
    const next = this.serial.then(work);
    this.serial = next.catch(() => {});
    return next;
  }

  private async read(rules: readonly Rule[]) {
    const next = new Map<string, Set<string>>();
    if (rules.length && (await this.query(`select table_name from tables() where table_name='${relation}'`)).length) {
      const keys = [...new Set(rules.map(ruleKey))];
      // Only fixed-length SHA-256 digests enter the filter.
      const rows = await this.query(`select distinct rule_key,base_table from ${relation} where rule_key in (${keys.map(k => "'" + k + "'").join(",")}) limit ${128 * keys.length + 1}`);
      for (const [key, table] of rows) {
        if (typeof key !== "string" || typeof table !== "string" || !identifier.test(table))
          throw new TargetControlError(409, "Invalid stored historian policy.");
        const list = next.get(key) ?? new Set<string>();
        list.add(table);
        if (list.size > 128) throw new TargetControlError(409, "Invalid stored historian policy.");
        next.set(key, list);
      }
    }
    return next;
  }

  refresh(rules: readonly Rule[]) {
    return this.exclusive(async () => { this.selections = await this.read(rules); });
  }

  enable(rule: Rule, table: string, stillOwned: () => boolean) {
    return this.exclusive(async () => {
      if (!identifier.test(table) || !stillOwned()) throw new TargetControlError(409, "Storage mapping changed.");
      if (rule.fiveMinuteTables?.includes(table)) return;
      const key = ruleKey(rule);
      await this.query(`create table if not exists ${relation} (created timestamp, rule_key symbol, base_table symbol) timestamp(created) partition by year WAL dedup upsert keys(created,rule_key,base_table)`);
      const stored = (await this.read([rule])).get(key) ?? new Set<string>();
      if (!stored.has(table)) {
        if (new Set([...(rule.fiveMinuteTables ?? []), ...stored]).size >= 128)
          throw new TargetControlError(409, "The storage rule already has 128 five-minute tables.");
        if (!stillOwned()) throw new TargetControlError(409, "Storage mapping changed.");
        // A fixed timestamp makes concurrent retries the same durable WAL key.
        await this.query(`insert into ${relation} values (0,'${key}','${table}')`);
        // WAL acceptance can precede visibility. Confirm the selection before reporting success
        // or letting a second request check the rule limit against stale rows.
        const until = Date.now() + 2500;
        for (;;) {
          const visible = await this.query(`select base_table from ${relation} where rule_key='${key}' and base_table='${table}' limit 1`);
          if (visible[0]?.[0] === table) break;
          if (Date.now() >= until) throw new TargetControlError(503, "Historian policy was submitted. Check the view status before retrying.");
          await delay(50);
        }
        stored.add(table);
      }
      this.selections.set(key, stored);
    });
  }
}
