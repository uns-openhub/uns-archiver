import { closeSync, fchmodSync, fchownSync, fstatSync, fsyncSync, lstatSync, openSync, readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";
import { randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { TargetControlError } from "./target-journal.js";

type Rule = { topic: string; tablePrefix: string; fiveMinuteTables?: string[] };
type Destination = { dataStorage: Rule[]; [key:string]: unknown };
const routing = (q: Destination) => ({...q, dataStorage:q.dataStorage.map(({fiveMinuteTables: _, ...rule}) => rule)});

/** Modify the raw instance configuration. Resolved credentials never enter the file. */
export function persistHistorianTable(file: string, loaded: Destination, index: number, table: string): string[] {
  const stat = lstatSync(file);
  if (!stat.isFile() || stat.nlink !== 1) throw new TargetControlError(409,"The instance configuration is not an editable regular file.");
  const original = readFileSync(file, "utf8");
  const document = JSON.parse(original);
  if (!Array.isArray(document.questdb?.dataStorage) || !isDeepStrictEqual(routing(document.questdb), routing(loaded)))
    throw new TargetControlError(409,"QuestDB configuration changed. Reload the archiver configuration and retry.");
  const rule = document.questdb.dataStorage[index] as Rule | undefined;
  if (!rule) throw new TargetControlError(409,"The storage rule changed.");
  const tables = rule.fiveMinuteTables ?? [];
  if (!Array.isArray(tables) || !tables.every(t => typeof t === "string")) throw new TargetControlError(409,"Invalid five-minute table policy.");
  if (tables.includes(table)) return tables;
  if (tables.length >= 128) throw new TargetControlError(409,"The storage rule already has 128 five-minute tables.");
  rule.fiveMinuteTables = [...tables,table];
  const temporary = file + "." + randomUUID() + ".tmp";
  const fd = openSync(temporary,"wx",0o600);
  try {
    try {
      writeFileSync(fd,JSON.stringify(document,null,2)+"\n");
      const tmp = fstatSync(fd);
      if (tmp.uid !== stat.uid || tmp.gid !== stat.gid) fchownSync(fd,stat.uid,stat.gid);
      fchmodSync(fd,stat.mode & 0o777); fsyncSync(fd);
    } finally { closeSync(fd); }
    const current = lstatSync(file);
    if (current.ino !== stat.ino || current.dev !== stat.dev || readFileSync(file,"utf8") !== original)
      throw new TargetControlError(409,"Configuration changed during save. Please retry.");
    renameSync(temporary,file);
    const dir = openSync(dirname(file),"r");
    try { fsyncSync(dir); } finally { closeSync(dir); }
  } finally { try { unlinkSync(temporary); } catch (e) { if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e; } }
  return rule.fiveMinuteTables;
}
