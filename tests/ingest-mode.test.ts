import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { projectExtrasSchema } from "../src/config/project.config.extension.js";
import { resolveIngestMode } from "../src/ingest-mode.js";

const patterns = ["*_mes_trace"];
const packet = (dataGroup?: string) => ({ message: { table: { dataGroup } } });
const storage = { ingestMode: "append" } as const;

test("one suffix covers multiple routes and future lines without changing point data", () => {
  for (const route of [storage, {}, { ingestModeTable: "append" } as const]) {
    for (const asset of ["a", "line_2", "newplant"]) {
      const dataGroup = asset + "_mes_trace";
      assert.equal(resolveIngestMode(route, packet(dataGroup), patterns), "dedup");
      assert.equal(resolveIngestMode(route, { message: { data: { dataGroup } } }, patterns),
        "ingestMode" in route ? route.ingestMode : undefined);
    }
  }
  for (const name of [undefined, "", "_mes_trace", "xmes_trace", "x_mes_trace_extra", "line_telemetry"]) {
    assert.equal(resolveIngestMode(storage, packet(name), patterns), "append");
  }
  assert.equal(resolveIngestMode(storage, packet("line_mes_trace")), "append");
  assert.equal(resolveIngestMode(storage, packet("meter"), ["meter"]), "dedup");
});

test("explicit group and replacement policies keep their existing precedence", () => {
  const name = "line_mes_trace";
  const p = packet(name);
  assert.equal(resolveIngestMode({ ingestMode: "window_replace" }, p, patterns), "window_replace");
  assert.equal(resolveIngestMode({ dataGroups: [{ name, ingestMode: "append" }] }, p, patterns), "append");
  assert.equal(resolveIngestMode({ dataGroups: [{ name, ingestModeTable: "window_replace" }] }, p, patterns), "window_replace");
  assert.equal(resolveIngestMode({ ingestModeTable: "append", dataGroups: [{ name, ingestMode: "dedup" }] }, p, patterns), "append");
});

test("shipped profiles opt in and malformed wildcards are rejected", () => {
  const schema = projectExtrasSchema.shape.questdb;
  for (const profile of ["development-host", "development-podman", "production"]) {
    const { questdb } = JSON.parse(readFileSync("config-" + profile + ".json", "utf8"));
    assert.deepEqual(schema.parse(questdb).deduplicateTableGroups, patterns);
    for (const pattern of ["*", "*_", "mes_*", "*_mes_*", " *_mes_trace"]) {
      assert.equal(schema.safeParse({ ...questdb, deduplicateTableGroups: [pattern] }).success, false);
    }
  }
});
