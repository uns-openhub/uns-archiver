import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { persistHistorianTable } from "../src/historian-config.js";

test("enabling a table preserves raw settings, other rules and permissions across repeated saves", t => {
  const dir = mkdtempSync(join(tmpdir(), "historian-policy-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const file = join(dir, "config.json");
  const rule = { topic: "plant/#", tablePrefix: "pilot" };
  const config = {
    questdb: { password: { secretRef: "test-reference" }, dataStorage: [rule, { ...rule, topic: "other/#" }] },
    displayName: "Updated independently",
  };
  writeFileSync(file, JSON.stringify(config), { mode: 0o640 });
  for (const table of ["pilot_a_data", "pilot_b_data", "pilot_b_data"]) {
    persistHistorianTable(file, config.questdb, 0, table);
  }
  assert.deepEqual(JSON.parse(readFileSync(file, "utf8")), {
    ...config, questdb: { ...config.questdb, dataStorage: [
      { ...rule, fiveMinuteTables: ["pilot_a_data", "pilot_b_data"] }, config.questdb.dataStorage[1],
    ] },
  });
  assert.equal(statSync(file).mode & 0o777, 0o640);
  const saved = readFileSync(file);
  assert.throws(() => persistHistorianTable(file, { ...config.questdb, dataStorage: [rule] }, 0, "pilot_c_data"), /configuration changed/);
  assert.deepEqual(readFileSync(file), saved);
});
