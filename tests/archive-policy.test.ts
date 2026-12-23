import assert from "node:assert/strict";
import test from "node:test";
import fs from "node:fs";
import type { IUnsPacket } from "@uns-kit/core";
import { composeConfigSchema } from "@uns-kit/core/uns-config/schema-tools.js";
import { unsCoreSchema } from "@uns-kit/core/uns-config/uns-core-schema.js";
import { projectExtrasSchema } from "../src/config/project.config.extension.js";
import { ArchiveSampler, archiveHeartbeat } from "../src/archive-policy.js";

const onChange = { mode: "onChange", heartbeatSeconds: 300 } as const;
const publisher = { mode: "publisher" } as const;
function sample(ms: number, value = 0, extra = {}) {
  return { message: { data: { time: new Date(ms).toISOString(), value, eventId: String(ms), dataGroup: "amps", ...extra } } } as unknown as IUnsPacket;
}

test("validate archive modes at route and group level", () => {
  const schema = composeConfigSchema(unsCoreSchema, projectExtrasSchema).strict();
  const c = JSON.parse(fs.readFileSync("config-development-host.json", "utf8"));
  const route = c.questdb.dataStorage[0];
  route.dataGroups = [{ name: "amps", ingestMode: "append", archive: onChange }];
  for (const archive of [undefined, onChange, publisher, { mode: "always" }]) {
    route.archive = archive;
    schema.parse(c);
  }
  for (const archive of [{ mode: "onChange" }, { ...onChange, heartbeatSeconds: 0 }, { ...publisher, heartbeatSeconds: 2 }]) {
    route.archive = archive;
    assert.equal(schema.safeParse(c).success, false);
  }
});

test("opt in to publisher hints explicitly, with a more specific group taking priority", () => {
  const p = sample(0, 0, { archive: onChange });
  assert.equal(archiveHeartbeat({}, p), undefined);
  assert.equal(archiveHeartbeat({ archive: onChange }, sample(0)), 300000);
  assert.equal(archiveHeartbeat({ archive: publisher }, p), 300000);
  assert.equal(archiveHeartbeat({ archive: publisher }, sample(0, 0, { archive: { mode: "onChange" } })), undefined);
  assert.equal(archiveHeartbeat({ archive: onChange, dataGroups: [{ name: "amps", archive: { mode: "always" } }] }, p), undefined);
});

test("43 scalar signals keep actual confirmations, changes and the first sample after silence", async () => {
  const s = new ArchiveSampler();
  const writes: number[] = [];
  for (let i = 0; i <= 1200; i++) {
    await Promise.all(Array.from({ length: 43 }, (_, n) =>
      s.write(String(n), sample(500*i), 300000, null, async () => { writes.push(i); })));
  }
  assert.deepEqual(writes, [0,600,1200].flatMap(i => Array(43).fill(i)));
  for (const [ms, value] of [[601000, 1],[602000, 1],[603000, 0],[1800000, 0]]) {
    await s.write("0", sample(ms, value), 300000, null, async () => { writes.push(ms); });
  }
  assert.deepEqual(writes.slice(129), [601000,603000,1800000]);
});

test("a failed flush cannot suppress a pending write or retry", async () => {
  const s = new ArchiveSampler();
  let attempts = 0;
  const first = s.write("a", sample(0), 300000, null, async () => { attempts++; throw Error("offline"); });
  const queued = s.write("a", sample(1), 300000, null, async () => { attempts++; });
  await assert.rejects(first, /offline/);
  await queued;
  assert.equal(attempts, 2);
});

test("keep changed units, identity, nulls, out-of-order data, windows and explicit events", async () => {
  const s = new ArchiveSampler(1);
  assert.equal(s.empty, true);
  let count = 0;
  const save = async () => { count++; };
  const write = (ms: number, extra = {}, identity = "1") => s.write("a", sample(ms, 1, extra), 300000, identity, save);
  await write(0);
  assert.equal(s.empty, false);
  await write(10, { uom: "V" });
  await write(20, { uom: "V" }, "2");
  await write(17, { uom: "V" }, "2");
  await write(21);
  for (const extra of [{ value: null }, { foreignEventKey: "event" }, { intervalStart: 1 }, { deleted: true }]) {
    await write(22, extra);
    await write(23);
  }
  await s.write("a", sample(24, 1), undefined, null, save);
  await write(25);
  await s.write("b", sample(26), 300000, null, save);
  await write(27);
  await new ArchiveSampler().write("a", sample(28, 1), 300000, "1", save);
  assert.equal(count, 18);
});

test("changes can batch, but a repeat must wait for its own anchor", async () => {
  const s = new ArchiveSampler();
  const started: number[] = [];
  let release!: () => void;
  const flush = new Promise<void>(resolve => { release = resolve; });
  const jobs = [0,1,1,2].map((v, i) => s.write("a", sample(i,v), 300000, null,
    async () => { started.push(i); await flush; }));
  assert.deepEqual(started, [0,1,3]);
  let done = false;
  void jobs[2].then(() => { done = true; });
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(done, false);
  release();
  await Promise.all(jobs);
  assert.equal(done, true);
});
