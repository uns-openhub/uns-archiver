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

const telemetry = { dataGroups: [{ name: "telemetry", archive: publisher }] };
function row(ms: number, product = "A", speed = 0, extra = {}) {
  const columns = { product: { type: "string", value: product }, speed: { type: "double", value: speed } };
  return { message: { table: { time: new Date(ms).toISOString(), dataGroup: "telemetry",
    columns, archive: onChange, ...extra } } } as unknown as IUnsPacket;
}

test("only sample an opted-in append group, never events or replacement windows", () => {
  const packet = row(0);
  assert.equal(archiveHeartbeat({ archive: onChange }, packet), undefined);
  assert.equal(archiveHeartbeat(telemetry, packet, "append"), 300000);
  assert.equal(archiveHeartbeat(telemetry, packet, "dedup"), undefined);
  assert.equal(archiveHeartbeat(telemetry, packet, "window_replace"), undefined);
  assert.equal(archiveHeartbeat({dataGroups:[{name:"telemetry", archive:onChange}]},
    row(0,"A",0,{archive:undefined}),"append"), 300000);
  for (const extra of [{ eventId: "1" }, { intervalStart: 2 }, { deleted: true }, { lastSeen: 5 },
    { archive: {} }, { archive: {mode:"always"} }, { archive: undefined }]) {
    assert.equal(archiveHeartbeat(telemetry, row(0, "A", 0, extra)), undefined);
  }
  assert.equal(archiveHeartbeat(telemetry, { ...packet, message: { ...packet.message, ...sample(0).message } }), undefined);
});

test("store the whole row on product, cell, identity or schema change and re-anchor after silence", async () => {
  const sampler = new ArchiveSampler();
  const saved: number[] = [];
  const send = async (ms: number, packet = row(ms), identity = "line") =>
    sampler.write("table", packet, archiveHeartbeat(telemetry, packet), identity, async () => { saved.push(ms); });
  await send(0);
  const columns = row(1).message.table!.columns;
  await send(1, row(1, "A", 0, { columns: {speed: columns.speed, product: columns.product} }));
  await send(299999);
  await send(300000);
  await send(300001, row(300001, "B"));
  await send(300002, row(300002, "B", 1));
  await send(300003, row(300003, "B", 1));
  await send(1200000, row(1200000, "B", 1));
  await send(1200001, row(1200001, "B", 1), "line2");
  assert.deepEqual(saved, [0,300000,300001,300002,1200000,1200001]);
  const cells = [{type:"double",value:0}, {type:"double",value:null}, {type:"double",value:0},
    {type:"float",value:0}, {type:"float",value:0,uom:"A"}];
  for (const [i, cell] of cells.entries()) {
    const ms = 1300000 + i * 2;
    await send(ms, row(ms,"A",0,{columns:{speed:cell}}));
    await send(ms+1, row(ms+1,"A",0,{columns:{speed:cell}}));
  }
  assert.deepEqual(saved.slice(6), [1300000,1300002,1300004,1300006,1300008]);
});
