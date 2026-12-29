import assert from "node:assert/strict";
import test from "node:test";
import type { Sender } from "@questdb/nodejs-client";
import { QuestDBWriter } from "../src/writers/questDbWriter.js";

type WriterCall = [method: string, name?: string, value?: unknown];

class FakeQuestDbSender {
  readonly calls: WriterCall[] = [];

  constructor(private readonly onFlush?: (count: number) => Promise<void>) {}

  table(name: string): this {
    this.calls.push(["table", name]);
    return this;
  }

  symbol(name: string, value: unknown): this {
    this.calls.push(["symbol", name, value]);
    return this;
  }

  booleanColumn(name: string, value: unknown): this {
    this.calls.push(["booleanColumn", name, value]);
    return this;
  }

  timestampColumn(name: string, value: unknown): this {
    this.calls.push(["timestampColumn", name, value]);
    return this;
  }

  stringColumn(name: string, value: unknown): this {
    this.calls.push(["stringColumn", name, value]);
    return this;
  }

  floatColumn(name: string, value: unknown): this {
    this.calls.push(["floatColumn", name, value]);
    return this;
  }

  intColumn(name: string, value: unknown): this {
    this.calls.push(["intColumn", name, value]);
    return this;
  }

  arrayColumn(name: string, value: unknown): this {
    this.calls.push(["arrayColumn", name, value]);
    return this;
  }

  async at(value: unknown): Promise<void> {
    this.calls.push(["at", undefined, value]);
  }

  async flush(): Promise<void> {
    this.calls.push(["flush"]);
    await this.onFlush?.(
      this.calls.filter(([method]) => method === "flush").length,
    );
  }

  reset(): this {
    this.calls.push(["reset"]);
    return this;
  }

  async close(): Promise<void> {}
}

test("writes canonical object columns while preserving symbol and UoM behavior", async () => {
  const sender = new FakeQuestDbSender();
  const writer = new QuestDBWriter(sender as unknown as Sender, undefined, {
    maxRows: 1,
  });

  await writer.writeUnsPacket(
    {
      version: "2.0.0",
      message: {
        table: {
          time: "2026-07-19T12:00:00.000Z",
          columns: {
            state: { type: "symbol", value: "RUNNING" },
            power: { type: "double", value: 42.1, uom: "kW" },
            note: { type: "string", value: "stable" },
            optional: { type: "double", value: null },
          },
        },
      },
    } as never,
    "uns_measurements",
    "plant/line-1/equipment/main/measurements",
    undefined,
    undefined,
    {
      stableEntityId: "11111111-1111-4111-8111-111111111111",
      entityTypeKey: "openhub.asset",
      bindingRevision: "8",
      bindingDigest: `sha256:${"1".repeat(64)}`,
      resolution: "resolved",
      timeBasis: "source-event-time",
    },
  );

  const stateSymbolIndex = sender.calls.findIndex(
    ([method, name]) => method === "symbol" && name === "state",
  );
  const firstFieldIndex = sender.calls.findIndex(
    ([method]) => method === "booleanColumn",
  );

  assert.ok(stateSymbolIndex >= 0);
  assert.ok(
    firstFieldIndex > stateSymbolIndex,
    "symbol columns must be written before fields",
  );
  assert.ok(
    sender.calls.some(
      ([method, name, value]) =>
        method === "floatColumn" && name === "power" && value === 42.1,
    ),
  );
  assert.ok(
    sender.calls.some(
      ([method, name, value]) =>
        method === "symbol" &&
        name === "stableEntityId" &&
        value === "11111111-1111-4111-8111-111111111111",
    ),
  );
  assert.ok(
    sender.calls.some(
      ([method, name, value]) =>
        method === "symbol" &&
        name === "identityBindingRevision" &&
        value === "8",
    ),
  );
  assert.ok(
    sender.calls.some(
      ([method, name, value]) =>
        method === "stringColumn" &&
        name === "identityBindingDigest" &&
        value === `sha256:${"1".repeat(64)}`,
    ),
  );
  assert.ok(
    sender.calls.some(
      ([method, name, value]) =>
        method === "stringColumn" &&
        name === "fullTopic" &&
        value === "plant/line-1/equipment/main/measurements",
    ),
  );
  assert.ok(
    sender.calls.some(
      ([method, name, value]) =>
        method === "stringColumn" && name === "power_uom" && value === "kW",
    ),
  );
  assert.ok(
    sender.calls.some(
      ([method, name, value]) =>
        method === "stringColumn" && name === "note" && value === "stable",
    ),
  );
  assert.equal(
    sender.calls.some(([, name]) => name === "optional"),
    false,
  );
  assert.equal(sender.calls.at(-1)?.[0], "flush");
});

test("batches data and table rows through one shared sender without interleaving row content", async () => {
  const sender = new FakeQuestDbSender();
  const writer = new QuestDBWriter(sender as unknown as Sender, undefined, {
    flushIntervalMs: 10_000,
    maxRows: 2,
    maxPendingRows: 4,
  });

  await Promise.all([
    writer.writeUnsPacket(
      {
        version: "2.0.0",
        message: {
          data: {
            time: "2026-07-19T12:00:00.000Z",
            value: 12.5,
            uom: "bar",
          },
        },
      } as never,
      "uns_measurements",
      "plant/line-1/equipment/main/pressure",
    ),
    writer.writeUnsPacket(
      {
        version: "2.0.0",
        message: {
          table: {
            time: "2026-07-19T12:00:01.000Z",
            columns: {
              state: { type: "symbol", value: "RUNNING" },
              power: { type: "double", value: 42.1, uom: "kW" },
            },
          },
        },
      } as never,
      "uns_measurements",
      "plant/line-1/equipment/main/measurements",
    ),
  ]);

  const tableIndexes = sender.calls
    .map(([method], index) => (method === "table" ? index : -1))
    .filter((index) => index >= 0);
  assert.equal(tableIndexes.length, 2);
  for (const [index, start] of tableIndexes.entries()) {
    const end = tableIndexes[index + 1] ?? sender.calls.length;
    assert.ok(
      sender.calls.slice(start, end).some(([method]) => method === "at"),
      "each table row must be complete before the next row starts",
    );
  }
  assert.equal(sender.calls.filter(([method]) => method === "flush").length, 1);
  assert.ok(
    sender.calls.some(
      ([method, name, value]) =>
        method === "floatColumn" && name === "value" && value === 12.5,
    ),
  );
  assert.ok(
    sender.calls.some(
      ([method, name, value]) =>
        method === "stringColumn" && name === "uom" && value === "bar",
    ),
  );
  assert.ok(
    sender.calls.some(
      ([method, name, value]) =>
        method === "symbol" && name === "state" && value === "RUNNING",
    ),
  );
  assert.ok(
    sender.calls.some(
      ([method, name, value]) =>
        method === "floatColumn" && name === "power" && value === 42.1,
    ),
  );
});

test("uses the shared batch limit before a single table can build an unbounded write chain", async () => {
  let resolveFirstFlush: (() => void) | undefined;
  const firstFlush = new Promise<void>((resolve) => {
    resolveFirstFlush = resolve;
  });
  const sender = new FakeQuestDbSender(async (count) => {
    if (count === 1) await firstFlush;
  });
  const writer = new QuestDBWriter(sender as unknown as Sender, undefined, {
    flushIntervalMs: 10_000,
    maxRows: 1,
    maxPendingRows: 2,
  });
  const packet = (time: string) =>
    ({
      version: "2.0.0",
      message: { data: { time, value: 1 } },
    }) as never;

  const first = writer.writeUnsPacket(
    packet("2026-07-19T12:00:00.000Z"),
    "uns_measurements",
    "plant/a/b/c/one",
  );
  await new Promise((resolve) => setImmediate(resolve));
  const second = writer.writeUnsPacket(
    packet("2026-07-19T12:00:01.000Z"),
    "uns_measurements",
    "plant/a/b/c/two",
  );
  const overflow = writer.writeUnsPacket(
    packet("2026-07-19T12:00:02.000Z"),
    "uns_measurements",
    "plant/a/b/c/three",
  );

  await assert.rejects(overflow, /QuestDB ILP batch queue is full/);
  resolveFirstFlush?.();
  await Promise.all([first, second]);
});

test("legacy batch hint reaches both data and table submissions and still waits for ACK", async () => {
  const sender = new FakeQuestDbSender();
  const writer = new QuestDBWriter(sender as unknown as Sender, undefined, {
    maxRows: 512,
    flushIntervalMs: 1000,
  });
  await writer.writeUnsPacket(
    {
      version: "2.0.0",
      message: {
        data: { value: 7, time: "2026-07-19T12:00:00Z" },
        table: {
          time: "2026-07-19T12:00:00Z",
          columns: { state: { type: "string", value: "READY" } },
        },
      },
    } as never,
    "fixture_speed",
    "fixture/motor",
    undefined,
    undefined,
    undefined,
    { maxBatchWaitMs: 5 },
  );
  assert.equal(sender.calls.filter((c) => c[0] === "flush").length, 2);
  assert.equal(writer.getBatchDiagnostics().queueWait.rows, 2);
  assert.equal(writer.getBatchDiagnostics().config.flushIntervalMs, 1000);
  await writer.close();
});


test("durable input accepts append writes and validates dedup against the designated timestamp", async (t) => {
  const identity = ["eventId", "topic", "attribute", "asset", "objectType", "objectId"];
  const queries: string[] = [];
  t.mock.method(globalThis, "fetch", async (input: string | URL) => {
    const query = new URL(input).searchParams.get("query") ?? "";
    queries.push(query);
    if (query.startsWith("CREATE TABLE IF NOT EXISTS")) return new Response();
    const dataset = identity.map(name => [name, false]);
    dataset.push(["received_at", !query.includes("wrong_timestamp")]);
    return Response.json({ dataset });
  });
  const sender = new FakeQuestDbSender();
  const writer = new QuestDBWriter(sender as unknown as Sender, "http::addr=127.0.0.1:9000;", { maxRows: 1 }, true);
  const packet = {
    version: "2.0.0",
    message: { table: { time: "2026-07-19T12:00:00.000Z", eventId: "stable-1", columns: { energy: { type: "double", value: 42 } } } },
  } as Parameters<QuestDBWriter["writeUnsPacket"]>[0];
  const topic = "plant/line-1/equipment/main/measurements";
  await writer.writeUnsPacket(packet, "append_only", topic, undefined, "append");
  assert.deepEqual(queries, []);
  await writer.writeUnsPacket(packet, "deduplicated", topic, undefined, "dedup");
  assert.match(queries.at(-1) ?? "", /SELECT "column", designated FROM table_columns/);
  assert.deepEqual(sender.calls.filter(([method]) => method === "table"), [["table", "append_only_table"], ["table", "deduplicated_table"]]);
  await assert.rejects(writer.writeUnsPacket(packet, "wrong_timestamp", topic, undefined, "dedup"), /does not have the archive measurement dedup keys/);
  assert.equal(sender.calls.filter(([method]) => method === "table").length, 2);
});

test("table onChange writes a complete product switch, confirmation and first row after an outage", async () => {
  const sender = new FakeQuestDbSender();
  const writer = new QuestDBWriter(sender as unknown as Sender, undefined, { maxRows: 1 });
  const start = Date.parse("2026-07-19T12:00:00Z");
  const jobs = [];
  for (let i = 0; i < 3600; i++) {
    const ms = i * 500;
    if (ms >= 750000 && ms < 1350000) continue;
    jobs.push(writer.writeUnsPacket({
      version: "2.0.0",
      message: { table: {
        time: new Date(start + ms).toISOString(),
        dataGroup: "telemetry",
        columns: {
          product: { type: "string", value: ms < 360000 ? "A" : "B" },
          speed: { type: "double", value: ms < 610000 ? 0 : 7 },
        },
      } },
    } as never, "demo", "plant/line/roll/process/main/data", undefined, "append", undefined,
    { heartbeatMs: 300000 }));
  }
  await Promise.all(jobs);
  assert.equal(jobs.length, 2400);
  const values = (method: string, field?: string) =>
    sender.calls.filter(([op, name]) => op === method && name === field).map(call => call[2]);
  assert.deepEqual(values("at"), [0, 300, 360, 610, 1350, 1650].map(t => start + t * 1000));
  assert.deepEqual(values("stringColumn", "product"), ["A","A","B","B","B","B"]);
  assert.deepEqual(values("floatColumn", "speed"), [0,0,0,7,7,7]);
});
