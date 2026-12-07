import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { setTimeout as wait } from "node:timers/promises";
import test from "node:test";
import { HistorianPolicy } from "../src/historian-config.js";

test("declarative policy and failed ownership checks never write to QuestDB", async () => {
  const calls:string[] = [];
  const policy = new HistorianPolicy(async sql => { calls.push(sql); return []; });
  const rule = {topic:"plant/#", tablePrefix:"pilot", fiveMinuteTables:["pilot_a_data"]};
  await policy.enable(rule, "pilot_a_data", () => true);
  await assert.rejects(policy.enable(rule,"pilot_b_data",() => false), /mapping changed/);
  await assert.rejects(policy.enable(rule,"not a table",() => true), /mapping changed/);
  assert.deepEqual(calls, []);
  assert.deepEqual([...policy.tables(rule)], ["pilot_a_data"]);
});

test("a successor reads the exact enabled tables without changing launch configuration", {
  skip: !process.env.ARCHIVER_TEST_QUESTDB,
}, async () => {
  const endpoint = new URL(process.env.ARCHIVER_TEST_QUESTDB!);
  assert.equal(endpoint.hostname, "127.0.0.1");
  const query = async (sql:string) => {
    const url = new URL("/exec",endpoint); url.searchParams.set("query",sql);
    const response = await fetch(url);
    const json = await response.json() as {dataset?:unknown[][];error?:string};
    assert.ok(response.ok && !json.error, json.error ?? String(response.status));
    return json.dataset ?? [];
  };
  const id = randomUUID().replace(/-/g,"");
  const rule = Object.freeze({topic:"plant/"+id+"/#",tablePrefix:"pilot"});
  const source = new HistorianPolicy(query);
  await source.enable(rule, "pilot_a_data", () => true);
  await source.enable(rule, "pilot_a_data", () => true);
  const target = new HistorianPolicy(query);
  const other = {...rule, topic:rule.topic+"other"};
  for(let retry=0;retry<60;retry++) {
    await target.refresh([rule,other]);
    if(target.tables(rule).has("pilot_a_data")) break;
    await wait(50);
  }
  assert.deepEqual([...target.tables(rule)], ["pilot_a_data"]);
  assert.deepEqual([...target.tables(other)], []);
  assert.equal("fiveMinuteTables" in rule,false);
});
