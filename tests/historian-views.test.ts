import test from "node:test";
import assert from "node:assert/strict";
import { HistorianViews } from "../src/historian-views.js";
import { verifiedOperator } from "../src/target-control-api.js";

test("historian checks ownership before any SQL and activation before DDL", async () => {
  const calls: string[] = [];
  const views = new HistorianViews(async sql => {
    calls.push(sql);
    if(sql.startsWith("select designated")) return [["time",0]];
    if(sql.startsWith('select "column"')) return [["topic","SYMBOL"],["numberValue","DOUBLE"]];
    return [];
  }, (topic,table)=>topic==="signal" && table==="pilot_data", ()=>false);
  await assert.rejects(views.inspect("other","pilot_data",true),/not mapped/);
  assert.equal(calls.length,0);
  await assert.rejects(views.inspect("signal","pilot_data",true),/active archiver/);
  assert.ok(calls.every(s=>!s.startsWith("create ")));
});
test("verified operator can inspect but only a verified administrator can enable", () => {
  const req = (role:string) => ({headers:{authorization:"Bearer h."+Buffer.from(JSON.stringify({sub:"test",roles:[role]})).toString("base64url")+".s"}});
  assert.equal(verifiedOperator(req("operator")),"test");
  assert.throws(()=>verifiedOperator(req("operator"),true),/Administrator/);
  assert.equal(verifiedOperator(req("admin"),true),"test");
});

test("historian materializes the designated clock and recognizes the matching definition", async () => {
  for (const clock of ["time", "timestamp"]) {
    let definition: string | undefined;
    const views = new HistorianViews(async sql => {
      if (sql.startsWith("select designated")) return [[clock, 0]];
      if (sql.startsWith('select "column"')) return [["topic", "SYMBOL"], ["numberValue", "DOUBLE"]];
      if (sql.startsWith("select m.base_table_name"))
        return definition ? [["pilot_data", definition, "valid", 5, 5, 0, 0, false, 1, 1]] : [];
      if (sql.startsWith("create materialized view")) {
        const expected = `select ${clock},topic,min(numberValue) lo,max(numberValue) hi,last(numberValue) v,last(${clock}) observed,sum(cast(numberValue as double)) value_sum,count(numberValue) value_count from pilot_data sample by 5m`;
        assert.equal(sql, `create materialized view if not exists pilot_data_5m as (${expected}) partition by day`);
        assert.equal(definition, undefined);
        definition = expected;
      }
      return [];
    }, () => true, () => true);
    assert.equal((await views.inspect("signal", "pilot_data", true)).status, "ready");
    assert.equal((await views.inspect("signal", "pilot_data", true)).status, "ready");
  }
});

test("historian excludes unsupported clocks and retained tables before preparing a view", async () => {
  for (const base of [["event_time", 0], ["timestamp", 7]]) {
    const views = new HistorianViews(async sql => {
      assert.match(sql, /^select designatedTimestamp/);
      return [base];
    }, () => true, () => true);
    assert.equal((await views.inspect("signal", "pilot_data", true)).status, "incompatible");
  }
});

test("enabling a legacy view preserves it and leaves Avg to the base table", async () => {
  const definition = "select time,topic,min(numberValue) lo,max(numberValue) hi,last(numberValue) v,last(time) observed from pilot_data sample by 5m";
  const views = new HistorianViews(async sql => {
    if (sql.startsWith("select designated")) return [["time", 0]];
    if (sql.startsWith('select "column"')) return [["topic", "SYMBOL"], ["numberValue", "DOUBLE"]];
    assert.ok(sql.startsWith("select m.base_table_name"));
    return [["pilot_data", definition, "valid", 5, 5, 0, 0, false, 1, 1]];
  }, () => true, () => true);
  assert.equal((await views.inspect("signal", "pilot_data", true)).status, "ready");
});
