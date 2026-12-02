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
