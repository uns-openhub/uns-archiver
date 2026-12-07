import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { prepareEmptyRetainedStore, readRetainedStoreManifest } from "@uns-kit/core/runtime/retained-store.js";
import { reconcile } from "../scripts/reconcile-historian-5.2.39.mjs";

const canonical = (x:any):any => Array.isArray(x) ? x.map(canonical) : x && typeof x === "object"
  ? Object.fromEntries(Object.keys(x).sort().map(k=>[k,canonical(x[k])])) : x;
const hash = (x:unknown) => createHash("sha256").update(JSON.stringify(canonical(x))).digest("hex");
test("legacy repair requires both exact preparations and preserves the store binding", t => {
  const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(),"archiver-reviewed-")));
  t.after(() => fs.rmSync(root,{recursive:true,force:true}));
  const nodes=path.join(root,"rtt-nodes"), retainedRoot=path.join(root,"stores");
  fs.mkdirSync(retainedRoot,{mode:0o700});
  fs.mkdirSync(path.join(nodes,".local-preparations"),{recursive:true,mode:0o700});
  function prepare(version:string,tables:string[]) {
    const id=randomUUID(), pkg=path.join(nodes,"uns-archiver",version);
    const dir=path.join(pkg,"instances",id);
    fs.mkdirSync(dir,{recursive:true,mode:0o700});
    fs.copyFileSync("retained-store.manifest.json",path.join(pkg,"retained-store.manifest.json"));
    const config={uns:{processName:id},questdb:{dataStorage:[{topic:"x/#",tablePrefix:"x",...(tables.length?{fiveMinuteTables:tables}:{})}]}};
    const draft={rttNode:"uns-archiver",processName:id,source:{version},configuration:JSON.stringify(config),prepareEmptyRetainedStore:true};
    const manifest=readRetainedStoreManifest(pkg);
    const binding={protocol:1 as const,owner:{rttNode:"uns-archiver",version,instanceId:id},operationId:id,storeId:id,generation:id,
      configurationDigest:hash(config),directory:path.join(retainedRoot,id),format:manifest.format,maintenance:true as const};
    const put=(f:string,v:unknown)=>fs.writeFileSync(f,JSON.stringify(v),{mode:0o600});
    put(path.join(dir,"config.json"),config);
    prepareEmptyRetainedStore({instanceDirectory:dir,retainedRoot,manifest,binding});
    put(path.join(dir,"local-preparation.json"),{fingerprint:hash(draft),configurationHash:hash(config),emptyRetainedStore:{binding}});
    put(path.join(nodes,".local-preparations",id+".json"),{id,state:"ready",fingerprint:hash(draft),draft});
    return {dir,config,file:path.join(dir,"config.json")};
  }
  const a=prepare("v5.2.39",[]), b=prepare("v5.2.40",["x_a_data"]);
  const binding=fs.readFileSync(path.join(a.dir,"retained-store-binding.json"));
  const changed=structuredClone(a.config);changed.questdb.dataStorage[0].fiveMinuteTables=["x_a_data"];
  fs.writeFileSync(a.file,JSON.stringify(changed));
  const review=reconcile(a.dir,b.dir);
  assert.equal(review.addedTables,1);
  assert.throws(()=>reconcile(a.dir,b.dir,"a".repeat(64)),/Review changed/);
  fs.writeFileSync(a.file,JSON.stringify({...changed,displayName:"other"}));
  assert.throws(()=>reconcile(a.dir,b.dir,review.checksum),/Another configuration/);
  fs.writeFileSync(a.file,JSON.stringify(changed));
  fs.writeFileSync(b.file,JSON.stringify(a.config));
  assert.throws(()=>reconcile(a.dir,b.dir,review.checksum),/Successor has changed/);
  fs.writeFileSync(b.file,JSON.stringify(b.config));
  assert.equal(reconcile(a.dir,b.dir,review.checksum).state,"aligned");
  assert.deepEqual(JSON.parse(fs.readFileSync(a.file,"utf8")),a.config);
  assert.deepEqual(fs.readFileSync(path.join(a.dir,"retained-store-binding.json")),binding);
  assert.equal(reconcile(a.dir,b.dir,review.checksum).state,"already-aligned");
});
