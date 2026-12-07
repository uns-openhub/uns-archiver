// Run on the owner, with configuration editing and other lifecycle operations quiesced.
// The legacy Archiver can continue ingesting. This command never edits store bindings.
import fs from 'node:fs';
import path from 'node:path';
import { createHash, randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { pathToFileURL } from 'node:url';
import { readRetainedStoreManifest, resolveRetainedStoreResources, assertRetainedStorePath } from '@uns-kit/core/runtime/retained-store.js';

const requireThat = (ok, message) => { if (!ok) throw Error(message); };
const canonical = v => Array.isArray(v) ? '[' + v.map(canonical).join(',') + ']'
  : v && typeof v === 'object' ? '{' + Object.keys(v).sort().map(k => JSON.stringify(k) + ':' + canonical(v[k])).join(',') + '}'
  : JSON.stringify(v);
const digest = value => createHash('sha256').update(canonical(value)).digest('hex');
const read = file => {
  assertRetainedStorePath(file);
  const st = fs.lstatSync(file);
  requireThat(st.isFile() && st.nlink === 1 && st.size <= 2 * 1024 * 1024, 'Unsafe evidence file.');
  return JSON.parse(fs.readFileSync(file, 'utf8'));
};
function portable(config) {
  const uns = {...config.uns};
  for (const key of ['graphql','rest','email','password','token','handoverProtocol','jwksWellKnownUrl','kidWellKnownUrl']) delete uns[key];
  return digest({...config, uns});
}
function evidence(dir) {
  requireThat(fs.realpathSync(dir) === dir && path.basename(path.dirname(dir)) === 'instances', 'Expected a physical instance directory.');
  const id = path.basename(dir), pkg = path.resolve(dir, '../..'), version = path.basename(pkg);
  const node = path.basename(path.dirname(pkg));
  requireThat(node === 'uns-archiver' && /^[a-f\d-]{36}$/i.test(id), 'Expected a managed Archiver instance.');
  const {binding} = resolveRetainedStoreResources(dir, readRetainedStoreManifest(pkg), {rttNode:node, version, instanceId:id});
  const marker = read(path.join(dir, 'local-preparation.json'));
  requireThat(binding && binding.operationId === id && isDeepStrictEqual(marker.emptyRetainedStore?.binding, binding), 'Store owner and preparation disagree.');
  const record = read(path.resolve(pkg, '../../.local-preparations', id + '.json'));
  requireThat(record.id === id && record.state === 'ready' && record.draft.rttNode === node &&
    record.draft.prepareEmptyRetainedStore === true && record.draft.source.version === version &&
    digest(record.draft) === marker.fingerprint && record.fingerprint === marker.fingerprint, 'Preparation evidence changed.');
  const original = JSON.parse(record.draft.configuration);
  requireThat(portable(original) === binding.configurationDigest, 'Original configuration differs from its bound digest.');
  return {version, id, config:read(path.join(dir,'config.json')), original, marker, binding};
}
function tables(rule) {
  const list = rule.fiveMinuteTables === undefined ? [] : rule.fiveMinuteTables;
  requireThat(Array.isArray(list) && list.length <= 128 && new Set(list).size === list.length &&
    list.every(t => typeof t === 'string' && /^[a-zA-Z_][a-zA-Z0-9_]{0,119}_data$/.test(t)), 'Invalid five-minute table selection.');
  return list;
}
function review(source, successor) {
  requireThat(path.resolve(source, "../../../..") === path.resolve(successor, "../../../.."),
    'Expected preparations on the same controller.');
  const a = evidence(source), b = evidence(successor);
  requireThat(a.version.replace(/^v/,'') === '5.2.39' && a.id !== b.id && a.binding.directory !== b.binding.directory, 'Expected independent legacy source and successor.');
  requireThat(portable(b.config) === b.binding.configurationDigest && digest(b.config) === b.marker.configurationHash, 'Successor has changed since preparation.');
  const candidate = structuredClone(a.config);
  const rules = candidate.questdb.dataStorage;
  requireThat(Array.isArray(rules) && rules.length === a.original.questdb.dataStorage.length, 'Storage rules changed.');
  const added = [];
  for (const [i, rule] of rules.entries()) {
    const before = a.original.questdb.dataStorage[i], current = tables(rule), previous = tables(before);
    requireThat(previous.every((t,j) => t === current[j]), 'Only appended five-minute selections can be reconciled.');
    added.push(...current.slice(previous.length));
    if (before.fiveMinuteTables === undefined) delete rule.fiveMinuteTables;
    else rule.fiveMinuteTables = before.fiveMinuteTables;
  }
  requireThat(digest(candidate) === a.marker.configurationHash && portable(candidate) === a.binding.configurationDigest,
    'Another configuration change prevents reconciliation.');
  if (added.length) requireThat(isDeepStrictEqual(a.config.questdb, b.config.questdb), 'Prepared successor must retain the exact database routing and five-minute selections.');
  return {candidate, successorDigest:digest(b.config), count:added.length, checksum:digest([a.id,a.binding,b.id,b.binding,digest(a.config),digest(b.config)])};
}
export function reconcile(source, successor, approved) {
  const r = review(source, successor);
  if (!approved || !r.count) return {state:r.count ? 'reviewed' : 'already-aligned', addedTables:r.count, checksum:r.checksum};
  requireThat(approved === r.checksum, 'Review changed. Repeat the preview.');
  const file = path.join(source,'config.json'), temp = file + '.' + randomUUID() + '.tmp';
  const st = fs.lstatSync(file), fd = fs.openSync(temp,'wx',0o600);
  try {
    try {
      fs.writeFileSync(fd, JSON.stringify(r.candidate,null,2)+'\n');
      const tmp = fs.fstatSync(fd);
      if (tmp.uid !== st.uid || tmp.gid !== st.gid) fs.fchownSync(fd,st.uid,st.gid);
      fs.fchmodSync(fd,st.mode & 0o777); fs.fsyncSync(fd);
    } finally { fs.closeSync(fd); }
    requireThat(review(source,successor).checksum === approved, 'Review changed before commit.');
    fs.renameSync(temp,file);
    const directory = fs.openSync(source,'r');
    try { fs.fsyncSync(directory); } finally { fs.closeSync(directory); }
    const result = review(source, successor);
    requireThat(result.count === 0 && result.successorDigest === r.successorDigest, 'Reconciliation could not be verified.');
    return {state:'aligned', addedTables:r.count, checksum:approved};
  } finally { fs.rmSync(temp,{force:true}); }
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [source,target,option,checksum,...rest] = process.argv.slice(2);
  if (!source || !target || rest.length || (option !== undefined && (option !== '--apply' || !/^[0-9a-f]{64}$/.test(checksum ?? ''))))
    throw Error('Usage: node reconcile-historian-5.2.39.mjs SOURCE_INSTANCE SUCCESSOR_INSTANCE [--apply REVIEW_SHA256]');
  try { console.log(JSON.stringify(reconcile(path.resolve(source),path.resolve(target),checksum))); }
  catch (error) {
    // Unexpected parser and SDK errors may include configuration fragments.
    console.error(error instanceof SyntaxError ? 'Malformed configuration or evidence.' : 'Reconciliation refused. Verify both prepared instances, their bindings and the complete configuration.');
    process.exitCode = 1;
  }
}
