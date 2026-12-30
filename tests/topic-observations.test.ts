import { test } from 'node:test';
import assert from 'node:assert/strict';
import { TopicObservations } from '../src/topic-observations.js';
test('removal evicts observed groups, retained topic keeps all groups, re-add starts clean',()=>{
 const o=new TopicObservations();assert.equal(o.record('one','data','batch'),true);assert.equal(o.record('one','data','batch'),false);o.record('one','table',null);o.record('two','data','keep');
 o.reconcile(['two']);assert.deepEqual(o.groups('one','_data'),[]);assert.deepEqual(o.groups('one','_table'),[]);assert.deepEqual(o.groups('two','_data'),['keep']);o.reconcile(['one','two']);assert.deepEqual(o.groups('one','_data'),[]);o.record('one','data','new');assert.deepEqual(o.groups('one','_data'),['new']);
});
test('zero remaining topics evicts all observation kinds',()=>{
 const o=new TopicObservations();o.record('one','data',null);o.record('one','table','g');o.reconcile([]);assert.deepEqual(o.groups('one','_data'),[]);assert.deepEqual(o.groups('one','_table'),[]);
});

test('mapping publishes a changed effective heartbeat only for its data topic and group', () => {
  const o = new TopicObservations();
  assert.equal(o.record('a', 'data', 'g', 300000), true);
  assert.equal(o.record('a', 'data', 'g', 300000), false);
  o.record('a', 'table', 'g');
  o.record('b', 'data', 'g', 60000);
  assert.equal(o.heartbeat('a', 'g'), 300000);
  assert.equal(o.heartbeat('a', null), undefined);
  assert.equal(o.record('a', 'data', 'g', 120000), true);
  assert.equal(o.heartbeat('a', 'g'), 120000);
  assert.equal(o.record('a', 'data', 'g'), true);
  assert.equal(o.heartbeat('a', 'g'), undefined);
  assert.equal(o.heartbeat('b', 'g'), 60000);
  o.reconcile(['a']);
  assert.equal(o.heartbeat('b', 'g'), undefined);
});

test('table and scalar on the same topic and group have independent heartbeats', () => {
  const o = new TopicObservations();
  o.record('a', 'data', 'g', 5000);
  assert.equal(o.record('a', 'table', 'g', 300000), true);
  assert.equal(o.record('a', 'table', 'g', 300000), false);
  assert.equal(o.heartbeat('a', 'g', '_table'), 300000);
  assert.equal(o.record('a', 'table', 'g'), true);
  assert.equal(o.heartbeat('a', 'g', '_table'), undefined);
  assert.equal(o.heartbeat('a', 'g', '_data'), 5000);
});
