import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { localScheduler } from './scheduler.mjs';

const repo = 'example/orders';
const a = { id: 'A', repo, description: 'Add delivery_date' };
const b = { id: 'B', repo, description: 'Read delivery_date', dependsOn: ['A'] };
const branch = 'agent/add-delivery-date';
const first = '1'.repeat(40);
const second = '2'.repeat(40);

async function testStore(t) {
  const store = await localScheduler();
  t.after(() => store.close());
  return store;
}

function publish(store, graph, headSha = first, revision = 1) {
  return store.publishRevision(graph, 'A', { branch, headSha, revision });
}

function green(store, graph, checkedSha = first, revision = 1) {
  return store.reportChecks(graph, 'A', { checkedSha, revision, passed: true });
}

test('DynamoDB stores a single B intent and only one worker can claim it', async (t) => {
  const graph = randomUUID();
  const producer = await localScheduler();
  const worker1 = await testStore(t);
  const worker2 = await testStore(t);
  try {
    await producer.submit(graph, [a, b]);
    assert.equal((await producer.claimNext(graph, 'first')).taskId, 'A');
    assert.equal(await publish(producer, graph), true);
    const deliveries = await Promise.all([green(producer, graph), green(worker1, graph)]);
    assert.deepEqual(deliveries.sort(), [false, true]);
  } finally {
    producer.close();
  }

  const jobs = await Promise.all([
    worker1.claimNext(graph, 'worker-1'), worker2.claimNext(graph, 'worker-2'),
  ]);
  const winners = jobs.filter(Boolean);
  assert.equal(winners.length, 1);
  assert.equal(winners[0].taskId, 'B');
  assert.equal(winners[0].baseBranch, branch);
  assert.equal(winners[0].baseSha, first);
  assert.equal(await worker2.claimNext(graph, 'late-retry'), null);
});

test('a red check, old head notification and stale green check leave B waiting', async (t) => {
  const graph = randomUUID();
  const store = await testStore(t);
  await store.submit(graph, [a, b]);
  await store.claimNext(graph, 'first');
  await publish(store, graph);
  assert.equal(await store.reportChecks(graph, 'A', { checkedSha: first, revision: 1, passed: false }), false);
  assert.equal(await publish(store, graph, second, 2), true);
  assert.equal(await publish(store, graph, first, 1), false);
  assert.equal(await green(store, graph), false);
  assert.equal(await store.claimNext(graph, 'early'), null);
  assert.equal(await green(store, graph, second, 2), true);
  assert.equal((await store.claimNext(graph, 'second')).baseSha, second);
});

test('cycles are rejected and failure or abandonment blocks descendants', async (t) => {
  const store = await testStore(t);
  const cycle = randomUUID();
  await assert.rejects(store.submit(cycle, [{ ...a, dependsOn: ['B'] }, b]), /cycle/);
  assert.deepEqual(await store.status(cycle), []);
  for (const state of ['FAILED', 'ABANDONED']) {
    const graph = randomUUID();
    const c = { id: 'C', repo, description: 'Update client', dependsOn: ['B'] };
    await store.submit(graph, [a, b, c]);
    await store.claimNext(graph, 'first');
    assert.equal(await store.markUnsuccessful(graph, 'A', state, 'No usable migration'), true);
    const result = await store.status(graph);
    assert.deepEqual(result.map((task) => task.state), [state, 'BLOCKED', 'BLOCKED']);
    assert.match(result[2].reason, /No usable migration/);
    assert.equal(await store.claimNext(graph, 'second'), null);
  }
});

test('parallel predecessor results release one child from its selected code source', async (t) => {
  const graph = randomUUID();
  const store = await testStore(t);
  const other = await testStore(t);
  const c = { id: 'C', repo, description: 'Prepare a second prerequisite' };
  await store.submit(graph, [a, c, { ...b, dependsOn: ['A', 'C'], codeFrom: 'A' }]);
  assert.equal((await store.claimNext(graph, 'first')).taskId, 'A');
  assert.equal((await other.claimNext(graph, 'second')).taskId, 'C');
  await publish(store, graph);
  await other.publishRevision(graph, 'C', { branch: 'agent/other', headSha: second, revision: 1 });
  await Promise.all([
    green(store, graph),
    other.reportChecks(graph, 'C', { checkedSha: second, revision: 1, passed: true }),
  ]);
  assert.equal((await store.claimNext(graph, 'third')).baseSha, first);
  assert.equal(await other.claimNext(graph, 'fourth'), null);
});
