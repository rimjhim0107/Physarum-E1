import { randomUUID } from 'node:crypto';
import { localScheduler } from './scheduler.mjs';

const store = await localScheduler();
const graph = randomUUID();
const repo = 'example/orders';
const head = '0123456789abcdef0123456789abcdef01234567';
try {
  await store.submit(graph, [
    { id: 'A', repo, description: 'Add the delivery_date column' },
    { id: 'B', repo, description: 'Add an API endpoint that reads delivery_date', dependsOn: ['A'] },
  ]);
  console.log('After submission:', (await store.status(graph)).map((t) => `${t.id}=${t.state}`).join(', '));
  console.log('First worker claims:', (await store.claimNext(graph, 'worker-A')).taskId);
  await store.publishRevision(graph, 'A', { branch: 'agent/add-delivery-date', headSha: head, revision: 1 });
  console.log('Before passing checks:', await store.claimNext(graph, 'early-worker'));
  await store.reportChecks(graph, 'A', { checkedSha: head, revision: 1, passed: true });
  const job = await store.claimNext(graph, 'worker-B');
  console.log(`Next worker claims ${job.taskId} from ${job.baseBranch} at ${job.baseSha}`);
  console.log('Any duplicate job:', await store.claimNext(graph, 'late-worker'));
} finally {
  store.close();
}
