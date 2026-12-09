import { CreateTableCommand, DynamoDBClient, waitUntilTableExists } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient, GetCommand, TransactWriteCommand } from '@aws-sdk/lib-dynamodb';
import { setTimeout as delay } from 'node:timers/promises';

const MAX_TASKS = 32;
const READY = 'QUEUED';
const PENDING = 'WAITING';
const ACTIVE = new Set([PENDING, READY, 'RUNNING', 'CHECKING']);

function text(value, label, maxBytes) {
  if (typeof value !== 'string' || !value.trim() || Buffer.byteLength(value) > maxBytes) {
    throw new Error(`Invalid ${label}`);
  }
}

function validateGraph(tasks) {
  if (!Array.isArray(tasks) || tasks.length < 1 || tasks.length > MAX_TASKS) {
    throw new Error(`Submit between 1 and ${MAX_TASKS} tasks`);
  }
  const normalized = new Map();
  for (const task of tasks) {
    text(task.id, 'task ID', 80);
    text(task.repo, 'repository', 200);
    text(task.description, 'description', 2048);
    if (normalized.has(task.id)) throw new Error('Duplicate task ID');
    const dependencies = task.dependsOn ?? [];
    if (!Array.isArray(dependencies) || dependencies.length >= MAX_TASKS ||
        new Set(dependencies).size !== dependencies.length) throw new Error('Invalid dependencies');
    const codeFrom = task.codeFrom ?? (dependencies.length === 1 ? dependencies[0] : null);
    if ((codeFrom !== null && !dependencies.includes(codeFrom)) ||
        (dependencies.length > 1 && codeFrom === null)) {
      throw new Error('Choose one prerequisite as the code source');
    }
    normalized.set(task.id, {
      id: task.id, repo: task.repo, description: task.description, dependencies, codeFrom,
      state: dependencies.length ? PENDING : READY, revision: 0,
      branch: null, head: null, reason: null,
    });
  }

  const downstream = new Map([...normalized.keys()].map((id) => [id, []]));
  const remaining = new Map();
  const ordered = [];
  for (const task of normalized.values()) {
    remaining.set(task.id, task.dependencies.length);
    if (!task.dependencies.length) ordered.push(task.id);
    for (const id of task.dependencies) {
      const predecessor = normalized.get(id);
      if (!predecessor) throw new Error('Unknown dependency');
      if (id === task.codeFrom && predecessor.repo !== task.repo) {
        throw new Error('Code handoff requires a shared repository');
      }
      downstream.get(id).push(task.id);
    }
  }
  for (let i = 0; i < ordered.length; i++) {
    for (const id of downstream.get(ordered[i])) {
      const remainingCount = remaining.get(id) - 1;
      remaining.set(id, remainingCount);
      if (remainingCount === 0) ordered.push(id);
    }
  }
  if (ordered.length !== normalized.size) throw new Error('Dependency cycle');
  return { tasks: [...normalized.values()], downstream: [...downstream] };
}

function graphKey(graphId) {
  text(graphId, 'graph ID', 120);
  return { pk: `GRAPH#${graphId}`, sk: 'STATE' };
}

function releaseIntent(graph, task, parent) {
  return {
    pk: graph.pk, sk: `LAUNCH#${task.id}`, graphId: graph.graphId, taskId: task.id,
    repo: task.repo, description: task.description, baseBranch: parent?.branch ?? null,
    baseSha: parent?.head ?? null, claimedBy: null,
  };
}

function isWriteRace(error) {
  if (error.name === 'TransactionConflictException') return true;
  if (error.name !== 'TransactionCanceledException') return false;
  const codes = (error.CancellationReasons ?? []).map(({ Code }) => Code).filter((c) => c !== 'None');
  return codes.length > 0 &&
    codes.every((code) => code === 'ConditionalCheckFailed' || code === 'TransactionConflict');
}

export async function localScheduler() {
  const endpoint = new URL(process.env.DYNAMODB_ENDPOINT ?? 'http://127.0.0.1:8000');
  if (!['localhost', '127.0.0.1', '[::1]'].includes(endpoint.hostname) || endpoint.protocol !== 'http:') {
    throw new Error('This prototype expects a local DynamoDB endpoint');
  }
  const client = new DynamoDBClient({
    endpoint: endpoint.href, region: 'us-east-1',
    credentials: { accessKeyId: 'LOCALDEMO', secretAccessKey: 'LOCALDEMO' },
  });
  const table = 'PhysarumE1';
  try {
    await client.send(new CreateTableCommand({
      TableName: table, BillingMode: 'PAY_PER_REQUEST',
      AttributeDefinitions: [
        { AttributeName: 'pk', AttributeType: 'S' },
        { AttributeName: 'sk', AttributeType: 'S' },
      ],
      KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }, { AttributeName: 'sk', KeyType: 'RANGE' }],
    }));
  } catch (error) {
    if (error.name !== 'ResourceInUseException') throw error;
  }
  await waitUntilTableExists({ client, maxWaitTime: 20, minDelay: 1, maxDelay: 3 }, { TableName: table });
  return new Scheduler(DynamoDBDocumentClient.from(client), table);
}

export class Scheduler {
  constructor(client, table) {
    this.client = client;
    this.table = table;
  }

  close() {
    this.client.destroy();
  }

  async #read(key) {
    return (await this.client.send(new GetCommand({
      TableName: this.table, Key: key, ConsistentRead: true,
    }))).Item;
  }

  #newItem(item) {
    return { Put: { TableName: this.table, Item: item, ConditionExpression: 'attribute_not_exists(pk)' } };
  }

  async submit(graphId, input) {
    const graph = { ...graphKey(graphId), graphId, version: 0, ...validateGraph(input) };
    const roots = graph.tasks.filter((task) => task.state === READY);
    await this.client.send(new TransactWriteCommand({
      TransactItems: [this.#newItem(graph), ...roots.map((task) => this.#newItem(releaseIntent(graph, task)))],
    }));
  }

  async #change(graphId, plan, fallback = false) {
    for (let attempt = 0; attempt < 10; attempt++) {
      const graph = await this.#read(graphKey(graphId));
      if (!graph) throw new Error('Unknown graph');
      const expected = graph.version;
      const transition = await plan(graph);
      if (!transition) return fallback;
      graph.version = expected + 1;
      try {
        await this.client.send(new TransactWriteCommand({ TransactItems: [
          { Put: {
            TableName: this.table, Item: graph, ConditionExpression: '#version = :expected',
            ExpressionAttributeNames: { '#version': 'version' },
            ExpressionAttributeValues: { ':expected': expected },
          } },
          ...transition.writes,
        ] }));
        return transition.result;
      } catch (error) {
        if (!isWriteRace(error)) throw error;
        if (attempt === 9) throw error;
        await delay(Math.min(200, 10 * 2 ** attempt) + Math.random() * 10);
      }
    }
  }

  async claimNext(graphId, workerId) {
    text(workerId, 'worker ID', 100);
    return this.#change(graphId, async (graph) => {
      const task = graph.tasks.find(({ state }) => state === READY);
      if (!task) return null;
      const key = { pk: graph.pk, sk: `LAUNCH#${task.id}` };
      const intent = await this.#read(key);
      if (!intent) throw new Error('Queued task has no launch intent');
      task.state = 'RUNNING';
      return {
        result: { ...intent, claimedBy: workerId },
        writes: [{ Update: {
          TableName: this.table, Key: key, UpdateExpression: 'SET claimedBy = :worker',
          ConditionExpression: 'claimedBy = :unclaimed',
          ExpressionAttributeValues: { ':worker': workerId, ':unclaimed': null },
        } }],
      };
    }, null);
  }

  async publishRevision(graphId, taskId, { branch, headSha, revision }) {
    text(branch, 'branch', 240);
    if (!/^[0-9a-f]{40}$/i.test(headSha) || !Number.isSafeInteger(revision) || revision < 1) {
      throw new Error('Invalid head or revision');
    }
    return this.#change(graphId, (graph) => {
      const task = graph.tasks.find(({ id }) => id === taskId);
      if (!task || !['RUNNING', 'CHECKING'].includes(task.state) || task.revision >= revision) return null;
      Object.assign(task, { state: 'CHECKING', branch, head: headSha, revision });
      return { result: true, writes: [] };
    });
  }

  async reportChecks(graphId, taskId, { checkedSha, revision, passed }) {
    if (passed !== true) return false;
    return this.#change(graphId, (graph) => {
      const byId = new Map(graph.tasks.map((task) => [task.id, task]));
      const task = byId.get(taskId);
      if (!task || task.state !== 'CHECKING' || task.head !== checkedSha || task.revision !== revision) return null;
      task.state = 'SUCCEEDED';
      const writes = [];
      for (const id of new Map(graph.downstream).get(taskId)) {
        const child = byId.get(id);
        if (child.state === PENDING && child.dependencies.every((parent) => byId.get(parent).state === 'SUCCEEDED')) {
          child.state = READY;
          writes.push(this.#newItem(releaseIntent(graph, child, byId.get(child.codeFrom))));
        }
      }
      return { result: true, writes };
    });
  }

  async markUnsuccessful(graphId, taskId, state, reason) {
    if (!['FAILED', 'ABANDONED'].includes(state)) throw new Error('Unsupported outcome');
    text(reason, 'reason', 2000);
    return this.#change(graphId, (graph) => {
      const byId = new Map(graph.tasks.map((task) => [task.id, task]));
      const task = byId.get(taskId);
      if (!task || !ACTIVE.has(task.state)) return null;
      Object.assign(task, { state, reason });
      const downstream = new Map(graph.downstream);
      const pending = [...downstream.get(task.id)];
      for (let i = 0; i < pending.length; i++) {
        const child = byId.get(pending[i]);
        if (child.state !== PENDING) continue;
        child.state = 'BLOCKED';
        child.reason = `${taskId} ${state.toLowerCase()}: ${reason}`;
        pending.push(...downstream.get(child.id));
      }
      return { result: true, writes: [] };
    });
  }

  async status(graphId) {
    return (await this.#read(graphKey(graphId)))?.tasks ?? [];
  }
}
