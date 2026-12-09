# E1. Run agents one after another with DynamoDB

Task A adds a delivery_date column. Task B adds an endpoint that reads it. This standalone prototype stores the dependency graph and launch intents in DynamoDB. B waits until the required checks pass on A’s current commit, then receives both A’s branch and the checked SHA.

## Flow from A to B

```text
Submit A and B, with B depending on A
  |
  v
Validate the graph. Reject a cycle before writing anything.
  |
  v
Save A as QUEUED and B as WAITING
  |
  v
Worker 1 claims A. A publishes a branch and commit.
  |
  v
Check the CI result against A's recorded commit
  |-- Red check or old commit --------> B stays WAITING
  |-- A fails or is abandoned --------> B becomes BLOCKED with a reason
  |
  v  Required checks pass on A's current commit
One DynamoDB transaction queues B and saves its launch intent
  |
  v
One worker claims B with A's branch and checked commit
```

## Follow the code one call at a time

### 1. `submit()` validates and saves A and B

**Called from** [demo.mjs](./demo.mjs#L9)  
**Defined in** [scheduler.mjs](./scheduler.mjs#L134)

`submit()` calls [`validateGraph()` in scheduler.mjs](./scheduler.mjs#L16). That helper orders tasks by taking tasks with no remaining dependencies first. If `ordered.length !== normalized.size`, there’s a cycle and it throws before the database write. A has no prerequisites, so its initial state is QUEUED. B has a prerequisite, so its state is WAITING. Back in `submit()`, `TransactWriteCommand` saves the graph and A’s launch intent together.

↓

### 2. `claimNext()` hands A to the first worker

**Called from** [demo.mjs](./demo.mjs#L14)  
**Defined in** [scheduler.mjs](./scheduler.mjs#L168)

`graph.tasks.find(({ state }) => state === READY)` finds A. `READY` is the code constant for QUEUED. The function marks A RUNNING and updates A’s launch record in the same transaction. The condition `claimedBy = :unclaimed` means only a worker finding an unclaimed record can take it.

↓

### 3. `publishRevision()` records A’s branch and commit

**Called from** [demo.mjs](./demo.mjs#L15)  
**Defined in** [scheduler.mjs](./scheduler.mjs#L188)

`Object.assign(task, { state: 'CHECKING', branch, head: headSha, revision })` records the revision currently awaiting checks. The condition `task.revision >= revision` rejects an older or repeated update. The next call to `claimNext()` returns `null` because B is still WAITING.

↓

### 4. `reportChecks()` decides if B can start

**Called from** [demo.mjs](./demo.mjs#L17)  
**Defined in** [scheduler.mjs](./scheduler.mjs#L201)

- `passed !== true` rejects a red check. The guard `task.head !== checkedSha || task.revision !== revision` rejects a passing result for the wrong revision.
- `child.dependencies.every((parent) => byId.get(parent).state === 'SUCCEEDED')` checks all of B’s prerequisites. With just A, it asks whether A succeeded.
- When B becomes eligible, `releaseIntent(graph, child, byId.get(child.codeFrom))` creates the pending launch record. [`releaseIntent()` in scheduler.mjs](./scheduler.mjs#L72) copies A’s branch and commit into `baseBranch` and `baseSha`.
- [`#change()` in scheduler.mjs](./scheduler.mjs#L142) commits the new graph state and B’s launch intent together. The condition `#version = :expected` forces a competing writer to read the new version and retry its decision. The new intent also has a unique key and a conditional put.

↓

### 5. `claimNext()` hands B’s tested starting point to its worker

**Called from** [demo.mjs](./demo.mjs#L18)  
**Defined in** [scheduler.mjs](./scheduler.mjs#L168)

The same claim code now finds B. The returned launch record has `taskId: "B"`, A’s `baseBranch`, and A’s tested `baseSha`. The demo prints that record. In ABCA, the worker’s repository setup would check out that exact commit.

**Failure path.** The test in [scheduler.test.mjs](./scheduler.test.mjs#L78) calls [`markUnsuccessful()` in scheduler.mjs](./scheduler.mjs#L220). The function follows A’s downstream links, marks waiting descendants BLOCKED, and saves the reason. None receives a launch claim.

## Run locally

Use Node.js 22+ and [DynamoDB Local](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.DownloadingAndRunning.html). No AWS account is needed. Start the emulator on port 8000. For example, with Docker:

```sh
docker run --rm -p 127.0.0.1:8000:8000 amazon/dynamodb-local
```

In a second terminal, open this folder:

```sh
npm ci
npm run demo
npm test
```

The code uses loopback and dummy local credentials. If the emulator uses a different port, set `DYNAMODB_ENDPOINT`, such as `http://127.0.0.1:8010`. The demo simulates a PR revision and CI result. Its output is the claimed launch record, including the branch and SHA. Cloud worker launch and Git checkout are integration points.

| File | Purpose |
|---|---|
| scheduler.mjs | Validates the graph, stores state, issues DynamoDB transactions and claims queued work. |
| demo.mjs | Runs the A → B scenario and prints the launch record. |
| scheduler.test.mjs | Checks replay and competing clients against DynamoDB Local, stale CI results, failure, abandonment, cycles and multiple prerequisites. |

## Store the dependencies

I would accept arbitrary tasks through a task-graph API rather than requiring a Linear or Jira ticket. For example, `POST /v1/task-graphs` might accept two tasks with client IDs A and B. B supplies `dependsOn: ["A"]` and `codeFrom: "A"`. The response returns a graph ID and task IDs. Regular task creation stays available for users submitting independent work.

A dependency list on each task is easy to read. Finding the tasks affected by A then requires a reverse index or a scan. Ticket-only dependencies limit who can submit a graph. For production, I would persist edges separately and index them in both directions. The extra storage and writes buy indexed lookups and smaller updates when one task finishes.

The prototype keeps graphs to 32 tasks and stores the task states and reverse edges together in one DynamoDB graph item. The version field serializes changes to each graph. Separate items hold durable launch intents with a stable key. The graph item is a simple way to exercise real conditional writes, at the cost of per-graph write contention and the DynamoDB item-size limit. For larger graphs, I would use separate node and edge items and condition writes on the required prerequisite records.

## Define when A is finished

| Gate | Trade-off | B’s starting revision |
|---|---|---|
| PR opened | Fast; A’s code may still fail verification. | Recorded PR head on A’s branch. |
| Required checks green | Starts B during review, with evidence about the exact code it will use. | Checked commit from A’s branch. A’s branch can remain B’s PR base. |
| Merged | Waits for review and merge. | Verified destination commit, including the commit produced by a squash merge. |

The prototype implements required checks green. It matches a passing result to the current revision and SHA. If a newer head arrives before release, checks on the old head cannot release B. B’s launch record freezes the branch and SHA. In production I would retain that SHA under a run-owned ref, fail if it cannot be fetched, and rebase or supersede B when a later change to A invalidates B’s base. For multiple prerequisites, all must pass. The prototype inherits code from a single selected predecessor.

## Handle failure and duplicate work

The scheduler validates the graph before saving it, so A → B → A is rejected. Root tasks become queued and dependents wait. A failure or explicit abandonment blocks descendants and records the reason. A production retry needs a new attempt identity and fresh dependency checks.

When checks pass, `reportChecks()` advances the graph version and inserts B’s unique launch intent in one DynamoDB transaction. Two deliveries of the same event cannot both release B. `claimNext()` conditionally updates the graph and intent in another transaction. Only one worker receives the claim. A committed intent survives loss of the producer. A cloud backend also needs idempotent runtime launch or reconciliation of ambiguous responses using the intent ID before a retry.

## Fit into ABCA

- `discoverOrchestration()` in `cdk/src/handlers/shared/orchestration-discovery.ts` calls `validateDag()` in `cdk/src/handlers/shared/orchestration-dag.ts` and `seedOrchestration()` in `cdk/src/handlers/shared/orchestration-store.ts`. The proposed task-graph API would reuse those validation and persistence patterns.
- `reconcileTerminalChild()` in `cdk/src/handlers/orchestration-reconciler.ts` calls `computeReconcilePlan()` in `cdk/src/handlers/shared/orchestration-reconcile.ts`. Extend this decision to use authenticated, revision-specific CI events. The existing ticket flow uses the task result and build flag.
- `releaseReadyChildren()` in `cdk/src/handlers/shared/orchestration-release.ts` calls `selectBaseBranch()` in `cdk/src/handlers/shared/orchestration-base-branch.ts`, then calls `releaseChild()` in the release file. `releaseChild()` claims the child before calling `createTaskCore()` in `cdk/src/handlers/shared/create-task-core.ts`. Keep the claim-first ordering and dispatch through ordinary task admission.
- `run_task()` in `agent/src/pipeline.py` calls `setup_repo()` in `agent/src/repo.py`. Extend the branch selection and checkout to carry and require A’s exact SHA. If the revision is missing, fail the handoff explicitly.
