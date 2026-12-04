import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ThreadId,
  type Project,
} from "@t3tools/contracts";
import * as DagContracts from "@t3tools/dag-orchestration/contracts";
import * as DagStore from "@t3tools/dag-orchestration/store";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";
import * as Dag from "../dag/DagService.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as Projects from "../project/ProjectService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as Settings from "../serverSettings.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as WorktreeSetupTracker from "../project/WorktreeSetupTracker.ts";
import * as ProviderInstances from "../provider/ProviderInstanceRegistry.ts";
import * as Git from "../vcs/GitVcsDriver.ts";
import { CodexProviderCapabilitiesV2 } from "../orchestration-v2/Adapters/CodexAdapterV2.ts";
import { OrchestratorV2 } from "../orchestration-v2/Orchestrator.ts";
import * as Projection from "../orchestration-v2/ProjectionStore.ts";
import * as Ingestor from "../orchestration-v2/ProviderEventIngestor.ts";
import * as Adapters from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as Executor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as ReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as Guard from "./SubagentDeleteGuard.ts";
import * as Cleanup from "./SubagentCleanupService.ts";
import * as CleanupStore from "./SubagentCleanupStore.ts";

const instanceId = ProviderInstanceId.make("codex");
const driver = ProviderDriverKind.make("codex");
const modelSelection = { instanceId, model: "gpt-5.1-codex" };
const adapter = {
  instanceId,
  driver,
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("No provider process needed for guard integration"),
} as ProviderAdapter.ProviderAdapterV2["Service"];
const database = SqlitePersistence.layerMemory;
const runtime = Layer.mergeAll(
  ReplayHarness.layerWithRegistry(
    { name: "subagent-delete-guard" },
    Adapters.layerFromAdapters([adapter]),
    { databaseLayer: database, runEffectWorker: false },
  ),
  Projection.layer.pipe(Layer.provide(NodeCrypto.layerDigest), Layer.provide(database)),
  Executor.layer,
  WorktreeSetupTracker.layer,
  IdAllocator.layer,
  Layer.mock(Git.GitVcsDriver)({}),
  Layer.mock(ProviderInstances.ProviderInstanceRegistry)({ getInstance: () => Effect.undefined }),
);
const integration = Layer.merge(Guard.layer, Ingestor.layer).pipe(Layer.provideMerge(runtime));

const projectId = ProjectId.make("project:guard-integration");
const createThread = Effect.fn("SubagentDeleteGuardTest.createThread")(function* (
  threadId: ThreadId,
) {
  const orchestrator = yield* OrchestratorV2;
  yield* orchestrator.dispatch({
    type: "thread.create",
    commandId: CommandId.make(`create:${threadId}`),
    threadId,
    projectId,
    title: "Guard integration worker",
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "agent",
    creationSource: "mcp",
  });
});

it.effect("binds the worktree while the first message is waiting for the launch tracker", () =>
  Effect.gen(function* () {
    const orchestrator = yield* OrchestratorV2;
    const projections = yield* Projection.ProjectionStoreV2;
    const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
    const threadId = ThreadId.make("thread:guard-worktree-bind");
    yield* createThread(threadId);
    const release = yield* tracker.holdWorkspace(threadId);
    const sent = yield* orchestrator
      .dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("guard-first-message"),
        threadId,
        messageId: MessageId.make("guard-launch-message"),
        text: "Run pwd",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "agent",
        creationSource: "mcp",
      })
      .pipe(Effect.forkChild({ startImmediately: true }));
    assert.isUndefined(sent.pollUnsafe());
    assert.isEmpty((yield* projections.getThreadProjection(threadId)).runs);

    const path = "/repo-worktrees/t3-guard-worktree-bind";
    yield* orchestrator.dispatch({
      type: "thread.metadata.update",
      commandId: CommandId.make("guard-bind-worktree"),
      threadId,
      worktreePath: path,
    });
    yield* release;
    yield* Fiber.join(sent);
    const projection = yield* projections.getThreadProjection(threadId);
    assert.equal(projection.thread.worktreePath, path);
    assert.lengthOf(projection.runs, 1);
  }).pipe(Effect.provide(integration)),
);

it.effect("preserves the worker and the native child committed while deletion waits", () =>
  Effect.gen(function* () {
    const guard = yield* Guard.SubagentDeleteGuard;
    const projections = yield* Projection.ProjectionStoreV2;
    const executor = yield* Executor.ThreadCommandExecutor;
    const ingestor = yield* Ingestor.ProviderEventIngestorV2;
    const threadId = ThreadId.make("thread:guard-native-parent");
    const child = ThreadId.make("thread:guard-native-child");
    yield* createThread(threadId);
    const parent = yield* projections.getThread(threadId);
    assert.isEmpty(yield* projections.listLiveNestedThreads(threadId));

    const held = yield* Deferred.make<void>();
    const unlock = yield* Deferred.make<void>();
    const holder = yield* executor
      .withDeletionLock(
        Deferred.succeed(held, undefined).pipe(Effect.andThen(Deferred.await(unlock))),
      )
      .pipe(Effect.forkChild);
    yield* Deferred.await(held);
    const verified = yield* Deferred.make<void>();
    const deleting = yield* guard
      .runGuardedDelete(
        {
          type: "thread.delete",
          threadId,
          commandId: CommandId.make("guard-expire-native-parent"),
        },
        projections.listLiveNestedThreads(threadId).pipe(
          Effect.tap(() => Deferred.succeed(verified, undefined)),
          Effect.map((nested) => nested.length === 0),
        ),
      )
      .pipe(Effect.forkChild({ startImmediately: true }));

    yield* ingestor.ingestNormalized({
      providerSessionId: ProviderSessionId.make("guard-provider-session"),
      providerInstanceId: instanceId,
      threadId,
      event: {
        type: "app_thread.created",
        driver,
        appThread: {
          ...parent,
          id: child,
          creationSource: "provider",
          lineage: {
            rootThreadId: threadId,
            parentThreadId: threadId,
            relationshipToParent: "subagent",
          },
        },
      },
    });
    assert.isNull((yield* projections.getThread(child)).deletedAt);
    assert.isFalse(
      yield* Deferred.isDone(verified),
      "verification must wait for the deletion lock",
    );
    yield* Deferred.succeed(unlock, undefined);
    yield* Fiber.join(holder);

    assert.isFalse(yield* Fiber.join(deleting));
    assert.isNull((yield* projections.getThread(threadId)).deletedAt);
    assert.isNull((yield* projections.getThread(child)).deletedAt);
  }).pipe(Effect.provide(integration)),
);

it.effect("lets a nested reader finish and does not leak permits when interrupted", () =>
  Effect.gen(function* () {
    const executor = yield* Executor.ThreadCommandExecutor;
    const parent = ThreadId.make("shared-parent");
    const child = ThreadId.make("shared-child");
    const target = ThreadId.make("exclusive-target");
    const reading = yield* Deferred.make<void>();
    const finish = yield* Deferred.make<void>();
    const existing = yield* executor
      .withLock(
        parent,
        Effect.gen(function* () {
          yield* Deferred.succeed(reading, undefined);
          yield* Deferred.await(finish);
          return yield* executor.withLock(child, Effect.succeed("nested finished"));
        }),
      )
      .pipe(Effect.forkChild({ startImmediately: true }));
    yield* Deferred.await(reading);

    const verify = yield* Deferred.make<void>();
    const dispatch = executor.withDeletionLock(executor.withLock(target, Effect.void));
    const deleting = yield* executor
      .withGuardedDelete(
        target,
        Deferred.succeed(verify, undefined).pipe(Effect.as(true)),
        dispatch,
      )
      .pipe(Effect.forkChild({ startImmediately: true }));
    assert.isFalse(yield* Deferred.isDone(verify));
    const queued = yield* executor
      .withLock(ThreadId.make("queued-reader"), Effect.succeed("unexpected"))
      .pipe(Effect.forkChild({ startImmediately: true }));
    assert.isUndefined(queued.pollUnsafe());
    yield* Fiber.interrupt(queued);
    assert.isFalse(
      yield* Deferred.isDone(verify),
      "interrupting a waiter must not release a reader",
    );
    yield* Deferred.succeed(finish, undefined);
    assert.equal(yield* Fiber.join(existing), "nested finished");
    assert.isTrue(yield* Fiber.join(deleting));
    assert.equal(yield* executor.withLock(target, Effect.succeed("released")), "released");
  }).pipe(Effect.provide(Executor.layer)),
);

const dagIntegration = Guard.layer.pipe(
  Layer.provideMerge(
    Layer.mergeAll(runtime, DagStore.layer(":memory:"), NodeServices.layer, NodeCrypto.layer),
  ),
);

const seedFinishedWorker = Effect.fn("SubagentDeleteGuardTest.seedFinishedWorker")(function* (
  coordinatorThreadId: ThreadId,
  worker: ThreadId,
) {
  yield* createThread(coordinatorThreadId);
  yield* createThread(worker);
  const store = yield* DagStore.DagStore;
  const id = DagContracts.DagRunId.make("source-dag");
  const stamp = "1970-01-01T00:00:00.000Z";
  yield* store.createRun(
    {
      id,
      projectId,
      coordinatorThreadId,
      title: "Source DAG",
      objective: "Finish original work",
      dispatchMode: "auto",
      maxConcurrency: 1,
      status: "completed",
      createdAt: stamp,
      updatedAt: stamp,
      endedAt: stamp,
    },
    [
      {
        id: DagContracts.DagTaskId.make("finished-task"),
        runId: id,
        key: "worker",
        title: "Worker",
        spec: "Original work",
        kind: "agent",
        status: "succeeded",
        model: null,
        runtimeMode: null,
        interactionMode: null,
        workspaceMode: "shared",
        workspaceAccess: "read",
        completionPolicy: "explicit",
        threadId: worker,
        activeRunId: null,
        attempt: 1,
        resultSummary: null,
        artifacts: [],
        errorDetail: null,
        createdAt: stamp,
        startedAt: stamp,
        endedAt: stamp,
      },
    ],
    [],
    [],
  );
});

it.effect.each([
  "registration committed first",
  "cleanup verifying first",
  "registration in flight first",
] as const)("serializes coordinator registration at the cleanup deadline: %s", (order) =>
  Effect.gen(function* () {
    const worker = ThreadId.make("worker-at-deadline");
    const parent = ThreadId.make("original-coordinator");
    const store = yield* DagStore.DagStore;
    const projections = yield* Projection.ProjectionStoreV2;
    const executor = yield* Executor.ThreadCommandExecutor;
    yield* seedFinishedWorker(parent, worker);

    const registering = yield* Deferred.make<void>();
    const beforeCommit = yield* Deferred.make<void>();
    const verifying = yield* Deferred.make<void>();
    const resume = yield* Deferred.make<void>();
    const pause = (at: Deferred.Deferred<void>) =>
      Deferred.succeed(at, undefined).pipe(Effect.andThen(Deferred.await(resume)));
    const release = Deferred.succeed(resume, undefined);
    const dagContext = yield* Layer.build(
      Dag.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            ManagedPolicy.layerTest(),
            Layer.mock(Projects.ProjectService)({
              getById: () =>
                Deferred.succeed(registering, undefined).pipe(
                  Effect.andThen(
                    Effect.succeedSome({
                      id: projectId,
                      defaultModelSelection: modelSelection,
                    } as Project),
                  ),
                ),
            }),
            Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
            Layer.mock(ThreadLaunch.ThreadLaunchService)({}),
            Layer.mock(Threads.ThreadManagementService)({}),
            Layer.succeed(
              DagStore.DagStore,
              DagStore.DagStore.of({
                ...store,
                createRun: (run, tasks, deps, gates) => {
                  const commit = store.createRun(run, tasks, deps, gates);
                  return order === "registration in flight first"
                    ? pause(beforeCommit).pipe(Effect.andThen(commit))
                    : commit;
                },
              }),
            ),
          ),
        ),
      ),
    );
    const dag = Context.get(dagContext, Dag.DagService);
    let expiryReads = 0;
    let expiring = false;
    const cleanupContext = yield* Layer.build(
      Cleanup.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Layer.succeed(
              Dag.DagService,
              Dag.DagService.of({
                ...dag,
                listRuns: () =>
                  Effect.suspend(() => {
                    const runs = dag.listRuns();
                    // At expiry, indexing reads once and the guarded ownership check reads again.
                    if (!expiring || ++expiryReads !== 2) return runs;
                    return runs.pipe(
                      Effect.tap(() =>
                        order === "cleanup verifying first"
                          ? pause(verifying)
                          : Deferred.succeed(verifying, undefined),
                      ),
                    );
                  }),
              }),
            ),
            Settings.layerTest({
              subagentAutoCleanupMinutes: 2,
              subagentAutoDeleteDagWorkers: true,
            }),
            Layer.succeed(CleanupStore.SubagentCleanupStore, {
              initial: {},
              save: () => Effect.void,
            }),
          ),
        ),
      ),
    );
    const cleanup = Context.get(cleanupContext, Cleanup.SubagentCleanupService);
    yield* cleanup.sweep;
    assert.equal(
      (yield* cleanup.sidebar).byParent[parent]?.visible[0]?.autoCleanupAt,
      "1970-01-01T00:02:00.000Z",
    );
    yield* TestClock.setTime(120_000);
    expiring = true;

    const register = dag.createRun({
      coordinatorThreadId: worker,
      title: "New DAG",
      objective: "Await approval",
      tasks: [{ key: "review", title: "Review", spec: "Approve", kind: "gate" }],
    });
    if (order === "cleanup verifying first") {
      const sweeping = yield* cleanup.sweep.pipe(Effect.forkChild({ startImmediately: true }));
      const creating = yield* Effect.gen(function* () {
        yield* Deferred.await(verifying);
        const creating = yield* register.pipe(
          Effect.result,
          Effect.forkChild({ startImmediately: true }),
        );
        yield* Deferred.await(registering);
        yield* TestClock.adjust(0);
        assert.isUndefined(creating.pollUnsafe(), "registration must wait for deletion");
        return creating;
      }).pipe(Effect.ensuring(release));
      yield* Fiber.join(sweeping);
      const result = yield* Fiber.join(creating);
      assert.strictEqual(result._tag, "Failure");
      if (result._tag === "Failure") assert.strictEqual(result.failure._tag, "DagConflict");
      const deletedAt = (yield* projections.getThread(worker)).deletedAt;
      assert.equal(deletedAt && DateTime.toEpochMillis(deletedAt), 120_000);
      assert.isFalse((yield* store.listRuns()).some((run) => run.coordinatorThreadId === worker));
    } else {
      const registered =
        order === "registration committed first"
          ? yield* register
          : yield* Effect.gen(function* () {
              const creating = yield* register.pipe(Effect.forkChild({ startImmediately: true }));
              const sweeping = yield* Effect.gen(function* () {
                yield* Deferred.await(beforeCommit);
                assert.include(yield* executor.activeKeys, worker);
                const sweeping = yield* cleanup.sweep.pipe(
                  Effect.forkChild({ startImmediately: true }),
                );
                yield* TestClock.adjust(0);
                assert.isFalse(
                  yield* Deferred.isDone(verifying),
                  "cleanup must wait for the registration commit",
                );
                assert.isUndefined(sweeping.pollUnsafe());
                return sweeping;
              }).pipe(Effect.ensuring(release));
              yield* Fiber.join(sweeping);
              return yield* Fiber.join(creating);
            });
      if (order === "registration committed first") yield* cleanup.sweep;
      else assert.isTrue(yield* Deferred.isDone(verifying));
      const active = yield* store.getRunSnapshot(registered.run.id);
      assert.equal(active.run.coordinatorThreadId, worker);
      assert.equal(active.gates[0]?.status, "open");
      assert.isNull((yield* projections.getThread(worker)).deletedAt);
    }
  }).pipe(Effect.provide(dagIntegration)),
);
