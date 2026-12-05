import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthSessionId,
  CommandId,
  type OrchestrationV2ServerCommand,
  ProjectId,
  ProviderSessionId,
  RunId,
  ThreadId,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts";
import { DEFAULT_SERVER_SETTINGS, type ServerSettings } from "@t3tools/contracts/settings";
import {
  DagRunId,
  DagTaskId,
  type DagRunSnapshot,
  type DagTask,
} from "@t3tools/dag-orchestration/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Deferred from "effect/Deferred";
import * as Fiber from "effect/Fiber";
import * as Stream from "effect/Stream";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import { HttpRouter } from "effect/http";
import { TestClock } from "effect/testing";
import * as Auth from "../auth/EnvironmentAuth.ts";
import { SessionStore } from "../auth/SessionStore.ts";
import { ServerConfig } from "../config.ts";
import { DagService } from "../dag/DagService.ts";
import {
  OrchestratorV2,
  type OrchestratorV2DispatchResult,
} from "../orchestration-v2/Orchestrator.ts";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import { ProviderSessionManagerV2 } from "../orchestration-v2/ProviderSessionManager.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import * as Http from "./SubagentCleanupHttp.ts";
import * as Service from "./SubagentCleanupService.ts";
import * as Store from "./SubagentCleanupStore.ts";
import * as DeleteGuard from "./SubagentDeleteGuard.ts";
import * as CommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";

const t0 = Date.parse("2026-01-01T00:00:00Z");
const now = DateTime.makeUnsafe(t0);
const parent = ThreadId.make("parent");
const native = ThreadId.make("native");
const delegated = ThreadId.make("delegated");
const worker = ThreadId.make("worker");
const orphan = ThreadId.make("orphan");
const workerRun = DagRunId.make("worker-run");
const orphanRun = DagRunId.make("orphan-run");
const projectId = ProjectId.make("project");
const childSession = ProviderSessionId.make("idle-child-session");
const parentSession = ProviderSessionId.make("busy-parent-session");
const busyChildSession = ProviderSessionId.make("busy-child-session");
const platform = Layer.merge(NodeServices.layer, NodeCrypto.layer);
const iso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));

const shell = (id: ThreadId, parentThreadId: ThreadId | null = null, createdByProvider = false) =>
  ({
    id,
    projectId,
    title: id,
    createdAt: now,
    updatedAt: now,
    settledAt: now,
    archivedAt: null,
    deletedAt: null,
    pinnedAt: null,
    activeRunId: null,
    latestRunId: null,
    latestUserMessageAt: null,
    status: "idle",
    pendingRuntimeRequest: null,
    pendingBackgroundTasks: [],
    lineage: {
      rootThreadId: parentThreadId ?? id,
      parentThreadId,
      relationshipToParent: parentThreadId ? "subagent" : null,
    },
    creationSource: createdByProvider ? "provider" : "server",
  }) as unknown as OrchestrationV2ThreadShell;

const runSnapshot = (
  id: DagRunId,
  threadId: ThreadId,
  coordinatorThreadId: ThreadId | null,
): DagRunSnapshot =>
  ({
    run: { id, coordinatorThreadId },
    tasks: [
      {
        id: DagTaskId.make(id + "-task"),
        runId: id,
        threadId,
        key: "work",
        status: "succeeded",
        activeRunId: null,
        attempt: 1,
        endedAt: DateTime.formatIso(now),
      },
    ],
    deps: [],
    questions: [],
    gates: [],
  }) as unknown as DagRunSnapshot;

const fixtureFor = (corrupt?: string) =>
  Effect.gen(function* () {
    yield* TestClock.setTime(t0);
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const configLayer = ServerConfig.layerTest(process.cwd(), { prefix: "t3-subagent-cleanup-" });
    const config = yield* Layer.build(configLayer);
    const { stateDir } = Context.get(config, ServerConfig);
    const stateFile = path.join(stateDir, "subagent-sidebar-state.json");
    if (corrupt !== undefined) yield* fs.writeFileString(stateFile, corrupt);
    const shells = new Map([
      [parent, shell(parent)],
      [native, shell(native, parent, true)],
      [delegated, shell(delegated, parent)],
      [worker, shell(worker)],
      [orphan, shell(orphan)],
    ]);
    const dag = new Map([
      [workerRun, runSnapshot(workerRun, worker, parent)],
      [orphanRun, runSnapshot(orphanRun, orphan, null)],
    ]);
    const liveSessions = new Set([childSession, parentSession, busyChildSession]);
    const released: ProviderSessionId[] = [];
    const deleted: ThreadId[] = [];
    const workingRecords = new Set<ThreadId>();
    let settings = DEFAULT_SERVER_SETTINGS;
    let beforeDispatch: (command: OrchestrationV2ServerCommand) => Effect.Effect<void> = () =>
      Effect.void;
    const layer = Service.layer.pipe(
      Layer.provideMerge(Store.layer),
      Layer.provideMerge(DeleteGuard.layer),
      Layer.provideMerge(
        Layer.mergeAll(
          Layer.succeedContext(config),
          Layer.mock(ServerSettingsService)({
            getSettings: Effect.sync(() => settings),
            subscribeChanges: Effect.succeed(Stream.empty),
          }),
          Layer.mock(DagService)({
            listRuns: () => Effect.sync(() => [...dag.values()].map(({ run }) => run)),
            getRunSnapshot: (id) =>
              Effect.sync(() => {
                const snapshot = dag.get(id)!;
                return {
                  ...snapshot,
                  tasks: [...snapshot.tasks],
                  deps: [...snapshot.deps],
                  questions: [...snapshot.questions],
                  gates: [...snapshot.gates],
                };
              }),
          }),
          Layer.mock(ProjectionStoreV2)({
            getShellSnapshot: () =>
              Effect.sync(() => ({
                schemaVersion: 1,
                snapshotSequence: 0,
                threads: [...shells.values()].filter((t) => t.archivedAt === null),
                archivedThreads: [...shells.values()].filter((t) => t.archivedAt !== null),
              })),
            getThreadShell: (id) => Effect.sync(() => shells.get(id) ?? null),
            listLiveNestedThreads: (id) =>
              Effect.sync(() =>
                [...shells.values()]
                  .filter((t) => t.lineage.parentThreadId === id)
                  .map((t) => ({ threadId: t.id, parentThreadId: id })),
              ),
            getThreadRecords: (id) =>
              Effect.sync(
                () =>
                  ({
                    thread: shells.get(id),
                    runtimeRequests: [],
                    runs: workingRecords.has(id) ? [{ status: "queued" }] : [],
                    providerSessions:
                      id === native
                        ? [childSession, parentSession, busyChildSession].map((id) => ({ id }))
                        : [],
                  }) as unknown as OrchestrationV2ThreadProjection,
              ),
          }),
          Layer.mock(ProviderSessionManagerV2)({
            isLive: (id) => Effect.sync(() => liveSessions.has(id)),
            otherWorkingThreads: ({ providerSessionId }) =>
              Effect.succeed(providerSessionId === parentSession ? [parent] : []),
            releaseUnlessBusy: ({ providerSessionId, ownProviderThreadIds, keepIf }) =>
              Effect.gen(function* () {
                expect(ownProviderThreadIds).toEqual([]);
                if (providerSessionId === busyChildSession || (keepIf && (yield* keepIf)))
                  return false;
                released.push(providerSessionId);
                return liveSessions.delete(providerSessionId);
              }),
          }),
          Layer.unwrap(
            Effect.gen(function* () {
              const executor = yield* CommandExecutor.ThreadCommandExecutor;
              return Layer.mock(OrchestratorV2)({
                dispatch: (command) => {
                  const record = beforeDispatch(command).pipe(
                    Effect.andThen(
                      Effect.sync(() => {
                        switch (command.type) {
                          case "message.dispatch":
                            workingRecords.add(command.threadId);
                            break;
                          case "thread.pin":
                            shells.set(command.threadId, {
                              ...shells.get(command.threadId)!,
                              pinnedAt: now,
                            });
                            break;
                          case "thread.create":
                            if (!("lineage" in command)) throw new Error("Missing fixture lineage");
                            shells.set(command.threadId, shell(command.threadId, worker, true));
                            break;
                          case "thread.delete":
                            deleted.push(command.threadId);
                            shells.delete(command.threadId);
                            break;
                          default:
                            throw new Error("Unexpected command: " + command.type);
                        }
                        return {} as OrchestratorV2DispatchResult;
                      }),
                    ),
                  );
                  if (command.type === "thread.delete")
                    return executor.withDeletionLock(executor.withLock(command.threadId, record));
                  if ("threadId" in command) return executor.withLock(command.threadId, record);
                  return record;
                },
              });
            }),
          ),
        ),
      ),
      Layer.provide(CommandExecutor.layer),
    );
    const context = yield* Layer.build(layer);
    const service = Context.get(context, Service.SubagentCleanupService);
    const entry = (id: ThreadId) =>
      Effect.map(service.sidebar, (snapshot) => {
        const group = snapshot.byParent[parent];
        return group && [...group.visible, ...group.hidden].find((child) => child.threadId === id);
      });
    return {
      shells,
      dag,
      service,
      context,
      guarded: Context.get(context, OrchestratorV2),
      pauseDispatch: (hook: typeof beforeDispatch) => {
        beforeDispatch = hook;
      },
      backup: fs.readFileString(`${stateFile}.corrupt.${t0}`),
      entry,
      released,
      deleted,
      liveSessions,
      workingRecords,
      disk: fs.readFileString(stateFile),
      setSettings: (patch: Partial<ServerSettings>) =>
        Effect.suspend(() => {
          settings = { ...settings, ...patch };
          return service.onSettingsChanged(settings);
        }),
      setTask: (patch: Partial<DagTask>) =>
        Effect.sync(() => {
          const snapshot = dag.get(workerRun)!;
          dag.set(workerRun, { ...snapshot, tasks: [{ ...snapshot.tasks[0]!, ...patch }] });
        }),
    };
  });
const fixture = fixtureFor();

const test = <E>(
  name: string,
  run: (h: Effect.Success<typeof fixture>) => Effect.Effect<void, E>,
) => it.effect(name, () => fixture.pipe(Effect.flatMap(run), Effect.provide(platform)));

test("indexes idle native/delegated children and DAG workers; excludes orphan and archived coordinators", (h) =>
  Effect.gen(function* () {
    const sidebar = yield* h.service.sidebar;
    expect(sidebar.settings).toEqual({ autoCleanupMinutes: 2, autoDeleteDagWorkers: true });
    expect(sidebar.byParent[parent]?.visible.map(({ threadId, kind }) => [threadId, kind])).toEqual(
      [
        [native, "provider_native"],
        [delegated, "delegated_subagent"],
        [worker, "dag_worker"],
      ],
    );
    expect(sidebar.nestedDagWorkerThreadIds).toEqual([worker]);
    expect(yield* h.entry(worker)).toMatchObject({
      dagRunId: workerRun,
      dagTaskStatus: "succeeded",
      status: "completed",
    });
    h.shells.set(parent, { ...shell(parent), archivedAt: now });
    expect((yield* h.service.sidebar).nestedDagWorkerThreadIds).toEqual([]);
    expect(yield* h.entry(native)).toBeDefined();
    h.shells.delete(parent);
    expect(Object.keys((yield* h.service.sidebar).byParent)).toEqual([]);
  }));

test("deletes expired DAG workers by default, hides other children, and releases only safe idle sessions", (h) =>
  Effect.gen(function* () {
    yield* h.service.sweep;
    expect((yield* h.entry(native))?.autoCleanupAt).toBe(iso(t0 + 120_000));
    expect((yield* h.entry(worker))?.autoCleanupAt).toBe(iso(t0 + 120_000));
    yield* TestClock.setTime(t0 + 119_999);
    yield* h.service.sweep;
    expect((yield* h.entry(native))?.sidebarHiddenAt).toBeNull();
    expect(h.deleted).toEqual([]);
    yield* TestClock.setTime(t0 + 120_000);
    yield* h.service.sweep;
    expect(
      (yield* h.service.sidebar).byParent[parent]?.hidden.map((entry) => entry.threadId),
    ).toEqual([native, delegated]);
    expect(h.released).toEqual([childSession]);
    expect(h.liveSessions).toEqual(new Set([parentSession, busyChildSession]));
    expect(h.deleted).toEqual([worker]);
    expect(yield* h.entry(worker)).toBeUndefined();
    expect(JSON.parse(yield* h.disk)[native].sidebarHiddenAt).toBe(iso(t0 + 120_000));
    expect(JSON.parse(yield* h.disk)).not.toHaveProperty(worker);
  }));

test("hides DAG workers instead of deleting them when auto-delete is disabled", (h) =>
  Effect.gen(function* () {
    yield* h.setSettings({ subagentAutoDeleteDagWorkers: false });
    yield* h.service.sweep;
    yield* TestClock.setTime(t0 + 120_000);
    yield* h.service.sweep;
    expect(
      (yield* h.service.sidebar).byParent[parent]?.hidden.map((entry) => entry.threadId),
    ).toEqual([native, delegated, worker]);
    expect(h.deleted).toEqual([]);
  }));

test("resets and reveals on rerun, and restarts countdown after keep-open and viewing", (h) =>
  Effect.gen(function* () {
    yield* TestClock.setTime(t0 + 1_000_000);
    yield* h.service.sweep;
    expect((yield* h.entry(delegated))?.sidebarHiddenAt).not.toBeNull();
    const run = RunId.make("rerun");
    h.shells.set(delegated, {
      ...shell(delegated, parent),
      status: "running",
      activeRunId: run,
      latestRunId: run,
    });
    yield* h.service.sweep;
    expect(yield* h.entry(delegated)).toMatchObject({
      status: "running",
      autoCleanupAt: null,
      sidebarHiddenAt: null,
    });
    h.shells.set(delegated, { ...shell(delegated, parent), status: "completed", latestRunId: run });
    yield* h.service.sweep;
    expect((yield* h.entry(delegated))?.autoCleanupAt).toBe(iso(t0 + 1_120_000));
    yield* h.service.action(delegated, true);
    yield* TestClock.setTime(t0 + 1_130_000);
    yield* h.service.sweep;
    expect(yield* h.entry(delegated)).toMatchObject({
      keepOpen: true,
      autoCleanupAt: null,
      sidebarHiddenAt: null,
    });
    yield* h.service.action(delegated, false);
    yield* h.service.sweep;
    yield* TestClock.setTime(t0 + 1_249_000);
    yield* h.service.heartbeat(delegated);
    yield* TestClock.setTime(t0 + 1_293_999);
    yield* h.service.sweep;
    expect(yield* h.entry(delegated)).toMatchObject({ autoCleanupAt: null, sidebarHiddenAt: null });
    yield* TestClock.setTime(t0 + 1_294_000);
    yield* h.service.sweep;
    expect((yield* h.entry(delegated))?.autoCleanupAt).toBe(iso(t0 + 1_414_000));
    yield* h.setSettings({ subagentAutoCleanupMinutes: null });
    yield* h.service.sweep;
    expect(yield* h.entry(delegated)).toMatchObject({ autoCleanupAt: null, sidebarHiddenAt: null });
  }));

test("grants historical DAG workers a full grace period on opt-in and never deletes other children", (h) =>
  Effect.gen(function* () {
    yield* h.setSettings({ subagentAutoDeleteDagWorkers: false });
    yield* TestClock.setTime(t0 + 600_000);
    yield* h.service.sweep;
    yield* h.setSettings({ subagentAutoDeleteDagWorkers: true });
    yield* h.service.sweep;
    expect(yield* h.entry(worker)).toMatchObject({
      autoCleanupAt: iso(t0 + 720_000),
    });
    expect(h.deleted).toEqual([]);
    yield* TestClock.setTime(t0 + 719_999);
    yield* h.service.sweep;
    expect(h.deleted).toEqual([]);
    yield* TestClock.setTime(t0 + 720_000);
    yield* h.service.sweep;
    expect(h.deleted).toEqual([worker]);
    expect(yield* h.entry(worker)).toBeUndefined();
    expect(
      (yield* h.service.sidebar).byParent[parent]?.hidden.map((entry) => entry.threadId),
    ).toEqual([native, delegated]);
    expect(JSON.parse(yield* h.disk)).not.toHaveProperty(worker);
  }));

test("protects queued work, pins, DAG attention and parents; retries get fresh countdowns", (h) =>
  Effect.gen(function* () {
    yield* h.setSettings({ subagentAutoDeleteDagWorkers: true });
    h.workingRecords.add(delegated);
    h.shells.set(native, { ...shell(native, parent, true), pinnedAt: now });
    yield* h.service.sweep;
    const snapshot = h.dag.get(workerRun)!;
    h.dag.set(workerRun, {
      ...snapshot,
      questions: [
        { taskId: snapshot.tasks[0]!.id, status: "open" } as DagRunSnapshot["questions"][number],
      ],
    });
    yield* TestClock.setTime(t0 + 120_000);
    yield* h.service.sweep;
    expect(yield* h.entry(worker)).toMatchObject({
      hasPendingAttention: true,
      autoCleanupAt: null,
    });
    expect((yield* h.entry(native))?.autoCleanupAt).toBeNull();
    expect((yield* h.entry(delegated))?.sidebarHiddenAt).toBeNull();
    h.dag.set(workerRun, snapshot);
    yield* h.setTask({ status: "running", attempt: 2, endedAt: null });
    yield* h.service.sweep;
    yield* h.setTask({ status: "succeeded", endedAt: iso(t0 + 120_000) });
    yield* h.service.sweep;
    expect((yield* h.entry(worker))?.autoCleanupAt).toBe(iso(t0 + 240_000));
    // A DAG worker that owns a child must never invoke the cascading thread.delete command.
    h.shells.set(ThreadId.make("nested"), shell(ThreadId.make("nested"), worker));
    yield* TestClock.setTime(t0 + 240_000);
    yield* h.service.sweep;
    expect(h.deleted).toEqual([]);
  }));

it.effect(
  "authenticates sidebar and SSE; enforces operate scope, body, unknown-child and active conflicts",
  () =>
    Effect.gen(function* () {
      const h = yield* fixture;
      const routes = Http.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Layer.succeedContext(h.context),
            Layer.mock(Auth.EnvironmentAuth)({
              authenticateHttpRequest: (request) => {
                const token = request.headers.authorization;
                if (!token) return Effect.fail(new Auth.ServerAuthMissingCredentialError());
                return Effect.succeed({
                  sessionId: AuthSessionId.make("test-session"),
                  subject: "test",
                  method: "bearer-access-token",
                  scopes:
                    token === "Bearer owner"
                      ? [AuthOrchestrationReadScope, AuthOrchestrationOperateScope]
                      : token === "Bearer reader"
                        ? [AuthOrchestrationReadScope]
                        : [],
                });
              },
            }),
            Layer.mock(SessionStore)({
              awaitInvalidation: () => Effect.never,
              cookieName: "test",
              legacyCookieName: undefined,
            }),
          ),
        ),
      );
      const { handler, dispose } = HttpRouter.toWebHandler(routes, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const request = (route: string, token?: string, method = "GET", body?: string) =>
        Effect.promise(() =>
          handler(
            new Request("http://localhost/api/subagents/" + route, {
              method,
              headers: {
                ...(token ? { authorization: "Bearer " + token } : {}),
                ...(body ? { "content-type": "application/json" } : {}),
              },
              ...(body ? { body } : {}),
            }),
          ),
        );
      expect((yield* request("sidebar")).status).toBe(401);
      expect((yield* request("events", "denied")).status).toBe(403);
      const response = yield* request("sidebar", "reader");
      expect(response.status).toBe(200);
      expect(response.headers.get("cache-control")).toBe("no-store");
      const sse = yield* request("events", "reader");
      expect(sse.headers.get("content-type")).toContain("text/event-stream");
      yield* Effect.promise(() => sse.body!.cancel());
      expect((yield* request(native + "/dismiss", "reader", "POST")).status).toBe(403);
      expect((yield* request(parent + "/heartbeat", "owner", "POST")).status).toBe(404);
      expect(
        (yield* request(native + "/keep-open", "owner", "POST", '{"keepOpen":"true"}')).status,
      ).toBe(400);
      h.shells.set(native, { ...shell(native, parent, true), status: "running" });
      expect((yield* request(native + "/dismiss", "owner", "POST")).status).toBe(409);
      h.shells.set(native, shell(native, parent, true));
      expect((yield* request(native + "/dismiss", "owner", "POST")).status).toBe(200);
      expect((yield* h.entry(native))?.sidebarHiddenAt).not.toBeNull();
      const revealed = yield* request(native + "/reveal", "owner", "POST");
      expect(yield* Effect.promise(() => revealed.json())).toMatchObject({
        keepOpen: true,
        sidebarHiddenAt: null,
      });
      expect((yield* request(native + "/heartbeat", "owner", "POST")).status).toBe(204);
      h.shells.delete(parent);
      expect((yield* request(native + "/heartbeat", "owner", "POST")).status).toBe(404);
      expect((yield* request(worker + "/heartbeat", "owner", "POST")).status).toBe(404);
    }).pipe(Effect.provide(platform)),
);

it.effect.each(["hide", "delete"] as const)(
  "protects a worker with a message 1ms before its %s deadline and no run yet",
  (mode) =>
    fixture.pipe(
      Effect.flatMap((h) =>
        Effect.gen(function* () {
          yield* h.setSettings({ subagentAutoDeleteDagWorkers: mode === "delete" });
          yield* h.service.sweep;
          yield* TestClock.setTime(t0 + 120_000);
          h.shells.set(worker, {
            ...h.shells.get(worker)!,
            latestUserMessageAt: DateTime.makeUnsafe(t0 + 119_999),
          });
          yield* h.service.sweep;
          expect(yield* h.entry(worker)).toMatchObject({
            autoCleanupAt: null,
            sidebarHiddenAt: null,
          });
          expect(h.deleted).toEqual([]);
        }),
      ),
      Effect.provide(platform),
    ),
);

it.effect.each([
  { label: "deletion", disabled: { subagentAutoDeleteDagWorkers: false } },
  { label: "cleanup", disabled: { subagentAutoCleanupMinutes: null } },
] as const)("grants fresh delete grace after rapidly toggling $label off/on", ({ disabled }) =>
  fixture.pipe(
    Effect.flatMap((h) =>
      Effect.gen(function* () {
        yield* h.setSettings({ subagentAutoDeleteDagWorkers: true });
        yield* h.service.sweep;
        yield* TestClock.setTime(t0 + 119_000);
        yield* h.setSettings(disabled);
        yield* h.setSettings({ subagentAutoCleanupMinutes: 2, subagentAutoDeleteDagWorkers: true });
        yield* TestClock.setTime(t0 + 120_000);
        yield* h.service.sweep;
        expect(h.deleted).toEqual([]);
        expect((yield* h.entry(worker))?.autoCleanupAt).toBe(iso(t0 + 239_000));
        yield* TestClock.setTime(t0 + 239_000);
        yield* h.service.sweep;
        expect(h.deleted).toEqual([worker]);
      }),
    ),
    Effect.provide(platform),
  ),
);

it.effect.each(["{not json", '{"worker":{"keepOpen":"not a boolean"}}'])(
  "boots over invalid sidebar state: %s",
  (corrupt) =>
    fixtureFor(corrupt).pipe(
      Effect.flatMap((h) =>
        Effect.gen(function* () {
          expect(yield* h.backup).toBe(corrupt);
          yield* h.setSettings({ subagentAutoDeleteDagWorkers: true });
          yield* TestClock.setTime(t0 + 600_000);
          yield* h.service.sweep;
          expect(h.deleted).toEqual([]);
          expect((yield* h.entry(worker))?.autoCleanupAt).toBe(iso(t0 + 720_000));
          expect(JSON.parse(yield* h.disk)).toHaveProperty(worker);
        }),
      ),
      Effect.provide(platform),
    ),
);

it.effect.each(["message.dispatch", "thread.pin", "thread.create"] as const)(
  "a committed %s racing an expired delete wins before final verification",
  (operation) =>
    fixture.pipe(
      Effect.flatMap((h) =>
        Effect.gen(function* () {
          const childId = ThreadId.make("new-child");
          const entered = yield* Deferred.make<void>();
          const finish = yield* Deferred.make<void>();
          h.pauseDispatch((command) =>
            command.type === operation
              ? Deferred.succeed(entered, undefined).pipe(Effect.andThen(Deferred.await(finish)))
              : Effect.void,
          );
          yield* h.setSettings({ subagentAutoDeleteDagWorkers: true });
          yield* h.service.sweep;
          yield* TestClock.setTime(t0 + 120_000);
          const command = {
            type: operation,
            commandId: CommandId.make("competing-dispatch"),
            ...(operation === "thread.create"
              ? { threadId: childId, lineage: { parentThreadId: worker } }
              : { threadId: worker }),
          } as unknown as OrchestrationV2ServerCommand;
          const writer = yield* Effect.forkChild(h.guarded.dispatch(command));
          yield* Deferred.await(entered);
          const sweeping = yield* Effect.forkChild(h.service.sweep);
          // Run the sweeper to its lock wait before permitting the competing command to commit.
          yield* TestClock.adjust(0);
          expect(h.deleted).toEqual([]);
          yield* Deferred.succeed(finish, undefined);
          yield* Fiber.join(writer);
          yield* Fiber.join(sweeping);
          expect(h.deleted).toEqual([]);
          expect(h.shells.has(worker)).toBe(true);
          if (operation === "thread.create")
            expect(h.shells.get(childId)?.lineage.parentThreadId).toBe(worker);
          if (operation === "thread.pin") expect(h.shells.get(worker)?.pinnedAt).toBe(now);
          if (operation === "message.dispatch") expect(h.workingRecords.has(worker)).toBe(true);
        }),
      ),
      Effect.provide(platform),
    ),
);

test("sweep and sidebar each unhide record-only queued work", (h) =>
  Effect.gen(function* () {
    yield* h.service.action(delegated, "dismiss");
    h.workingRecords.add(delegated);
    yield* h.service.sweep;
    expect(JSON.parse(yield* h.disk)[delegated]).toMatchObject({
      sidebarHiddenAt: null,
      cleanupDueAt: null,
    });
    h.workingRecords.delete(delegated);
    yield* h.service.action(delegated, "dismiss");
    h.workingRecords.add(delegated);
    expect(yield* h.entry(delegated)).toMatchObject({ sidebarHiddenAt: null, autoCleanupAt: null });
    expect(JSON.parse(yield* h.disk)[delegated].sidebarHiddenAt).toBeNull();
  }));

test("does not emit changed events on unchanged sweeps", (h) =>
  Effect.gen(function* () {
    yield* h.service.sweep;
    const notification = yield* Effect.forkChild(Stream.runHead(h.service.events), {
      startImmediately: true,
    });
    yield* h.service.sweep;
    yield* TestClock.setTime(t0 + 12_000);
    yield* h.service.sweep;
    expect(notification.pollUnsafe()).toBeUndefined();
    yield* h.service.action(delegated, true);
    expect(yield* Fiber.join(notification)).toMatchObject({
      _tag: "Some",
      value: { type: "changed" },
    });
  }));
