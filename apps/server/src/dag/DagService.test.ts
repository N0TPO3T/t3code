import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import {
  AuthSessionId,
  EnvironmentId,
  type MessageId,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ThreadId,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadShell,
  type Project,
} from "@t3tools/contracts";
import type { DagRunSnapshot, DagTask, TaskInput } from "@t3tools/dag-orchestration/contracts";
import * as DagStore from "@t3tools/dag-orchestration/store";
import { expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import { HttpRouter } from "effect/http";
import * as Auth from "../auth/EnvironmentAuth.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as McpInvocation from "../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../mcp/McpToolAccess.ts";
import * as McpTestkit from "../mcp/McpToolAccess.testkit.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as Projects from "../project/ProjectService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as DagHttp from "./DagHttp.ts";
import * as DagMcp from "./DagMcpToolkit.ts";
import * as DagService from "./DagService.ts";

const projectId = ProjectId.make("project");
const coordinatorThreadId = ThreadId.make("coordinator");
const modelSelection = { instanceId: ProviderInstanceId.make("omp"), model: "test-model" };
const agent = (key: string, fields: Partial<TaskInput> = {}): TaskInput => ({
  key,
  title: key,
  spec: `Work on ${key}`,
  ...fields,
});
const base = {
  projectId,
  coordinatorThreadId,
  title: "DAG",
  objective: "Test the orchestration flow",
};
const harness = Effect.gen(function* () {
  const launches: ThreadLaunch.ThreadLaunchInput[] = [];
  const messages: Threads.ThreadManagementSendInput[] = [];
  const wakes: string[] = [];
  const project = { id: projectId, defaultModelSelection: modelSelection } as Project;
  const native = new Map<ThreadId, OrchestrationV2Run>();
  const shells = new Map<ThreadId, OrchestrationV2ThreadShell>();
  shells.set(coordinatorThreadId, {
    id: coordinatorThreadId,
    projectId,
    modelSelection,
    runtimeMode: "approval-required",
    interactionMode: "default",
  } as OrchestrationV2ThreadShell);
  const makeNative = (threadId: ThreadId, messageId: MessageId) => {
    const run = {
      id: RunId.make(`native:${messageId}`),
      status: "running",
      threadId,
      userMessageId: messageId,
    } as OrchestrationV2Run;
    native.set(threadId, run);
    return run;
  };
  const platform = Layer.mergeAll(
    NodeCrypto.layer,
    Layer.mock(Projects.ProjectService)({ getById: () => Effect.succeedSome(project) }),
    Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
    ManagedPolicy.layerTest(),
    Layer.mock(ProjectionStore.ProjectionStoreV2)({
      getThreadShell: (threadId) => Effect.sync(() => shells.get(threadId) ?? null),
      getThreadRecords: (threadId) =>
        Effect.sync(
          () =>
            ({
              runs: [native.get(threadId)],
              turnItems: [],
            }) as unknown as OrchestrationV2ThreadProjection,
        ),
    }),
    Layer.mock(Orchestrator.OrchestratorV2)({
      dispatch: (command) =>
        Effect.sync(() => {
          if (command.type === "message.dispatch") wakes.push(command.text);
          return {
            sequence: wakes.length,
            changedThreads: [],
          } as unknown as Orchestrator.OrchestratorV2DispatchResult;
        }),
    }),
    Layer.mock(ThreadLaunch.ThreadLaunchService)({
      checkWorktreeBase: () => Effect.void,
      launch: (input) =>
        Effect.sync(() => {
          launches.push(input);
          const threadId = input.threadId!;
          shells.set(threadId, {
            id: threadId,
            projectId,
            modelSelection: input.modelSelection,
            runtimeMode: input.runtimeMode,
            interactionMode: input.interactionMode,
          } as OrchestrationV2ThreadShell);
          return {
            threadId,
            projection: {
              runs: [makeNative(threadId, input.initialMessage!.messageId!)],
            } as unknown as OrchestrationV2ThreadProjection,
            resumed: false,
          };
        }),
    }),
    Layer.mock(Threads.ThreadManagementService)({
      sendToThread: (input) =>
        Effect.sync(() => {
          messages.push(input);
          return {
            run: makeNative(input.threadId, input.messageId),
          } as Threads.ThreadManagementSendResult;
        }),
      interruptThread: () => Effect.succeed({ type: "no_active_run" }),
    }),
    DagStore.layer(":memory:"),
  );
  const service = yield* Layer.build(DagService.layer.pipe(Layer.provide(platform)));
  const dag = Context.get(service, DagService.DagService);
  const settle = (task: DagTask, status: OrchestrationV2Run["status"]) => {
    const run = { ...native.get(task.threadId!)!, status };
    native.set(run.threadId, run);
    return run;
  };
  const done = (task: DagTask) =>
    dag.completeTask(
      task.id,
      { outcome: "succeeded", summary: `${task.key} completed` },
      task.threadId!,
    );
  const snapshot = (value: DagRunSnapshot) => dag.getRunSnapshot(value.run.id);
  return { dag, service, launches, messages, wakes, settle, done, snapshot };
});

it.effect(
  "automatically fans out and joins; project-wide writers wait without delaying parallel readers and worktrees",
  () =>
    Effect.gen(function* () {
      const h = yield* harness;
      const first = yield* h.dag.createRun({ ...base, tasks: [agent("writer")] });
      const flow = yield* h.dag.createRun({
        ...base,
        tasks: [
          agent("a", { workspaceAccess: "read" }),
          agent("b", { deps: ["a"] }),
          agent("c", { deps: ["a"], workspaceMode: "worktree" }),
          agent("d", { deps: ["b", "c"] }),
        ],
      });
      yield* h.done(flow.tasks[0]!);
      expect((yield* h.snapshot(flow)).tasks.map(({ status }) => status)).toEqual([
        "succeeded",
        "ready",
        "running",
        "pending",
      ]);
      expect(h.launches.map(({ workspaceStrategy }) => workspaceStrategy.type)).toEqual([
        "root",
        "root",
        "worktree",
      ]);
      yield* h.done(first.tasks[0]!);
      const running = yield* h.snapshot(flow);
      expect(running.tasks.map(({ status }) => status)).toEqual([
        "succeeded",
        "running",
        "running",
        "pending",
      ]);
      yield* h.done(running.tasks[1]!);
      expect((yield* h.snapshot(flow)).tasks[3]?.status).toBe("pending");
      yield* h.done(running.tasks[2]!);
      const last = (yield* h.snapshot(flow)).tasks[3]!;
      expect(h.launches.at(-1)?.initialMessage?.text).toContain("b completed");
      expect(h.launches.at(-1)?.initialMessage?.text).toContain("c completed");
      yield* h.done(last);
      expect((yield* h.snapshot(flow)).run.status).toBe("completed");
    }),
);

it.effect(
  "routes coordinator and user replies back to the worker; escalated questions require the user",
  () =>
    Effect.gen(function* () {
      const h = yield* harness;
      const flow = yield* h.dag.createRun({ ...base, tasks: [agent("worker")] });
      const worker = flow.tasks[0]!;
      const first = yield* h.dag.askQuestion(
        worker.id,
        { question: "Choose A or B?", to: "coordinator" },
        worker.threadId!,
      );
      expect(h.wakes.at(-1)).toContain(first.id);
      yield* h.dag.handleRun(h.settle(worker, "completed"));
      expect((yield* h.snapshot(flow)).tasks[0]?.status).toBe("waiting_answer");
      yield* h.dag.replyQuestion(first.id, "A", coordinatorThreadId);
      const second = yield* h.dag.askQuestion(
        worker.id,
        { question: "Which result?", to: "coordinator" },
        worker.threadId!,
      );
      yield* h.dag.escalateQuestion(second.id, coordinatorThreadId);
      expect((yield* h.snapshot(flow)).run.status).toBe("waiting_human");
      expect(
        (yield* Effect.flip(h.dag.replyQuestion(second.id, "B", coordinatorThreadId)))._tag,
      ).toBe("DagConflict");
      yield* h.dag.replyQuestion(second.id, "B");
      const third = yield* h.dag.askQuestion(
        worker.id,
        { question: "Ship?", to: "user" },
        worker.threadId!,
      );
      yield* h.dag.replyQuestion(third.id, "Yes");
      expect(h.messages.map(({ threadId, mode }) => ({ threadId, mode }))).toEqual(
        Array.from({ length: 3 }, () => ({ threadId: worker.threadId, mode: "queue" })),
      );
      yield* h.done(worker);
      expect((yield* h.snapshot(flow)).run.status).toBe("completed");
    }),
);

it.effect("reopens upstream work and re-gates; approval unlocks and rejection blocks", () =>
  Effect.gen(function* () {
    const h = yield* harness;
    const flow = yield* h.dag.createRun({
      ...base,
      tasks: [
        agent("worker"),
        agent("other"),
        agent("review", { kind: "gate", deps: ["worker", "other"] }),
        agent("ship", { deps: ["review"] }),
      ],
    });
    const worker = flow.tasks[0]!;
    yield* h.done(worker);
    const other = (yield* h.snapshot(flow)).tasks[1]!;
    yield* h.done(other);
    const gate = (yield* h.snapshot(flow)).gates[0]!;
    expect((yield* Effect.flip(h.dag.decideGate(gate.id, { choice: "rework" })))._tag).toBe(
      "DagConflict",
    );
    yield* h.dag.decideGate(gate.id, { choice: "rework", reason: "Update the report" });
    const rework = yield* h.snapshot(flow);
    expect(rework.tasks[0]).toMatchObject({
      status: "running",
      attempt: 1,
      threadId: worker.threadId,
    });
    expect(rework.tasks[1]).toMatchObject({
      status: "ready",
      attempt: 1,
      threadId: other.threadId,
    });
    expect(rework.gates[0]?.status).toBe("pending");
    expect(h.messages.at(-1)?.text).toContain("Update the report");
    yield* h.done(rework.tasks[0]!);
    const secondWriter = yield* h.snapshot(flow);
    expect(secondWriter.gates[0]?.status).toBe("pending");
    expect(secondWriter.tasks[1]?.status).toBe("running");
    yield* h.done(secondWriter.tasks[1]!);
    expect((yield* h.snapshot(flow)).gates[0]?.status).toBe("open");
    yield* h.dag.decideGate(gate.id, { choice: "approve" });
    expect((yield* h.snapshot(flow)).tasks[3]?.status).toBe("running");
    const denied = yield* h.dag.createRun({
      ...base,
      tasks: [agent("deny", { kind: "gate" }), agent("blocked", { deps: ["deny"] })],
    });
    yield* h.dag.decideGate(denied.gates[0]!.id, { choice: "reject" });
    const rejected = yield* h.snapshot(denied);
    expect(rejected.run.status).toBe("failed");
    expect(rejected.tasks.map(({ status }) => status)).toEqual(["rejected", "pending"]);
  }),
);

it.effect(
  "reconciles turn-end workers on recovery, but never unlocks explicit tasks that stopped without completion",
  () =>
    Effect.gen(function* () {
      const h = yield* harness;
      const flow = yield* h.dag.createRun({
        ...base,
        tasks: [
          agent("explicit"),
          agent("blocked", { deps: ["explicit"] }),
          agent("implicit", { completionPolicy: "turn_end", workspaceAccess: "read" }),
        ],
      });
      h.settle(flow.tasks[2]!, "completed");
      yield* h.dag.handleRun(h.settle(flow.tasks[0]!, "interrupted"));
      yield* h.dag.recover();
      expect((yield* h.snapshot(flow)).tasks.map(({ status }) => status)).toEqual([
        "needs_attention",
        "pending",
        "succeeded",
      ]);
      expect(h.wakes.some((text) => text.includes("interrupted without task_done"))).toBe(true);
      const ceiling = yield* h.dag.createRun({
        ...base,
        tasks: [agent("too-broad", { runtimeMode: "full-access" })],
      });
      expect(ceiling.tasks[0]).toMatchObject({
        status: "needs_attention",
        errorDetail: expect.stringContaining("broader than parent"),
      });
      expect(h.launches.map(({ title }) => title)).not.toContain("too-broad");
    }),
);

it.effect("requires environment scopes and serves DAG events only to authenticated readers", () =>
  Effect.gen(function* () {
    const h = yield* harness;
    const routes = DagHttp.layer.pipe(
      Layer.provide(Layer.succeedContext(h.service)),
      Layer.provide(
        Layer.mock(Auth.EnvironmentAuth)({
          authenticateHttpRequest: (request) => {
            const token = request.headers.authorization;
            if (!token) return Effect.fail(new Auth.ServerAuthMissingCredentialError());
            return Effect.succeed({
              sessionId: AuthSessionId.make("session"),
              subject: "test",
              method: "bearer-access-token",
              scopes:
                token === "Bearer owner"
                  ? ["orchestration:read", "orchestration:operate"]
                  : ["orchestration:read"],
            });
          },
        }),
      ),
      Layer.provide(
        Layer.mock(SessionStore.SessionStore)({
          awaitInvalidation: () => Effect.never,
          cookieName: "test",
          legacyCookieName: undefined,
        }),
      ),
    );
    const { handler, dispose } = HttpRouter.toWebHandler(routes, { disableLogger: true });
    yield* Effect.addFinalizer(() => Effect.promise(dispose));
    const request = (path: string, init?: RequestInit) =>
      Effect.promise(() => handler(new Request(`http://localhost/api/dag/${path}`, init)));
    expect((yield* request("events")).status).toBe(401);
    expect(
      (yield* request("runs", { method: "POST", headers: { authorization: "Bearer read" } }))
        .status,
    ).toBe(403);
    const response = yield* request("events", { headers: { authorization: "Bearer read" } });
    expect(response.headers.get("content-type")).toContain("text/event-stream");
    const reader = response.body!.getReader();
    yield* Effect.addFinalizer(() => Effect.promise(() => reader.cancel()));
    const receive = yield* Effect.forkChild(
      Effect.promise(async () => {
        let text = "";
        const decoder = new TextDecoder();
        while (true) {
          const item = await reader.read();
          if (item.done) return text;
          text += decoder.decode(item.value, { stream: true });
          if (text.includes("run_changed")) return text;
        }
      }),
      { startImmediately: true },
    );
    const created = yield* request("runs", {
      method: "POST",
      headers: { authorization: "Bearer owner", "content-type": "application/json" },
      body: JSON.stringify(base),
    });
    expect(created.status).toBe(200);
    expect(yield* Fiber.join(receive)).toContain("run_changed");
  }),
);

it.effect("invokes t3_dag with caller inference and enforced worker ownership", () =>
  Effect.gen(function* () {
    const h = yield* harness;
    const handlers = McpToolAccess.HandlersLayer.layer(DagMcp.layer).pipe(
      Layer.provideMerge(Layer.succeedContext(h.service)),
      Layer.provideMerge(McpTestkit.liveThreadsLayer),
      Layer.provideMerge(
        Layer.succeed(McpInvocation.McpInvocationContext, {
          environmentId: EnvironmentId.make("test-env"),
          requestNamespace: "dag-test",
          capabilities: new Set(["orchestration"] as const),
          issuedAt: 0,
          client: undefined,
          thread: {
            threadId: coordinatorThreadId,
            providerInstanceId: ProviderInstanceId.make("codex"),
            providerSessionId: "test-provider",
          },
        }),
      ),
    );
    yield* Effect.gen(function* () {
      const tool = yield* DagMcp.DagToolkit;
      yield* tool
        .handle("t3_dag", {
          action: "run_create",
          title: "From tool",
          objective: "Test caller inference",
          tasks: [{ key: "worker", title: "Worker", spec: "Test" }],
        })
        .pipe(Stream.unwrap, Stream.runCollect);
      const [run] = yield* h.dag.listRuns();
      expect(run?.coordinatorThreadId).toBe(coordinatorThreadId);
      const { tasks } = yield* h.dag.getRunSnapshot(run!.id);
      yield* tool
        .handle("t3_dag", {
          action: "task_done",
          taskId: tasks[0]!.id,
          outcome: "succeeded",
          summary: "This is not my task",
        })
        .pipe(Stream.unwrap, Stream.runCollect);
      expect((yield* h.dag.getRunSnapshot(run!.id)).tasks[0]?.status).toBe("running");
    }).pipe(Effect.provide(handlers));
  }),
);
