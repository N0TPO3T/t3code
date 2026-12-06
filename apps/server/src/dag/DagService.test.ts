import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  AuthSessionId,
  EnvironmentId,
  MessageId,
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
import * as NodeSqlite from "@t3tools/shared/nodeSqliteClient";
import { expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import { HttpRouter } from "effect/http";
import * as Auth from "../auth/EnvironmentAuth.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as McpInvocation from "../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../mcp/McpToolAccess.ts";
import * as McpTestkit from "../mcp/McpToolAccess.testkit.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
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
const harnessFor = Effect.fn("DagTest.harness")(function* (
  filename: string,
  { rejectWorkerReplies = false } = {},
) {
  const launches: ThreadLaunch.ThreadLaunchInput[] = [];
  const messages: Threads.ThreadManagementSendInput[] = [];
  const wakes: string[] = [];
  const notices: { commandId: string; messageId: MessageId }[] = [];
  const interrupts: {
    runId: RunId | undefined;
    taskStatus: DagTask["status"] | undefined;
    runStatus: DagRunSnapshot["run"]["status"] | undefined;
  }[] = [];
  let queueFollowups = false;
  let noticeUnavailable = false;
  const project = { id: projectId, defaultModelSelection: modelSelection } as Project;
  const native = new Map<ThreadId, OrchestrationV2Run[]>();
  const runsFor = (threadId: ThreadId) => native.get(threadId) ?? [];
  const shells = new Map<ThreadId, OrchestrationV2ThreadShell>();
  shells.set(coordinatorThreadId, {
    id: coordinatorThreadId,
    projectId,
    modelSelection,
    runtimeMode: "approval-required",
    interactionMode: "default",
  } as OrchestrationV2ThreadShell);
  const makeNative = (threadId: ThreadId, messageId: MessageId, queued = false) => {
    const run = {
      id: RunId.make(`native:${messageId}`),
      status: queued ? "queued" : "running",
      threadId,
      userMessageId: messageId,
    } as OrchestrationV2Run;
    native.set(threadId, queued ? [...runsFor(threadId), run] : [run]);
    return run;
  };
  const store = yield* Layer.build(DagStore.layer(filename)).pipe(
    Effect.map((context) => Context.get(context, DagStore.DagStore)),
  );
  const platform = Layer.mergeAll(
    NodeCrypto.layer,
    ThreadCommandExecutor.layer,
    Layer.mock(Projects.ProjectService)({ getById: () => Effect.succeedSome(project) }),
    Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
    ManagedPolicy.layerTest(),
    Layer.mock(ProjectionStore.ProjectionStoreV2)({
      getThreadShell: (threadId) => Effect.sync(() => shells.get(threadId) ?? null),
      getThreadRecords: (threadId) =>
        Effect.sync(
          () =>
            ({
              runs: runsFor(threadId),
              turnItems: [],
            }) as unknown as OrchestrationV2ThreadProjection,
        ),
    }),
    Layer.mock(Orchestrator.OrchestratorV2)({
      dispatch: Effect.fn("DagTest.dispatch")(function* (command) {
        if (command.type === "message.dispatch") {
          notices.push({ commandId: command.commandId, messageId: command.messageId });
          if (noticeUnavailable)
            return yield* new Orchestrator.OrchestratorCommandRejectedError({
              commandId: command.commandId,
              commandType: command.type,
            });
          wakes.push(command.text);
        }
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
      getThreadShell: (id) => Effect.succeed(McpTestkit.liveThreadShell(id)),
      sendToThread: (input) =>
        rejectWorkerReplies
          ? Effect.fail(
              new Threads.ThreadManagementThreadArchivedError({ threadId: input.threadId }),
            )
          : Effect.sync(() => {
              messages.push(input);
              return {
                run: makeNative(
                  input.threadId,
                  input.messageId,
                  queueFollowups && input.mode === "queue",
                ),
              } as Threads.ThreadManagementSendResult;
            }),
      interruptThread: Effect.fn("DagTest.interrupt")(function* (input) {
        const task = yield* store.findThreadTask(input.threadId);
        const run = task && (yield* store.getRun(task.runId));
        interrupts.push({ runId: input.runId, taskStatus: task?.status, runStatus: run?.status });
        const runs = runsFor(input.threadId);
        const target = input.runId
          ? runs.find((native) => native.id === input.runId)
          : runs.find((native) => native.status === "running");
        if (!target || Threads.isTerminalRunStatus(target.status))
          return { type: "no_active_run" } as const;
        native.set(
          input.threadId,
          runs.map((native) => {
            if (native.id === target.id)
              return {
                ...native,
                status: native.status === "queued" ? "cancelled" : "interrupted",
              };
            if (target.status === "running" && native.status === "queued")
              return { ...native, status: "running" };
            return native;
          }),
        );
        return {
          type: "interrupt_requested",
          run: target,
          dispatch: { sequence: 0, storedEvents: [] },
        } as const;
      }, Effect.orDie),
    }),
    Layer.succeed(DagStore.DagStore, store),
  );
  const service = yield* Layer.build(DagService.layer.pipe(Layer.provideMerge(platform)));
  const dag = Context.get(service, DagService.DagService);
  const settle = (task: DagTask, status: OrchestrationV2Run["status"]) => {
    const runs = runsFor(task.threadId!);
    const run = { ...runs.at(-1)!, status };
    native.set(run.threadId, [...runs.slice(0, -1), run]);
    return run;
  };
  const complete = (task: DagTask) =>
    dag.completeTask(
      task.id,
      { outcome: "succeeded", summary: `${task.key} completed` },
      task.threadId!,
    );
  const snapshot = (value: DagRunSnapshot) => dag.getRunSnapshot(value.run.id);
  const done = Effect.fn("DagTest.done")(function* (task: DagTask) {
    yield* complete(task);
    yield* dag.handleRun(settle(task, "completed"));
  });
  return {
    dag,
    service,
    store,
    interrupts,
    runsFor,
    queueFollowups: () => {
      queueFollowups = true;
    },
    launches,
    messages,
    wakes,
    notices,
    failNotices: (fail: boolean) => {
      noticeUnavailable = fail;
    },
    makeNative,
    settle,
    complete,
    done,
    snapshot,
  };
});
const harness = harnessFor(":memory:");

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
      yield* h.complete(first.tasks[0]!);
      expect((yield* h.snapshot(flow)).tasks[1]?.status).toBe("ready");
      yield* h.dag.handleRun(h.settle(first.tasks[0]!, "completed"));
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
    const stop = yield* h.dag.createRun({ ...base, tasks: [agent("stop")] });
    const task = stop.tasks[0]!;
    yield* h.dag.handleRun(h.settle(task, "completed"));
    const readInbox = () =>
      request("inbox", { headers: { authorization: "Bearer read" } }).pipe(
        Effect.flatMap((res) => Effect.promise(() => res.json())),
      );
    expect(yield* readInbox()).toMatchObject({
      attention: [{ kind: "task_attention", taskId: task.id }],
    });
    yield* h.dag.recover();
    expect(yield* readInbox()).toMatchObject({
      attention: [{ taskId: task.id, reason: "Worker turn completed without task_done." }],
    });
    yield* request(`tasks/${task.id}/retry`, {
      method: "POST",
      headers: { authorization: "Bearer owner" },
    });
    expect(yield* readInbox()).toMatchObject({ attention: [] });
    expect(yield* Fiber.join(receive)).toContain("run_changed");
  }),
);

it.effect("invokes t3_dag with caller inference and enforced worker ownership", () =>
  Effect.gen(function* () {
    const h = yield* harness;
    const handlers = McpToolAccess.HandlersLayer.layer(DagMcp.layer).pipe(
      Layer.provideMerge(Layer.succeedContext(h.service)),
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
          tasks: [
            {
              key: "worker",
              title: "Worker",
              spec: "Test",
              model: {
                instanceId: "codex",
                model: "gpt-6.2-sol",
                options: [{ id: "reasoningEffort", value: "medium" }],
              },
            },
          ],
        })
        .pipe(Stream.unwrap, Stream.runCollect);
      const [run] = yield* h.dag.listRuns();
      expect(run?.coordinatorThreadId).toBe(coordinatorThreadId);
      const { tasks } = yield* h.dag.getRunSnapshot(run!.id);
      expect(tasks[0]?.model).toEqual({
        instanceId: "codex",
        model: "gpt-6.2-sol",
        options: [{ id: "reasoningEffort", value: "medium" }],
      });
      yield* tool
        .handle("t3_dag", {
          action: "task_done",
          taskId: tasks[0]!.id,
          outcome: "succeeded",
          summary: "This is not my task",
        })
        .pipe(Stream.unwrap, Stream.runCollect);
      expect((yield* h.dag.getRunSnapshot(run!.id)).tasks[0]?.status).toBe("running");

      const workerScope = {
        ...(yield* McpInvocation.McpInvocationContext),
        thread: {
          threadId: tasks[0]!.threadId!,
          providerInstanceId: ProviderInstanceId.make("codex"),
          providerSessionId: "test-worker",
        },
      };
      yield* tool
        .handle("t3_dag", {
          action: "ask",
          taskId: tasks[0]!.id,
          to: "coordinator",
          question: "Which option?",
          choices: ["Option A", "Option B"],
        })
        .pipe(
          Stream.unwrap,
          Stream.runCollect,
          Effect.provideService(McpInvocation.McpInvocationContext, workerScope),
        );
      const asked = (yield* h.dag.getRunSnapshot(run!.id)).questions[0];
      expect(asked?.choices).toEqual(["Option A", "Option B"]);

      yield* tool
        .handle("t3_dag", {
          action: "reply",
          questionId: asked!.id,
          answer: "Option A",
        })
        .pipe(Stream.unwrap, Stream.runCollect);

      yield* tool
        .handle("t3_dag", {
          action: "gate_open",
          runId: run!.id,
          taskId: tasks[0]!.id,
          title: "Approve ship",
          prompt: "Ready to ship?",
          gateChoices: [{ id: "ship", label: "Ship", action: "approve" }],
        })
        .pipe(
          Stream.unwrap,
          Stream.runCollect,
          Effect.provideService(McpInvocation.McpInvocationContext, workerScope),
        );
      expect((yield* h.dag.getRunSnapshot(run!.id)).gates[0]?.choices).toEqual([
        { id: "ship", label: "Ship", action: "approve" },
      ]);
      for (const action of ["run_list", "run_show", "inbox", "run_create", "task_done"]) {
        const scope = yield* McpInvocation.McpInvocationContext;
        const results = yield* tool
          .handle("t3_dag", {
            action,
            runId: run!.id,
            taskId: tasks[0]!.id,
            title: "Denied",
            objective: "Denied",
            outcome: "succeeded",
            summary: "Denied",
          })
          .pipe(
            Stream.unwrap,
            Stream.runCollect,
            Effect.provideService(McpInvocation.McpInvocationContext, {
              ...scope,
              capabilities: new Set(["preview"] as const),
            }),
          );
        expect(results).toMatchObject([{ result: { code: "capability_denied" } }]);
      }
    }).pipe(Effect.provide(handlers));
  }),
);

it.effect(
  "keeps a completed writer reserved until its native terminal event, including across a restart",
  () =>
    Effect.gen(function* () {
      const h = yield* harness;
      const first = yield* h.dag.createRun({ ...base, tasks: [agent("a"), agent("b")] });
      const second = yield* h.dag.createRun({ ...base, tasks: [agent("c")] });
      const a = first.tasks[0]!;
      yield* h.complete(a);
      expect((yield* h.snapshot(first)).tasks[1]?.status).toBe("ready");
      expect((yield* h.snapshot(second)).tasks[0]?.status).toBe("ready");
      yield* h.dag.handleRun(h.settle(a, "completed"));
      const b = (yield* h.snapshot(first)).tasks[1]!;
      expect(b.status).toBe("running");
      expect((yield* h.snapshot(second)).tasks[0]?.status).toBe("ready");
      yield* h.complete(b);
      h.settle(b, "completed");
      yield* h.dag.recover();
      expect((yield* h.snapshot(second)).tasks[0]?.status).toBe("running");
    }),
);

it.effect.each([
  {
    scenario: "dispatches a committed reply before settling recovered tasks",
    sentBeforeCrash: false,
  },
  { scenario: "recovers an already dispatched reply without resending", sentBeforeCrash: true },
])("$scenario", ({ sentBeforeCrash }) =>
  Effect.gen(function* () {
    const h = yield* harness;
    const flow = yield* h.dag.createRun({ ...base, tasks: [agent("worker")] });
    const worker = flow.tasks[0]!;
    const question = yield* h.dag.askQuestion(
      worker.id,
      { to: "user", question: "Choice?" },
      worker.threadId!,
    );
    h.settle(worker, "completed");
    const stamp = question.createdAt;
    yield* h.store.replyQuestion(question.id, "Answer", "user", stamp);
    const messageId = MessageId.make(`dag:reply:${question.id}`);
    const existing = sentBeforeCrash ? h.makeNative(worker.threadId!, messageId) : undefined;
    yield* h.dag.recover();
    expect((yield* h.snapshot(flow)).tasks[0]).toMatchObject({
      status: "running",
      activeRunId: existing?.id ?? `native:${messageId}`,
    });
    expect(yield* h.store.listPendingOutbox("worker_message")).toEqual([]);
    yield* h.dag.recover();
    expect(h.messages.map((input) => input.messageId)).toEqual(sentBeforeCrash ? [] : [messageId]);
    expect(
      (yield* h.store.findWriterHoldsByThread(worker.threadId!)).map(
        ({ nativeRunId }) => nativeRunId,
      ),
    ).toEqual([existing?.id ?? `native:${messageId}`]);
  }),
);

it.effect("exposes a failed coordinator wake and retries the same command on recovery", () =>
  Effect.gen(function* () {
    const h = yield* harness;
    const flow = yield* h.dag.createRun({ ...base, tasks: [agent("worker")] });
    const worker = flow.tasks[0]!;
    h.failNotices(true);
    const question = yield* h.dag.askQuestion(
      worker.id,
      { to: "coordinator", question: "Choice?" },
      worker.threadId!,
    );
    expect((yield* h.dag.listInbox("user")).attention).toMatchObject([
      {
        kind: "delivery_failure",
        runId: flow.run.id,
        taskId: worker.id,
        questionId: question.id,
        reason: expect.stringContaining("rejected before commit"),
      },
    ]);
    expect(h.notices).toHaveLength(1);
    h.failNotices(false);
    yield* h.dag.recover();
    expect(h.notices).toEqual([h.notices[0], h.notices[0]]);
    expect((yield* h.dag.listInbox("user")).attention).toEqual([]);
  }),
);

it.effect("escalation removes a failed coordinator wake and lets the user answer", () =>
  Effect.gen(function* () {
    const h = yield* harness;
    const flow = yield* h.dag.createRun({ ...base, tasks: [agent("worker")] });
    const worker = flow.tasks[0]!;
    h.failNotices(true);
    const question = yield* h.dag.askQuestion(
      worker.id,
      { to: "coordinator", question: "Choice?" },
      worker.threadId!,
    );
    expect((yield* h.dag.listInbox("user")).attention).toMatchObject([{ questionId: question.id }]);
    yield* h.dag.escalateQuestion(question.id);
    expect(yield* h.dag.listInbox("user")).toMatchObject({
      attention: [],
      questions: [{ id: question.id }],
    });
    h.failNotices(false);
    yield* h.dag.replyQuestion(question.id, "Answer");
    yield* h.done(worker);
    expect((yield* h.snapshot(flow)).run.status).toBe("completed");
    expect(
      h.notices.filter(({ messageId }) => messageId === `dag:q_notice:${question.id}`),
    ).toHaveLength(1);
  }),
);

it.effect("reopen, cancel task, and cancel run clear durable attention", () =>
  Effect.gen(function* () {
    const h = yield* harness;
    const flow = yield* h.dag.createRun({
      ...base,
      tasks: ["reopen", "cancel", "run"].map((key) => agent(key, { workspaceAccess: "read" })),
    });
    for (const task of flow.tasks) yield* h.dag.handleRun(h.settle(task, "completed"));
    const [reopen, cancel, run] = flow.tasks;
    expect((yield* h.dag.listInbox("user")).attention.map(({ taskId }) => taskId)).toEqual([
      reopen!.id,
      cancel!.id,
      run!.id,
    ]);
    yield* h.dag.sendToTask(reopen!.id, { message: "Resume work", reopen: true });
    yield* h.dag.cancelTask(cancel!.id);
    expect((yield* h.dag.listInbox("user")).attention.map(({ taskId }) => taskId)).toEqual([
      run!.id,
    ]);
    yield* h.dag.cancelRun(flow.run.id);
    expect((yield* h.dag.listInbox("user")).attention).toEqual([]);
  }),
);

it.effect.each(["task", "run", "gate", "recovery", "terminal event"] as const)(
  "%s cancellation removes queued turns before they can run",
  (method) =>
    Effect.gen(function* () {
      const h = yield* harness;
      const flow = yield* h.dag.createRun({ ...base, tasks: [agent("writer")] });
      const worker = flow.tasks[0]!;
      h.queueFollowups();
      yield* h.dag.sendToTask(worker.id, { message: "A queued follow-up", mode: "queue" });
      const [active, queued] = h.runsFor(worker.threadId!);
      expect([active?.status, queued?.status]).toEqual(["running", "queued"]);

      if (method === "task") {
        yield* h.dag.cancelTask(worker.id);
      } else if (method === "run") {
        yield* h.dag.cancelRun(flow.run.id);
      } else if (method === "gate") {
        const gate = yield* h.dag.openGate(flow.run.id, {
          taskId: worker.id,
          title: "Review",
          prompt: "Proceed?",
        });
        yield* h.dag.decideGate(gate.id, { choice: "reject" });
      } else {
        yield* h.store.transitionTask(worker.id, "running", { status: "cancelled" });
        if (method === "recovery") yield* h.dag.recover();
        else
          yield* h.dag.handleRun({
            ...active!,
            id: RunId.make("earlier-turn"),
            status: "interrupted",
          });
      }

      expect(h.interrupts).toMatchObject([
        { runId: queued!.id, taskStatus: method === "gate" ? "rejected" : "cancelled" },
        { runId: active!.id, taskStatus: method === "gate" ? "rejected" : "cancelled" },
      ]);
      if (method === "run")
        expect(h.interrupts.every(({ runStatus }) => runStatus === "cancelled")).toBe(true);
      expect(h.runsFor(worker.threadId!).map(({ status }) => status)).toEqual([
        "interrupted",
        "cancelled",
      ]);
      expect(yield* h.store.findWriterHoldsByThread(worker.threadId!)).toEqual([]);
    }),
);

it.effect.each(["retry", "reopen"] as const)(
  "%s retires a failed task-attention notice before coordinator recovery",
  (resolution) =>
    Effect.gen(function* () {
      const h = yield* harness;
      const flow = yield* h.dag.createRun({ ...base, tasks: [agent("worker")] });
      const worker = flow.tasks[0]!;
      h.failNotices(true);
      yield* h.dag.handleRun(h.settle(worker, "completed"));
      expect((yield* h.dag.listInbox("user")).attention.map(({ kind }) => kind)).toEqual([
        "task_attention",
        "delivery_failure",
      ]);
      const resumed =
        resolution === "retry"
          ? yield* h.dag.retryTask(worker.id)
          : yield* h.dag.sendToTask(worker.id, { message: "Resume", reopen: true });
      expect(resumed).toMatchObject({ status: "running", attempt: 1 });
      expect((yield* h.dag.listInbox("user")).attention).toEqual([]);
      yield* h.done(resumed);
      expect((yield* h.snapshot(flow)).run.status).toBe("completed");
      h.failNotices(false);
      const attemptsBefore = h.notices.length;
      yield* h.dag.recover();
      expect(h.notices.slice(attemptsBefore)).toHaveLength(1);
      expect(h.wakes).toEqual([expect.stringContaining("completed: 1/1 tasks succeeded")]);
      expect((yield* h.dag.listInbox("user")).attention).toEqual([]);
    }),
);

it.effect("recovery drops old task attempts and ready notices with no actionable work", () =>
  Effect.gen(function* () {
    const h = yield* harness;
    const flow = yield* h.dag.createRun({ ...base, tasks: [agent("worker")] });
    const worker = flow.tasks[0]!;
    yield* h.store.transitionTask(worker.id, "running", { attempt: 1 });
    yield* h.done(worker);
    h.wakes.length = 0;
    const { id: runId, createdAt } = flow.run;
    for (const [key, taskId] of [
      [`task_attention:${worker.id}:0`, worker.id],
      [`task_failed:${worker.id}:1`, worker.id],
      [`ready_notice:${runId}:fixture`, null],
    ] as const) {
      const entry = yield* h.store.putOutbox(
        DagStore.makeOutbox(key, {
          kind: "coordinator_notice",
          runId,
          taskId,
          questionId: null,
          gateId: null,
          targetThreadId: coordinatorThreadId,
          text: "Obsolete instruction",
          sendMode: "queue_after_active",
          createdAt,
        }),
      );
      yield* h.store.updateOutbox(entry.id, "pending", createdAt, "Earlier dispatch failed.");
    }
    expect((yield* h.dag.listInbox("user")).attention).toHaveLength(3);
    yield* h.dag.recover();
    expect(yield* h.store.listPendingOutbox("coordinator_notice", runId)).toEqual([]);
    expect((yield* h.dag.listInbox("user")).attention).toEqual([]);
    expect(h.wakes).toEqual([]);
  }),
);

it.live(
  "opens a v1 database without losing attention and reconstructs the legacy writer hold",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3-dag-migration-" });
      const filename = path.join(directory, "dag.sqlite");
      const h = yield* harness;
      const flow = yield* h.dag.createRun({ ...base, tasks: [agent("attention")] });
      const worker = flow.tasks[0]!;
      const details = "Needs user review.";
      yield* Effect.gen(function* () {
        const store = yield* DagStore.DagStore;
        yield* store.createRun(flow.run, [
          { ...worker, status: "needs_attention", errorDetail: details },
        ]);
      }).pipe(Effect.provide(DagStore.layer(filename)));
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql.withTransaction(
          Effect.gen(function* () {
            yield* sql`DROP TABLE dag_writer_holds`;
            yield* sql`DROP TABLE dag_outbox`;
            yield* sql`DELETE FROM dag_schema_migrations WHERE version = 2`;
          }),
        );
      }).pipe(Effect.provide(NodeSqlite.layer({ filename })));
      yield* Effect.gen(function* () {
        const store = yield* DagStore.DagStore;
        expect((yield* store.listInbox("user")).attention).toMatchObject([
          { taskId: worker.id, reason: details },
        ]);
        expect(yield* store.findWriterHoldsByThread(worker.threadId!)).toMatchObject([
          { projectId, taskId: worker.id, nativeRunId: worker.activeRunId },
        ]);
        expect(yield* store.listPendingOutbox("worker_message")).toEqual([]);
      }).pipe(Effect.provide(DagStore.layer(filename)));
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("recovers applicable legacy notices and retires obsolete ones after reopening SQLite", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3-dag-legacy-outbox-" });
    const filename = path.join(directory, "dag.sqlite");
    const { completedRunId, applicable, obsolete, attentionTaskId } = yield* Effect.scoped(
      Effect.gen(function* () {
        const h = yield* harnessFor(filename);
        const completed = yield* h.dag.createRun({ ...base, tasks: [agent("worker")] });
        const worker = completed.tasks[0]!;
        yield* h.dag.handleRun(h.settle(worker, "completed"));
        yield* h.done(yield* h.dag.retryTask(worker.id));
        expect((yield* h.snapshot(completed)).tasks[0]).toMatchObject({
          status: "succeeded",
          attempt: 1,
        });

        const stopped = yield* h.dag.createRun({ ...base, tasks: [agent("stopped")] });
        const initial = stopped.tasks[0]!;
        yield* h.dag.handleRun(h.settle(initial, "completed"));
        const retried = yield* h.dag.retryTask(initial.id);
        yield* h.dag.handleRun(h.settle(retried, "completed"));

        const waiting = yield* h.dag.createRun({ ...base, tasks: [agent("asking")] });
        const asking = waiting.tasks[0]!;
        const question = yield* h.dag.askQuestion(
          asking.id,
          { to: "coordinator", question: "Which option?" },
          asking.threadId!,
        );
        const gate = yield* h.dag.openGate(waiting.run.id, {
          title: "Review",
          prompt: "Proceed?",
          owner: "coordinator",
        });

        const completionText = `DAG ${completed.run.id} completed: 1/1 tasks succeeded. Inspect run_show for details.`;
        const stopText = `DAG task worker (${worker.id}): Worker turn completed without task_done. Inspect its thread or use task_retry.`;
        const older = "2000-01-01T00:00:00.000Z";
        const current = retried.startedAt!;
        const specs = [
          {
            runId: completed.run.id,
            taskId: worker.id,
            text: stopText,
            createdAt: older,
            shouldDeliver: false,
          },
          { runId: completed.run.id, text: completionText, shouldDeliver: true },
          {
            runId: stopped.run.id,
            taskId: retried.id,
            text: "Earlier attempt: Inspect its thread or use task_retry.",
            createdAt: older,
            shouldDeliver: false,
          },
          {
            runId: stopped.run.id,
            taskId: retried.id,
            text: "Current attempt: Inspect its thread or use task_retry.",
            createdAt: current,
            shouldDeliver: true,
          },
          {
            runId: stopped.run.id,
            taskId: retried.id,
            text: `DAG task ${retried.key} (${retried.id}) failed: Provider error.`,
            createdAt: current,
            shouldDeliver: false,
          },
          {
            runId: stopped.run.id,
            taskId: retried.id,
            text: `DAG gate ${retried.title} rejected: Not approved.`,
            createdAt: current,
            shouldDeliver: false,
          },
          {
            runId: waiting.run.id,
            text: `DAG ${waiting.run.id} has ready tasks: already launched.`,
            shouldDeliver: false,
          },
          {
            runId: waiting.run.id,
            text: "DAG notice: the coordinator has ready tasks: reported in a separate run.",
            shouldDeliver: true,
          },
          {
            runId: waiting.run.id,
            taskId: asking.id,
            questionId: question.id,
            text: "Open coordinator question.",
            shouldDeliver: true,
          },
          {
            runId: waiting.run.id,
            taskId: gate.taskId,
            gateId: gate.id,
            text: "Open coordinator gate.",
            shouldDeliver: true,
          },
        ];
        const applicable: { id: string; text: string }[] = [];
        const obsolete: string[] = [];
        for (const [index, spec] of specs.entries()) {
          const entry = yield* h.store.putOutbox(
            DagStore.makeOutbox(
              `notice:00000000-0000-4000-8000-${String(index).padStart(12, "0")}`,
              {
                kind: "coordinator_notice",
                runId: spec.runId,
                taskId: spec.taskId ?? null,
                questionId: spec.questionId ?? null,
                gateId: spec.gateId ?? null,
                targetThreadId: coordinatorThreadId,
                text: spec.text,
                sendMode: "queue_after_active",
                createdAt: spec.createdAt ?? current,
              },
            ),
          );
          yield* h.store.updateOutbox(
            entry.id,
            "pending",
            entry.createdAt,
            "Earlier delivery failed.",
          );
          if (spec.shouldDeliver) applicable.push({ id: entry.id, text: spec.text });
          else obsolete.push(entry.id);
        }
        return {
          completedRunId: completed.run.id,
          applicable,
          obsolete,
          attentionTaskId: retried.id,
        };
      }),
    );

    const recovered = yield* harnessFor(filename);
    expect((yield* recovered.store.getRun(completedRunId)).status).toBe("completed");
    expect(
      yield* recovered.store.listPendingOutbox("coordinator_notice", completedRunId),
    ).toHaveLength(2);
    yield* recovered.dag.recover();
    expect(recovered.wakes).toEqual(applicable.map(({ text }) => text));
    expect((yield* recovered.dag.listInbox("user")).attention).toMatchObject([
      { kind: "task_attention", taskId: attentionTaskId },
    ]);
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const rows = yield* sql<{ id: string; status: string }>`SELECT id, status FROM dag_outbox`;
      const status = new Map(rows.map((row) => [row.id, row.status]));
      expect(obsolete.map((id) => status.get(id))).toEqual(obsolete.map(() => "cancelled"));
      expect(applicable.map(({ id }) => status.get(id))).toEqual(applicable.map(() => "delivered"));
    }).pipe(Effect.provide(NodeSqlite.layer({ filename })));
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("delivers a legacy worker reply failure wake once after reopening SQLite", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3-dag-legacy-reply-" });
    const filename = path.join(directory, "dag.sqlite");
    const legacyKey = "notice:00000000-0000-4000-8000-000000000001";
    const legacyId = `outbox:${legacyKey}`;
    const { taskId, noticeText } = yield* Effect.scoped(
      Effect.gen(function* () {
        const h = yield* harnessFor(filename, { rejectWorkerReplies: true });
        const flow = yield* h.dag.createRun({ ...base, tasks: [agent("worker")] });
        const worker = flow.tasks[0]!;
        const question = yield* h.dag.askQuestion(
          worker.id,
          { to: "user", question: "Which option?" },
          worker.threadId!,
        );
        yield* h.dag.handleRun(h.settle(worker, "completed"));
        h.failNotices(true);
        yield* h.dag.replyQuestion(question.id, "Option A");
        expect((yield* h.store.getTask(worker.id)).status).toBe("needs_attention");
        const pending = yield* h.store.listPendingOutbox("coordinator_notice", flow.run.id);
        expect(pending).toHaveLength(1);
        const [notice] = pending;
        expect(notice!.text).toContain("Worker message delivery failed:");
        expect(h.wakes).toEqual([]);

        // Restore the row identity used by the legacy producer without changing the generated text.
        yield* Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          yield* sql`UPDATE dag_outbox
            SET id = ${legacyId}, command_id = ${`dag:${legacyKey}`}, message_id = ${`dag:${legacyKey}`}
            WHERE id = ${notice!.id}`;
        }).pipe(Effect.provide(NodeSqlite.layer({ filename })));
        return { taskId: worker.id, noticeText: notice!.text };
      }),
    );

    const recovered = yield* harnessFor(filename);
    expect((yield* recovered.dag.listInbox("user")).attention.map(({ kind }) => kind)).toEqual([
      "task_attention",
      "delivery_failure",
    ]);
    yield* recovered.dag.recover();
    expect(recovered.wakes).toEqual([noticeText]);
    yield* recovered.dag.recover();
    expect(recovered.wakes).toEqual([noticeText]);
    expect((yield* recovered.dag.listInbox("user")).attention).toMatchObject([
      {
        kind: "task_attention",
        taskId,
        reason: expect.stringContaining("Worker message delivery failed:"),
      },
    ]);
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const rows = yield* sql<{
        status: string;
      }>`SELECT status FROM dag_outbox WHERE id = ${legacyId}`;
      expect(rows).toEqual([{ status: "delivered" }]);
    }).pipe(Effect.provide(NodeSqlite.layer({ filename })));
  }).pipe(Effect.provide(NodeServices.layer)),
);
