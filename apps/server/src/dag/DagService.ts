import {
  CommandId,
  MessageId,
  ThreadId,
  type ProjectId,
  type OrchestrationV2Run,
} from "@t3tools/contracts";
import * as C from "@t3tools/dag-orchestration/contracts";
import {
  computeRunStatus,
  findUnlockableTasks,
  isSharedWriter,
  occupiesSlot,
  selectDispatchableTasks,
} from "@t3tools/dag-orchestration/graph";
import { DagConflict, DagNotFound, DagStore } from "@t3tools/dag-orchestration/store";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Stream from "effect/Stream";
import {
  providerOptionDescriptors,
  refuseAgentModePick,
  resolveInteractionMode,
  resolveRuntimeMode,
  runtimeModeRank,
} from "../mcp/delegatedTaskModes.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as Projects from "../project/ProjectService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";

const now = DateTime.now.pipe(Effect.map(DateTime.formatIso));
const encodeContext = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));
const conflict = (message: string) => new DagConflict({ message });
const defaultChoices = [
  { id: "approve", label: "Approve", action: "approve" },
  { id: "reject", label: "Reject", action: "reject" },
  { id: "rework", label: "Request rework", action: "rework", requireReason: true },
] as const;

function makeTask(
  runId: C.DagRunId,
  uuid: string,
  input: C.TaskInput,
  createdAt: string,
): C.DagTask {
  return {
    id: C.DagTaskId.make(`dag_task_${uuid}`),
    runId,
    key: input.key,
    title: input.title,
    spec: input.spec,
    kind: input.kind ?? "agent",
    status: "pending",
    model: input.model ?? null,
    runtimeMode: input.runtimeMode ?? null,
    interactionMode: input.interactionMode ?? null,
    workspaceMode: input.workspaceMode ?? "shared",
    workspaceAccess: input.workspaceAccess ?? "write",
    completionPolicy: input.completionPolicy ?? "explicit",
    threadId: null,
    activeRunId: null,
    attempt: 0,
    resultSummary: null,
    artifacts: [],
    errorDetail: null,
    createdAt,
    startedAt: null,
    endedAt: null,
  };
}

function makeGate(
  task: C.DagTask,
  uuid: string,
  input: typeof C.GateInput.Type,
  targets: readonly C.DagTaskId[] | null,
): C.DagGate {
  return {
    id: C.DagGateId.make(`dag_gate_${uuid}`),
    runId: task.runId,
    taskId: task.id,
    owner: input.owner ?? "user",
    title: task.title,
    prompt: task.spec,
    choices: input.choices ?? defaultChoices,
    links: input.links ?? [],
    reworkTargetTaskIds: targets,
    status: "pending",
    decisionChoice: null,
    decisionReason: null,
    decidedBy: null,
    createdAt: task.createdAt,
    openedAt: null,
    decidedAt: null,
  };
}

const make = Effect.gen(function* () {
  const store = yield* DagStore;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const launch = yield* ThreadLaunch.ThreadLaunchService;
  const threads = yield* Threads.ThreadManagementService;
  const projects = yield* Projects.ProjectService;
  const policy = yield* ManagedPolicy.ManagedPolicy;
  const registry = yield* ProviderRegistry.ProviderRegistry;
  const random = yield* SecureRandom.SecureRandom;
  const locks = yield* KeyedLock.make<ProjectId>();
  const events = yield* PubSub.sliding<C.DagEvent>(256);

  // A project lock spans reservations and thread dispatch so different runs cannot race for the shared writer.
  const inRun = <A, E>(id: C.DagRunId, operation: (run: C.DagRun) => Effect.Effect<A, E>) =>
    store
      .getRun(id)
      .pipe(
        Effect.flatMap(({ projectId }) =>
          locks.withLock(projectId, store.getRun(id).pipe(Effect.flatMap(operation))),
        ),
      );

  const coordinator = Effect.fn("DagService.coordinator")(function* (id: ThreadId) {
    const thread = yield* projections.getThreadShell(id);
    if (!thread || thread.deletedAt || thread.archivedAt || thread.linkOrigin) {
      return yield* conflict("The coordinator must be a live local thread.");
    }
    return thread;
  });

  const notify = Effect.fn("DagService.notify")(function* (run: C.DagRun, text: string) {
    if (run.coordinatorThreadId === null) return;
    const id = yield* random.uuidV4();
    yield* orchestrator
      .dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`dag:${id}`),
        messageId: MessageId.make(`dag:${id}`),
        threadId: run.coordinatorThreadId,
        text,
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      })
      .pipe(
        Effect.catch((cause) =>
          Effect.logWarning("DAG coordinator wake failed", { runId: run.id, cause }),
        ),
      );
  });

  const settleStatus = Effect.fn("DagService.settleStatus")(function* (runId: C.DagRunId) {
    const snapshot = yield* store.getRunSnapshot(runId);
    const status = computeRunStatus(snapshot);
    if (status !== snapshot.run.status) {
      yield* store.setRunStatus(runId, status, yield* now);
      if (status === "completed" || status === "failed") {
        const succeeded = snapshot.tasks.filter((task) => task.status === "succeeded").length;
        yield* notify(
          snapshot.run,
          `DAG ${runId} ${status}: ${succeeded}/${snapshot.tasks.length} tasks succeeded. Inspect run_show for details.`,
        );
      }
    }
    yield* PubSub.publish(events, { type: "run_changed", runId });
  });

  const announceGate = Effect.fn("DagService.announceGate")(function* (
    run: C.DagRun,
    gate: C.DagGate,
  ) {
    if (gate.owner === "user") {
      yield* PubSub.publish(events, {
        type: "needs_you",
        runId: run.id,
        gateId: gate.id,
        taskId: gate.taskId,
      });
    } else {
      yield* notify(
        run,
        `DAG ${run.id} requires a decision: ${gate.title}\n${gate.prompt}\nUse gate_decide with gateId ${gate.id} and choice (${gate.choices.map(({ id }) => id).join(", ")}).`,
      );
    }
  });

  const unlock = Effect.fn("DagService.unlock")(function* (runId: C.DagRunId) {
    const { run, ready, opened } = yield* store.transaction(
      Effect.gen(function* () {
        const { run, tasks, deps, gates } = yield* store.getRunSnapshot(runId);
        const ready: C.DagTask[] = [];
        const opened: C.DagGate[] = [];
        if (run.status === "cancelled") return { run, ready, opened };
        for (const task of findUnlockableTasks(tasks, deps)) {
          const gate = gates.find((gate) => gate.taskId === task.id && gate.status === "pending");
          if (gate) {
            yield* store.transitionTask(task.id, "pending", { status: "waiting_gate" });
            opened.push(
              yield* store.transitionGate(gate.id, "pending", {
                status: "open",
                openedAt: yield* now,
              }),
            );
          } else {
            ready.push(yield* store.transitionTask(task.id, "pending", { status: "ready" }));
          }
        }
        return { run, ready, opened };
      }),
    );
    for (const gate of opened) yield* announceGate(run, gate);
    if (ready.length && run.dispatchMode === "coordinator") {
      yield* notify(
        run,
        `DAG ${runId} has ready tasks: ${ready.map(({ key, id }) => `${key} (${id})`).join(", ")}. Use task_start.`,
      );
    }
  });

  const markAttention = Effect.fn("DagService.markAttention")(function* (
    run: C.DagRun,
    task: C.DagTask,
    detail: string,
    status: "needs_attention" | "failed" = "needs_attention",
  ) {
    yield* store.transitionTask(task.id, task.status, {
      status,
      errorDetail: detail,
      endedAt: yield* now,
    });
    yield* PubSub.publish(events, { type: "needs_attention", runId: run.id, taskId: task.id });
    yield* notify(
      run,
      `DAG task ${task.key} (${task.id}): ${detail} Inspect its thread or use task_retry.`,
    );
  });

  const workerModes = Effect.fn("DagService.workerModes")(function* (run: C.DagRun) {
    const parent =
      run.coordinatorThreadId === null ? null : yield* coordinator(run.coordinatorThreadId);
    const maxMode = policy.document?.limits?.maxRuntimeMode;
    const parentRuntime = parent?.runtimeMode ?? "approval-required";
    return {
      parent,
      runtime:
        maxMode && runtimeModeRank(maxMode) < runtimeModeRank(parentRuntime)
          ? maxMode
          : parentRuntime,
      interaction: parent?.interactionMode ?? ("default" as const),
    };
  });

  const dispatchToWorker = Effect.fn("DagService.dispatchToWorker")(function* (
    run: C.DagRun,
    task: C.DagTask,
    message: string,
    mode: Threads.ThreadManagementSendMode,
  ) {
    if (task.threadId === null) return yield* conflict("Task has no worker thread.");
    const thread = yield* coordinator(task.threadId);
    const ceiling = yield* workerModes(run);
    yield* resolveRuntimeMode(ceiling.runtime, thread.runtimeMode);
    yield* resolveInteractionMode(ceiling.interaction, thread.interactionMode);
    const providers = yield* registry.getProviders;
    yield* refuseAgentModePick({
      callerRuntimeMode: ceiling.runtime,
      picked: thread.modelSelection.options,
      descriptors: providerOptionDescriptors(
        providers.find((provider) => provider.instanceId === thread.modelSelection.instanceId),
      ),
      held: undefined,
    });
    const id = yield* random.uuidV4();
    const sent = yield* threads.sendToThread({
      projectId: run.projectId,
      threadId: task.threadId,
      commandId: CommandId.make(`dag:${id}`),
      messageId: MessageId.make(`dag:${id}`),
      text: message,
      mode,
      attachments: [],
      createdBy: "agent",
      creationSource: "server",
    });
    yield* store.transitionTask(task.id, task.status, { activeRunId: sent.run.id });
  });

  const launchTask = Effect.fn("DagService.launchTask")(function* (
    snapshot: C.DagRunSnapshot,
    task: C.DagTask,
  ) {
    const { run, tasks, deps } = snapshot;
    const threadId = task.threadId ?? ThreadId.make(`dag_worker_${yield* random.uuidV4()}`);
    const stamp = yield* now;
    const running = yield* store.transitionTask(task.id, "ready", {
      status: "running",
      threadId,
      activeRunId: null,
      startedAt: stamp,
      endedAt: null,
    });
    yield* Effect.gen(function* () {
      if (task.threadId) {
        const gate = snapshot.gates.find(
          (candidate) =>
            candidate.status === "pending" &&
            candidate.decisionChoice !== null &&
            (candidate.reworkTargetTaskIds?.includes(task.id) ??
              deps.some(
                (dep) => dep.taskId === candidate.taskId && dep.dependsOnTaskId === task.id,
              )),
        );
        if (!gate) return yield* conflict("The worker's rework gate is no longer pending.");
        yield* dispatchToWorker(
          run,
          running,
          `DAG gate ${gate.title} requested rework: ${gate.decisionReason ?? gate.decisionChoice}`,
          "queue",
        );
        return;
      }
      const ceiling = yield* workerModes(run);
      const project = yield* projects.getById(run.projectId);
      if (Option.isNone(project)) return yield* new DagNotFound({ id: run.projectId });
      const modelSelection =
        task.model ?? ceiling.parent?.modelSelection ?? project.value.defaultModelSelection;
      if (!modelSelection)
        return yield* conflict("Specify a worker model or set a project default.");
      const providers = yield* registry.getProviders;
      const provider = providers.find(({ instanceId }) => instanceId === modelSelection.instanceId);
      const runtimeMode = yield* resolveRuntimeMode(
        ceiling.runtime,
        task.runtimeMode ?? undefined,
        {
          modelSelection,
          supportedRuntimeModes: provider?.supportedRuntimeModes,
        },
      );
      const interactionMode = yield* resolveInteractionMode(
        ceiling.interaction,
        task.interactionMode ?? undefined,
      );
      yield* refuseAgentModePick({
        callerRuntimeMode: runtimeMode,
        picked: modelSelection.options,
        descriptors: providerOptionDescriptors(provider),
        held: undefined,
      });
      const upstream = new Set(
        deps
          .filter(({ taskId }) => taskId === task.id)
          .map(({ dependsOnTaskId }) => dependsOnTaskId),
      );
      const context = tasks
        .filter(({ id }) => upstream.has(id))
        .map(({ key, threadId, resultSummary, artifacts }) => ({
          key,
          threadId,
          summary: resultSummary,
          artifacts,
        }));
      const workspaceStrategy =
        task.workspaceMode === "shared"
          ? { type: "root" as const }
          : { type: "worktree" as const, baseRef: "HEAD" };
      if (workspaceStrategy.type === "worktree")
        yield* launch.checkWorktreeBase({ projectId: run.projectId, workspaceStrategy });
      const messageId = MessageId.make(`${threadId}:start`);
      const result = yield* launch.launch({
        threadId,
        commandId: CommandId.make(`${threadId}:start`),
        projectId: run.projectId,
        title: task.title,
        titleRenamed: true,
        modelSelection,
        runtimeMode,
        interactionMode,
        workspaceStrategy,
        ...(ceiling.parent?.toolOverrides === undefined
          ? {}
          : { toolOverrides: ceiling.parent.toolOverrides }),
        initialMessage: {
          messageId,
          attachments: [],
          ...(run.coordinatorThreadId === null ? {} : { senderThreadId: run.coordinatorThreadId }),
          text: `DAG runId: ${run.id}; taskId: ${task.id}.\n${task.workspaceAccess === "read" ? "Do not modify workspace files.\n" : ""}Use t3_dag action ask with taskId, to and question when blocked; then end the turn and wait for a reply. Use task_done with taskId, outcome and summary (plus artifacts if useful) when done.${task.completionPolicy === "turn_end" ? " A completed turn also settles this task." : " Explicit task_done is required."}\n\nRun objective: ${run.objective}\nUpstream results: ${yield* encodeContext(context)}\n\nTask: ${task.spec}`,
        },
        createdBy: "agent",
        creationSource: "server",
      });
      const native = result.projection.runs.find((item) => item.userMessageId === messageId);
      if (native) yield* store.transitionTask(task.id, "running", { activeRunId: native.id });
    }).pipe(Effect.catch((error) => markAttention(run, running, error.message)));
  });

  const scheduleProject = Effect.fn("DagService.scheduleProject")(function* (projectId: ProjectId) {
    for (const run of yield* store.listActiveRuns()) {
      if (run.projectId !== projectId) continue;
      const snapshot = yield* store.getRunSnapshot(run.id);
      const active = yield* store.listProjectActiveTasks(projectId);
      const candidates =
        run.dispatchMode === "auto"
          ? snapshot.tasks
          : snapshot.tasks.filter((task) => task.threadId !== null);
      for (const task of selectDispatchableTasks(run, candidates, active))
        yield* launchTask(snapshot, task);
      yield* settleStatus(run.id);
    }
  });

  const advance = Effect.fn("DagService.advance")(function* (run: C.DagRun) {
    yield* unlock(run.id);
    yield* settleStatus(run.id);
    yield* scheduleProject(run.projectId);
  });

  const planTasks = Effect.fn("DagService.planTasks")(function* (
    run: C.DagRun,
    inputs: readonly C.TaskInput[],
    existing: readonly C.DagTask[],
  ) {
    const stamp = yield* now;
    const tasks = yield* Effect.forEach(inputs, (input) =>
      Effect.map(random.uuidV4(), (uuid) => makeTask(run.id, uuid, input, stamp)),
    );
    const references = new Map<string, C.DagTask>();
    for (const task of [...existing, ...tasks]) {
      references.set(task.id, task);
      references.set(task.key, task);
    }
    const deps: C.DagTaskDep[] = [];
    const gates: C.DagGate[] = [];
    for (const [index, input] of inputs.entries()) {
      const task = tasks[index]!;
      for (const reference of new Set(input.deps)) {
        const upstream = references.get(reference);
        if (!upstream) return yield* conflict(`Unknown dependency ${reference} of ${task.key}.`);
        if (!deps.some((d) => d.taskId === task.id && d.dependsOnTaskId === upstream.id))
          deps.push({ runId: run.id, taskId: task.id, dependsOnTaskId: upstream.id });
      }
      if (task.kind === "agent") continue;
      const targets: C.DagTaskId[] = [];
      for (const reference of new Set(input.gate?.reworkTargets)) {
        const upstream = references.get(reference);
        if (
          upstream?.kind !== "agent" ||
          !deps.some((d) => d.taskId === task.id && d.dependsOnTaskId === upstream.id)
        ) {
          return yield* conflict(
            `Rework target ${reference} must be a direct upstream agent of ${task.key}.`,
          );
        }
        targets.push(upstream.id);
      }
      const gate = makeGate(
        task,
        yield* random.uuidV4(),
        input.gate ?? {},
        input.gate?.reworkTargets === undefined ? null : targets,
      );
      if (gate.owner === "coordinator" && run.coordinatorThreadId === null)
        return yield* conflict("This run has no coordinator for the gate.");
      if (new Set(gate.choices.map(({ id }) => id)).size !== gate.choices.length)
        return yield* conflict("Gate choice IDs must be unique.");
      gates.push(gate);
    }
    return { tasks, deps, gates };
  });

  const createRun = Effect.fn("DagService.createRun")(function* (input: C.CreateRunInput) {
    const parent =
      input.coordinatorThreadId === undefined
        ? null
        : yield* coordinator(input.coordinatorThreadId);
    const projectId = input.projectId ?? parent?.projectId;
    if (!projectId || (parent && parent.projectId !== projectId))
      return yield* conflict(
        "Use the coordinator's project or specify a project without a coordinator.",
      );
    if (Option.isNone(yield* projects.getById(projectId)))
      return yield* new DagNotFound({ id: projectId });
    if (input.dispatchMode === "coordinator" && !parent)
      return yield* conflict("Coordinator dispatch requires a coordinator thread.");
    const stamp = yield* now;
    const run: C.DagRun = {
      id: C.DagRunId.make(`dag_run_${yield* random.uuidV4()}`),
      title: input.title,
      objective: input.objective,
      projectId,
      coordinatorThreadId: parent?.id ?? null,
      dispatchMode: input.dispatchMode ?? "auto",
      maxConcurrency: input.maxConcurrency ?? 3,
      status: "active",
      createdAt: stamp,
      updatedAt: stamp,
      endedAt: null,
    };
    const { tasks, deps, gates } = yield* planTasks(run, input.tasks ?? [], []);
    return yield* locks.withLock(
      projectId,
      Effect.gen(function* () {
        yield* store.createRun(run, tasks, deps, gates);
        yield* advance(run);
        return yield* store.getRunSnapshot(run.id);
      }),
    );
  }, Effect.uninterruptible);

  const assertCoordinator = Effect.fn("DagService.assertCoordinator")(function* (
    run: C.DagRun,
    caller?: ThreadId,
  ) {
    if (caller !== undefined && run.coordinatorThreadId !== caller)
      return yield* conflict("Only the run's coordinator can make that change.");
  });

  const addTasks = Effect.fn("DagService.addTasks")(function* (
    id: C.DagRunId,
    inputs: readonly C.TaskInput[],
    caller?: ThreadId,
  ) {
    return yield* inRun(id, (run) =>
      Effect.gen(function* () {
        yield* assertCoordinator(run, caller);
        const snapshot = yield* store.getRunSnapshot(id);
        const { tasks, deps, gates } = yield* planTasks(run, inputs, snapshot.tasks);
        yield* store.addTasks(id, tasks, deps, gates);
        yield* advance(run);
        return yield* store.getRunSnapshot(id);
      }),
    );
  }, Effect.uninterruptible);

  const withTask = <A, E>(
    id: C.DagTaskId,
    operation: (run: C.DagRun, task: C.DagTask) => Effect.Effect<A, E>,
  ) =>
    store
      .getTask(id)
      .pipe(
        Effect.flatMap(({ runId }) =>
          inRun(runId, (run) =>
            store.getTask(id).pipe(Effect.flatMap((task) => operation(run, task))),
          ),
        ),
      );

  const startTask = Effect.fn("DagService.startTask")(function* (
    id: C.DagTaskId,
    caller?: ThreadId,
  ) {
    return yield* withTask(id, (run, task) =>
      Effect.gen(function* () {
        yield* assertCoordinator(run, caller);
        const snapshot = yield* store.getRunSnapshot(run.id);
        const active = yield* store.listProjectActiveTasks(run.projectId);
        const eligible = selectDispatchableTasks(
          run,
          snapshot.tasks.filter((item) => item.id === id || occupiesSlot(item)),
          active,
        );
        if (run.status === "cancelled" || !eligible.length)
          return yield* conflict(
            "Task is not ready or its concurrency/workspace slot is occupied.",
          );
        yield* launchTask(snapshot, task);
        yield* settleStatus(run.id);
        return yield* store.getTask(id);
      }),
    );
  }, Effect.uninterruptible);

  const retryTask = Effect.fn("DagService.retryTask")(function* (
    id: C.DagTaskId,
    caller?: ThreadId,
  ) {
    return yield* withTask(id, (run, task) =>
      Effect.gen(function* () {
        yield* assertCoordinator(run, caller);
        if (
          run.status === "cancelled" ||
          task.kind !== "agent" ||
          (task.status !== "failed" && task.status !== "needs_attention")
        )
          return yield* conflict("Only failed or attention-needed agent tasks can be retried.");
        yield* store.transitionTask(id, task.status, {
          status: "pending",
          attempt: task.attempt + 1,
          threadId: null,
          activeRunId: null,
          errorDetail: null,
          endedAt: null,
          startedAt: null,
          resultSummary: null,
          artifacts: [],
        });
        yield* advance(run);
        return yield* store.getTask(id);
      }),
    );
  }, Effect.uninterruptible);

  const interrupt = Effect.fn("DagService.interrupt")(function* (run: C.DagRun, task: C.DagTask) {
    if (task.threadId && occupiesSlot(task))
      yield* threads.interruptThread({
        projectId: run.projectId,
        threadId: task.threadId,
        commandId: CommandId.make(`dag:cancel:${task.id}:${task.attempt}`),
        reason: "DAG task cancelled",
      });
  });
  const cancelState = Effect.fn("DagService.cancelState")(function* (task: C.DagTask) {
    yield* store.closeWaits(task.id);
    yield* store.transitionTask(task.id, task.status, { status: "cancelled", endedAt: yield* now });
  });
  const cancelTask = Effect.fn("DagService.cancelTask")(function* (
    id: C.DagTaskId,
    caller?: ThreadId,
  ) {
    return yield* withTask(id, (run, task) =>
      Effect.gen(function* () {
        yield* assertCoordinator(run, caller);
        if (
          task.status === "succeeded" ||
          task.status === "failed" ||
          task.status === "rejected" ||
          task.status === "cancelled"
        )
          return yield* conflict("Task has already settled.");
        yield* interrupt(run, task);
        yield* store.transaction(cancelState(task));
        yield* advance(run);
        return yield* store.getTask(id);
      }),
    );
  }, Effect.uninterruptible);
  const cancelRun = Effect.fn("DagService.cancelRun")(function* (
    id: C.DagRunId,
    caller?: ThreadId,
  ) {
    return yield* inRun(id, (run) =>
      Effect.gen(function* () {
        yield* assertCoordinator(run, caller);
        const { tasks } = yield* store.getRunSnapshot(id);
        const unsettled = tasks.filter(
          ({ status }) =>
            status !== "succeeded" &&
            status !== "failed" &&
            status !== "rejected" &&
            status !== "cancelled",
        );
        for (const task of unsettled) yield* interrupt(run, task);
        yield* store.transaction(
          Effect.gen(function* () {
            for (const task of unsettled) yield* cancelState(task);
            yield* store.setRunStatus(id, "cancelled", yield* now);
          }),
        );
        yield* PubSub.publish(events, { type: "run_changed", runId: id });
        yield* scheduleProject(run.projectId);
        return yield* store.getRunSnapshot(id);
      }),
    );
  }, Effect.uninterruptible);

  const finish = Effect.fn("DagService.finish")(function* (
    run: C.DagRun,
    task: C.DagTask,
    input: typeof C.CompleteInput.Type,
  ) {
    const settled = yield* store.transitionTask(task.id, "running", {
      status: input.outcome,
      resultSummary: input.summary,
      artifacts: input.artifacts ?? [],
      endedAt: yield* now,
    });
    if (input.outcome === "failed")
      yield* notify(run, `DAG task ${task.key} (${task.id}) failed: ${input.summary}`);
    yield* advance(run);
    return settled;
  });
  const completeTask = Effect.fn("DagService.completeTask")(function* (
    id: C.DagTaskId,
    input: typeof C.CompleteInput.Type,
    caller: ThreadId,
  ) {
    return yield* withTask(id, (run, task) =>
      Effect.gen(function* () {
        if (task.threadId !== caller || task.status !== "running")
          return yield* conflict("Only the running worker can complete its task.");
        return yield* finish(run, task, input);
      }),
    );
  }, Effect.uninterruptible);

  const askQuestion = Effect.fn("DagService.ask")(function* (
    id: C.DagTaskId,
    input: typeof C.AskInput.Type,
    caller: ThreadId,
  ) {
    return yield* withTask(id, (run, task) =>
      Effect.gen(function* () {
        if (task.threadId !== caller || task.status !== "running")
          return yield* conflict("Only the running worker can ask for its task.");
        if (input.to === "coordinator" && !run.coordinatorThreadId)
          return yield* conflict("No coordinator is bound; ask the user instead.");
        const question = yield* store.createQuestion({
          id: C.DagQuestionId.make(`dag_q_${yield* random.uuidV4()}`),
          runId: run.id,
          taskId: task.id,
          fromThreadId: caller,
          target: input.to,
          question: input.question,
          choices: input.choices ?? [],
          context: input.context ?? null,
          status: "open",
          answer: null,
          answeredBy: null,
          answeredAt: null,
          createdAt: yield* now,
        });
        yield* settleStatus(run.id);
        if (input.to === "user")
          yield* PubSub.publish(events, {
            type: "needs_you",
            runId: run.id,
            questionId: question.id,
            taskId: task.id,
          });
        else
          yield* notify(
            run,
            `DAG worker ${task.key} asks: ${question.question}\nChoices: ${question.choices.join(", ")}\nUse reply or escalate_question with questionId ${question.id}.`,
          );
        return question;
      }),
    );
  }, Effect.uninterruptible);

  const escalateQuestion = Effect.fn("DagService.escalate")(function* (
    id: C.DagQuestionId,
    caller?: ThreadId,
  ) {
    const { runId } = yield* store.getQuestion(id);
    return yield* inRun(runId, (run) =>
      Effect.gen(function* () {
        yield* assertCoordinator(run, caller);
        const question = yield* store.escalateQuestion(id);
        yield* settleStatus(runId);
        yield* PubSub.publish(events, {
          type: "needs_you",
          runId,
          taskId: question.taskId,
          questionId: id,
        });
        return question;
      }),
    );
  }, Effect.uninterruptible);

  const replyQuestion = Effect.fn("DagService.reply")(function* (
    id: C.DagQuestionId,
    answer: string,
    caller?: ThreadId,
  ) {
    const { runId } = yield* store.getQuestion(id);
    return yield* inRun(runId, (run) =>
      Effect.gen(function* () {
        yield* assertCoordinator(run, caller);
        const target = caller === undefined ? "user" : "coordinator";
        const question = yield* store.replyQuestion(id, answer, target, yield* now);
        const task = yield* store.getTask(question.taskId);
        yield* dispatchToWorker(run, task, `Answer to DAG question ${id}: ${answer}`, "queue").pipe(
          Effect.catch((error) =>
            markAttention(run, task, `Question answered, but delivery failed: ${error.message}`),
          ),
        );
        yield* advance(run);
        return question;
      }),
    );
  }, Effect.uninterruptible);

  const checkReopen = Effect.fn("DagService.checkReopen")(function* (
    run: C.DagRun,
    tasks: readonly C.DagTask[],
  ) {
    const snapshot = yield* store.getRunSnapshot(run.id);
    const active = yield* store.listProjectActiveTasks(run.projectId);
    if (
      run.status === "cancelled" ||
      snapshot.tasks.filter(occupiesSlot).length + tasks.length > run.maxConcurrency ||
      active.filter(isSharedWriter).length + tasks.filter(isSharedWriter).length > 1
    ) {
      return yield* conflict("Reopening would exceed task concurrency or the shared writer limit.");
    }
    if (
      tasks.some(
        (task) =>
          !task.threadId ||
          (task.status !== "succeeded" &&
            task.status !== "failed" &&
            task.status !== "needs_attention"),
      )
    ) {
      return yield* conflict("Only settled tasks with worker threads can be reopened.");
    }
  });
  const reopenPatch = (task: C.DagTask, stamp: string) => ({
    status: "running" as const,
    attempt: task.attempt + 1,
    startedAt: stamp,
    endedAt: null,
    activeRunId: null,
    errorDetail: null,
    resultSummary: null,
    artifacts: [],
  });

  const sendToTask = Effect.fn("DagService.sendToTask")(function* (
    id: C.DagTaskId,
    input: typeof C.SendInput.Type,
    caller?: ThreadId,
  ) {
    return yield* withTask(id, (run, task) =>
      Effect.gen(function* () {
        yield* assertCoordinator(run, caller);
        if (input.reopen) yield* checkReopen(run, [task]);
        else if (task.status !== "running")
          return yield* conflict(
            "Only running tasks can receive messages; use reopen for a settled task.",
          );
        const receiving = input.reopen
          ? yield* store.transitionTask(id, task.status, reopenPatch(task, yield* now))
          : task;
        const delivery = dispatchToWorker(
          run,
          receiving,
          input.message,
          input.mode ?? (input.reopen ? "queue" : "auto"),
        );
        if (input.reopen) {
          yield* delivery.pipe(
            Effect.catch((error) =>
              markAttention(run, receiving, `Message delivery failed: ${error.message}`),
            ),
          );
        } else {
          yield* delivery;
        }
        yield* advance(run);
        return yield* store.getTask(id);
      }),
    );
  }, Effect.uninterruptible);

  const openGate = Effect.fn("DagService.openGate")(function* (
    id: C.DagRunId,
    input: typeof C.OpenGateInput.Type,
    caller?: ThreadId,
  ) {
    return yield* inRun(id, (run) =>
      Effect.gen(function* () {
        if (run.status === "cancelled") return yield* conflict("Run was cancelled.");
        if (input.taskId === undefined) {
          yield* assertCoordinator(run, caller);
          const stamp = yield* now;
          const uuid = yield* random.uuidV4();
          const task = makeTask(
            id,
            uuid,
            {
              key: `gate-${uuid}`,
              kind: "gate",
              title: input.title,
              spec: input.prompt,
            },
            stamp,
          );
          const gate = makeGate(task, yield* random.uuidV4(), input, null);
          if (input.reworkTargets?.length)
            return yield* conflict("A standalone dynamic gate has no upstream rework targets.");
          if (gate.owner === "coordinator" && !run.coordinatorThreadId)
            return yield* conflict("This run has no coordinator for the gate.");
          if (new Set(gate.choices.map(({ id }) => id)).size !== gate.choices.length)
            return yield* conflict("Gate choice IDs must be unique.");
          yield* store.addTasks(id, [task], [], [gate]);
          yield* advance(run);
          return yield* store.getGate(gate.id);
        }
        const task = yield* store.getTask(input.taskId);
        if (
          task.runId !== id ||
          task.status !== "running" ||
          (caller && caller !== task.threadId && caller !== run.coordinatorThreadId)
        )
          return yield* conflict(
            "Only the running worker or coordinator can open a gate on its task.",
          );
        if (input.reworkTargets?.length)
          return yield* conflict("An in-task gate resumes its own worker on rework.");
        const stamp = yield* now;
        const gate: C.DagGate = {
          ...makeGate(
            { ...task, title: input.title, spec: input.prompt, createdAt: stamp },
            yield* random.uuidV4(),
            input,
            null,
          ),
          status: "open",
          openedAt: stamp,
        };
        if (gate.owner === "coordinator" && !run.coordinatorThreadId)
          return yield* conflict("This run has no coordinator for the gate.");
        if (new Set(gate.choices.map(({ id }) => id)).size !== gate.choices.length)
          return yield* conflict("Gate choice IDs must be unique.");
        yield* store.transaction(
          Effect.gen(function* () {
            yield* store.transitionTask(task.id, "running", { status: "waiting_gate" });
            yield* store.createGate(gate);
          }),
        );
        yield* announceGate(run, gate);
        yield* settleStatus(id);
        return gate;
      }),
    );
  }, Effect.uninterruptible);

  const decideGate = Effect.fn("DagService.decideGate")(function* (
    id: C.DagGateId,
    input: typeof C.DecideInput.Type,
    caller?: ThreadId,
  ) {
    const { runId } = yield* store.getGate(id);
    return yield* inRun(runId, (run) =>
      Effect.gen(function* () {
        yield* assertCoordinator(run, caller);
        const gate = yield* store.getGate(id);
        const actor = caller === undefined ? "user" : "coordinator";
        const choice = gate.choices.find(({ id }) => id === input.choice);
        if (gate.status !== "open" || gate.owner !== actor || !choice)
          return yield* conflict("Gate is not open for this decision maker or choice.");
        if (choice.requireReason && !input.reason?.trim())
          return yield* conflict("This choice requires a reason.");
        const task = yield* store.getTask(gate.taskId);
        const stamp = yield* now;
        const decided: Partial<C.DagGate> = {
          status: "decided" as const,
          decisionChoice: choice.id,
          decisionReason: input.reason ?? null,
          decidedBy: actor,
          decidedAt: stamp,
        };
        if (choice.action === "rework" && task.kind === "gate") {
          const snapshot = yield* store.getRunSnapshot(runId);
          const targets = new Set(
            gate.reworkTargetTaskIds ??
              snapshot.deps
                .filter((edge) => edge.taskId === task.id)
                .map((edge) => edge.dependsOnTaskId),
          );
          const rework = snapshot.tasks.filter(
            (candidate) => candidate.kind === "agent" && targets.has(candidate.id),
          );
          if (!rework.length || rework.length !== targets.size)
            return yield* conflict("Gate has no eligible upstream rework targets.");
          if (rework.some((target) => !target.threadId || target.status !== "succeeded")) {
            return yield* conflict("Rework targets must be succeeded agents with worker threads.");
          }
          yield* store.transaction(
            Effect.gen(function* () {
              yield* store.transitionGate(id, "open", {
                ...decided,
                status: "pending",
                openedAt: null,
              });
              yield* store.transitionTask(task.id, "waiting_gate", { status: "pending" });
              for (const target of rework)
                yield* store.transitionTask(target.id, target.status, {
                  ...reopenPatch(target, stamp),
                  status: "pending",
                  startedAt: null,
                });
            }),
          );
        } else if (task.kind === "agent" && choice.action !== "reject") {
          const running = yield* store.transaction(
            Effect.gen(function* () {
              yield* store.transitionGate(id, "open", decided);
              return yield* store.transitionTask(task.id, "waiting_gate", {
                status: "running",
                activeRunId: null,
                attempt: task.attempt + (choice.action === "rework" ? 1 : 0),
              });
            }),
          );
          yield* dispatchToWorker(
            run,
            running,
            `DAG gate ${gate.title}: ${choice.label}. ${input.reason ?? ""}`,
            "queue",
          ).pipe(
            Effect.catch((error) =>
              markAttention(run, running, `Gate decision delivery failed: ${error.message}`),
            ),
          );
        } else {
          if (choice.action === "reject") yield* interrupt(run, task);
          yield* store.transaction(
            Effect.gen(function* () {
              yield* store.transitionGate(id, "open", decided);
              yield* store.transitionTask(task.id, "waiting_gate", {
                status: choice.action === "reject" ? "rejected" : "succeeded",
                resultSummary: input.reason ?? choice.label,
                endedAt: stamp,
              });
            }),
          );
          if (choice.action === "reject")
            yield* notify(run, `DAG gate ${gate.title} rejected: ${input.reason ?? choice.label}`);
        }
        yield* advance(run);
        return yield* store.getGate(id);
      }),
    );
  }, Effect.uninterruptible);

  const reconcile = Effect.fn("DagService.reconcile")(function* (
    taskId: C.DagTaskId,
    native?: OrchestrationV2Run,
  ) {
    yield* withTask(taskId, (run, task) =>
      Effect.gen(function* () {
        if (task.status !== "running" || !task.threadId) return;
        if (native && native.id !== task.activeRunId) return;
        const records = yield* projections.getThreadRecords(task.threadId, ["runs", "turnItems"]);
        const settled =
          native ??
          (task.activeRunId === null
            ? records.runs.at(-1)
            : records.runs.find(({ id }) => id === task.activeRunId));
        if (!settled) {
          yield* markAttention(run, task, "No native worker run was found after restart.");
        } else if (!Threads.isTerminalRunStatus(settled.status)) return;
        else if (settled.status === "completed" && task.completionPolicy === "turn_end") {
          const summary = records.turnItems
            .filter((item) => item.runId === settled.id && item.type === "assistant_message")
            .flatMap((item) => (item.type === "assistant_message" ? [item.text] : []))
            .join("\n")
            .trim();
          yield* finish(run, task, {
            outcome: "succeeded",
            summary: summary || "Worker turn completed.",
          });
          return;
        } else {
          yield* markAttention(
            run,
            task,
            `Worker turn ${settled.status} without task_done.`,
            settled.status === "failed" ? "failed" : "needs_attention",
          );
        }
        yield* advance(run);
      }),
    );
  });

  const recover = Effect.fn("DagService.recover")(function* () {
    for (const task of yield* store.listRecoverableTasks()) yield* reconcile(task.id);
    for (const run of yield* store.listActiveRuns()) yield* inRun(run.id, advance);
  });
  const handleRun = Effect.fn("DagService.handleRun")(function* (native: OrchestrationV2Run) {
    if (!Threads.isTerminalRunStatus(native.status)) return;
    const task = yield* store.findThreadTask(native.threadId);
    if (task) yield* reconcile(task.id, native);
  });

  return {
    createRun,
    addTasks,
    startTask,
    retryTask,
    cancelTask,
    cancelRun,
    completeTask,
    askQuestion,
    escalateQuestion,
    replyQuestion,
    sendToTask,
    openGate,
    decideGate,
    recover,
    handleRun,
    getRunSnapshot: store.getRunSnapshot,
    listRuns: store.listRuns,
    listInbox: store.listInbox,
    streamEvents: Stream.fromPubSub(events),
  };
});

export class DagService extends Context.Service<DagService, Effect.Success<typeof make>>()(
  "t3/dag/DagService",
) {}
export const layer = Layer.effect(DagService, make);
