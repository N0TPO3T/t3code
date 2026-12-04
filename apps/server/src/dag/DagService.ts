import {
  CommandId,
  MessageId,
  ThreadId,
  type ProjectId,
  type RunId,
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
import {
  DagConflict,
  DagNotFound,
  DagStore,
  makeOutbox,
  type DagOutboxEntry,
} from "@t3tools/dag-orchestration/store";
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
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as Projects from "../project/ProjectService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";

const now = DateTime.now.pipe(Effect.map(DateTime.formatIso));
const encodeContext = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));
const nativeCancellationRequired = (run: C.DagRun, task: C.DagTask) =>
  run.status === "cancelled" || task.status === "cancelled" || task.status === "rejected";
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
  const threadCommands = yield* ThreadCommandExecutor.ThreadCommandExecutor;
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

  const queueNotice = Effect.fn("DagService.queueNotice")(function* (
    run: C.DagRun,
    text: string,
    related?: Partial<Pick<DagOutboxEntry, "taskId" | "questionId" | "gateId">>,
    key?: string,
  ) {
    if (!run.coordinatorThreadId || run.status === "cancelled") return;
    return yield* store.putOutbox(
      makeOutbox(key ?? `notice:${yield* random.uuidV4()}`, {
        kind: "coordinator_notice",
        runId: run.id,
        taskId: related?.taskId ?? null,
        questionId: related?.questionId ?? null,
        gateId: related?.gateId ?? null,
        targetThreadId: run.coordinatorThreadId,
        text,
        sendMode: "queue_after_active",
        createdAt: yield* now,
      }),
    );
  });

  const deliverCoordinatorOutbox = Effect.fn("DagService.deliverCoordinatorOutbox")(function* (
    run: C.DagRun,
    entry: DagOutboxEntry,
  ) {
    if (run.status === "cancelled") {
      yield* store.updateOutbox(entry.id, "cancelled", yield* now);
      return;
    }
    if (entry.questionId) {
      const question = yield* store.getQuestion(entry.questionId);
      if (question.status !== "open" || question.target !== "coordinator") {
        yield* store.updateOutbox(entry.id, "cancelled", yield* now);
        return;
      }
    }
    if (entry.gateId) {
      const gate = yield* store.getGate(entry.gateId);
      if (gate.status !== "open" || gate.owner !== "coordinator") {
        yield* store.updateOutbox(entry.id, "cancelled", yield* now);
        return;
      }
    }
    const legacy = entry.id.startsWith("outbox:notice:") && !entry.questionId && !entry.gateId;
    const expectedAttemptStatus = entry.id.startsWith("outbox:task_attention:")
      ? "needs_attention"
      : entry.id.startsWith("outbox:task_failed:")
        ? "failed"
        : undefined;
    const gateRejected = entry.id.startsWith("outbox:gate_rejected:");
    if (entry.taskId !== null && (expectedAttemptStatus || gateRejected || legacy)) {
      const task = yield* store.getTask(entry.taskId);
      let applicable: boolean;
      if (expectedAttemptStatus) {
        const attempt = Number(entry.id.slice(entry.id.lastIndexOf(":") + 1));
        applicable = task.status === expectedAttemptStatus && task.attempt === attempt;
      } else if (gateRejected) {
        applicable = task.status === "rejected";
      } else {
        const taskPrefix = `DAG task ${task.key} (${task.id})`;
        const needsAttention = task.status === "needs_attention" || task.status === "failed";
        const statusMatches = entry.text.startsWith(`DAG gate ${task.title} rejected: `)
          ? task.status === "rejected"
          : entry.text.startsWith(`${taskPrefix} failed: `)
            ? task.status === "failed"
            : entry.text.startsWith(`${taskPrefix}: `)
              ? needsAttention
              : needsAttention || task.status === "rejected";
        applicable =
          statusMatches && (task.startedAt === null || entry.createdAt >= task.startedAt);
      }
      if (!applicable) {
        yield* store.updateOutbox(entry.id, "cancelled", yield* now);
        return;
      }
    }
    if (
      entry.id.startsWith("outbox:ready_notice:") ||
      (legacy && entry.taskId === null && entry.text.startsWith(`DAG ${run.id} has ready tasks: `))
    ) {
      const snapshot = yield* store.getRunSnapshot(run.id);
      if (
        snapshot.run.status === "completed" ||
        snapshot.run.status === "failed" ||
        !snapshot.tasks.some((task) => task.status === "ready" && task.threadId === null)
      ) {
        yield* store.updateOutbox(entry.id, "cancelled", yield* now);
        return;
      }
    }
    const delivery = yield* Effect.gen(function* () {
      const { runs } = yield* projections.getThreadRecords(entry.targetThreadId, ["runs"]);
      if (runs.some((native) => native.userMessageId === entry.messageId)) return;
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(entry.commandId),
        messageId: entry.messageId,
        threadId: entry.targetThreadId,
        text: entry.text,
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      });
    }).pipe(Effect.result);
    if (delivery._tag === "Success") {
      yield* store.updateOutbox(entry.id, "delivered", yield* now);
    } else {
      const cause = delivery.failure;
      yield* store.updateOutbox(
        entry.id,
        "pending",
        yield* now,
        cause.message.trim() || "Coordinator wake failed.",
      );
      yield* PubSub.publish(events, {
        type: "needs_attention",
        runId: run.id,
        ...(entry.taskId ? { taskId: entry.taskId } : {}),
        ...(entry.questionId ? { questionId: entry.questionId } : {}),
        ...(entry.gateId ? { gateId: entry.gateId } : {}),
      });
      yield* Effect.logWarning("DAG coordinator wake failed", { runId: run.id, cause });
    }
  });

  const deliverNotices = Effect.fn("DagService.deliverNotices")(function* (run: C.DagRun) {
    for (const entry of yield* store.listPendingOutbox("coordinator_notice", run.id))
      yield* deliverCoordinatorOutbox(run, entry);
  });

  const settleStatus = Effect.fn("DagService.settleStatus")(function* (runId: C.DagRunId) {
    const snapshot = yield* store.getRunSnapshot(runId);
    const status = computeRunStatus(snapshot);
    if (status !== snapshot.run.status) {
      yield* store.transaction(
        Effect.gen(function* () {
          yield* store.setRunStatus(runId, status, yield* now);
          if (status === "completed" || status === "failed") {
            const succeeded = snapshot.tasks.filter((task) => task.status === "succeeded").length;
            yield* queueNotice(
              snapshot.run,
              `DAG ${runId} ${status}: ${succeeded}/${snapshot.tasks.length} tasks succeeded. Inspect run_show for details.`,
            );
          }
        }),
      );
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
    }
  });

  const queueGateNotice = Effect.fn("DagService.queueGateNotice")(function* (
    run: C.DagRun,
    gate: C.DagGate,
  ) {
    if (gate.owner !== "coordinator") return;
    const suffix = gate.decidedAt === null ? "" : `:${yield* random.uuidV4()}`;
    yield* queueNotice(
      run,
      `DAG ${run.id} requires a decision: ${gate.title}\n${gate.prompt}\nUse gate_decide with gateId ${gate.id} and choice (${gate.choices.map(({ id }) => id).join(", ")}).`,
      { taskId: gate.taskId, gateId: gate.id },
      `gate_notice:${gate.id}${suffix}`,
    );
  });

  const unlock = Effect.fn("DagService.unlock")(function* (runId: C.DagRunId) {
    const { run, opened } = yield* store.transaction(
      Effect.gen(function* () {
        const { run, tasks, deps, gates } = yield* store.getRunSnapshot(runId);
        const ready: C.DagTask[] = [];
        const opened: C.DagGate[] = [];
        if (run.status === "cancelled") return { run, ready, opened };
        for (const task of findUnlockableTasks(tasks, deps)) {
          const gate = gates.find((gate) => gate.taskId === task.id && gate.status === "pending");
          if (gate) {
            yield* store.transitionTask(task.id, "pending", { status: "waiting_gate" });
            const open = yield* store.transitionGate(gate.id, "pending", {
              status: "open",
              openedAt: yield* now,
            });
            yield* queueGateNotice(run, open);
            opened.push(open);
          } else {
            ready.push(yield* store.transitionTask(task.id, "pending", { status: "ready" }));
          }
        }
        if (ready.some((task) => task.threadId === null) && run.dispatchMode === "coordinator") {
          yield* queueNotice(
            run,
            `DAG ${runId} has ready tasks: ${ready
              .filter((task) => task.threadId === null)
              .map(({ key, id }) => `${key} (${id})`)
              .join(", ")}. Use task_start.`,
            undefined,
            `ready_notice:${run.id}:${yield* random.uuidV4()}`,
          );
        }
        return { run, ready, opened };
      }),
    );
    for (const gate of opened) yield* announceGate(run, gate);
  });

  const markAttention = Effect.fn("DagService.markAttention")(function* (
    run: C.DagRun,
    task: C.DagTask,
    detail: string,
    status: "needs_attention" | "failed" = "needs_attention",
  ) {
    yield* store.transaction(
      Effect.gen(function* () {
        yield* store.transitionTask(task.id, task.status, {
          status,
          errorDetail: detail,
          endedAt: yield* now,
        });
        yield* queueNotice(
          run,
          `DAG task ${task.key} (${task.id}): ${detail} Inspect its thread or use task_retry.`,
          { taskId: task.id },
          `${status === "needs_attention" ? "task_attention" : "task_failed"}:${task.id}:${task.attempt}`,
        );
      }),
    );
    yield* PubSub.publish(events, { type: "needs_attention", runId: run.id, taskId: task.id });
  });

  const nativeRuns = Effect.fn("DagService.nativeRuns")(function* (threadId: ThreadId) {
    const records = yield* projections.getThreadRecords(threadId, ["runs"]).pipe(
      Effect.catchTags({
        ProjectionStoreThreadNotFoundError: () => Effect.succeed({ runs: [] }),
      }),
    );
    return records.runs;
  });

  const releaseSettledHolds = Effect.fn("DagService.releaseSettledHolds")(function* (
    threadId: ThreadId,
  ) {
    const holds = yield* store.findWriterHoldsByThread(threadId);
    if (!holds.length) return;
    const runs = yield* nativeRuns(threadId);
    for (const hold of holds) {
      const active = runs.find(
        (native) =>
          !Threads.isTerminalRunStatus(native.status) &&
          (hold.nativeRunId === null || native.id === hold.nativeRunId),
      );
      if (!active) yield* store.removeWriterHold(hold.id);
      else if (hold.nativeRunId === null)
        yield* store.putWriterHold({ ...hold, nativeRunId: active.id });
    }
  });

  const recordCompletion = Effect.fn("DagService.recordCompletion")(function* (
    run: C.DagRun,
    task: C.DagTask,
    input: typeof C.CompleteInput.Type,
  ) {
    return yield* store.transaction(
      Effect.gen(function* () {
        const finished = yield* store.transitionTask(task.id, "running", {
          status: input.outcome,
          resultSummary: input.summary,
          artifacts: input.artifacts ?? [],
          endedAt: yield* now,
        });
        if (input.outcome === "failed") {
          yield* queueNotice(
            run,
            `DAG task ${task.key} (${task.id}) failed: ${input.summary}`,
            { taskId: task.id },
            `task_failed:${task.id}:${task.attempt}`,
          );
        }
        return finished;
      }),
    );
  });

  const settleNative = Effect.fn("DagService.settleNative")(function* (
    run: C.DagRun,
    task: C.DagTask,
    native: OrchestrationV2Run,
  ) {
    if (native.status === "completed" && task.completionPolicy === "turn_end") {
      const { turnItems } = yield* projections.getThreadRecords(native.threadId, ["turnItems"]);
      const summary = turnItems
        .flatMap((item) =>
          item.runId === native.id && item.type === "assistant_message" ? [item.text] : [],
        )
        .join("\n")
        .trim();
      yield* recordCompletion(run, task, {
        outcome: "succeeded",
        summary: summary || "Worker turn completed.",
      });
    } else {
      yield* markAttention(
        run,
        task,
        `Worker turn ${native.status} without task_done.`,
        native.status === "failed" ? "failed" : "needs_attention",
      );
    }
  });

  const reserveWriter = Effect.fn("DagService.reserveWriter")(function* (
    run: C.DagRun,
    task: C.DagTask,
    threadId: ThreadId,
    messageId: MessageId,
  ) {
    if (isSharedWriter(task))
      yield* store.putWriterHold({
        id: messageId,
        projectId: run.projectId,
        runId: run.id,
        taskId: task.id,
        threadId,
        nativeRunId: null,
        createdAt: yield* now,
      });
  });

  const bindNative = Effect.fn("DagService.bindNative")(function* (
    run: C.DagRun,
    task: C.DagTask,
    messageId: MessageId,
    native: OrchestrationV2Run,
    entry?: DagOutboxEntry,
  ) {
    const terminal = Threads.isTerminalRunStatus(native.status);
    yield* store.transaction(
      Effect.gen(function* () {
        if (isSharedWriter(task)) {
          if (terminal) yield* store.removeWriterHold(messageId);
          else
            yield* store.putWriterHold({
              id: messageId,
              projectId: run.projectId,
              runId: run.id,
              taskId: task.id,
              threadId: native.threadId,
              nativeRunId: native.id,
              createdAt: yield* now,
            });
        }
        yield* store.transitionTask(task.id, task.status, {
          activeRunId: terminal ? null : native.id,
        });
        if (entry) yield* store.updateOutbox(entry.id, "delivered", yield* now);
        if (terminal) yield* settleNative(run, task, native);
      }),
    );
  });

  const queueWorker = Effect.fn("DagService.queueWorker")(function* (
    task: C.DagTask,
    key: string,
    text: string,
    sendMode: Threads.ThreadManagementSendMode,
    gateId: C.DagGateId | null = null,
  ) {
    if (!task.threadId) return yield* conflict("Task has no worker thread.");
    return yield* store.putOutbox(
      makeOutbox(key, {
        kind: "worker_message",
        runId: task.runId,
        taskId: task.id,
        targetThreadId: task.threadId,
        questionId: null,
        gateId,
        text,
        sendMode,
        createdAt: yield* now,
      }),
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
    ids: { commandId: string; messageId: MessageId },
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
    const threadId = task.threadId;
    yield* reserveWriter(run, task, threadId, ids.messageId);
    const sent = yield* threads
      .sendToThread({
        projectId: run.projectId,
        threadId,
        commandId: CommandId.make(ids.commandId),
        messageId: ids.messageId,
        text: message,
        mode,
        attachments: [],
        createdBy: "agent",
        creationSource: "server",
      })
      .pipe(
        Effect.catch((error) =>
          Effect.gen(function* () {
            const existing = (yield* nativeRuns(threadId)).find(
              (item) => item.userMessageId === ids.messageId,
            );
            if (existing) return { run: existing };
            if (isSharedWriter(task)) yield* store.removeWriterHold(ids.messageId);
            return yield* error;
          }),
        ),
      );
    return sent.run;
  });

  const deliverWorkerOutbox = Effect.fn("DagService.deliverWorkerOutbox")(function* (
    run: C.DagRun,
    entry: DagOutboxEntry,
  ) {
    if (!entry.taskId || run.status === "cancelled") {
      yield* store.updateOutbox(entry.id, "cancelled", yield* now);
      return;
    }
    const task = yield* store.getTask(entry.taskId);
    if (task.status !== "running" || task.threadId !== entry.targetThreadId) {
      yield* store.updateOutbox(entry.id, "cancelled", yield* now);
      return;
    }
    const delivery = yield* Effect.gen(function* () {
      const existing = (yield* nativeRuns(entry.targetThreadId)).find(
        (native) => native.userMessageId === entry.messageId,
      );
      if (existing) return existing;
      if (entry.sendMode === "queue_after_active")
        return yield* conflict("Invalid worker delivery mode.");
      return yield* dispatchToWorker(run, task, entry.text, entry.sendMode, entry);
    }).pipe(Effect.result);
    if (delivery._tag === "Success") {
      yield* bindNative(run, task, entry.messageId, delivery.success, entry);
    } else {
      const reason = delivery.failure.message;
      yield* store.transaction(
        Effect.gen(function* () {
          yield* store.updateOutbox(entry.id, "failed", yield* now, reason);
          yield* markAttention(run, task, `Worker message delivery failed: ${reason}`);
        }),
      );
    }
  });

  const deliverWorkerMessages = Effect.fn("DagService.deliverWorkerMessages")(function* (
    run: C.DagRun,
  ) {
    for (const entry of yield* store.listPendingOutbox("worker_message", run.id))
      yield* deliverWorkerOutbox(run, entry);
  });

  const launchTask = Effect.fn("DagService.launchTask")(function* (
    snapshot: C.DagRunSnapshot,
    task: C.DagTask,
  ) {
    const { run, tasks, deps } = snapshot;
    const threadId = task.threadId ?? ThreadId.make(`dag_worker_${yield* random.uuidV4()}`);
    const stamp = yield* now;
    const start = {
      status: "running" as const,
      threadId,
      activeRunId: null,
      startedAt: stamp,
      endedAt: null,
    };
    if (task.threadId) {
      const gate = snapshot.gates.find(
        (candidate) =>
          candidate.status === "pending" &&
          candidate.decisionChoice !== null &&
          (candidate.reworkTargetTaskIds?.includes(task.id) ??
            deps.some((dep) => dep.taskId === candidate.taskId && dep.dependsOnTaskId === task.id)),
      );
      yield* store.transaction(
        Effect.gen(function* () {
          const running = yield* store.transitionTask(task.id, "ready", start);
          if (gate) {
            yield* queueWorker(
              running,
              `rework:${task.id}:${task.attempt}`,
              `DAG gate ${gate.title} requested rework: ${gate.decisionReason ?? gate.decisionChoice}`,
              "queue",
              gate.id,
            );
          } else {
            yield* markAttention(run, running, "The worker's rework gate is no longer pending.");
          }
        }),
      );
      yield* deliverWorkerMessages(run);
      return;
    }
    const running = yield* store.transitionTask(task.id, "ready", start);
    yield* Effect.gen(function* () {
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
      yield* reserveWriter(run, running, threadId, messageId);
      const result = yield* launch
        .launch({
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
            ...(run.coordinatorThreadId === null
              ? {}
              : { senderThreadId: run.coordinatorThreadId }),
            text: `DAG runId: ${run.id}; taskId: ${task.id}.\n${task.workspaceAccess === "read" ? "Do not modify workspace files.\n" : ""}Use t3_dag action ask with taskId, to and question when blocked; then end the turn and wait for a reply. Use task_done with taskId, outcome and summary (plus artifacts if useful) when done.${task.completionPolicy === "turn_end" ? " A completed turn also settles this task." : " Explicit task_done is required."}\n\nRun objective: ${run.objective}\nUpstream results: ${yield* encodeContext(context)}\n\nTask: ${task.spec}`,
          },
          createdBy: "agent",
          creationSource: "server",
        })
        .pipe(
          Effect.catch((error) =>
            Effect.gen(function* () {
              const runs = yield* nativeRuns(threadId);
              if (runs.some((item) => item.userMessageId === messageId))
                return { projection: { runs } };
              if (isSharedWriter(task)) yield* store.removeWriterHold(messageId);
              return yield* error;
            }),
          ),
        );
      const native =
        result.projection.runs.find((item) => item.userMessageId === messageId) ??
        (yield* nativeRuns(threadId)).find((item) => item.userMessageId === messageId);
      if (!native) {
        if (isSharedWriter(task)) yield* store.removeWriterHold(messageId);
        return yield* conflict("Launch did not create a worker turn.");
      }
      yield* bindNative(run, running, messageId, native);
    }).pipe(Effect.catch((error) => markAttention(run, running, error.message)));
  });

  const scheduleProject = Effect.fn("DagService.scheduleProject")(function* (projectId: ProjectId) {
    for (const run of yield* store.listActiveRuns()) {
      if (run.projectId !== projectId) continue;
      while (true) {
        const snapshot = yield* store.getRunSnapshot(run.id);
        const active = yield* store.listProjectActiveTasks(projectId);
        const candidates =
          run.dispatchMode === "auto"
            ? snapshot.tasks
            : snapshot.tasks.filter((task) => task.threadId !== null || occupiesSlot(task));
        const hold = yield* store.projectHasWriterHold(projectId);
        const selected = selectDispatchableTasks(run, candidates, active, hold);
        if (!selected.length) break;
        for (const task of selected) yield* launchTask(snapshot, task);
        yield* unlock(run.id);
      }
      yield* settleStatus(run.id);
      yield* deliverNotices(run);
    }
  });

  const advance = Effect.fn("DagService.advance")(function* (run: C.DagRun) {
    yield* deliverWorkerMessages(run);
    yield* unlock(run.id);
    yield* settleStatus(run.id);
    const current = yield* store.getRun(run.id);
    if (current.status === "completed" || current.status === "failed") yield* deliverNotices(run);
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
        const persist = store.createRun(run, tasks, deps, gates);
        // Cleanup reads the DAG store under the executor's exclusive barrier.
        // Publish the binding under the shared lock, but release it before launching work.
        yield* parent === null
          ? persist
          : threadCommands.withLock(
              parent.id,
              coordinator(parent.id).pipe(Effect.andThen(persist)),
            );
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
          yield* store.projectHasWriterHold(run.projectId),
        );
        if (run.status === "cancelled" || !eligible.length)
          return yield* conflict(
            "Task is not ready or its concurrency/workspace slot is occupied.",
          );
        yield* launchTask(snapshot, task);
        yield* advance(run);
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
        yield* store.transaction(
          Effect.gen(function* () {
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
            yield* store.cancelTaskNotices(task.id);
          }),
        );
        yield* advance(run);
        return yield* store.getTask(id);
      }),
    );
  }, Effect.uninterruptible);

  const interrupt = Effect.fn("DagService.interrupt")(function* (run: C.DagRun, task: C.DagTask) {
    const { threadId } = task;
    if (!threadId) return;
    const holds = yield* store.findWriterHoldsByThread(threadId);
    const requestInterrupt = (runId?: RunId) =>
      threads
        .interruptThread({
          projectId: run.projectId,
          threadId,
          ...(runId === undefined ? {} : { runId }),
          commandId: CommandId.make(
            `dag:cancel:${task.id}:${task.attempt}${runId === undefined ? "" : `:${runId}`}`,
          ),
          reason: "DAG task cancelled",
        })
        .pipe(
          Effect.asVoid,
          Effect.catchTags({
            OrchestratorDispatchError: Effect.fn("DagService.checkQueueCancellation")(
              function* (error) {
                if (
                  error.commandType !== "queued-run.cancel" ||
                  (yield* nativeRuns(threadId)).some(
                    (native) => native.id === runId && native.status === "queued",
                  )
                )
                  return yield* error;
              },
            ),
            ThreadManagementThreadNotInterruptibleError: () => Effect.void,
            ThreadManagementThreadNotFoundError: () => Effect.void,
            ThreadManagementRunNotFoundError: () => Effect.void,
          }),
        );
    const runs = yield* nativeRuns(threadId);
    const queued = runs.filter((native) => native.status === "queued");
    for (const native of queued) yield* requestInterrupt(native.id);
    const active = (queued.length ? yield* nativeRuns(threadId) : runs).filter(
      (native) => !Threads.isTerminalRunStatus(native.status) && native.status !== "queued",
    );
    for (const native of active) yield* requestInterrupt(native.id);
    if (!queued.length && !active.length && (occupiesSlot(task) || holds.length))
      yield* requestInterrupt();
    for (const native of yield* nativeRuns(threadId))
      if (native.status === "queued") yield* requestInterrupt(native.id);
    yield* releaseSettledHolds(threadId);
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
        yield* store.transaction(cancelState(task));
        yield* interrupt(run, task);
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
        yield* store.transaction(
          Effect.gen(function* () {
            for (const task of unsettled) yield* cancelState(task);
            yield* store.setRunStatus(id, "cancelled", yield* now);
            yield* store.cancelRunOutbox(id);
          }),
        );
        for (const task of tasks) yield* interrupt(run, task);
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
    if (task.threadId) yield* releaseSettledHolds(task.threadId);
    const settled = yield* recordCompletion(run, task, input);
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
        const question: C.DagQuestion = {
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
        };
        yield* store.transaction(
          Effect.gen(function* () {
            yield* store.createQuestion(question);
            if (input.to === "coordinator")
              yield* queueNotice(
                run,
                `DAG worker ${task.key} asks: ${question.question}\nChoices: ${question.choices.join(", ")}\nUse reply or escalate_question with questionId ${question.id}.`,
                { taskId: task.id, questionId: question.id },
                `q_notice:${question.id}`,
              );
          }),
        );
        yield* settleStatus(run.id);
        if (input.to === "user")
          yield* PubSub.publish(events, {
            type: "needs_you",
            runId: run.id,
            questionId: question.id,
            taskId: task.id,
          });
        else yield* deliverNotices(run);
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
      (tasks.some(isSharedWriter) &&
        (active.some(isSharedWriter) || (yield* store.projectHasWriterHold(run.projectId))))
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
        if (input.reopen) {
          yield* store.transaction(
            Effect.gen(function* () {
              const receiving = yield* store.transitionTask(
                id,
                task.status,
                reopenPatch(task, yield* now),
              );
              yield* store.cancelTaskNotices(task.id);
              yield* queueWorker(
                receiving,
                `reopen:${task.id}:${receiving.attempt}`,
                input.message,
                input.mode ?? "queue",
              );
            }),
          );
        } else {
          const commandId = `dag:${yield* random.uuidV4()}`;
          const messageId = MessageId.make(commandId);
          const native = yield* dispatchToWorker(run, task, input.message, input.mode ?? "auto", {
            commandId,
            messageId,
          });
          yield* bindNative(run, task, messageId, native);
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
            yield* queueGateNotice(run, gate);
          }),
        );
        yield* announceGate(run, gate);
        yield* settleStatus(id);
        yield* deliverNotices(run);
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
              for (const target of rework) {
                yield* store.transitionTask(target.id, target.status, {
                  ...reopenPatch(target, stamp),
                  status: "pending",
                  startedAt: null,
                });
                yield* store.cancelTaskNotices(target.id);
              }
            }),
          );
        } else if (task.kind === "agent" && choice.action !== "reject") {
          yield* store.transaction(
            Effect.gen(function* () {
              yield* store.transitionGate(id, "open", decided);
              const running = yield* store.transitionTask(task.id, "waiting_gate", {
                status: "running",
                activeRunId: null,
                attempt: task.attempt + (choice.action === "rework" ? 1 : 0),
              });
              if (choice.action === "rework") yield* store.cancelTaskNotices(task.id);
              yield* queueWorker(
                running,
                `gate:${id}`,
                `DAG gate ${gate.title}: ${choice.label}. ${input.reason ?? ""}`,
                "queue",
                id,
              );
            }),
          );
        } else {
          yield* store.transaction(
            Effect.gen(function* () {
              yield* store.transitionGate(id, "open", decided);
              yield* store.transitionTask(task.id, "waiting_gate", {
                status: choice.action === "reject" ? "rejected" : "succeeded",
                resultSummary: input.reason ?? choice.label,
                endedAt: stamp,
              });
              if (choice.action === "reject") {
                yield* store.closeWaits(task.id);
                yield* queueNotice(
                  run,
                  `DAG gate ${gate.title} rejected: ${input.reason ?? choice.label}`,
                  { taskId: task.id },
                  `gate_rejected:${gate.id}`,
                );
              }
            }),
          );
          if (choice.action === "reject") yield* interrupt(run, task);
        }
        yield* advance(run);
        return yield* store.getGate(id);
      }),
    );
  }, Effect.uninterruptible);

  const reconcile = Effect.fn("DagService.reconcile")(function* (run: C.DagRun, task: C.DagTask) {
    if (task.status !== "running") return;
    const runs = task.threadId ? yield* nativeRuns(task.threadId) : [];
    const native =
      task.activeRunId === null
        ? runs.find((item) => item.userMessageId === `${task.threadId}:start`)
        : runs.find(({ id }) => id === task.activeRunId);
    if (!native) yield* markAttention(run, task, "No native worker run was found after restart.");
    else if (Threads.isTerminalRunStatus(native.status)) {
      yield* store.transaction(
        Effect.gen(function* () {
          yield* store.transitionTask(task.id, task.status, { activeRunId: null });
          yield* settleNative(run, task, native);
        }),
      );
    } else if (task.activeRunId === null) {
      yield* store.transitionTask(task.id, task.status, { activeRunId: native.id });
    }
  });

  const recover = Effect.fn("DagService.recover")(function* () {
    const workerRuns = new Set(
      (yield* store.listPendingOutbox("worker_message")).map(({ runId }) => runId),
    );
    for (const runId of workerRuns) yield* inRun(runId, deliverWorkerMessages);

    const affected = new Set<ProjectId>();
    for (const task of yield* store.listCancelledTasksWithThreads()) {
      yield* withTask(task.id, (run, current) =>
        Effect.gen(function* () {
          if (
            current.threadId &&
            nativeCancellationRequired(run, current) &&
            (yield* nativeRuns(current.threadId)).some(
              (native) => !Threads.isTerminalRunStatus(native.status),
            )
          ) {
            yield* interrupt(run, current);
            affected.add(run.projectId);
          }
        }),
      );
    }
    const threadsByProject = new Map<ThreadId, ProjectId>();
    for (const hold of yield* store.listWriterHolds())
      threadsByProject.set(hold.threadId, hold.projectId);
    for (const [threadId, projectId] of threadsByProject) {
      yield* locks.withLock(projectId, releaseSettledHolds(threadId));
      affected.add(projectId);
    }
    for (const task of yield* store.listRecoverableTasks()) {
      yield* withTask(task.id, reconcile);
      workerRuns.add(task.runId);
    }

    const noticeRuns = new Set(
      (yield* store.listPendingOutbox("coordinator_notice")).map(({ runId }) => runId),
    );
    for (const runId of noticeRuns) yield* inRun(runId, deliverNotices);
    for (const run of yield* store.listActiveRuns()) workerRuns.add(run.id);
    for (const runId of workerRuns) {
      yield* inRun(runId, (current) =>
        Effect.gen(function* () {
          yield* unlock(current.id);
          yield* settleStatus(current.id);
          const settled = yield* store.getRun(runId);
          if (settled.status === "completed" || settled.status === "failed")
            yield* deliverNotices(settled);
          affected.add(current.projectId);
        }),
      );
    }
    for (const projectId of affected) yield* locks.withLock(projectId, scheduleProject(projectId));
  });

  const handleRun = Effect.fn("DagService.handleRun")(function* (native: OrchestrationV2Run) {
    if (!Threads.isTerminalRunStatus(native.status)) return;
    const task = yield* store.findThreadTask(native.threadId);
    const holds = yield* store.findWriterHoldsByThread(native.threadId);
    const projectId = task ? (yield* store.getRun(task.runId)).projectId : holds[0]?.projectId;
    if (!projectId) return;
    yield* locks.withLock(
      projectId,
      Effect.gen(function* () {
        const current = yield* store.findThreadTask(native.threadId);
        const matching = (yield* store.findWriterHoldsByThread(native.threadId)).filter(
          (hold) => hold.nativeRunId === native.id,
        );
        const run = current ? yield* store.getRun(current.runId) : undefined;
        const tracked = current?.activeRunId === native.id ? current : undefined;
        yield* store.transaction(
          Effect.gen(function* () {
            for (const hold of matching) yield* store.removeWriterHold(hold.id);
            if (tracked) {
              yield* store.transitionTask(tracked.id, tracked.status, { activeRunId: null });
              if (tracked.status === "running" && run) yield* settleNative(run, tracked, native);
            }
          }),
        );
        if (
          current &&
          run &&
          nativeCancellationRequired(run, current) &&
          (yield* nativeRuns(native.threadId)).some(
            (item) => !Threads.isTerminalRunStatus(item.status),
          )
        ) {
          yield* interrupt(run, current);
          yield* scheduleProject(projectId);
          return;
        }
        if (tracked?.status === "running" && run) yield* advance(run);
        else if (matching.length > 0) yield* scheduleProject(projectId);
      }),
    );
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
