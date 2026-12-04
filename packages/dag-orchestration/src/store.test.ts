import { ProjectId, RunId, ThreadId } from "@t3tools/contracts";
import { it, expect } from "@effect/vitest";
import * as Effect from "effect/Effect";
import { DagQuestionId, DagRunId, DagTaskId, type DagRun, type DagTask } from "./contracts.ts";
import { DagStore, layer } from "./store.ts";

const stamp = "2026-01-01T00:00:00.000Z";
const run: DagRun = {
  id: DagRunId.make("run"),
  projectId: ProjectId.make("project"),
  coordinatorThreadId: null,
  title: "Run",
  objective: "Test",
  dispatchMode: "auto",
  maxConcurrency: 3,
  status: "active",
  createdAt: stamp,
  updatedAt: stamp,
  endedAt: null,
};
const task: DagTask = {
  id: DagTaskId.make("worker"),
  runId: run.id,
  key: "worker",
  kind: "agent",
  title: "Worker",
  spec: "Test",
  status: "running",
  model: null,
  runtimeMode: null,
  interactionMode: null,
  workspaceMode: "shared",
  workspaceAccess: "write",
  completionPolicy: "explicit",
  threadId: ThreadId.make("thread"),
  activeRunId: "native",
  attempt: 0,
  resultSummary: null,
  artifacts: [],
  errorDetail: null,
  createdAt: stamp,
  startedAt: stamp,
  endedAt: null,
};

it.effect("rolls back run creation when any initial edge cycles", () =>
  Effect.gen(function* () {
    const store = yield* DagStore;
    const a = { ...task, status: "pending" as const };
    const b = { ...a, id: DagTaskId.make("other"), key: "other" };
    const error = yield* Effect.flip(
      store.createRun(
        run,
        [a, b],
        [
          { runId: run.id, taskId: a.id, dependsOnTaskId: b.id },
          { runId: run.id, taskId: b.id, dependsOnTaskId: a.id },
        ],
      ),
    );
    expect(error._tag).toBe("DagConflict");
    expect(yield* store.listRuns()).toEqual([]);
  }).pipe(Effect.provide(layer(":memory:"))),
);

it.effect("escalates the question and accepts exactly one answer from the intended actor", () =>
  Effect.gen(function* () {
    const store = yield* DagStore;
    yield* store.createRun(run, [task]);
    const questionId = DagQuestionId.make("question");
    yield* store.createQuestion({
      id: questionId,
      runId: run.id,
      taskId: task.id,
      fromThreadId: ThreadId.make("thread"),
      target: "coordinator",
      question: "Which approach?",
      choices: ["A", "B"],
      context: { path: "report.md" },
      status: "open",
      answer: null,
      answeredBy: null,
      createdAt: stamp,
      answeredAt: null,
    });
    expect((yield* store.getTask(task.id)).status).toBe("waiting_answer");
    yield* store.escalateQuestion(questionId);
    expect((yield* store.listInbox("user")).questions.map(({ id }) => id)).toEqual([questionId]);
    expect(
      (yield* Effect.flip(store.replyQuestion(questionId, "A", "coordinator", stamp)))._tag,
    ).toBe("DagConflict");
    yield* store.replyQuestion(questionId, "B", "user", stamp);
    expect((yield* Effect.flip(store.replyQuestion(questionId, "A", "user", stamp)))._tag).toBe(
      "DagConflict",
    );
    const snapshot = yield* store.getRunSnapshot(run.id);
    expect(snapshot.questions[0]).toMatchObject({
      answer: "B",
      answeredBy: "user",
      context: { path: "report.md" },
    });
    expect(snapshot.tasks[0]?.status).toBe("running");
    expect((yield* store.listInbox("user")).questions).toEqual([]);
    expect(yield* store.listPendingOutbox("worker_message")).toMatchObject([
      {
        id: `outbox:reply:${questionId}`,
        messageId: `dag:reply:${questionId}`,
        targetThreadId: task.threadId,
        text: `Answer to DAG question ${questionId}: B`,
      },
    ]);
  }).pipe(Effect.provide(layer(":memory:"))),
);

it.effect("preserves a native writer hold independently of logical task status", () =>
  Effect.gen(function* () {
    const store = yield* DagStore;
    yield* store.createRun(run, [task]);
    const threadId = task.threadId!;
    const hold = {
      id: "hold",
      projectId: run.projectId,
      runId: run.id,
      taskId: task.id,
      threadId,
      nativeRunId: null,
      createdAt: stamp,
    };
    yield* store.putWriterHold(hold);
    yield* store.putWriterHold({ ...hold, nativeRunId: RunId.make("native") });
    yield* store.transitionTask(task.id, "running", {
      status: "needs_attention",
      errorDetail: "Turn stopped.",
      endedAt: stamp,
    });
    expect(yield* store.projectHasWriterHold(run.projectId)).toBe(true);
    expect((yield* store.findWriterHoldsByThread(threadId))[0]?.nativeRunId).toBe("native");
    expect((yield* store.listInbox("user")).attention).toMatchObject([
      {
        kind: "task_attention",
        runId: run.id,
        taskId: task.id,
        threadId,
        reason: "Turn stopped.",
        updatedAt: stamp,
      },
    ]);
    yield* store.transitionTask(task.id, "needs_attention", { status: "cancelled" });
    expect((yield* store.listInbox("user")).attention).toEqual([]);
    expect(yield* store.projectHasWriterHold(run.projectId)).toBe(true);
    yield* store.removeWriterHold(hold.id);
    expect(yield* store.projectHasWriterHold(run.projectId)).toBe(false);
  }).pipe(Effect.provide(layer(":memory:"))),
);
