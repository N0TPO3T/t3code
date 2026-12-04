import {
  ProjectId,
  ThreadId,
  RuntimeMode,
  ProviderInteractionMode,
  ModelSelection,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";

const Text = TrimmedNonEmptyString;
export const DagRunId = Text.pipe(Schema.brand("DagRunId"));
export type DagRunId = typeof DagRunId.Type;
export const DagTaskId = Text.pipe(Schema.brand("DagTaskId"));
export type DagTaskId = typeof DagTaskId.Type;
export const DagQuestionId = Text.pipe(Schema.brand("DagQuestionId"));
export type DagQuestionId = typeof DagQuestionId.Type;
export const DagGateId = Text.pipe(Schema.brand("DagGateId"));
export type DagGateId = typeof DagGateId.Type;

export const DagTaskStatus = Schema.Literals([
  "pending",
  "ready",
  "running",
  "waiting_answer",
  "waiting_gate",
  "needs_attention",
  "succeeded",
  "failed",
  "rejected",
  "cancelled",
]);
export const DagRunStatus = Schema.Literals([
  "active",
  "waiting_human",
  "completed",
  "failed",
  "cancelled",
]);
export const DagWorkspaceMode = Schema.Literals(["shared", "worktree"]);
export const DagWorkspaceAccess = Schema.Literals(["read", "write"]);
export const DagCompletionPolicy = Schema.Literals(["explicit", "turn_end"]);
export const DagDispatchMode = Schema.Literals(["auto", "coordinator"]);
export const DagActor = Schema.Literals(["coordinator", "user"]);
export const DagModelSpec = ModelSelection;
export type DagModelSpec = typeof DagModelSpec.Type;
export const DagTaskArtifact = Schema.Struct({ label: Text, uri: Text });
export type DagTaskArtifact = typeof DagTaskArtifact.Type;

export const DagRun = Schema.Struct({
  id: DagRunId,
  title: Text,
  objective: Text,
  projectId: ProjectId,
  coordinatorThreadId: Schema.NullOr(ThreadId),
  dispatchMode: DagDispatchMode,
  maxConcurrency: Schema.Int,
  status: DagRunStatus,
  createdAt: Schema.String,
  updatedAt: Schema.String,
  endedAt: Schema.NullOr(Schema.String),
});
export type DagRun = typeof DagRun.Type;
export const DagTask = Schema.Struct({
  id: DagTaskId,
  runId: DagRunId,
  key: Text,
  kind: Schema.Literals(["agent", "gate"]),
  title: Text,
  spec: Text,
  status: DagTaskStatus,
  model: Schema.NullOr(DagModelSpec),
  runtimeMode: Schema.NullOr(RuntimeMode),
  interactionMode: Schema.NullOr(ProviderInteractionMode),
  workspaceMode: DagWorkspaceMode,
  workspaceAccess: DagWorkspaceAccess,
  completionPolicy: DagCompletionPolicy,
  threadId: Schema.NullOr(ThreadId),
  activeRunId: Schema.NullOr(Schema.String),
  attempt: Schema.Int,
  resultSummary: Schema.NullOr(Schema.String),
  artifacts: Schema.Array(DagTaskArtifact),
  errorDetail: Schema.NullOr(Schema.String),
  createdAt: Schema.String,
  startedAt: Schema.NullOr(Schema.String),
  endedAt: Schema.NullOr(Schema.String),
});
export type DagTask = typeof DagTask.Type;
export const DagTaskDep = Schema.Struct({
  runId: DagRunId,
  taskId: DagTaskId,
  dependsOnTaskId: DagTaskId,
});
export type DagTaskDep = typeof DagTaskDep.Type;
export const DagQuestion = Schema.Struct({
  id: DagQuestionId,
  runId: DagRunId,
  taskId: DagTaskId,
  fromThreadId: ThreadId,
  target: DagActor,
  question: Text,
  choices: Schema.Array(Text),
  context: Schema.NullOr(Schema.Json),
  status: Schema.Literals(["open", "answered", "escalated", "withdrawn"]),
  answer: Schema.NullOr(Schema.String),
  answeredBy: Schema.NullOr(DagActor),
  createdAt: Schema.String,
  answeredAt: Schema.NullOr(Schema.String),
});
export type DagQuestion = typeof DagQuestion.Type;
export const DagGateChoice = Schema.Struct({
  id: Text,
  label: Text,
  action: Schema.Literals(["approve", "reject", "rework"]),
  requireReason: Schema.optional(Schema.Boolean),
  description: Schema.optional(Text),
});
export type DagGateChoice = typeof DagGateChoice.Type;
const GateChoices = Schema.Array(DagGateChoice).check(Schema.isMinLength(1));
export const DagGate = Schema.Struct({
  id: DagGateId,
  runId: DagRunId,
  taskId: DagTaskId,
  owner: DagActor,
  title: Text,
  prompt: Text,
  choices: GateChoices,
  reworkTargetTaskIds: Schema.NullOr(Schema.Array(DagTaskId)),
  links: Schema.Array(DagTaskArtifact),
  status: Schema.Literals(["pending", "open", "decided", "cancelled"]),
  decisionChoice: Schema.NullOr(Schema.String),
  decisionReason: Schema.NullOr(Schema.String),
  decidedBy: Schema.NullOr(DagActor),
  createdAt: Schema.String,
  openedAt: Schema.NullOr(Schema.String),
  decidedAt: Schema.NullOr(Schema.String),
});
export type DagGate = typeof DagGate.Type;
export const DagAttentionItem = Schema.Struct({
  kind: Schema.Literals(["task_attention", "delivery_failure"]),
  runId: DagRunId,
  runTitle: Text,
  taskId: Schema.NullOr(DagTaskId),
  taskKey: Schema.NullOr(Text),
  taskTitle: Schema.NullOr(Text),
  threadId: Schema.NullOr(ThreadId),
  questionId: Schema.NullOr(DagQuestionId),
  gateId: Schema.NullOr(DagGateId),
  reason: Text,
  updatedAt: Schema.String,
});
export type DagAttentionItem = typeof DagAttentionItem.Type;
export const DagInboxSnapshot = Schema.Struct({
  questions: Schema.Array(DagQuestion),
  gates: Schema.Array(DagGate),
  attention: Schema.Array(DagAttentionItem),
});
export type DagInboxSnapshot = typeof DagInboxSnapshot.Type;
export const DagRunSnapshot = Schema.Struct({
  questions: Schema.Array(DagQuestion),
  gates: Schema.Array(DagGate),
  run: DagRun,
  tasks: Schema.Array(DagTask),
  deps: Schema.Array(DagTaskDep),
});
export type DagRunSnapshot = typeof DagRunSnapshot.Type;
export const DagEvent = Schema.Struct({
  type: Schema.Literals(["run_changed", "needs_you", "needs_attention"]),
  runId: DagRunId,
  taskId: Schema.optional(DagTaskId),
  questionId: Schema.optional(DagQuestionId),
  gateId: Schema.optional(DagGateId),
});
export type DagEvent = typeof DagEvent.Type;

export const GateInput = Schema.Struct({
  owner: Schema.optional(DagActor),
  choices: Schema.optional(GateChoices),
  reworkTargets: Schema.optional(Schema.Array(Text)),
  links: Schema.optional(Schema.Array(DagTaskArtifact)),
});
export const TaskInput = Schema.Struct({
  key: Text,
  kind: Schema.optional(DagTask.fields.kind),
  title: Text,
  spec: Text,
  deps: Schema.optional(Schema.Array(Text)),
  model: Schema.optional(DagModelSpec),
  runtimeMode: Schema.optional(RuntimeMode),
  interactionMode: Schema.optional(ProviderInteractionMode),
  workspaceMode: Schema.optional(DagWorkspaceMode),
  workspaceAccess: Schema.optional(DagWorkspaceAccess),
  completionPolicy: Schema.optional(DagCompletionPolicy),
  gate: Schema.optional(GateInput),
});
export type TaskInput = typeof TaskInput.Type;
export const AddTasksInput = Schema.Struct({
  tasks: Schema.Array(TaskInput).check(Schema.isMinLength(1)),
});
export const CreateRunInput = Schema.Struct({
  title: Text,
  objective: Text,
  projectId: Schema.optional(ProjectId),
  coordinatorThreadId: Schema.optional(ThreadId),
  dispatchMode: Schema.optional(DagDispatchMode),
  maxConcurrency: Schema.optional(Schema.Int.check(Schema.isGreaterThanOrEqualTo(1))),
  tasks: Schema.optional(Schema.Array(TaskInput)),
});
export type CreateRunInput = typeof CreateRunInput.Type;
export const SendInput = Schema.Struct({
  message: Text,
  mode: Schema.optional(Schema.Literals(["auto", "steer", "queue", "restart"])),
  reopen: Schema.optional(Schema.Boolean),
});
export const ReplyInput = Schema.Struct({ answer: Text });
export const DecideInput = Schema.Struct({ choice: Text, reason: Schema.optional(Text) });
export const AskInput = Schema.Struct({
  to: DagActor,
  question: Text,
  choices: Schema.optional(Schema.Array(Text)),
  context: Schema.optional(Schema.Json),
});
export const CompleteInput = Schema.Struct({
  outcome: Schema.Literals(["succeeded", "failed"]),
  summary: Text,
  artifacts: Schema.optional(Schema.Array(DagTaskArtifact)),
});
export const OpenGateInput = Schema.Struct({
  ...GateInput.fields,
  title: Text,
  prompt: Text,
  taskId: Schema.optional(DagTaskId),
});
