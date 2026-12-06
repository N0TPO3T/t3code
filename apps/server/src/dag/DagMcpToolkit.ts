import {
  OrchestratorMcpFailure,
  ProjectId,
  ProviderOptionSelections,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as C from "@t3tools/dag-orchestration/contracts";
import { Tool, Toolkit } from "effect/ai";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../mcp/McpToolAccess.ts";
import { readCaller } from "../mcp/threadAccess.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as DagService from "./DagService.ts";

const Text = TrimmedNonEmptyString;
const DagTaskModelParam = Schema.Struct({
  instanceId: Schema.optional(Text),
  provider: Schema.optional(Text),
  model: Text,
  options: Schema.optional(Schema.NullOr(ProviderOptionSelections)),
});
const DagTaskParam = Schema.Struct({
  key: Text,
  kind: Schema.optional(C.DagTask.fields.kind),
  title: Text,
  spec: Text,
  deps: Schema.optional(Schema.Array(Text)),
  model: Schema.optional(DagTaskModelParam),
  runtimeMode: Schema.optional(C.TaskInput.fields.runtimeMode),
  interactionMode: Schema.optional(C.TaskInput.fields.interactionMode),
  workspaceMode: Schema.optional(C.DagWorkspaceMode),
  workspaceAccess: Schema.optional(C.DagWorkspaceAccess),
  completionPolicy: Schema.optional(C.DagCompletionPolicy),
  gate: Schema.optional(C.GateInput),
});
const DagTool = Tool.make("t3_dag", {
  description:
    "Run dependency-ordered work in T3 threads. run_create takes title, objective, tasks; task_add adds tasks to runId. Tasks use key, title, spec, deps (keys/IDs), optional model, workspaceMode/access, or kind=gate. run_show inspects progress. Workers: ask(taskId,to,question), then end the turn; task_done(taskId,outcome,summary,artifacts). Coordinators: reply, escalate_question, gate_decide, send or control tasks. gate_open pauses for a decision. See t3-dag skill.",
  parameters: Schema.Struct({
    action: Schema.Literals([
      "run_create",
      "run_list",
      "run_show",
      "run_cancel",
      "task_add",
      "task_start",
      "task_retry",
      "task_cancel",
      "task_done",
      "ask",
      "reply",
      "escalate_question",
      "send",
      "gate_open",
      "gate_decide",
      "inbox",
    ]),
    runId: Schema.optional(C.DagRunId),
    taskId: Schema.optional(C.DagTaskId),
    questionId: Schema.optional(C.DagQuestionId),
    gateId: Schema.optional(C.DagGateId),
    title: Schema.optional(Text),
    objective: Schema.optional(Text),
    projectId: Schema.optional(ProjectId),
    tasks: Schema.optional(Schema.Array(DagTaskParam)),
    dispatchMode: C.CreateRunInput.fields.dispatchMode,
    maxConcurrency: C.CreateRunInput.fields.maxConcurrency,
    to: Schema.optional(C.DagActor),
    question: Schema.optional(Text),
    answer: Schema.optional(Text),
    choices: C.AskInput.fields.choices,
    gateChoices: C.GateInput.fields.choices,
    context: C.AskInput.fields.context,
    outcome: Schema.optional(C.CompleteInput.fields.outcome),
    summary: Schema.optional(Text),
    artifacts: C.CompleteInput.fields.artifacts,
    mode: C.SendInput.fields.mode,
    reopen: C.SendInput.fields.reopen,
    message: Schema.optional(Text),
    owner: C.GateInput.fields.owner,
    reworkTargets: C.GateInput.fields.reworkTargets,
    links: C.GateInput.fields.links,
    prompt: Schema.optional(Text),
    choice: Schema.optional(Text),
    reason: C.DecideInput.fields.reason,
  }),
  success: Schema.Struct({ result: Schema.Unknown }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    DagService.DagService,
    McpInvocationContext.McpInvocationContext,
    Threads.ThreadManagementService,
  ],
})
  .annotate(Tool.Title, "DAG orchestration")
  .annotate(Tool.Destructive, true);

export const DagToolkit = Toolkit.make(DagTool);

type Input = typeof DagTool.parametersSchema.Type;
const decodeCreate = Schema.decodeUnknownEffect(C.CreateRunInput);
const decodeAdd = Schema.decodeUnknownEffect(C.AddTasksInput);
const decodeComplete = Schema.decodeUnknownEffect(C.CompleteInput);
const decodeAsk = Schema.decodeUnknownEffect(C.AskInput);
const decodeSend = Schema.decodeUnknownEffect(C.SendInput);
const decodeOpenGate = Schema.decodeUnknownEffect(C.OpenGateInput);
const decodeDecide = Schema.decodeUnknownEffect(C.DecideInput);

const invalid = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });
const required = <A>(value: A | undefined, key: string) =>
  value === undefined ? Effect.fail(invalid(`This action needs ${key}.`)) : Effect.succeed(value);
const isRead = ({ action }: Input) =>
  action === "run_list" || action === "run_show" || action === "inbox";

const read = Effect.fn("DagMcpToolkit.read")(
  function* (input: Input) {
    const {
      scope: { thread },
    } = yield* readCaller();
    const dag = yield* DagService.DagService;
    if (input.action === "run_list") return { result: yield* dag.listRuns() };
    if (input.action === "inbox") {
      const inbox = yield* dag.listInbox(thread ? "coordinator" : "user");
      if (!thread) return { result: inbox };
      const runs = yield* dag.listRuns();
      const owned = new Set(
        runs.filter((run) => run.coordinatorThreadId === thread.threadId).map(({ id }) => id),
      );
      return {
        result: {
          questions: inbox.questions.filter(({ runId }) => owned.has(runId)),
          gates: inbox.gates.filter(({ runId }) => owned.has(runId)),
          attention: inbox.attention.filter(({ runId }) => owned.has(runId)),
        },
      };
    }
    return { result: yield* dag.getRunSnapshot(yield* required(input.runId, "runId")) };
  },
  Effect.mapError((error) =>
    error._tag === "OrchestratorMcpFailure" ? error : invalid(error.message),
  ),
);

const write = Effect.fn("DagMcpToolkit.write")(
  function* (input: Input) {
    const dag = yield* DagService.DagService;
    const scope = yield* McpInvocationContext.McpInvocationContext;
    const caller = yield* required(scope.thread?.threadId, "a calling T3 thread");
    const runId = required(input.runId, "runId");
    const taskId = required(input.taskId, "taskId");
    const questionId = required(input.questionId, "questionId");
    switch (input.action) {
      case "run_create":
        return {
          result: yield* dag.createRun(
            yield* decodeCreate({
              ...input,
              coordinatorThreadId: caller,
            }),
          ),
        };
      case "run_cancel":
        return { result: yield* dag.cancelRun(yield* runId, caller) };
      case "task_add": {
        const body = yield* decodeAdd(input);
        return { result: yield* dag.addTasks(yield* runId, body.tasks, caller) };
      }
      case "task_start":
        return { result: yield* dag.startTask(yield* taskId, caller) };
      case "task_retry":
        return { result: yield* dag.retryTask(yield* taskId, caller) };
      case "task_cancel":
        return { result: yield* dag.cancelTask(yield* taskId, caller) };
      case "task_done":
        return {
          result: yield* dag.completeTask(yield* taskId, yield* decodeComplete(input), caller),
        };
      case "ask": {
        const question = yield* dag.askQuestion(yield* taskId, yield* decodeAsk(input), caller);
        return { result: { questionId: question.id, status: "waiting" } };
      }
      case "reply":
        return {
          result: yield* dag.replyQuestion(
            yield* questionId,
            yield* required(input.answer, "answer"),
            caller,
          ),
        };
      case "escalate_question":
        return { result: yield* dag.escalateQuestion(yield* questionId, caller) };
      case "send":
        return {
          result: yield* dag.sendToTask(yield* taskId, yield* decodeSend(input), caller),
        };
      case "gate_open": {
        const { choices: _askChoices, gateChoices, ...rest } = input;
        const gate = yield* dag.openGate(
          yield* runId,
          yield* decodeOpenGate({
            ...rest,
            ...(gateChoices === undefined ? {} : { choices: gateChoices }),
          }),
          caller,
        );
        return { result: { gateId: gate.id, status: "waiting" } };
      }
      case "gate_decide":
        return {
          result: yield* dag.decideGate(
            yield* required(input.gateId, "gateId"),
            yield* decodeDecide(input),
            caller,
          ),
        };
      default:
        return yield* invalid("This action does not change DAG state.");
    }
  },
  Effect.mapError((error) =>
    error._tag === "OrchestratorMcpFailure" ? error : invalid(error.message),
  ),
);

export const layer = McpToolAccess.toLayer(DagToolkit, {
  t3_dag: McpToolAccess.either(isRead, McpToolAccess.reads(read), McpToolAccess.writes(write)),
});
