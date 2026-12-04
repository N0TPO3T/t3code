import type { PreparedConnection } from "@t3tools/client-runtime/connection";
import * as C from "@t3tools/dag-orchestration/contracts";
import * as Schema from "effect/Schema";
import { msg } from "gt-react";

import { m } from "~/i18n/messages";
import { authorizedFetch, consumeEvents, waitForReconnect } from "./environmentHttp";

export class DagHttpError extends Schema.TaggedError<
  DagHttpError,
  { readonly brand: unique symbol }
>()("DagHttpError", { status: Schema.Number, message: Schema.String }) {}

const isDagHttpError = Schema.is(DagHttpError);
const decodeError = Schema.decodeUnknownSync(Schema.Struct({ error: Schema.String }));
const decodeEvent = Schema.decodeUnknownOption(Schema.fromJsonString(C.DagEvent));
const runList = Schema.Array(C.DagRun);

type Method = "GET" | "POST";

async function httpError(response: Response): Promise<DagHttpError> {
  try {
    return new DagHttpError({
      status: response.status,
      message: decodeError(await response.json()).error,
    });
  } catch {
    return new DagHttpError({
      status: response.status,
      message: m(msg`DAG request failed (HTTP ${{ status: response.status }}).`),
    });
  }
}

async function json<A>(
  prepared: PreparedConnection,
  method: Method,
  path: string,
  schema: Schema.ConstraintDecoder<A, never>,
  input?: unknown,
  signal?: AbortSignal,
): Promise<A> {
  const response = await authorizedFetch(
    prepared,
    `/api/dag/${path}`,
    method,
    "application/json",
    input,
    signal,
  );
  if (!response.ok) throw await httpError(response);
  return Schema.decodeUnknownSync(schema)(await response.json());
}

function resource(kind: string, id: string, operation?: string) {
  return `${kind}/${encodeURIComponent(id)}${operation === undefined ? "" : `/${operation}`}`;
}

export const listRuns = (prepared: PreparedConnection, signal?: AbortSignal) =>
  json(prepared, "GET", "runs", runList, undefined, signal);
export const getRunSnapshot = (
  prepared: PreparedConnection,
  runId: C.DagRunId,
  signal?: AbortSignal,
) => json(prepared, "GET", resource("runs", runId), C.DagRunSnapshot, undefined, signal);
export const listInbox = (prepared: PreparedConnection, signal?: AbortSignal) =>
  json(prepared, "GET", "inbox", C.DagInboxSnapshot, undefined, signal);
export const createRun = (prepared: PreparedConnection, input: C.CreateRunInput) =>
  json(prepared, "POST", "runs", C.DagRunSnapshot, input);
export const cancelRun = (prepared: PreparedConnection, runId: C.DagRunId) =>
  json(prepared, "POST", resource("runs", runId, "cancel"), C.DagRunSnapshot);
export const addTasks = (
  prepared: PreparedConnection,
  runId: C.DagRunId,
  input: typeof C.AddTasksInput.Type,
) => json(prepared, "POST", resource("runs", runId, "tasks"), C.DagRunSnapshot, input);
export const startTask = (prepared: PreparedConnection, taskId: C.DagTaskId) =>
  json(prepared, "POST", resource("tasks", taskId, "start"), C.DagTask);
export const retryTask = (prepared: PreparedConnection, taskId: C.DagTaskId) =>
  json(prepared, "POST", resource("tasks", taskId, "retry"), C.DagTask);
export const cancelTask = (prepared: PreparedConnection, taskId: C.DagTaskId) =>
  json(prepared, "POST", resource("tasks", taskId, "cancel"), C.DagTask);
export const sendToTask = (
  prepared: PreparedConnection,
  taskId: C.DagTaskId,
  input: typeof C.SendInput.Type,
) => json(prepared, "POST", resource("tasks", taskId, "send"), C.DagTask, input);
export const replyQuestion = (
  prepared: PreparedConnection,
  questionId: C.DagQuestionId,
  input: typeof C.ReplyInput.Type,
) => json(prepared, "POST", resource("questions", questionId, "reply"), C.DagQuestion, input);
export const escalateQuestion = (prepared: PreparedConnection, questionId: C.DagQuestionId) =>
  json(prepared, "POST", resource("questions", questionId, "escalate"), C.DagQuestion);
export const decideGate = (
  prepared: PreparedConnection,
  gateId: C.DagGateId,
  input: typeof C.DecideInput.Type,
) => json(prepared, "POST", resource("gates", gateId, "decide"), C.DagGate, input);

/** Resolves on abort; rejects on terminal authentication denial. */
export async function subscribeDagEvents(
  prepared: PreparedConnection,
  {
    onEvent,
    onConnectionChange,
    signal,
  }: {
    readonly onEvent: (event: C.DagEvent) => void;
    readonly onConnectionChange?: (connected: boolean) => void;
    readonly signal: AbortSignal;
  },
): Promise<void> {
  let delay = 1_000;
  while (!signal.aborted) {
    let connected = false;
    try {
      const response = await authorizedFetch(
        prepared,
        "/api/dag/events",
        "GET",
        "text/event-stream",
        undefined,
        signal,
      );
      if (!response.ok) throw await httpError(response);
      if (signal.aborted || !response.body) {
        await response.body?.cancel();
      } else {
        connected = true;
        onConnectionChange?.(true);
        await consumeEvents(
          response.body,
          (data) => {
            const event = decodeEvent(data);
            if (event._tag === "None") return;
            delay = 1_000;
            onEvent(event.value);
          },
          signal,
        );
      }
    } catch (error) {
      if (
        !signal.aborted &&
        isDagHttpError(error) &&
        (error.status === 401 || error.status === 403)
      )
        throw error;
    } finally {
      if (connected) onConnectionChange?.(false);
    }
    await waitForReconnect(delay, signal);
    delay = Math.min(delay * 2, 15_000);
  }
}
