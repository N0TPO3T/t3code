import { RemoteEnvironmentAuthorization } from "@t3tools/client-runtime/authorization";
import type { PreparedConnection } from "@t3tools/client-runtime/connection";
import { ManagedRelay } from "@t3tools/client-runtime/relay";
import * as C from "@t3tools/dag-orchestration/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { AtomRegistry } from "effect/reactivity";
import { msg } from "gt-react";

import { connectionAtomRuntime } from "~/connection/runtime";
import { m } from "~/i18n/messages";
import { appAtomRegistry } from "~/rpc/atomRegistry";

export class DagHttpError extends Schema.TaggedError<
  DagHttpError,
  { readonly brand: unique symbol }
>()("DagHttpError", { status: Schema.Number, message: Schema.String }) {}

const isDagHttpError = Schema.is(DagHttpError);
const decodeError = Schema.decodeUnknownSync(Schema.Struct({ error: Schema.String }));
const decodeEvent = Schema.decodeUnknownOption(Schema.fromJsonString(C.DagEvent));
const runList = Schema.Array(C.DagRun);

type Method = "GET" | "POST";

const relayRequest = Effect.fnUntraced(function* (
  prepared: PreparedConnection,
  method: Method,
  path: string,
  rejectedAccessToken?: string,
) {
  const remote = yield* RemoteEnvironmentAuthorization;
  const signer = yield* ManagedRelay.ManagedRelayDpopSigner;
  const direct =
    prepared.httpAuthorization?._tag === "Dpop"
      ? prepared.httpAuthorization.directConnection
      : undefined;
  let baseUrl = prepared.httpBaseUrl;
  let authorization;
  if (direct !== undefined) {
    authorization = yield* remote.authorizeDirectDpopHttp(direct, rejectedAccessToken);
  } else {
    const current = yield* remote.authorizeDpopHttp({
      expectedEnvironmentId: prepared.environmentId,
      ...(rejectedAccessToken === undefined ? {} : { rejectedAccessToken }),
    });
    if (prepared.target._tag === "RelayConnectionTarget") baseUrl = current.httpBaseUrl;
    authorization = current.httpAuthorization;
  }
  const url = new URL(path, baseUrl).href;
  const proof = yield* signer.createProof({ method, url, accessToken: authorization.accessToken });
  return { url, proof, token: authorization.accessToken };
});

async function authorizedFetch(
  prepared: PreparedConnection,
  path: string,
  method: Method,
  accept: string,
  input?: unknown,
  signal?: AbortSignal,
): Promise<Response> {
  const auth = prepared.httpAuthorization;
  const headers = new Headers({ Accept: accept });
  const body = input === undefined ? undefined : JSON.stringify(input);
  if (body !== undefined) headers.set("Content-Type", "application/json");
  const init: RequestInit = {
    method,
    headers,
    cache: "no-store",
    redirect: "error",
    credentials: auth === null ? "include" : "omit",
    ...(signal === undefined ? {} : { signal }),
    ...(body === undefined ? {} : { body }),
  };
  if (auth?._tag !== "Dpop") {
    if (auth?._tag === "Bearer") headers.set("Authorization", `Bearer ${auth.token}`);
    return fetch(new URL(path, prepared.httpBaseUrl), init);
  }
  const attempt = async (rejectedAccessToken?: string) => {
    const { url, proof, token } = await Effect.runPromise(
      AtomRegistry.getResult(appAtomRegistry, connectionAtomRuntime).pipe(
        Effect.flatMap((context) =>
          Effect.provide(relayRequest(prepared, method, path, rejectedAccessToken), context),
        ),
      ),
      signal === undefined ? undefined : { signal },
    );
    headers.set("Authorization", `DPoP ${token}`);
    headers.set("DPoP", proof);
    return { response: await fetch(url, { ...init, headers: new Headers(headers) }), token };
  };
  const { response, token } = await attempt();
  if (response.status !== 401) return response;
  await response.body?.cancel();
  return (await attempt(token)).response;
}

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

async function consumeEvents(
  body: ReadableStream<Uint8Array>,
  onEvent: (event: C.DagEvent) => void,
  signal: AbortSignal,
) {
  const reader = body.getReader();
  const cancel = () => void reader.cancel().catch(() => undefined);
  const decoder = new TextDecoder();
  let pending = "";
  let data: string[] = [];
  signal.addEventListener("abort", cancel, { once: true });
  try {
    while (!signal.aborted) {
      const { done, value } = await reader.read();
      if (done || signal.aborted) break;
      pending += decoder.decode(value, { stream: true });
      let start = 0;
      let end: number;
      while (!signal.aborted && (end = pending.indexOf("\n", start)) !== -1) {
        const line = pending.slice(start, pending[end - 1] === "\r" ? end - 1 : end);
        start = end + 1;
        if (line === "" && data.length !== 0) {
          const event = decodeEvent(data.join("\n"));
          data = [];
          if (event._tag === "Some") onEvent(event.value);
        } else if (line === "data" || line.startsWith("data:")) {
          data.push(line.slice(line[5] === " " ? 6 : 5));
        }
      }
      pending = pending.slice(start);
    }
  } finally {
    signal.removeEventListener("abort", cancel);
    await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

function waitForReconnect(delay: number, signal: AbortSignal) {
  if (signal.aborted) return Promise.resolve();
  const { promise, resolve } = Promise.withResolvers<void>();
  const finish = () => {
    clearTimeout(timer);
    signal.removeEventListener("abort", finish);
    resolve();
  };
  const timer = setTimeout(finish, delay);
  signal.addEventListener("abort", finish, { once: true });
  return promise;
}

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
          (event) => {
            delay = 1_000;
            onEvent(event);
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
