import { AuthOrchestrationOperateScope, AuthOrchestrationReadScope } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as C from "@t3tools/dag-orchestration/contracts";
import * as ByteSize from "effect/ByteSize";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { HttpRouter, HttpServerError, HttpServerRequest, HttpServerResponse } from "effect/http";
import { DagNotFound, DagConflict } from "@t3tools/dag-orchestration/store";
import * as Auth from "../auth/EnvironmentAuth.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import { eventStreamResponse } from "../eventStreamResponse.ts";
import * as DagService from "./DagService.ts";

const noStore = { "cache-control": "no-store" };
const fail = (status: number, error: string) =>
  HttpServerResponse.jsonUnsafe({ error }, { status, headers: noStore });
const encodeEvent = Schema.encodeEffect(Schema.fromJsonString(C.DagEvent));
const isNotFound = Schema.is(DagNotFound);
const isConflict = Schema.is(DagConflict);
const json = (value: unknown) => HttpServerResponse.jsonUnsafe(value, { headers: noStore });

const readBody = <A>(schema: Schema.ConstraintDecoder<A, never>) =>
  HttpServerRequest.schemaBodyJson(schema).pipe(
    Effect.provideService(HttpServerRequest.MaxBodySize, ByteSize.bytes(256 * 1024)),
  );

const route = <E, R>(
  method: "GET" | "POST",
  path: `/api/dag/${string}`,
  handle: (
    dag: DagService.DagService["Service"],
    session: Auth.AuthenticatedSession,
  ) => Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>,
) =>
  HttpRouter.add(
    method,
    path,
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const auth = yield* Auth.EnvironmentAuth;
      const verified = auth.authenticateHttpRequest(request);
      const session = yield* verified.pipe(Effect.result);
      if (session._tag === "Failure") {
        return Auth.isServerAuthCredentialError(session.failure)
          ? fail(401, "unauthorized")
          : fail(500, "internal_error");
      }
      const scope = method === "GET" ? AuthOrchestrationReadScope : AuthOrchestrationOperateScope;
      if (!session.success.scopes.includes(scope)) return fail(403, "scope_required");
      const dag = yield* DagService.DagService;
      const response = yield* handle(dag, session.success).pipe(Effect.result);
      if (response._tag === "Success") return response.success;
      const error = response.failure;
      if (isNotFound(error)) return fail(404, error.message);
      if (isConflict(error)) return fail(409, error.message);
      if (Schema.isSchemaError(error) || HttpServerError.isHttpServerError(error))
        return fail(400, "invalid_request");
      yield* Effect.logWarning("DAG HTTP operation failed", { method, path, error });
      return fail(500, "internal_error");
    }),
  );

const runId = HttpRouter.schemaPathParams(Schema.Struct({ runId: C.DagRunId })).pipe(
  Effect.map((params) => params.runId),
);
const taskId = HttpRouter.schemaPathParams(Schema.Struct({ taskId: C.DagTaskId })).pipe(
  Effect.map((params) => params.taskId),
);
const questionId = HttpRouter.schemaPathParams(Schema.Struct({ questionId: C.DagQuestionId })).pipe(
  Effect.map((params) => params.questionId),
);
const gateId = HttpRouter.schemaPathParams(Schema.Struct({ gateId: C.DagGateId })).pipe(
  Effect.map((params) => params.gateId),
);

export const layer = Layer.mergeAll(
  route("GET", "/api/dag/runs", (dag) => dag.listRuns().pipe(Effect.map(json))),
  route("POST", "/api/dag/runs", (dag) =>
    readBody(C.CreateRunInput).pipe(Effect.flatMap(dag.createRun), Effect.map(json)),
  ),
  route("GET", "/api/dag/runs/:runId", (dag) =>
    runId.pipe(Effect.flatMap(dag.getRunSnapshot), Effect.map(json)),
  ),
  route("POST", "/api/dag/runs/:runId/cancel", (dag) =>
    runId.pipe(
      Effect.flatMap((id) => dag.cancelRun(id)),
      Effect.map(json),
    ),
  ),
  route("POST", "/api/dag/runs/:runId/tasks", (dag) =>
    Effect.gen(function* () {
      return json(yield* dag.addTasks(yield* runId, (yield* readBody(C.AddTasksInput)).tasks));
    }),
  ),
  route("POST", "/api/dag/tasks/:taskId/start", (dag) =>
    taskId.pipe(
      Effect.flatMap((id) => dag.startTask(id)),
      Effect.map(json),
    ),
  ),
  route("POST", "/api/dag/tasks/:taskId/retry", (dag) =>
    taskId.pipe(
      Effect.flatMap((id) => dag.retryTask(id)),
      Effect.map(json),
    ),
  ),
  route("POST", "/api/dag/tasks/:taskId/cancel", (dag) =>
    taskId.pipe(
      Effect.flatMap((id) => dag.cancelTask(id)),
      Effect.map(json),
    ),
  ),
  route("POST", "/api/dag/tasks/:taskId/send", (dag) =>
    Effect.gen(function* () {
      return json(yield* dag.sendToTask(yield* taskId, yield* readBody(C.SendInput)));
    }),
  ),
  route("GET", "/api/dag/inbox", (dag) => dag.listInbox("user").pipe(Effect.map(json))),
  route("POST", "/api/dag/questions/:questionId/reply", (dag) =>
    Effect.gen(function* () {
      return json(
        yield* dag.replyQuestion(yield* questionId, (yield* readBody(C.ReplyInput)).answer),
      );
    }),
  ),
  route("POST", "/api/dag/questions/:questionId/escalate", (dag) =>
    questionId.pipe(
      Effect.flatMap((id) => dag.escalateQuestion(id)),
      Effect.map(json),
    ),
  ),
  route("POST", "/api/dag/gates/:gateId/decide", (dag) =>
    Effect.gen(function* () {
      return json(yield* dag.decideGate(yield* gateId, yield* readBody(C.DecideInput)));
    }),
  ),
  route("GET", "/api/dag/events", (dag, session) =>
    Effect.gen(function* () {
      const sessions = yield* SessionStore.SessionStore;
      const revoked = sessions
        .awaitInvalidation(session.sessionId, session.proofKeyThumbprint)
        .pipe(
          Effect.catch((cause) =>
            Effect.logWarning("DAG SSE session validation failed", { cause }),
          ),
        );
      return eventStreamResponse(dag.streamEvents.pipe(Stream.interruptWhen(revoked)), encodeEvent);
    }),
  ),
).pipe(
  HttpRouter.provideRequest(
    Layer.effectContext(
      Effect.gen(function* () {
        return Context.make(Auth.EnvironmentAuth, yield* Auth.EnvironmentAuth).pipe(
          Context.add(DagService.DagService, yield* DagService.DagService),
          Context.add(SessionStore.SessionStore, yield* SessionStore.SessionStore),
        );
      }),
    ),
  ),
);
