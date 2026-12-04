import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  ThreadId,
} from "@t3tools/contracts";
import * as ByteSize from "effect/ByteSize";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { HttpRouter, HttpServerError, HttpServerRequest, HttpServerResponse } from "effect/http";
import * as Auth from "../auth/EnvironmentAuth.ts";
import { SessionStore } from "../auth/SessionStore.ts";
import { eventStreamResponse } from "../eventStreamResponse.ts";
import {
  KeepOpen,
  SidebarChanged,
  SubagentConflict,
  SubagentNotFound,
} from "./SubagentCleanupContracts.ts";
import { SubagentCleanupService } from "./SubagentCleanupService.ts";

const headers = { "cache-control": "no-store" };
const fail = (status: number, error: string) =>
  HttpServerResponse.jsonUnsafe({ error }, { status, headers });
const json = (data: unknown) => HttpServerResponse.jsonUnsafe(data, { headers });
const threadId = HttpRouter.schemaPathParams(Schema.Struct({ threadId: ThreadId })).pipe(
  Effect.map((p) => p.threadId),
);
const isNotFound = Schema.is(SubagentNotFound);
const isConflict = Schema.is(SubagentConflict);
const encodeEvent = Schema.encodeEffect(Schema.fromJsonString(SidebarChanged));

const route = <E, R>(
  method: "GET" | "POST",
  path: `/api/subagents/${string}`,
  handle: (
    service: SubagentCleanupService["Service"],
    session: Auth.AuthenticatedSession,
  ) => Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>,
) =>
  HttpRouter.add(
    method,
    path,
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const auth = yield* Auth.EnvironmentAuth;
      const session = yield* auth.authenticateHttpRequest(request).pipe(Effect.result);
      if (session._tag === "Failure") {
        return Auth.isServerAuthCredentialError(session.failure)
          ? fail(401, "unauthorized")
          : fail(500, "internal_error");
      }
      const scope = method === "GET" ? AuthOrchestrationReadScope : AuthOrchestrationOperateScope;
      if (!session.success.scopes.includes(scope)) return fail(403, "scope_required");
      const service = yield* SubagentCleanupService;
      const result = yield* handle(service, session.success).pipe(Effect.result);
      if (result._tag === "Success") return result.success;
      const error = result.failure;
      if (isNotFound(error)) return fail(404, "subagent_not_found");
      if (isConflict(error)) return fail(409, "subagent_not_available_for_dismissal");
      if (Schema.isSchemaError(error) || HttpServerError.isHttpServerError(error))
        return fail(400, "invalid_request");
      yield* Effect.logWarning("Subagent HTTP operation failed", { method, path, error });
      return fail(500, "internal_error");
    }),
  );

export const layer = Layer.mergeAll(
  route("GET", "/api/subagents/sidebar", (service) => service.sidebar.pipe(Effect.map(json))),
  route("GET", "/api/subagents/events", (service, session) =>
    Effect.gen(function* () {
      const sessions = yield* SessionStore;
      const revoked = sessions
        .awaitInvalidation(session.sessionId, session.proofKeyThumbprint)
        .pipe(
          Effect.catch((cause) =>
            Effect.logWarning("Subagent SSE session validation failed", { cause }),
          ),
        );
      return eventStreamResponse(service.events.pipe(Stream.interruptWhen(revoked)), encodeEvent);
    }),
  ),
  route("POST", "/api/subagents/:threadId/keep-open", (service) =>
    Effect.gen(function* () {
      const id = yield* threadId;
      const { keepOpen } = yield* HttpServerRequest.schemaBodyJson(KeepOpen).pipe(
        Effect.provideService(HttpServerRequest.MaxBodySize, ByteSize.bytes(256 * 1024)),
      );
      return json(yield* service.action(id, keepOpen));
    }),
  ),
  route("POST", "/api/subagents/:threadId/dismiss", (service) =>
    threadId.pipe(
      Effect.flatMap((id) => service.action(id, "dismiss")),
      Effect.map(json),
    ),
  ),
  route("POST", "/api/subagents/:threadId/reveal", (service) =>
    threadId.pipe(
      Effect.flatMap((id) => service.action(id, true)),
      Effect.map(json),
    ),
  ),
  route("POST", "/api/subagents/:threadId/heartbeat", (service) =>
    threadId.pipe(
      Effect.flatMap(service.heartbeat),
      Effect.as(HttpServerResponse.empty({ status: 204, headers })),
    ),
  ),
).pipe(
  HttpRouter.provideRequest(
    Layer.effectContext(
      Effect.gen(function* () {
        return Context.make(Auth.EnvironmentAuth, yield* Auth.EnvironmentAuth).pipe(
          Context.add(SessionStore, yield* SessionStore),
          Context.add(SubagentCleanupService, yield* SubagentCleanupService),
        );
      }),
    ),
  ),
);
