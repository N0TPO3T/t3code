import {
  AuthOrchestrationReadScope,
  AuthSourceControlWriteScope,
  GitCommandError,
  GitManagerError,
} from "@t3tools/contracts";
import * as ByteSize from "effect/ByteSize";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { HttpRouter, HttpServerError, HttpServerRequest, HttpServerResponse } from "effect/http";

import * as Auth from "../auth/EnvironmentAuth.ts";
import * as C from "./ScmContracts.ts";
import * as Scm from "./ScmService.ts";

const headers = { "cache-control": "no-store" };
const fail = (status: number, error: string) =>
  HttpServerResponse.jsonUnsafe({ error }, { status, headers });
const isForbidden = Schema.is(Scm.ScmForbidden);
const isNotFound = Schema.is(Scm.ScmNotFound);
const isConflict = Schema.is(Scm.ScmConflict);
const isBadRequest = Schema.is(Scm.ScmBadRequest);
const isGitCommandError = Schema.is(GitCommandError);
const isGitManagerError = Schema.is(GitManagerError);

const route = <I, A, E>(
  method: "GET" | "POST",
  path: `/api/scm/${string}`,
  schema: Schema.ConstraintDecoder<I, never>,
  select: (scm: Scm.ScmService["Service"]) => (input: I) => Effect.Effect<A, E>,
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
      const scope = method === "GET" ? AuthOrchestrationReadScope : AuthSourceControlWriteScope;
      if (!session.success.scopes.includes(scope)) return fail(403, "scope_required");
      // Do not accept simple cross-origin form posts as JSON in cookie-authenticated sessions.
      if (
        method === "POST" &&
        request.headers["content-type"]?.split(";", 1)[0]?.trim().toLowerCase() !==
          "application/json"
      ) {
        return fail(400, "expected_json");
      }
      const service = yield* Scm.ScmService;
      const input: Effect.Effect<
        I,
        Schema.SchemaError | HttpServerError.HttpServerError,
        HttpServerRequest.HttpServerRequest | HttpServerRequest.ParsedSearchParams
      > =
        method === "GET"
          ? Effect.flatMap(HttpServerRequest.ParsedSearchParams, Schema.decodeUnknownEffect(schema))
          : HttpServerRequest.schemaBodyJson(schema).pipe(
              Effect.provideService(HttpServerRequest.MaxBodySize, ByteSize.bytes(256 * 1024)),
            );
      const result = yield* input.pipe(Effect.flatMap(select(service)), Effect.result);
      if (result._tag === "Success")
        return HttpServerResponse.jsonUnsafe(result.success, { headers });
      const error = result.failure;
      if (isForbidden(error)) return fail(403, error.message);
      if (isNotFound(error)) return fail(404, error.message);
      if (isConflict(error)) return fail(409, error.message);
      if (isGitCommandError(error) || isGitManagerError(error))
        return fail(409, Scm.gitErrorDetail(error));
      if (isBadRequest(error)) return fail(400, error.message);
      if (Schema.isSchemaError(error) || HttpServerError.isHttpServerError(error))
        return fail(400, "invalid_request");
      yield* Effect.logWarning("SCM HTTP operation failed", { method, path });
      return fail(500, "internal_error");
    }),
  );

export const layer = Layer.mergeAll(
  route("GET", "/api/scm/status", C.ScmCwdInput, (scm) => scm.getStatus),
  route("GET", "/api/scm/diff", C.ScmDiffInput, (scm) => scm.getDiff),
  route("GET", "/api/scm/branches", C.ScmCwdInput, (scm) => scm.listBranches),
  route("POST", "/api/scm/stage", C.ScmSelectionInput, (scm) => scm.stage),
  route("POST", "/api/scm/unstage", C.ScmSelectionInput, (scm) => scm.unstage),
  route("POST", "/api/scm/discard", C.ScmDiscardInput, (scm) => scm.discard),
  route("POST", "/api/scm/commit", C.ScmCommitInput, (scm) => scm.commit),
  route("POST", "/api/scm/push", C.ScmCwdInput, (scm) => scm.push),
  route("POST", "/api/scm/pull", C.ScmCwdInput, (scm) => scm.pull),
  route("POST", "/api/scm/fetch", C.ScmCwdInput, (scm) => scm.fetch),
  route("POST", "/api/scm/branch/switch", C.ScmBranchInput, (scm) => scm.switchBranch),
  route("POST", "/api/scm/branch/create", C.ScmBranchInput, (scm) => scm.createBranch),
).pipe(
  HttpRouter.provideRequest(
    Layer.effectContext(
      Effect.gen(function* () {
        return Context.make(Auth.EnvironmentAuth, yield* Auth.EnvironmentAuth).pipe(
          Context.add(Scm.ScmService, yield* Scm.ScmService),
        );
      }),
    ),
  ),
);
