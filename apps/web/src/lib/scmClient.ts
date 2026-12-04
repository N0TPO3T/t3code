import { RemoteEnvironmentAuthorization } from "@t3tools/client-runtime/authorization";
import type { PreparedConnection } from "@t3tools/client-runtime/connection";
import { ManagedRelay } from "@t3tools/client-runtime/relay";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { AtomRegistry } from "effect/reactivity";
import { msg } from "gt-react";

import { connectionAtomRuntime } from "~/connection/runtime";
import { m } from "~/i18n/messages";
import { appAtomRegistry } from "~/rpc/atomRegistry";
import * as C from "../../../server/src/scm/ScmContracts";

export type {
  ScmDiffScope,
  ScmStatus,
  ScmFileEntry,
  ScmDiffResult,
  ScmBranchesResult,
} from "../../../server/src/scm/ScmContracts";

export class ScmHttpError extends Schema.TaggedError<
  ScmHttpError,
  { readonly brand: unique symbol }
>()("ScmHttpError", { status: Schema.Number, message: Schema.String }) {}

const decodeError = Schema.decodeUnknownSync(Schema.Struct({ error: Schema.String }));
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
  method: Method,
  path: string,
  input?: unknown,
  signal?: AbortSignal,
): Promise<Response> {
  const auth = prepared.httpAuthorization;
  const headers = new Headers({ Accept: "application/json" });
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
    const signed = new Headers(headers);
    signed.set("Authorization", `DPoP ${token}`);
    signed.set("DPoP", proof);
    return { response: await fetch(url, { ...init, headers: signed }), token };
  };
  const { response, token } = await attempt();
  if (response.status !== 401) return response;
  await response.body?.cancel();
  return (await attempt(token)).response;
}

async function json<A>(
  prepared: PreparedConnection,
  method: Method,
  path: string,
  schema: Schema.ConstraintDecoder<A, never>,
  input?: unknown,
  signal?: AbortSignal,
): Promise<A> {
  const response = await authorizedFetch(prepared, method, `/api/scm/${path}`, input, signal);
  if (!response.ok) {
    let message;
    try {
      message = decodeError(await response.json()).error;
    } catch {
      message = m(msg`Source control request failed (HTTP ${{ status: response.status }}).`);
    }
    throw new ScmHttpError({ status: response.status, message });
  }
  return Schema.decodeUnknownSync(schema)(await response.json());
}

export const getStatus = (prepared: PreparedConnection, cwd: string, signal?: AbortSignal) =>
  json(prepared, "GET", `status?${new URLSearchParams({ cwd })}`, C.ScmStatus, undefined, signal);
export const getDiff = (
  prepared: PreparedConnection,
  input: typeof C.ScmDiffInput.Type,
  signal?: AbortSignal,
) =>
  json(
    prepared,
    "GET",
    `diff?${new URLSearchParams({ ...input })}`,
    C.ScmDiffResult,
    undefined,
    signal,
  );
export const listBranches = (prepared: PreparedConnection, cwd: string, signal?: AbortSignal) =>
  json(
    prepared,
    "GET",
    `branches?${new URLSearchParams({ cwd })}`,
    C.ScmBranchesResult,
    undefined,
    signal,
  );
export const stage = (prepared: PreparedConnection, input: typeof C.ScmSelectionInput.Type) =>
  json(prepared, "POST", "stage", C.ScmStatus, input);
export const unstage = (prepared: PreparedConnection, input: typeof C.ScmSelectionInput.Type) =>
  json(prepared, "POST", "unstage", C.ScmStatus, input);
export const discard = (prepared: PreparedConnection, input: typeof C.ScmDiscardInput.Type) =>
  json(prepared, "POST", "discard", C.ScmStatus, input);
export const commit = (prepared: PreparedConnection, input: typeof C.ScmCommitInput.Type) =>
  json(prepared, "POST", "commit", C.ScmCommitResult, input);
export const push = (prepared: PreparedConnection, cwd: string) =>
  json(prepared, "POST", "push", C.ScmStatus, { cwd });
export const pull = (prepared: PreparedConnection, cwd: string) =>
  json(prepared, "POST", "pull", C.ScmPullResult, { cwd });
export const fetchRemote = (prepared: PreparedConnection, cwd: string) =>
  json(prepared, "POST", "fetch", C.ScmStatus, { cwd });
export const switchBranch = (prepared: PreparedConnection, input: typeof C.ScmBranchInput.Type) =>
  json(prepared, "POST", "branch/switch", C.ScmStatus, input);
export const createBranch = (prepared: PreparedConnection, input: typeof C.ScmBranchInput.Type) =>
  json(prepared, "POST", "branch/create", C.ScmStatus, input);
