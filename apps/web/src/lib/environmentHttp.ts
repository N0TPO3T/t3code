import { RemoteEnvironmentAuthorization } from "@t3tools/client-runtime/authorization";
import type { PreparedConnection } from "@t3tools/client-runtime/connection";
import { ManagedRelay } from "@t3tools/client-runtime/relay";
import * as Effect from "effect/Effect";
import { AtomRegistry } from "effect/reactivity";
import { connectionAtomRuntime } from "~/connection/runtime";
import { appAtomRegistry } from "~/rpc/atomRegistry";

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

export async function authorizedFetch(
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

export async function consumeEvents(
  body: ReadableStream<Uint8Array>,
  onEvent: (data: string) => void,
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
          onEvent(data.join("\n"));
          data = [];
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

export function waitForReconnect(delay: number, signal: AbortSignal) {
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
