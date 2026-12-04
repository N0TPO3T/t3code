import { RemoteEnvironmentAuthorization } from "@t3tools/client-runtime/authorization";
import {
  PrimaryConnectionTarget,
  RelayConnectionTarget,
  type PreparedConnection,
} from "@t3tools/client-runtime/connection";
import { ManagedRelay } from "@t3tools/client-runtime/relay";
import { EnvironmentId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { Atom } from "effect/reactivity";
import { afterEach, expect, it, vi } from "vite-plus/test";

import { ScmHttpError, getDiff, getStatus, stage } from "./scmClient";

const relay = vi.hoisted(() => ({
  authorizeDpopHttp: vi.fn(),
  authorizeDirectDpopHttp: vi.fn(),
  createProof: vi.fn(),
}));
vi.mock("~/connection/runtime", () => {
  const unused = () => Effect.die("Unexpected authorization call");
  return {
    connectionAtomRuntime: Atom.runtime(
      Layer.mergeAll(
        Layer.succeed(RemoteEnvironmentAuthorization, {
          authorizeDpopHttp: relay.authorizeDpopHttp,
          authorizeDirectDpopHttp: relay.authorizeDirectDpopHttp,
          authorizeBearer: unused,
          authorizeDpop: unused,
          authorizeDirectDpop: unused,
          rememberCheckedDescriptor: unused,
          renewDpopBeforeExpiry: unused,
        }),
        Layer.succeed(ManagedRelay.ManagedRelayDpopSigner, {
          thumbprint: Effect.succeed("thumbprint"),
          createProof: relay.createProof,
        }),
      ),
    ),
  };
});

const primary = {
  environmentId: EnvironmentId.make("scm-host"),
  label: "Host",
  httpBaseUrl: "https://host.example.test/",
  wsBaseUrl: "wss://host.example.test/",
};
const prepared: PreparedConnection = {
  ...primary,
  target: new PrimaryConnectionTarget(primary),
  socketUrl: primary.wsBaseUrl,
  httpAuthorization: null,
};
const cwd = "/git/目录 &?#";
const diff = { diff: "+changes", isBinary: false, isTruncated: false };
const dpop = (accessToken: string) =>
  ({ _tag: "Dpop", accessToken, expiresAtEpochMs: 4_000_000_000_000 }) as const;
const relayPrepared: PreparedConnection = {
  ...prepared,
  target: new RelayConnectionTarget({ environmentId: primary.environmentId, label: primary.label }),
  httpAuthorization: dpop("old"),
};

afterEach(() => {
  vi.unstubAllGlobals();
  vi.resetAllMocks();
});

it("encodes exact paths and includes cookies without a token or redirect", async () => {
  const fetch = vi.fn<typeof globalThis.fetch>().mockResolvedValueOnce(Response.json(diff));
  vi.stubGlobal("fetch", fetch);
  const path = "-中文 &foo#bar+?";
  expect(await getDiff(prepared, { cwd, path, scope: "unstaged" })).toEqual(diff);
  const [target, init] = fetch.mock.calls[0]!;
  const url = new URL(String(target));
  expect(url.pathname).toBe("/api/scm/diff");
  expect(Object.fromEntries(url.searchParams)).toEqual({ cwd, path, scope: "unstaged" });
  expect(init).toMatchObject({ credentials: "include", redirect: "error", cache: "no-store" });
  expect(new Headers(init?.headers).has("authorization")).toBe(false);
});

it("uses Bearer without cookies and exposes typed API conflicts", async () => {
  const fetch = vi
    .fn<typeof globalThis.fetch>()
    .mockResolvedValueOnce(Response.json({ error: "No staged changes." }, { status: 409 }));
  vi.stubGlobal("fetch", fetch);
  const result = stage(
    { ...prepared, httpAuthorization: { _tag: "Bearer", token: "access" } },
    { cwd, paths: ["-flag.txt"] },
  );
  await expect(result).rejects.toBeInstanceOf(ScmHttpError);
  await expect(result).rejects.toMatchObject({ status: 409, message: "No staged changes." });
  const [target, init] = fetch.mock.calls[0]!;
  expect(String(target)).toBe("https://host.example.test/api/scm/stage");
  expect(init).toMatchObject({
    credentials: "omit",
    method: "POST",
    body: JSON.stringify({ cwd, paths: ["-flag.txt"] }),
  });
  expect(new Headers(init?.headers).get("authorization")).toBe("Bearer access");
});

it("signs the current relay URL and retries a rejected DPoP token exactly once", async () => {
  const httpBaseUrl = "https://relay-route.example.test/";
  const fetch = vi
    .fn<typeof globalThis.fetch>()
    .mockResolvedValueOnce(Response.json({ error: "unauthorized" }, { status: 401 }))
    .mockResolvedValueOnce(Response.json(diff));
  vi.stubGlobal("fetch", fetch);
  relay.authorizeDpopHttp
    .mockReturnValueOnce(Effect.succeed({ httpBaseUrl, httpAuthorization: dpop("old") }))
    .mockReturnValueOnce(Effect.succeed({ httpBaseUrl, httpAuthorization: dpop("fresh") }));
  relay.createProof
    .mockReturnValueOnce(Effect.succeed("proof-1"))
    .mockReturnValueOnce(Effect.succeed("proof-2"));
  const input = { cwd, path: "file", scope: "staged" } as const;
  expect(await getDiff(relayPrepared, input)).toEqual(diff);
  const url = `${httpBaseUrl}api/scm/diff?${new URLSearchParams(input)}`;
  expect(relay.authorizeDpopHttp.mock.calls).toEqual([
    [{ expectedEnvironmentId: primary.environmentId }],
    [{ expectedEnvironmentId: primary.environmentId, rejectedAccessToken: "old" }],
  ]);
  expect(relay.createProof.mock.calls).toEqual([
    [{ method: "GET", url, accessToken: "old" }],
    [{ method: "GET", url, accessToken: "fresh" }],
  ]);
  expect(
    fetch.mock.calls.map(([input, init]) => {
      const headers = new Headers(init?.headers);
      return [
        input,
        init?.credentials,
        init?.redirect,
        headers.get("authorization"),
        headers.get("dpop"),
      ];
    }),
  ).toEqual([
    [url, "omit", "error", "DPoP old", "proof-1"],
    [url, "omit", "error", "DPoP fresh", "proof-2"],
  ]);
});

it("keeps direct DPoP on its origin and stops after the second 401", async () => {
  const fetch = vi
    .fn<typeof globalThis.fetch>()
    .mockImplementation(async () => new Response("not JSON", { status: 401 }));
  vi.stubGlobal("fetch", fetch);
  const directConnection = { connectionId: "direct-credential", httpBaseUrl: primary.httpBaseUrl };
  relay.authorizeDirectDpopHttp
    .mockReturnValueOnce(Effect.succeed(dpop("old")))
    .mockReturnValueOnce(Effect.succeed(dpop("new")));
  relay.createProof.mockReturnValue(Effect.succeed("proof"));
  await expect(
    getStatus({ ...relayPrepared, httpAuthorization: { ...dpop("old"), directConnection } }, cwd),
  ).rejects.toMatchObject({ status: 401, message: expect.stringContaining("HTTP 401") });
  expect(relay.authorizeDirectDpopHttp.mock.calls).toEqual([
    [directConnection, undefined],
    [directConnection, "old"],
  ]);
  expect(fetch.mock.calls.map(([url]) => new URL(String(url)).origin)).toEqual([
    "https://host.example.test",
    "https://host.example.test",
  ]);
});
