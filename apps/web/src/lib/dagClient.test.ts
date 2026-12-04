import { RemoteEnvironmentAuthorization } from "@t3tools/client-runtime/authorization";
import {
  PrimaryConnectionTarget,
  RelayConnectionTarget,
  type PreparedConnection,
} from "@t3tools/client-runtime/connection";
import { ManagedRelay } from "@t3tools/client-runtime/relay";
import { EnvironmentId } from "@t3tools/contracts";
import { DagRunId } from "@t3tools/dag-orchestration/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { Atom } from "effect/reactivity";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";

import { DagHttpError, cancelRun, listRuns, subscribeDagEvents } from "./dagClient";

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
  environmentId: EnvironmentId.make("host"),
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
const dpop = (accessToken: string) =>
  ({ _tag: "Dpop", accessToken, expiresAtEpochMs: 4_000_000_000_000 }) as const;
const relayPrepared: PreparedConnection = {
  ...prepared,
  target: new RelayConnectionTarget({ environmentId: primary.environmentId, label: primary.label }),
  httpAuthorization: dpop("old"),
};
const runsUrl = new URL("/api/dag/runs", primary.httpBaseUrl);

function stubFetch() {
  const fetch = vi.fn<typeof globalThis.fetch>();
  vi.stubGlobal("fetch", fetch);
  return fetch;
}

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
  vi.resetAllMocks();
});

describe("DAG HTTP authentication", () => {
  it("uses the browser cookie even for cross-origin requests", async () => {
    const fetch = stubFetch().mockResolvedValueOnce(Response.json([]));
    await listRuns(prepared);
    expect(fetch).toHaveBeenCalledWith(
      runsUrl,
      expect.objectContaining({ credentials: "include" }),
    );
    expect(new Headers(fetch.mock.calls[0]?.[1]?.headers).has("authorization")).toBe(false);
  });

  it("sends Bearer without sending cookies", async () => {
    const fetch = stubFetch().mockResolvedValueOnce(Response.json([]));
    await listRuns({ ...prepared, httpAuthorization: { _tag: "Bearer", token: "desktop-token" } });
    expect(fetch.mock.calls[0]?.[1]?.credentials).toBe("omit");
    expect(new Headers(fetch.mock.calls[0]?.[1]?.headers).get("authorization")).toBe(
      "Bearer desktop-token",
    );
  });

  it("uses the current relay origin, signs the exact URL, and replaces a rejected token once", async () => {
    const fetch = stubFetch()
      .mockResolvedValueOnce(Response.json({ error: "unauthorized" }, { status: 401 }))
      .mockResolvedValueOnce(Response.json([]));
    const httpBaseUrl = "https://new-route.example.test";
    relay.authorizeDpopHttp
      .mockReturnValueOnce(Effect.succeed({ httpBaseUrl, httpAuthorization: dpop("old") }))
      .mockReturnValueOnce(Effect.succeed({ httpBaseUrl, httpAuthorization: dpop("fresh") }));
    relay.createProof
      .mockReturnValueOnce(Effect.succeed("first-proof"))
      .mockReturnValueOnce(Effect.succeed("second-proof"));
    await listRuns(relayPrepared);
    const url = `${httpBaseUrl}/api/dag/runs`;
    expect(relay.authorizeDpopHttp.mock.calls).toEqual([
      [{ expectedEnvironmentId: prepared.environmentId }],
      [{ expectedEnvironmentId: prepared.environmentId, rejectedAccessToken: "old" }],
    ]);
    expect(relay.createProof.mock.calls).toEqual([
      [{ method: "GET", url, accessToken: "old" }],
      [{ method: "GET", url, accessToken: "fresh" }],
    ]);
    expect(
      fetch.mock.calls.map(([input, init]) => {
        const headers = new Headers(init?.headers);
        return [input, init?.credentials, headers.get("authorization"), headers.get("dpop")];
      }),
    ).toEqual([
      [url, "omit", "DPoP old", "first-proof"],
      [url, "omit", "DPoP fresh", "second-proof"],
    ]);
  });

  it("keeps the direct origin and stops after a second 401", async () => {
    const fetch = stubFetch().mockImplementation(async () =>
      Response.json({ error: "unauthorized" }, { status: 401 }),
    );
    const directConnection = { connectionId: "local-credential", httpBaseUrl: primary.httpBaseUrl };
    relay.authorizeDirectDpopHttp
      .mockReturnValueOnce(Effect.succeed(dpop("old")))
      .mockReturnValueOnce(Effect.succeed(dpop("renewed")));
    relay.createProof.mockReturnValue(Effect.succeed("a-proof"));
    await expect(
      listRuns({ ...relayPrepared, httpAuthorization: { ...dpop("old"), directConnection } }),
    ).rejects.toMatchObject({ status: 401 });
    expect(fetch.mock.calls.map(([url]) => url)).toEqual([runsUrl.href, runsUrl.href]);
    expect(relay.authorizeDirectDpopHttp.mock.calls).toEqual([
      [directConnection, undefined],
      [directConnection, "old"],
    ]);
    expect(relay.authorizeDpopHttp).not.toHaveBeenCalled();
  });

  it("surfaces a server conflict as a typed HTTP error", async () => {
    stubFetch().mockResolvedValueOnce(
      Response.json({ error: "Run was cancelled." }, { status: 409 }),
    );
    const result = cancelRun(prepared, DagRunId.make("run-1"));
    await expect(result).rejects.toBeInstanceOf(DagHttpError);
    await expect(result).rejects.toMatchObject({ status: 409, message: "Run was cancelled." });
  });
});

describe("DAG events", () => {
  it("parses streamed frames across chunk and CRLF boundaries, reconnects, and cancels the reader", async () => {
    vi.useFakeTimers();
    const controller = new AbortController();
    const onEvent = vi.fn();
    const onConnectionChange = vi.fn();
    const cancel = vi.fn();
    const encoder = new TextEncoder();
    const fetch = stubFetch()
      .mockResolvedValueOnce(
        new Response(
          new ReadableStream({
            start(stream) {
              for (const chunk of [
                ": heartbeat\r",
                '\n\r\ndata: {"type":"run_',
                'changed",\r\ndata: "runId":"run-1"}\r\n\r',
                "\ndata: invalid\n\n",
              ])
                stream.enqueue(encoder.encode(chunk));
              stream.close();
            },
          }),
        ),
      )
      .mockResolvedValueOnce(
        new Response(
          new ReadableStream({
            start(stream) {
              stream.enqueue(encoder.encode('data: {"type":"needs_you","runId":"run-2"}\n\n'));
            },
            cancel,
          }),
        ),
      );
    const subscribing = subscribeDagEvents(prepared, {
      signal: controller.signal,
      onEvent,
      onConnectionChange,
    });
    await vi.advanceTimersByTimeAsync(999);
    expect(fetch).toHaveBeenCalledTimes(1);
    expect(onEvent.mock.calls).toEqual([[{ type: "run_changed", runId: "run-1" }]]);
    await vi.advanceTimersByTimeAsync(1);
    expect(fetch).toHaveBeenCalledTimes(2);
    expect(onEvent.mock.calls).toEqual([
      [{ type: "run_changed", runId: "run-1" }],
      [{ type: "needs_you", runId: "run-2" }],
    ]);
    expect(onConnectionChange.mock.calls).toEqual([[true], [false], [true]]);
    expect(new Headers(fetch.mock.calls[1]?.[1]?.headers).get("accept")).toBe("text/event-stream");
    controller.abort();
    await subscribing;
    await vi.advanceTimersByTimeAsync(20_000);
    expect(cancel).toHaveBeenCalledOnce();
    expect(fetch).toHaveBeenCalledTimes(2);
    expect(onConnectionChange).toHaveBeenLastCalledWith(false);
  });

  it.each([401, 403])("stops reconnecting after HTTP %d", async (status) => {
    vi.useFakeTimers();
    const fetch = stubFetch().mockResolvedValueOnce(Response.json({ error: "Denied" }, { status }));
    await expect(
      subscribeDagEvents(prepared, { onEvent: vi.fn(), signal: new AbortController().signal }),
    ).rejects.toMatchObject({ status });
    await vi.advanceTimersByTimeAsync(20_000);
    expect(fetch).toHaveBeenCalledOnce();
  });
});
