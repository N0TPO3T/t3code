import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  MessageId,
  NodeId,
  ProjectId,
  ProviderInstanceId,
  ProviderSessionId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { ProviderAdapterV2RuntimePolicy } from "@t3tools/provider-core/server/ProviderAdapter";
import { writeFakeCli } from "@t3tools/provider-testing/fakeCli";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import { resolveSelfInvocation } from "@t3tools/shared/nodeRuntime";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { DshSettings } from "../settings.ts";
import { makeDshAdapterV2, DSH_DRIVER_KIND } from "../testing.ts";

const services = TestProviderHost.layer({ runBackgroundWork: false }).pipe(
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  Layer.provideMerge(IdAllocator.layer),
  Layer.provideMerge(McpProviderSessions.layer),
);
const decodeSettings = Schema.decodeUnknownSync(DshSettings);

const agent = String.raw`
import { appendFileSync } from "node:fs";
import { createInterface } from "node:readline";
const log = (data) => appendFileSync(process.env.DSH_WIRE_LOG, JSON.stringify(data) + "\n");
const wire = (data) => console.log(JSON.stringify({ jsonrpc: "2.0", ...data }));
const base = '["mock","base"]';
const fast = '["mock","fast"]';
let model = base;
let effort = "high";
let prompt;
const select = (id, category, currentValue, values) => ({
  id, name: id, type: "select", category, currentValue,
  options: values.map((value) => ({ value, name: value })),
});
const configOptions = () => [
  select("model", "model", model, [base, fast, '["other","fast"]']),
  select("reasoning_effort", "thought_level", effort, model === base ? ["high"] : ["high", "low"]),
];
log(process.argv.slice(2));
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method, params, result } = JSON.parse(line);
  if (method === "initialize") {
    wire({ id, result: { protocolVersion: 1, agentCapabilities: { sessionCapabilities: { resume: {} } } } });
  } else if (method === "session/new" || method === "session/resume") {
    log({ method, sessionId: params.sessionId });
    wire({ id, result: { sessionId: "dsh-session", configOptions: configOptions() } });
  } else if (method === "session/set_config_option") {
    if (params.configId === "model") model = params.value;
    if (params.configId === "reasoning_effort") effort = params.value;
    wire({ id, result: { configOptions: configOptions() } });
  } else if (method === "session/prompt") {
    log({ method });
    prompt = id;
    wire({ id: "permit", method: "session/request_permission", params: {
      sessionId: "dsh-session",
      toolCall: { toolCallId: "execute-1", kind: "execute", title: "Run sample" },
      options: [{ optionId: "allow-once", name: "Allow", kind: "allow_once" }, { optionId: "reject-once", name: "Reject", kind: "reject_once" }],
    } });
  } else if (id === "permit") {
    log(result.outcome);
    wire({ method: "session/update", params: { sessionId: "dsh-session", update: {
      sessionUpdate: "agent_message_chunk", content: { type: "text", text: JSON.parse(model).join("/") + ":" + effort },
    } } });
    wire({ id: prompt, result: { stopReason: "end_turn" } });
  } else if (id !== undefined) {
    wire({ id, error: { code: -32601, message: "Unexpected method" } });
  }
}
`;

it.live.each(["approval-required", "full-access"] as const)("runs a DSH turn in %s mode", (mode) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const cwd = yield* fs.makeTempDirectoryScoped();
    const wireLog = path.join(cwd, "wire.ndjson");
    const binaryPath = writeFakeCli({
      directory: cwd,
      name: "dsh",
      source: agent,
      env: { DSH_WIRE_LOG: wireLog },
    });
    const adapter = yield* makeDshAdapterV2({
      instanceId: ProviderInstanceId.make("dsh"),
      selfInvocation: yield* resolveSelfInvocation(),
      settings: decodeSettings({ binaryPath, extraArgs: '--patch "fake patch.yml"' }),
      environment: { ...process.env, DSH_HOME: cwd },
    });
    const instanceId = ProviderInstanceId.make(DSH_DRIVER_KIND);
    const threadId = ThreadId.make("thread-dsh");
    const modelSelection = {
      instanceId,
      model: "mock/fast",
      options: [{ id: "reasoning_effort", value: "low" }],
    };
    const runtimePolicy = ProviderAdapterV2RuntimePolicy.make({
      runtimeMode: mode,
      cwd,
      interactionMode: "default",
    });
    const session = yield* adapter.openSession({
      threadId,
      providerSessionId: ProviderSessionId.make("session-dsh"),
      runtimePolicy,
      modelSelection,
      ...(mode === "full-access" ? { initialNativeThreadId: "dsh-session" } : {}),
    });
    const providerThread = yield* session.ensureThread({ threadId, modelSelection, runtimePolicy });
    const now = yield* DateTime.now;
    const turn = (ordinal: number, text: string, selection = modelSelection) =>
      session.startTurn({
        appThread: {
          createdBy: "user",
          creationSource: "web",
          id: threadId,
          projectId: ProjectId.make("dsh-project"),
          title: "DSH",
          providerInstanceId: instanceId,
          modelSelection: selection,
          runtimeMode: runtimePolicy.runtimeMode,
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          activeProviderThreadId: providerThread.id,
          lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
        threadId,
        runId: RunId.make(`run-${ordinal}`),
        runOrdinal: ordinal,
        providerTurnOrdinal: ordinal,
        attemptId: RunAttemptId.make(`attempt-${ordinal}`),
        rootNodeId: NodeId.make(`node-${ordinal}`),
        providerThread,
        message: {
          createdBy: "user",
          creationSource: "web",
          messageId: MessageId.make(`message-${ordinal}`),
          text,
          attachments: [],
        },
        modelSelection: selection,
        runtimePolicy,
      });

    for (const [ordinal, model] of [
      [1, "removed/fast"],
      [2, "fast"],
    ] as const) {
      expect(
        yield* Effect.flip(turn(ordinal, "must not be submitted", { ...modelSelection, model })),
      ).toMatchObject({ _tag: "ProviderAdapterTurnStartError", refusedBeforePrompt: true });
    }
    yield* turn(3, "hello");
    let prompts = 0;
    const events = yield* session.events.pipe(
      Stream.tap((event) => {
        if (event.type !== "runtime_request.updated" || event.runtimeRequest.status !== "pending") {
          return Effect.void;
        }
        prompts++;
        return session.respondToRuntimeRequest({
          requestId: event.runtimeRequest.id,
          decision: "decline",
        });
      }),
      Stream.takeUntil((event) => event.type === "turn.terminal"),
      Stream.runCollect,
    );
    expect(prompts).toBe(mode === "approval-required" ? 1 : 0);
    expect(events).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          type: "message.updated",
          message: expect.objectContaining({ text: "mock/fast:low" }),
        }),
        expect.objectContaining({ type: "turn.terminal", status: "completed" }),
      ]),
    );
    const log = (yield* fs.readFileString(wireLog))
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line));
    expect(log).toEqual([
      ["--profile", "acp", "--patch", "fake patch.yml"],
      mode === "full-access"
        ? { method: "session/resume", sessionId: "dsh-session" }
        : { method: "session/new" },
      { method: "session/prompt" },
      { outcome: "selected", optionId: mode === "full-access" ? "allow-once" : "reject-once" },
    ]);
  }).pipe(Effect.provide(services)),
);
