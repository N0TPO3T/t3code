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
import type { ProviderTurnId } from "@t3tools/contracts";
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
import { OmpSettings } from "../settings.ts";
import {
  makeOmpAcpRuntime,
  makeOmpAdapterV2,
  OMP_DRIVER_KIND,
  OMP_SUPPORTED_RUNTIME_MODES,
} from "../testing.ts";

const services = TestProviderHost.layer({ runBackgroundWork: false }).pipe(
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  Layer.provideMerge(IdAllocator.layer),
  Layer.provideMerge(McpProviderSessions.layer),
);
const decodeSettings = Schema.decodeUnknownSync(OmpSettings);

const agent = String.raw`
import { appendFileSync } from "node:fs";
import { createInterface } from "node:readline";
const wire = (frame) => console.log(JSON.stringify({ jsonrpc: "2.0", ...frame }));
const update = (sessionUpdate, fields) => wire({ method: "session/update", params: { sessionId: "omp-session", update: { sessionUpdate, ...fields } } });
const chunk = (type, text) => update(type, { content: { type: "text", text } });
const finish = (stopReason) => wire({ id: prompt, result: { stopReason } });
const record = (data) => appendFileSync(process.env.OMP_WIRE_LOG, JSON.stringify(data) + "\n");
let model = "mock/base", thinking = "high", prompt;
const choices = (values) => values.map((value) => ({ name: value, value }));
const configOptions = () => [
  { id: "model", name: "Model", category: "model", type: "select", currentValue: model, options: choices(["mock/base", "mock/fast"]) },
  { id: "thinking", name: "Thinking", category: "thought_level", type: "select", currentValue: thinking, options: choices(model === "mock/base" ? ["high"] : ["high", "low"]) },
];
record(process.argv.slice(2));
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method, params, result } = JSON.parse(line);
  switch (method) {
    case "initialize":
      wire({ id, result: { protocolVersion: 1, agentCapabilities: { loadSession: true, mcpCapabilities: { http: true }, sessionCapabilities: { resume: {} } } } });
      break;
    case "session/new": case "session/load": case "session/resume":
      record({ method, sessionId: params.sessionId });
      wire({ id, result: { sessionId: "omp-session", configOptions: configOptions() } });
      break;
    case "session/set_config_option":
      record(params);
      if (params.configId === "model") {
        model = params.value;
        thinking = "high";
      }
      if (params.configId === "thinking") thinking = params.value;
      wire({ id, result: { configOptions: configOptions() } });
      break;
    case "session/prompt":
      prompt = id;
      if (params.prompt.some((block) => block.text?.includes("use-default"))) {
        chunk("agent_message_chunk", model + ":" + thinking);
        finish("end_turn");
        break;
      }
      chunk("agent_thought_chunk", "Thinking through the test");
      chunk("agent_message_chunk", "Streaming reply");
      if (params.prompt.some((block) => block.text?.includes("interrupt-me"))) break;
      update("tool_call", { toolCallId: "tool-1", title: "Write MCP request", kind: "edit", status: "completed", rawInput: { path: "xd://mcp__t3-code_delegate_task", content: '{"task":"test"}' } });
      wire({ id: "approve", method: "session/request_permission", params: {
        sessionId: "omp-session", toolCall: { toolCallId: "bash-1", kind: "execute", title: "Run sample" },
        options: [{ optionId: "native-allow", name: "Allow", kind: "allow_once" }, { optionId: "native-reject", name: "Reject", kind: "reject_once" }],
      } });
      break;
    case "session/cancel":
      record({ method });
      finish("cancelled");
      break;
    case undefined:
      if (id === "approve") {
        record(result);
        wire({ id: "decline", method: "session/request_permission", params: {
          sessionId: "omp-session", toolCall: { toolCallId: "bash-2", kind: "execute", title: "Run sample 2" },
          options: [{ optionId: "native-allow", name: "Allow", kind: "allow_once" }, { optionId: "native-reject", name: "Reject", kind: "reject_once" }],
        } });
      } else if (id === "decline") {
        record(result);
        wire({ id: "ask", method: "elicitation/create", params: { sessionId: "omp-session", mode: "form", message: "Pick", requestedSchema: { type: "object", properties: {
          q0: { type: "string", title: "Pick a shape", oneOf: [{ const: "oval-id", title: "Oval" }] },
          q0__other: { type: "string", title: "Other (type your own)" },
        } } } });
      } else if (id === "ask") {
        record(result);
        finish("end_turn");
      }
      break;
    default: if (id !== undefined) wire({ id, error: { code: -32601, message: "Unsupported fixture method" } });
  }
}
`;

it.live("streams, translates native requests, interrupts and resumes OMP sessions", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const cwd = yield* fs.makeTempDirectoryScoped();
    const wireLog = path.join(cwd, "wire.ndjson");
    const binaryPath = writeFakeCli({
      directory: cwd,
      name: "omp",
      source: agent,
      env: { OMP_WIRE_LOG: wireLog },
    });
    const instanceId = ProviderInstanceId.make(OMP_DRIVER_KIND);
    const threadId = ThreadId.make("thread-omp");
    const adapter = yield* makeOmpAdapterV2({
      instanceId,
      selfInvocation: yield* resolveSelfInvocation(),
      settings: decodeSettings({ enabled: true, binaryPath, launchArgs: "--offline" }),
      environment: process.env,
    });
    const modelSelection = {
      instanceId,
      model: "mock/fast",
      options: [{ id: "thinking", value: "low" }],
    };
    const open = (runtimeMode: (typeof OMP_SUPPORTED_RUNTIME_MODES)[number], load = false) => {
      const runtimePolicy = ProviderAdapterV2RuntimePolicy.make({
        runtimeMode,
        cwd,
        interactionMode: "default",
      });
      return Effect.map(
        adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make(`omp-${runtimeMode}`),
          runtimePolicy,
          modelSelection,
          ...(load ? { initialNativeThreadId: "omp-session" } : {}),
        }),
        (session) => ({ session, runtimePolicy }),
      );
    };
    yield* Effect.gen(function* () {
      const { session, runtimePolicy } = yield* open("approval-required");
      const providerThread = yield* session.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy,
      });
      expect(session.providerSession.capabilities).toMatchObject({
        sessions: { supportsProviderSwitchingViaHandoff: true },
        threads: { canReadThreadSnapshot: true },
        tools: { supportsMcpTools: true },
      });
      const now = yield* DateTime.now;
      const turn = (ordinal: number, text: string, selection = modelSelection) =>
        session.startTurn({
          appThread: {
            createdBy: "user",
            creationSource: "web",
            id: threadId,
            projectId: ProjectId.make("omp-project"),
            title: "OMP",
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
      yield* turn(1, "hello");
      let approvals = 0;
      const events = yield* session.events.pipe(
        Stream.tap((event) => {
          if (event.type !== "runtime_request.updated" || event.runtimeRequest.status !== "pending")
            return Effect.void;
          const requestId = event.runtimeRequest.id;
          return event.runtimeRequest.kind === "user_input"
            ? session.respondToRuntimeRequest({ requestId, answers: { q0: "free text" } })
            : session.respondToRuntimeRequest({
                requestId,
                decision: approvals++ === 0 ? "accept" : "decline",
              });
        }),
        Stream.takeUntil((event) => event.type === "turn.terminal"),
        Stream.runCollect,
      );
      expect(events).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            type: "turn_item.updated",
            turnItem: expect.objectContaining({
              type: "reasoning",
              text: "Thinking through the test",
            }),
          }),
          expect.objectContaining({
            type: "message.updated",
            message: expect.objectContaining({ text: "Streaming reply" }),
          }),
          expect.objectContaining({
            type: "turn_item.updated",
            turnItem: expect.objectContaining({
              type: "dynamic_tool",
              toolName: "t3-code.delegate_task",
              input: { task: "test" },
            }),
          }),
          expect.objectContaining({ type: "turn.terminal", status: "completed" }),
        ]),
      );
      yield* turn(2, "interrupt-me");
      const stopped = yield* Effect.gen(function* () {
        let providerTurnId: ProviderTurnId | undefined;
        let requested = false;
        return yield* session.events.pipe(
          Stream.tap((event) => {
            if (event.type === "provider_turn.updated") providerTurnId = event.providerTurn.id;
            if (event.type !== "message.updated" || requested || providerTurnId === undefined)
              return Effect.void;
            requested = true;
            return session.interruptTurn({ providerThread, providerTurnId });
          }),
          Stream.filter((event) => event.type === "turn.terminal"),
          Stream.runHead,
        );
      });
      expect(stopped).toMatchObject({ _tag: "Some", value: { status: "interrupted" } });

      yield* turn(3, "use-default", {
        instanceId,
        model: "default",
        options: [{ id: "thinking", value: "minimal" }],
      });
      const defaultEvents = yield* session.events.pipe(
        Stream.takeUntil((event) => event.type === "turn.terminal"),
        Stream.runCollect,
      );
      expect(defaultEvents).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            type: "message.updated",
            message: expect.objectContaining({ text: "mock/base:high" }),
          }),
          expect.objectContaining({ type: "turn.terminal", status: "completed" }),
        ]),
      );
    }).pipe(Effect.scoped);
    for (const mode of ["auto-accept-edits", "full-access"] as const) {
      yield* Effect.scoped(
        Effect.gen(function* () {
          const { session, runtimePolicy } = yield* open(mode, true);
          yield* session.ensureThread({ threadId, modelSelection, runtimePolicy });
        }),
      );
    }
    const log = yield* fs.readFileString(wireLog);
    expect(log).toContain('["acp","--approval-mode=always-ask","--offline"]');
    expect(log).toContain('["acp","--approval-mode=write","--offline"]');
    expect(log).toContain('["acp","--approval-mode=yolo","--offline"]');
    expect(log).toContain('"configId":"model","value":"mock/fast"');
    expect(log).toContain('"configId":"thinking","value":"low"');
    expect(log).not.toContain('"configId":"model","value":"default"');
    expect(log).not.toContain('"configId":"thinking","value":"minimal"');
    expect(log).toContain('"optionId":"native-allow"');
    expect(log).toContain('"optionId":"native-reject"');
    expect(log).toContain('"q0__other":"free text"');
    expect(log).toContain('"method":"session/cancel"');
    expect(log).toMatch(/"method":"session\/(?:load|resume)","sessionId":"omp-session"/);
  }).pipe(Effect.provide(services)),
);

it.effect("rejects unsafe launch flags before the ACP runtime can spawn", () =>
  Effect.gen(function* () {
    const error = yield* Effect.flip(
      makeOmpAcpRuntime(
        {
          cwd: "/work",
          runtimePolicy: ProviderAdapterV2RuntimePolicy.make({
            runtimeMode: "approval-required",
            interactionMode: "default",
            cwd: "/work",
          }),
          clientCapabilities: {},
          clientInfo: { name: "t3-code", version: "0.0.0" },
          mcpServers: [],
          protocolLogging: {},
          onTermination: () => Effect.void,
        },
        { binaryPath: "omp", launchArgs: "--approval-mode=yolo" },
        {},
      ),
    );
    expect(error).toMatchObject({
      _tag: "AcpRequestError",
      code: -32602,
      message: expect.stringContaining("--approval-mode"),
    });
  }).pipe(Effect.provide(services)),
);
