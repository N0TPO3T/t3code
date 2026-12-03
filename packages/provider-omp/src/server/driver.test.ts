import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ProviderInstanceId, ProviderSessionId, ThreadId } from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import { ProviderAdapterV2RuntimePolicy } from "@t3tools/provider-core/server/ProviderAdapter";
import { writeFakeCli } from "@t3tools/provider-testing/fakeCli";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import { OmpDriver } from "./driver.ts";

const services = TestProviderHost.layer({ runBackgroundWork: false }).pipe(
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  Layer.provideMerge(IdAllocator.layer),
  Layer.provideMerge(McpProviderSessions.layer),
  Layer.provideMerge(
    Layer.succeed(
      ProviderEventLoggers.ProviderEventLoggers,
      ProviderEventLoggers.NoOpProviderEventLoggers,
    ),
  ),
);

it.live("refreshes the configured instance health and retains its identity", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const home = yield* fs.makeTempDirectoryScoped();
    const instanceId = ProviderInstanceId.make("work-omp");
    const binaryPath = path.join(home, "omp");
    const config = { ...OmpDriver.defaultConfig(), binaryPath: "~/omp" };
    expect(config.enabled).toBe(false);
    const instance = yield* OmpDriver.create({
      instanceId,
      config,
      enabled: true,
      displayName: "Work OMP",
      environment: [],
    }).pipe(Effect.provideService(HostProcess.HomeDirectory, home));
    const before = yield* instance.snapshot.refresh;
    expect(before).toMatchObject({
      instanceId,
      driver: "omp",
      displayName: "Work OMP",
      installed: false,
    });
    const launcher = writeFakeCli({
      directory: home,
      name: "omp",
      source: `
if (process.argv[2] === "--version") console.log("omp/19.3.0");
else if (process.argv[2] === "models") console.log('{"models":[{"provider":"mock","selector":"mock/fast","name":"Fast"}]}');
else console.log('{"value":null}');
`,
    });
    if (launcher !== binaryPath) {
      // The Windows CLI resolver also accepts the extensionless configured path.
      expect(launcher).toBe(`${binaryPath}.cmd`);
    }
    const after = yield* instance.snapshot.refresh;
    expect(after).toMatchObject({
      instanceId,
      driver: "omp",
      displayName: "Work OMP",
      version: "19.3.0",
      status: "ready",
      supportsTextGeneration: false,
    });
    expect(after.models).toContainEqual(expect.objectContaining({ slug: "mock/fast" }));
    expect(
      yield* Effect.flip(instance.textGeneration.generateTranscriptionPostProcessing({} as never)),
    ).toMatchObject({ operation: "generateTranscriptionPostProcessing" });
  }).pipe(Effect.provide(services)),
);

it.live("isolates ambient credentials on both the passive and ACP paths of each instance", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const cwd = yield* fs.makeTempDirectoryScoped();
    const agentDirectory = path.join(cwd, "omp-agent");
    const inherited = yield* HostProcess.Environment;
    const hostPath = inherited.PATH ?? inherited.Path;
    const inheritedCredentials = {
      AWS_BEARER_TOKEN_BEDROCK: "host-bedrock",
      DEEPSEEK_API_KEY: "host-deepseek",
      KIMI_API_KEY: "host-kimi",
      MOONSHOT_API_KEY: "host-moonshot",
      GOOGLE_CLOUD_PROJECT: "host-project",
      GOOGLE_CLOUD_LOCATION: "host-region",
      OPENAI_API_KEY: "host-openai",
      ANTHROPIC_API_KEY: "host-anthropic",
      OMP_PROFILE: "host-profile",
      CUSTOM_VENDOR_API_KEY: "host-custom",
    };
    const operational = {
      PATH: hostPath,
      HOME: cwd,
      PI_CODING_AGENT_DIR: agentDirectory,
      HTTPS_PROXY: "http://proxy.invalid",
      T3CODE_OMP_PROBE_TIMEOUT_MS: "12000",
    };
    const names = [...Object.keys(inheritedCredentials), ...Object.keys(operational)];
    const host = {
      ...inherited,
      ...inheritedCredentials,
      ...operational,
    };
    const runtimePolicy = ProviderAdapterV2RuntimePolicy.make({
      runtimeMode: "approval-required",
      interactionMode: "default",
      cwd,
    });
    for (const configured of [false, true]) {
      const name = configured ? "configured-omp" : "unconfigured-omp";
      const log = path.join(cwd, name + ".log");
      const binaryPath = writeFakeCli({
        directory: cwd,
        name,
        env: { OMP_ENV_LOG: log, OMP_TEST_ENV_NAMES: names.join(",") },
        source: String.raw`
import { appendFileSync } from "node:fs";
import { createInterface } from "node:readline";
const [command] = process.argv.slice(2);
const observed = process.env.OMP_TEST_ENV_NAMES.split(",").map((name) => process.env[name] ?? "");
appendFileSync(process.env.OMP_ENV_LOG, [command, ...observed].join("|") + "\n");
if (command === "--version") console.log("omp/19.3.0");
else if (command === "models") console.log('{"models":[{"provider":"mock","selector":"mock/fast","name":"Fast"}]}');
else if (command === "config") console.log('{"value":null}');
else if (command === "acp") {
  for await (const line of createInterface({ input: process.stdin })) {
    const { id, method } = JSON.parse(line);
    if (id === undefined) continue;
    const result = method === "initialize" ? { protocolVersion: 1 }
      : method === "session/new" ? { sessionId: "omp-session" } : {};
    console.log(JSON.stringify({ jsonrpc: "2.0", id, result }));
  }
}
`,
      });
      const instanceId = ProviderInstanceId.make(name);
      yield* Effect.gen(function* () {
        const instance = yield* OmpDriver.create({
          instanceId,
          displayName: undefined,
          config: { ...OmpDriver.defaultConfig(), binaryPath },
          enabled: true,
          environment: configured
            ? [{ name: "DEEPSEEK_API_KEY", value: "instance-deepseek", sensitive: true }]
            : [],
        });
        expect((yield* instance.snapshot.refresh).status).toBe("ready");
        const threadId = ThreadId.make(name);
        const modelSelection = { instanceId, model: "default" };
        const session = yield* instance.orchestrationAdapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make(name),
          modelSelection,
          runtimePolicy,
        });
        yield* session.ensureThread({ threadId, modelSelection, runtimePolicy });
      }).pipe(Effect.provideService(HostProcess.Environment, host), Effect.scoped);
      const expected = [
        ...Object.keys(inheritedCredentials).map((name) =>
          configured && name === "DEEPSEEK_API_KEY" ? "instance-deepseek" : "",
        ),
        ...Object.values(operational),
      ].join("|");
      const invocations = (yield* fs.readFileString(log)).trimEnd().split("\n");
      expect([...new Set(invocations)].sort()).toEqual(
        ["--version", "acp", "config", "models"].map((command) => `${command}|${expected}`),
      );
    }
  }).pipe(Effect.provide(services)),
);
