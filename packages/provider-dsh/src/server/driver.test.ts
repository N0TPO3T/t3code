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
import { DshDriver } from "./driver.ts";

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

it.live(
  "refreshes a native instance without leaking the host's API keys or using its sessions",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const home = yield* fs.makeTempDirectoryScoped();
      const sourceHome = path.join(home, "work-dsh-home");
      yield* fs.makeDirectory(sourceHome);
      const wireLog = path.join(home, "driver.ndjson");
      const binaryPath = writeFakeCli({
        directory: home,
        name: "dsh",
        env: { DSH_WIRE_LOG: wireLog },
        source: String.raw`
import { appendFileSync } from "node:fs";
import { createInterface } from "node:readline";
const { DSH_HOME, DEEPSEEK_API_KEY, OPENAI_API_KEY } = process.env;
const args = process.argv.slice(2);
appendFileSync(process.env.DSH_WIRE_LOG, JSON.stringify({ args, DSH_HOME, DEEPSEEK_API_KEY, OPENAI_API_KEY }) + "\n");
if (args[0] === "--version") {
  console.log("dsh 0.2.2-rc.5");
  process.exit(0);
}
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method } = JSON.parse(line);
  if (id === undefined) continue;
  const value = '["mock","work"]';
  const result = method === "initialize" ? { protocolVersion: 1 } : method === "session/new" ? {
    sessionId: "driver-session", configOptions: [
      { id: "model", name: "Model", category: "model", type: "select", currentValue: value, options: [{ value, name: "Work" }] },
    ],
  } : {};
  console.log(JSON.stringify({ jsonrpc: "2.0", id, result }));
}
`,
      });
      const instanceId = ProviderInstanceId.make("work-dsh");
      const defaults = DshDriver.defaultConfig();
      expect(defaults).toMatchObject({
        enabled: true,
        profile: "acp",
        dshHome: "",
        binaryPath: "",
        extraArgs: "",
      });
      const instance = yield* DshDriver.create({
        instanceId,
        config: { ...defaults, binaryPath, dshHome: "~/work-dsh-home" },
        enabled: true,
        displayName: "Work DSH",
        environment: [{ name: "DEEPSEEK_API_KEY", value: "instance-key", sensitive: true }],
      }).pipe(
        Effect.provideService(HostProcess.HomeDirectory, home),
        Effect.provideService(HostProcess.Environment, {
          ...process.env,
          DEEPSEEK_API_KEY: "host-key",
          OPENAI_API_KEY: "unrelated-host-key",
          DSH_HOME: path.join(home, "ignore"),
        }),
      );
      expect(yield* instance.snapshot.refresh).toMatchObject({
        instanceId,
        driver: "dsh",
        status: "ready",
        version: "0.2.2-rc.5",
        displayName: "Work DSH",
        supportsTextGeneration: false,
        models: expect.arrayContaining([expect.objectContaining({ slug: "mock/work" })]),
      });
      const runtimePolicy = ProviderAdapterV2RuntimePolicy.make({
        runtimeMode: "approval-required",
        interactionMode: "default",
        cwd: home,
      });
      const threadId = ThreadId.make("thread-dsh");
      const modelSelection = { instanceId, model: "mock/work" };
      const session = yield* instance.orchestrationAdapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("driver-session"),
        modelSelection,
        runtimePolicy,
      });
      yield* session.ensureThread({ threadId, modelSelection, runtimePolicy });
      const entries = (yield* fs.readFileString(wireLog))
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      const probeHome = entries.find((entry) => entry.args[0] === "--version")?.DSH_HOME;
      expect(probeHome).not.toBe(sourceHome);
      expect(entries).toContainEqual({
        args: ["--profile", "acp"],
        DSH_HOME: probeHome,
        DEEPSEEK_API_KEY: "instance-key",
      });
      expect(entries).toContainEqual({
        args: ["--profile", "acp"],
        DSH_HOME: sourceHome,
        DEEPSEEK_API_KEY: "instance-key",
      });
      expect(
        entries.every(
          (entry) =>
            !Object.hasOwn(entry, "OPENAI_API_KEY") && entry.DEEPSEEK_API_KEY === "instance-key",
        ),
      ).toBe(true);
    }).pipe(Effect.provide(services)),
);
