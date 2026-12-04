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

it.live.each(["merged HOME", "blank HOME", "cleared setting", "relative DSH_HOME"] as const)(
  "uses the same isolated source and runtime home with %s",
  (scenario) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const home = yield* fs.makeTempDirectoryScoped();
      const instanceHome = path.join(home, "instance");
      const configuredHome = path.join(home, "configured");
      const project = path.join(home, "project");
      const serverCwd = yield* HostProcess.WorkingDirectory;
      const relativeHome = path.relative(serverCwd, configuredHome);
      const sourceHome =
        scenario === "relative DSH_HOME" ? configuredHome : path.join(instanceHome, ".dsh");
      for (const dir of [instanceHome, configuredHome, project, path.join(home, ".dsh")]) {
        yield* fs.makeDirectory(dir);
      }
      for (const dir of [configuredHome, path.join(home, ".dsh")]) {
        yield* fs.writeFileString(path.join(dir, ".credentials.yaml"), "fixture");
      }
      const wireLog = path.join(home, "driver.ndjson");
      const binaryPath = writeFakeCli({
        directory: home,
        name: "dsh",
        env: { DSH_WIRE_LOG: wireLog },
        source: String.raw`
import { appendFileSync, existsSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";
const { DSH_HOME, DEEPSEEK_API_KEY, OPENAI_API_KEY } = process.env;
const args = process.argv.slice(2);
const stored = existsSync(join(DSH_HOME, ".credentials.yaml"));
appendFileSync(process.env.DSH_WIRE_LOG, JSON.stringify({ args, DSH_HOME, DEEPSEEK_API_KEY, OPENAI_API_KEY, stored }) + "\n");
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
        config: {
          ...defaults,
          binaryPath,
          dshHome: scenario === "cleared setting" ? configuredHome : "",
        },
        enabled: true,
        displayName: "Work DSH",
        environment: [
          { name: "HOME", value: scenario === "blank HOME" ? "" : instanceHome, sensitive: false },
          { name: "DEEPSEEK_API_KEY", value: "instance-key", sensitive: true },
          ...(scenario === "merged HOME" || scenario === "blank HOME"
            ? []
            : [
                {
                  name: "DSH_HOME",
                  value: scenario === "cleared setting" ? "" : relativeHome,
                  sensitive: false,
                },
              ]),
        ],
      }).pipe(
        Effect.provideService(HostProcess.HomeDirectory, home),
        Effect.provideService(HostProcess.Environment, {
          ...process.env,
          DEEPSEEK_API_KEY: "host-key",
          OPENAI_API_KEY: "unrelated-host-key",
          HOME: home,
          DSH_HOME: undefined,
        }),
      );
      const snapshot = yield* instance.snapshot.refresh;
      expect(snapshot).toMatchObject({
        instanceId,
        driver: "dsh",
        status: scenario === "blank HOME" ? "warning" : "ready",
        version: "0.2.2-rc.5",
        displayName: "Work DSH",
        supportsTextGeneration: false,
        models: expect.arrayContaining([expect.objectContaining({ slug: "mock/work" })]),
      });
      const runtimePolicy = ProviderAdapterV2RuntimePolicy.make({
        runtimeMode: "approval-required",
        interactionMode: "default",
        cwd: project,
      });
      const threadId = ThreadId.make("thread-dsh");
      const modelSelection = { instanceId, model: "mock/work" };
      const open = instance.orchestrationAdapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("driver-session"),
        modelSelection,
        runtimePolicy,
      });
      if (scenario === "blank HOME") {
        expect(snapshot.message).toContain("Set HOME to a directory or configure DSH_HOME");
        expect(yield* Effect.flip(open)).toMatchObject({
          _tag: "ProviderAdapterOpenSessionError",
          cause: { _tag: "AcpRequestError", errorMessage: expect.stringContaining("empty HOME") },
        });
      } else {
        const session = yield* open;
        yield* session.ensureThread({ threadId, modelSelection, runtimePolicy });
      }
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
        stored: scenario === "relative DSH_HOME",
      });
      if (scenario === "blank HOME") {
        expect(entries).toHaveLength(2);
      } else {
        expect(entries).toContainEqual({
          args: ["--profile", "acp"],
          DSH_HOME: sourceHome,
          DEEPSEEK_API_KEY: "instance-key",
          stored: scenario === "relative DSH_HOME",
        });
      }
      expect(
        entries.every(
          (entry) =>
            !Object.hasOwn(entry, "OPENAI_API_KEY") && entry.DEEPSEEK_API_KEY === "instance-key",
        ),
      ).toBe(true);
    }).pipe(Effect.provide(services)),
);
