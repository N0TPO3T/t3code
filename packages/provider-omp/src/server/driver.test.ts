import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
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
