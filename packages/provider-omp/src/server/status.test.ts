import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { writeFakeCli } from "@t3tools/provider-testing/fakeCli";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { OmpSettings } from "../settings.ts";
import { checkOmpProviderStatus } from "../testing.ts";

const decode = Schema.decodeUnknownSync(OmpSettings);

it.effect("does not invoke OMP for disabled or invalid configurations", () =>
  Effect.gen(function* () {
    expect(yield* checkOmpProviderStatus(decode({}), {})).toMatchObject({
      installed: false,
      status: "disabled",
      auth: { status: "unknown" },
    });
    expect(
      yield* checkOmpProviderStatus(decode({ enabled: true, launchArgs: "--mode rpc" }), {}),
    ).toMatchObject({
      installed: false,
      status: "error",
      message: expect.stringContaining("--mode"),
    });
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("distinguishes a missing binary from a nonzero version invocation", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fs.makeTempDirectoryScoped();
    const missing = yield* checkOmpProviderStatus(
      decode({ enabled: true, binaryPath: path.join(directory, "missing-omp") }),
      process.env,
    );
    expect(missing).toMatchObject({
      installed: false,
      version: null,
      status: "error",
      auth: { status: "unknown" },
    });
    const binaryPath = writeFakeCli({
      directory,
      name: "omp",
      source: 'console.log("omp/19.3.0"); process.exitCode = 7;',
    });
    const crashed = yield* checkOmpProviderStatus(
      decode({ enabled: true, binaryPath }),
      process.env,
    );
    expect(crashed).toMatchObject({
      installed: true,
      version: null,
      status: "error",
      auth: { status: "unknown" },
    });
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live.each([
  { scenario: "catalog", status: "ready", auth: "authenticated" },
  { scenario: "empty", status: "error", auth: "unauthenticated" },
  { scenario: "malformed", status: "warning", auth: "unknown" },
  { scenario: "nonzero", status: "warning", auth: "unknown" },
])("uses passive CLI probes for a $scenario listing", ({ scenario, status, auth }) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const directory = yield* fs.makeTempDirectoryScoped();
    const path = yield* Path.Path;
    const invocationLog = path.join(directory, "invocations.ndjson");
    const binaryPath = writeFakeCli({
      directory,
      name: "omp",
      env: { SCENARIO: scenario, PROBE_LOG: invocationLog },
      source: String.raw`
import { appendFileSync } from "node:fs";
const args = process.argv.slice(2);
appendFileSync(process.env.PROBE_LOG, JSON.stringify(args) + "\n");
switch (args[0]) {
  case "--version": console.log("omp/19.3.0"); break;
  case "models":
    if (process.env.SCENARIO === "empty") console.log('{"models":[]}');
    else if (process.env.SCENARIO === "malformed") console.log('{"models":false}');
    else if (process.env.SCENARIO === "nonzero") process.exitCode = 8;
    else console.log(JSON.stringify({ models: [
      { provider: "mock", selector: "mock/thinker", name: "Thinker", reasoning: true, thinking: ["max", "medium", "medium", "high", "low", "xhigh", "new-level"] },
      { provider: "mock", selector: "mock/basic", name: "Basic", reasoning: false },
    ] }));
    break;
  case "config":
    console.log(JSON.stringify({ value: args[2] === "modelRoles" ? { default: "mock/thinker" } : "xhigh" }));
    break;
  default: process.exitCode = 3;
}
`,
    });
    const snapshot = yield* checkOmpProviderStatus(
      decode({
        enabled: true,
        binaryPath,
        launchArgs: "--no-extensions --config settings.yml",
        customModels: ["mock/custom"],
      }),
      process.env,
    );
    expect(snapshot).toMatchObject({
      installed: true,
      version: "19.3.0",
      status,
      auth: { status: auth },
    });
    const logged = (yield* fs.readFileString(invocationLog)).trim().split("\n");
    expect(logged.toSorted()).toEqual(
      [
        '["--version"]',
        '["config","get","defaultThinkingLevel","--json","--config","settings.yml"]',
        '["config","get","modelRoles","--json","--config","settings.yml"]',
        '["models","--json","--config","settings.yml"]',
      ].toSorted(),
    );
    const [first, ...models] = snapshot.models;
    expect(first?.slug).toBe("default");
    const custom = models.find((model) => model.slug === "mock/custom");
    const descriptor = {
      id: "thinking",
      type: "select",
      role: "reasoning",
      options: [
        { id: "off", label: "Off" },
        { id: "auto", label: "Auto" },
        { id: "minimal", label: "Minimal" },
        { id: "low", label: "Low" },
        { id: "medium", label: "Medium" },
        { id: "high", label: "High" },
        { id: "xhigh", label: "Extra High", isDefault: true },
        { id: "max", label: "Max" },
      ],
    };
    expect(first?.capabilities?.optionDescriptors).toMatchObject([descriptor]);
    expect(custom?.capabilities?.optionDescriptors).toMatchObject([descriptor]);
    if (scenario === "catalog") {
      const [thinker, basic] = models;
      expect(thinker).toMatchObject({ slug: "mock/thinker", subProvider: "mock" });
      expect(first?.name).toBe("Default (Thinker)");
      expect(thinker?.capabilities?.optionDescriptors).toMatchObject([
        { ...descriptor, options: descriptor.options.filter((option) => option.id !== "minimal") },
      ]);
      expect(basic?.capabilities?.optionDescriptors).toEqual([]);
    }
  }).pipe(Effect.provide(NodeServices.layer)),
);
