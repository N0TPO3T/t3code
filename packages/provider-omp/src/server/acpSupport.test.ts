import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts";
import type { AcpSessionRuntime } from "@t3tools/provider-acp/server/AcpSessionRuntime";
import { ProviderAdapterV2RuntimePolicy } from "@t3tools/provider-core/server/ProviderAdapter";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import type { SessionConfigOption } from "effect-acp/compat";
import {
  applyOmpModelSelection,
  buildOmpAcpArgs,
  extractOmpElicitationForm,
  extractOmpProbeConfigArgs,
  mergeOmpInstanceEnvironment,
  resolveOmpBinaryPath,
  resolveOmpLaunchArgs,
} from "./acpSupport.ts";

it.effect(
  "resolves explicit paths before PATH and prefers complete Orca installs in semver order",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const home = yield* fs.makeTempDirectoryScoped();
      const resolve = (setting: string, PATH = "") =>
        resolveOmpBinaryPath(setting, { PATH }).pipe(
          Effect.provideService(HostProcess.HomeDirectory, home),
          Effect.provideService(HostProcess.Platform, "darwin"),
        );
      const root = path.join(
        home,
        "Library",
        "Application Support",
        "orca",
        "agent-runtimes",
        "omp",
      );
      const binary = (version: string) => path.join(root, version, "bin", "omp");
      expect(yield* resolve("")).toBe("omp");
      for (const version of ["19.3.0", "19.4.0", "19.4.1", "19.4.1-rc.11", "junk"]) {
        yield* fs.makeDirectory(path.dirname(binary(version)), { recursive: true });
        yield* fs.writeFileString(binary(version), "");
        yield* fs.chmod(binary(version), 0o755);
      }
      expect(yield* resolve("omp")).toBe(binary("19.4.1"));
      for (const version of ["19.3.0", "19.4.0"]) {
        yield* fs.writeFileString(path.join(root, version, ".install-complete.json"), "{}");
      }
      expect(yield* resolve("")).toBe(binary("19.4.0"));
      const pathOmp = binary("junk");
      expect(yield* resolve("omp", path.dirname(pathOmp))).toBe(pathOmp);
      expect(yield* resolve("  ~/not-installed  ", path.dirname(pathOmp))).toBe(
        path.join(home, "not-installed"),
      );
      expect(yield* resolve(binary("19.3.0"), path.dirname(pathOmp))).toBe(binary("19.3.0"));
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect.each(HostProcess.Platform.defaultValue() === "win32" ? [] : ["Orca"])(
  "skips a damaged %s install and accepts an executable symlink",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const home = yield* fs.makeTempDirectoryScoped();
      const root = path.join(
        home,
        "Library",
        "Application Support",
        "orca",
        "agent-runtimes",
        "omp",
      );
      for (const version of ["19.3.0", "19.4.0", "19.4.1"]) {
        const install = path.join(root, version);
        yield* fs.makeDirectory(path.join(install, "bin"), { recursive: true });
        yield* fs.writeFileString(path.join(install, ".install-complete.json"), "{}");
      }
      const good = path.join(root, "19.3.0", "bin", "omp");
      const broken = path.join(root, "19.4.1", "bin", "omp");
      const link = path.join(root, "19.4.0", "bin", "omp");
      yield* fs.writeFileString(good, "");
      yield* fs.chmod(good, 0o755);
      yield* fs.writeFileString(broken, "");
      yield* fs.chmod(broken, 0o644);
      const resolve = resolveOmpBinaryPath("", {}).pipe(
        Effect.provideService(HostProcess.HomeDirectory, home),
        Effect.provideService(HostProcess.Platform, "darwin"),
      );
      expect(yield* resolve).toBe(good);
      yield* fs.symlink(good, link);
      expect(yield* resolve).toBe(link);
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect(
  "strips ambient OMP credentials case-insensitively on Windows before instance overlay",
  () =>
    Effect.gen(function* () {
      const baseline = {
        Path: "C:\\bin",
        HOME: "C:\\home",
        USER: "omp-user",
        SHELL: "shell",
        TMPDIR: "C:\\temp",
        PI_CODING_AGENT_DIR: "C:\\agent",
        PI_PACKAGE_DIR: "C:\\packages",
        https_proxy: "http://proxy.invalid",
        t3code_omp_probe_timeout_ms: "12000",
        lc_messages: "en_US.UTF-8",
        xdg_config_home: "C:\\config",
        SystemRoot: "C:\\Windows",
      };
      const host = {
        ...baseline,
        Aws_Bearer_Token_Bedrock: "host-bedrock",
        DeepSeek_Api_Key: "host-deepseek",
        KIMI_API_KEY: "host-kimi",
        MOONSHOT_API_KEY: "host-moonshot",
        GOOGLE_CLOUD_PROJECT: "host-project",
        GOOGLE_CLOUD_LOCATION: "host-region",
        CUSTOM_VENDOR_API_KEY: "host-custom",
        OpenAI_Api_Key: "host-openai",
        ANTHROPIC_API_KEY: "host-anthropic",
        omp_profile: "host-profile",
        Electron_Run_As_Node: "1",
      };
      const first = yield* mergeOmpInstanceEnvironment([], host);
      const second = yield* mergeOmpInstanceEnvironment(
        [
          { name: "openai_api_key", value: "instance-openai", sensitive: true },
          { name: "deepseek_api_key", value: "instance-deepseek", sensitive: true },
          { name: "omp_profile", value: "instance-profile", sensitive: false },
        ],
        host,
      );
      expect(first).toEqual(baseline);
      expect(second).toEqual({
        ...baseline,
        OPENAI_API_KEY: "instance-openai",
        DEEPSEEK_API_KEY: "instance-deepseek",
        OMP_PROFILE: "instance-profile",
      });
    }).pipe(Effect.provideService(HostProcess.Platform, "win32")),
);

it("passes extension arguments as tokens and forwards only config overlays to passive commands", () => {
  const parsed = resolveOmpLaunchArgs(
    '--profile work --config "first overlay.yml" --no-lsp -e hook.ts --config=second.yml',
  );
  expect(parsed).toEqual(
    Result.succeed([
      "--profile",
      "work",
      "--config",
      "first overlay.yml",
      "--no-lsp",
      "-e",
      "hook.ts",
      "--config=second.yml",
    ]),
  );
  expect(extractOmpProbeConfigArgs(Result.getOrThrow(parsed))).toEqual([
    "--config",
    "first overlay.yml",
    "--config=second.yml",
  ]);
});

it.each([
  "--mode=rpc",
  "--approval-mode yolo",
  "--auto-approve",
  "-p",
  "--print",
  "-h",
  "--help",
  "-v",
  "--version",
  "-c",
  "--continue",
  "-r",
  "--resume=foo",
  "--restore",
  "--no-session",
  "--export",
  "--goal",
  "--",
  "acp",
  "--offline hello",
  "--config --auto-approve",
])("rejects %s before launching", (args) => {
  expect(Result.isFailure(resolveOmpLaunchArgs(args))).toBe(true);
});

it("maps only native OMP approval modes and clamps explicit policies", () => {
  const base = { interactionMode: "default", cwd: null } as const;
  const args = (policy: Parameters<typeof buildOmpAcpArgs>[0]) =>
    buildOmpAcpArgs(ProviderAdapterV2RuntimePolicy.make(policy), ["--offline"]);
  expect(args({ ...base, runtimeMode: "approval-required" })).toEqual([
    "acp",
    "--approval-mode=always-ask",
    "--offline",
  ]);
  expect(args({ ...base, runtimeMode: "auto-accept-edits" })[1]).toBe("--approval-mode=write");
  expect(args({ ...base, runtimeMode: "full-access" })[1]).toBe("--approval-mode=yolo");
  expect(args({ ...base, runtimeMode: "auto" })[1]).toBe("--approval-mode=always-ask");
  expect(args({ ...base, runtimeMode: "full-access", approvalPolicy: "on-request" })[1]).toBe(
    "--approval-mode=always-ask",
  );
  expect(
    args({ ...base, runtimeMode: "full-access", sandboxPolicy: { type: "readOnly" } })[1],
  ).toBe("--approval-mode=always-ask");
});

it("answers askDialog with native option IDs, companions for free text, and no skipped fields", () => {
  const field = {
    type: "string",
    title: "Pick a shape",
    oneOf: [{ const: "oval-id", title: "Oval" }],
  };
  const other = { type: "string", title: "Other (type your own)" };
  const properties = { q0: field, q0__other: other, q1: field, q1__other: other };
  const request = {
    sessionId: "session",
    mode: "form",
    message: "Pick",
    requestedSchema: { type: "object", properties },
  } as const;
  const form = extractOmpElicitationForm(request);
  expect(form?.questions[0]?.options[0]).toMatchObject({ label: "Oval", value: "oval-id" });
  expect(form?.respond({ q0: "oval-id", q1: "hexagon" })).toEqual({
    action: "accept",
    content: { q0: "oval-id", q1__other: "hexagon" },
  });
  expect(form?.respond({ q1: "oval-id" })).toEqual({
    action: "accept",
    content: { q1: "oval-id" },
  });
  expect(form?.respond({ q0: " " })).toEqual({ action: "cancel" });
  expect(
    extractOmpElicitationForm({
      ...request,
      requestedSchema: { type: "object", properties: { name: other } },
    }),
  ).toBeUndefined();
});

it.effect(
  "restores the setup model for Default and allows only configured custom selectors unlisted",
  () =>
    Effect.gen(function* () {
      let current = "backend/base";
      const updates: Array<readonly [string, string | boolean, boolean | undefined]> = [];
      const modelOption = (currentValue: string): SessionConfigOption => ({
        id: "model",
        name: "Model",
        type: "select",
        currentValue,
        options: [
          { value: "backend/base", name: "Base" },
          { value: "backend/other", name: "Other" },
        ],
      });
      const runtime = {
        getConfigOptions: Effect.sync(() => [modelOption(current)]),
        setConfigOption: (id, value, options) =>
          Effect.sync(() => {
            updates.push([id, value, options?.allowUnlistedValue]);
            current = String(value);
            return { configOptions: [modelOption(current)] };
          }),
      } satisfies Pick<AcpSessionRuntime["Service"], "getConfigOptions" | "setConfigOption">;
      const select = (model: string) =>
        applyOmpModelSelection(
          {
            runtime,
            startResult: {
              sessionId: "session",
              initializeResult: { protocolVersion: 1 },
              modelConfigId: "model",
              sessionSetupResult: {
                sessionId: "session",
                configOptions: [modelOption("backend/base")],
              },
            },
            modelSelection: { instanceId: ProviderInstanceId.make("omp"), model },
          },
          new Set(["backend/custom"]),
        );
      yield* select("default");
      yield* select("backend/other");
      yield* select("default");
      yield* select("backend/custom");
      yield* select("");
      expect(updates).toEqual([
        ["model", "backend/other", false],
        ["model", "backend/base", false],
        ["model", "backend/custom", true],
        ["model", "backend/base", false],
      ]);
    }),
);
