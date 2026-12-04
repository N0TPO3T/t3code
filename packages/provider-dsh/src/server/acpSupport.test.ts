import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts";
import { ACP_EMPTY_OPTION_VALUE } from "@t3tools/provider-acp/server/sessionConfig";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import type { SessionConfigOption } from "effect-acp/compat";
import {
  applyDshModelSelection,
  formatDshModelSlug,
  mergeDshInstanceEnvironment,
  parseDshModelValue,
  resolveDshBinaryPath,
  resolveDshHome,
  resolveDshLaunchArgs,
  resolveDshModelConfigValue,
} from "./acpSupport.ts";

it.effect(
  "isolates ambient credentials and layers the instance environment over DSH settings",
  () =>
    Effect.gen(function* () {
      const path = yield* Path.Path;
      const home = path.resolve("fake-home");
      const host = {
        PATH: "system-bin",
        DSH_HOME: "host-dsh",
        OPENAI_API_KEY: "ignored",
        DEEPSEEK_API_KEY: "ignored",
        NODE_EXTRA_CA_CERTS: "custom.pem",
        HTTPS_PROXY: "https://proxy.example",
        LC_ALL: "C",
      };
      const merge = (dshHome: string, override?: string) =>
        mergeDshInstanceEnvironment(
          dshHome,
          override === undefined
            ? undefined
            : [
                { name: "DSH_HOME", value: override, sensitive: false },
                { name: "DEEPSEEK_API_KEY", value: "instance-only", sensitive: true },
              ],
          host,
        );
      expect(yield* merge("")).toEqual({
        PATH: "system-bin",
        DSH_HOME: "host-dsh",
        NODE_EXTRA_CA_CERTS: "custom.pem",
        HTTPS_PROXY: "https://proxy.example",
        LC_ALL: "C",
      });
      const resolve = (env: NodeJS.ProcessEnv) =>
        resolveDshHome("", env).pipe(Effect.provideService(HostProcess.HomeDirectory, home));
      expect(yield* resolve(yield* merge("~/dsh-settings"))).toBe(path.join(home, "dsh-settings"));
      const overridden = yield* merge("~/dsh-settings", "~/dsh-instance");
      expect(overridden.DEEPSEEK_API_KEY).toBe("instance-only");
      expect(yield* resolve(overridden)).toBe(path.join(home, "dsh-instance"));
      for (const HOME of ["", "   "]) {
        expect(yield* resolve({ HOME })).toBeNull();
        expect(yield* resolveDshHome("/unused", { HOME, DSH_HOME: "" })).toBeNull();
        expect(yield* resolve({ HOME, DSH_HOME: path.join(home, "explicit") })).toBe(
          path.join(home, "explicit"),
        );
      }
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("looks up the launcher on PATH and in ~/.local/bin, with an explicit override", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const home = yield* fs.makeTempDirectoryScoped();
    const userBin = path.join(home, ".local", "bin");
    const pathBin = path.join(home, "path-bin");
    const windows = (yield* HostProcess.Platform) === "win32";
    const name = windows ? "dsh.cmd" : "dsh";
    for (const dir of [userBin, pathBin]) {
      yield* fs.makeDirectory(dir, { recursive: true });
      yield* fs.writeFileString(path.join(dir, name), "", { mode: 0o755 });
    }
    const resolve = (setting: string, PATH: string) =>
      resolveDshBinaryPath(setting, { PATH, PATHEXT: ".CMD" }).pipe(
        Effect.provideService(HostProcess.HomeDirectory, home),
      );
    expect(yield* resolve("", "")).toBe(path.join(userBin, name));
    expect(yield* resolve("", pathBin)).toBe(path.join(pathBin, name));
    expect(yield* resolve("~/custom", pathBin)).toBe(path.join(home, "custom"));
    expect(resolveDshLaunchArgs({ profile: "", extraArgs: '--patch "custom config.yml"' })).toEqual(
      ["--profile", "acp", "--patch", "custom config.yml"],
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);

const base = '["mock","base"]';
const fast = '["mock","fast"]';
const other = '[ "other", "fast" ]';
const modelOption = {
  id: "model",
  name: "Model",
  category: "model",
  type: "select",
  currentValue: base,
  options: [
    {
      groupId: "mock",
      name: "Mock",
      options: [
        { name: "Base", value: base },
        { name: "Mock Fast", value: fast },
      ],
    },
    { groupId: "other", name: "Other", options: [{ name: "Other Fast", value: other }] },
  ],
} satisfies SessionConfigOption;

it("resolves JSON, qualified slugs and unique aliases without guessing ambiguous models", () => {
  expect(parseDshModelValue(other)).toEqual({ provider: "other", model: "fast" });
  expect(formatDshModelSlug("other", "nested/fast")).toBe("other/nested/fast");
  for (const value of ["bad", "[]", '["provider",1]', '["provider",""]', '["p","m","x"]']) {
    expect(parseDshModelValue(value)).toBeNull();
  }
  const resolve = (slug: string, customModelSet?: ReadonlySet<string>) =>
    resolveDshModelConfigValue(slug, [modelOption], customModelSet);
  expect(resolve(other)).toBe(other);
  expect(resolve("other/fast")).toBe(other);
  expect(resolve("mOcK fAsT")).toBe(fast);
  expect(resolve("BASE")).toBe(base);
  expect(resolve("fast")).toBeNull();
  expect(resolve("default")).toBeNull();
  expect(resolve("custom/nested/fast")).toBeNull();
  expect(resolve("custom/nested/fast", new Set(["custom/nested/fast"]))).toBe(
    '["custom","nested/fast"]',
  );
});

it.effect(
  "applies reasoning using the options returned by the model switch, including empty default",
  () =>
    Effect.gen(function* () {
      const writes: Array<readonly [string, string | boolean]> = [];
      const effort = (currentValue: string, values: string[]): SessionConfigOption => ({
        id: "reasoning_effort",
        name: "Reasoning",
        category: "thought_level",
        type: "select",
        currentValue,
        options: values.map((value) => ({ value, name: value || "Default" })),
      });
      const runtime = {
        getConfigOptions: Effect.succeed([modelOption, effort("high", ["high", "off"])]),
        setConfigOption: (id: string, value: string | boolean) =>
          Effect.sync(() => {
            writes.push([id, value]);
            return {
              configOptions: [
                { ...modelOption, currentValue: fast },
                effort("high", ["", "low", "high"]),
              ],
            };
          }),
      };
      const instanceId = ProviderInstanceId.make("dsh");
      const apply = (model: string, value: string) =>
        applyDshModelSelection(
          {
            runtime,
            modelSelection: {
              instanceId,
              model,
              options: [{ id: "reasoning_effort", value }],
            },
          },
          new Set(),
        );
      expect(yield* apply("mock/fast", ACP_EMPTY_OPTION_VALUE)).toBe("mock/fast");
      expect(writes).toEqual([
        ["model", fast],
        ["reasoning_effort", ""],
      ]);
      writes.length = 0;
      for (const model of ["removed/fast", "fast"]) {
        expect(yield* Effect.flip(apply(model, "off"))).toMatchObject({
          code: -32602,
          errorMessage: expect.stringContaining(model),
        });
      }
      expect(writes).toEqual([]);
      yield* apply("mock/base", "low");
      yield* apply("default", "high");
      expect(writes).toEqual([]);
      yield* apply("default", "off");
      expect(writes).toEqual([["reasoning_effort", "off"]]);
    }),
);
