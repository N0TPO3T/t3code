import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ACP_EMPTY_OPTION_VALUE } from "@t3tools/provider-acp/server/sessionConfig";
import { spawnAndCollect } from "@t3tools/provider-core/server/snapshotProbe";
import { writeFakeCli } from "@t3tools/provider-testing/fakeCli";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as ChildProcess from "effect/process/ChildProcess";
import { DshSettings } from "../settings.ts";
import { checkDshProviderStatus } from "../testing.ts";

const decode = Schema.decodeUnknownSync(DshSettings);

it.effect(
  "reports a missing launcher while preserving custom models and default reasoning choices",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const home = yield* fs.makeTempDirectoryScoped();
      const result = yield* checkDshProviderStatus(
        decode({ binaryPath: path.join(home, "missing-dsh"), customModels: ["custom/test"] }),
        { DSH_HOME: home },
      );
      expect(result).toMatchObject({
        installed: false,
        version: null,
        status: "warning",
        message: expect.stringContaining("Install @deepseek-ai/dsh"),
      });
      expect(result.models.map(({ slug }) => slug)).toEqual(["default", "custom/test"]);
      expect(result.models[1]?.capabilities?.optionDescriptors).toMatchObject([
        {
          id: "reasoning_effort",
          role: "reasoning",
          options: [{ id: "off" }, { id: "low" }, { id: "high" }, { id: "max" }],
        },
      ]);
    }).pipe(Effect.provide(NodeServices.layer)),
);

const probeAgent = String.raw`
import { appendFileSync, existsSync, lstatSync, mkdirSync, realpathSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";
const log = (value) => appendFileSync(process.env.PROBE_LOG, JSON.stringify(value) + "\n");
const args = process.argv.slice(2);
const home = process.env.DSH_HOME;
const cwd = process.cwd();
const hasDotenv = existsSync(join(cwd, ".env"));
if (hasDotenv) process.loadEnvFile(join(cwd, ".env"));
const hasKey = Boolean(process.env.DEEPSEEK_API_KEY);
if (args[0] === "--version") {
  log({ args, cwd, hasDotenv, hasKey });
  console.log("dsh 0.2.2-rc.5");
  process.exit(0);
}
log({ args, home, cwd, hasDotenv, hasKey, links: [".credentials.yaml", "storages", "cordis.patch.yml", "sessions", "profiles"].filter((name) => lstatSync(join(home, name), { throwIfNoEntry: false })?.isSymbolicLink()) });
for (const [i, arg] of args.entries()) {
  const patch = arg === "--patch" ? args[i + 1] : arg.startsWith("--patch=") ? arg.slice(8) : undefined;
  if (patch && process.env.CHECK_PATCH === "true") realpathSync(patch);
}
const official = { name: "Official Flash", value: '["deepseek-official","deepseek-v4-flash"]' };
const accountPro = { name: "DeepSeek-V4-Pro", value: '["deepseek-account","deepseek-v4-pro"]' };
const accountFlash = { name: "DeepSeek-V4.1-Flash", value: '["deepseek-account","deepseek-flash"]' };
const scenario = process.env.SCENARIO;
const extraGroups = scenario === "custom" ? [
  { group: "custom", name: "Custom", options: [{ name: "Work", value: '["custom","work"]' }] },
] : scenario === "account" || scenario === "key" ? [
  { group: "deepseek-account", name: "DeepSeek Account", options: [accountPro, accountFlash] },
] : [];
const session = {
  sessionId: "probe-only",
  configOptions: [
    { id: "model", name: "Model", category: "model", type: "select", currentValue: official.value, options: [
      { group: "deepseek-official", name: "Official", options: [official] },
      ...extraGroups,
    ] },
    { id: "reasoning_effort", name: "Reasoning effort", category: "thought_level", type: "select", currentValue: "", options: [
      { name: "Provider default", value: "" }, { name: "Low", value: "low" },
    ] },
  ],
};
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method, params } = JSON.parse(line);
  log({ method, params });
  if (method === "session/new") {
    mkdirSync(join(home, "sessions"), { recursive: true });
    writeFileSync(join(home, "sessions", "probe.jsonl"), "{}");
    if (process.env.SCENARIO === "malformed") {
      console.log("{ not JSON");
      continue;
    }
    if (process.env.SCENARIO === "auth-failure") {
      console.log(JSON.stringify({ jsonrpc: "2.0", id, error: { code: -32000, message: "Authentication required" } }));
      continue;
    }
  }
  const result = method === "initialize" ? {
    protocolVersion: 1,
    agentInfo: { name: "deepseek-harness-acp", version: "0.0.1" },
    agentCapabilities: { mcpCapabilities: { http: true }, sessionCapabilities: { close: {}, list: {}, resume: {} } },
    authMethods: [],
  } : method === "session/new" ? session : {};
  console.log(JSON.stringify({ jsonrpc: "2.0", id, result }));
}
log({ eof: true });
`;

it.live.each(["account", "key", "auth-failure", "malformed"])(
  "isolates the %s status probe and closes stdin",
  (scenario) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const home = yield* fs.makeTempDirectoryScoped();
      const log = path.join(home, "wire.jsonl");
      const sessions = path.join(home, "sessions");
      yield* fs.makeDirectory(sessions);
      yield* fs.makeDirectory(path.join(home, "profiles"));
      yield* fs.makeDirectory(path.join(home, "storages"));
      yield* fs.writeFileString(path.join(home, ".credentials.yaml"), "fake credentials");
      yield* fs.writeFileString(path.join(home, "cordis.patch.yml"), "[]\n");
      const patchFile = path.join(home, "custom patch.yml");
      yield* fs.writeFileString(patchFile, "[]\n");
      yield* fs.writeFileString(path.join(sessions, "existing.jsonl"), "original");
      const binaryPath = writeFakeCli({
        directory: home,
        name: "dsh",
        source: probeAgent,
        env: { PROBE_LOG: log, SCENARIO: scenario },
      });
      const host = yield* HostProcess.Environment;
      const status = yield* checkDshProviderStatus(
        decode({ binaryPath, profile: "configured-acp", extraArgs: `--patch "${patchFile}"` }),
        {
          PATH: host.PATH ?? host.Path,
          DSH_HOME: home,
          T3CODE_DSH_PROBE_TIMEOUT_MS: scenario === "malformed" ? "800" : "3000",
          ...(scenario === "key" ? { DEEPSEEK_API_KEY: "instance-key" } : {}),
        },
      );
      const entries = (yield* fs.readFileString(log))
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      const { home: probeHome } = entries[1] as { home: string };
      expect(entries[1]).toMatchObject({
        home: probeHome,
        args: ["--profile", "configured-acp", "--patch", patchFile],
        links: [".credentials.yaml", "storages", "cordis.patch.yml"],
      });
      expect(probeHome).not.toBe(home);
      expect(yield* fs.exists(probeHome)).toBe(false);
      expect(yield* fs.readDirectory(sessions)).toEqual(["existing.jsonl"]);
      expect(yield* fs.readFileString(path.join(sessions, "existing.jsonl"))).toBe("original");
      expect(entries[3]).toEqual({
        method: "session/new",
        params: { cwd: path.join(probeHome, "cwd"), mcpServers: [] },
      });
      expect(entries.at(-1)).toEqual({ eof: true });
      expect(status).toMatchObject({ installed: true, version: "0.2.2-rc.5" });
      if (scenario === "account" || scenario === "key") {
        expect(entries[4]).toEqual({
          method: "session/close",
          params: { sessionId: "probe-only" },
        });
        expect(status.status).toBe("ready");
        expect(status.models.filter(({ isDefault }) => isDefault).map(({ slug }) => slug)).toEqual([
          scenario === "account"
            ? "deepseek-account/deepseek-flash"
            : "deepseek-official/deepseek-v4-flash",
        ]);
        expect(
          status.models.find(({ slug }) => slug === "deepseek-account/deepseek-v4-pro"),
        ).toMatchObject({
          name: "DeepSeek-V4-Pro",
          subProvider: "DeepSeek Account",
          capabilities: {
            optionDescriptors: [
              {
                id: "reasoning_effort",
                role: "reasoning",
                type: "select",
                currentValue: ACP_EMPTY_OPTION_VALUE,
                options: [{ id: ACP_EMPTY_OPTION_VALUE }, { id: "low" }],
              },
            ],
          },
        });
      } else {
        expect(status).toMatchObject({
          status: "warning",
          message: expect.stringContaining("DEEPSEEK_API_KEY"),
        });
        expect(status.models.map(({ slug }) => slug)).toEqual(["default"]);
      }
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.live.each([
  { scenario: "official-only", status: "warning" },
  {
    scenario: "wrong-stored-key",
    status: "warning",
    stored: "version: 1\nrefs: { OTHER_KEY: unrelated }\n",
  },
  {
    scenario: "invalid-stored-key",
    status: "warning",
    stored: "version: 1\nrefs: { DEEPSEEK_API_KEY: 'invalid key' }\n",
  },
  {
    scenario: "stored-key",
    status: "ready",
    stored: "version: 1\nrefs: { DEEPSEEK_API_KEY: fake-stored-key }\n",
  },
  { scenario: "env-key", status: "ready", key: "fake-environment-key" },
  { scenario: "dotenv-key", status: "ready", dotenv: "DEEPSEEK_API_KEY=fake-dotenv-key\n" },
  { scenario: "custom", status: "ready" },
])("reports $status for a $scenario probe", ({ scenario, status, stored, key, dotenv }) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const home = yield* fs.makeTempDirectoryScoped();
    if (stored !== undefined) {
      yield* fs.writeFileString(path.join(home, ".credentials.yaml"), stored, { mode: 0o600 });
    }
    if (dotenv !== undefined) yield* fs.writeFileString(path.join(home, ".env"), dotenv);
    const binaryPath = writeFakeCli({
      directory: home,
      name: "dsh",
      source: probeAgent,
      env: { PROBE_LOG: path.join(home, "wire.jsonl"), SCENARIO: scenario },
    });
    const host = yield* HostProcess.Environment;
    const result = yield* checkDshProviderStatus(decode({ binaryPath }), {
      PATH: host.PATH ?? host.Path,
      DSH_HOME: home,
      DEEPSEEK_API_KEY: key,
    });
    expect(result.status).toBe(status);
    expect(result.models.map(({ slug }) => slug)).toEqual([
      "default",
      "deepseek-official/deepseek-v4-flash",
      ...(scenario === "custom" ? ["custom/work"] : []),
    ]);
    if (status === "warning") {
      expect(result.auth.status).toBe("unauthenticated");
      expect(result.message).toContain("Sign in via `dsh` or configure DEEPSEEK_API_KEY");
    }
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live.each([
  { label: "blank HOME", blank: true },
  { label: "empty home patch", patch: "", invalid: true },
  { label: "comment-only home patch", patch: "# provider config goes here\n", invalid: true },
  { label: "invalid home patch", patch: "[broken yaml\n", invalid: true },
  { label: "unresolved alias", patch: "- *missing\n", invalid: true },
  { label: "alias resolving to a non-object", patch: "- &scalar 1\n- *scalar\n", invalid: true },
  {
    label: "aliased LLM credential patch",
    patch: "- &llm {id: llm-deepseek, config: {apiKeyEnv: ALTERNATE_KEY}}\n- *llm\n",
    ready: true,
  },
  { label: "empty CLI patch", cli: "", invalid: true },
  { label: "invalid CLI patch", cli: "{}\n", invalid: true },
  { label: "bare launcher on PATH", bare: true },
  { label: "empty patch list", patch: "[] # optional provider config\n" },
  {
    label: "credential patch",
    patch: "- id: credentials\n  config: { path: custom.yml }\n",
    ready: true,
  },
  { label: "unrecognized patch", patch: "- insert: [{ name: ./custom-plugin.js }]\n", ready: true },
  { label: "relative no-op CLI patches", cli: "[]" },
  {
    label: "relative LLM CLI patch",
    cli: "- id: llm-deepseek\n  config: { apiKeyEnv: ALTERNATE_KEY }\n",
    ready: true,
  },
])("isolates the probe and classifies $label", ({ blank, patch, cli, ready, invalid, bare }) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const server = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
    const source = path.join(server, "dsh-store");
    const bin = path.join(server, "bin");
    yield* fs.makeDirectory(bin);
    const hostStore = path.join(server, ".dsh");
    const log = path.join(server, "wire.jsonl");
    yield* fs.makeDirectory(source);
    yield* fs.makeDirectory(hostStore);
    yield* fs.writeFileString(path.join(server, ".env"), "DEEPSEEK_API_KEY=server-only-key\n");
    yield* fs.writeFileString(
      path.join(hostStore, ".credentials.yaml"),
      "version: 1\nrefs: { DEEPSEEK_API_KEY: host-stored-key }\n",
    );
    yield* fs.writeFileString(path.join(source, "storages"), "source marker");
    if (patch !== undefined)
      yield* fs.writeFileString(path.join(source, "cordis.patch.yml"), patch);
    if (cli !== undefined) {
      yield* fs.writeFileString(path.join(server, "custom patch.yml"), cli);
      yield* fs.writeFileString(path.join(server, "also.yml"), "# unused\n[]\n");
    }
    writeFakeCli({
      directory: server,
      name: "dsh",
      source: "console.log('dsh 9.9.9'); process.exit(1);",
    });
    const binaryPath = writeFakeCli({
      directory: bin,
      name: "dsh",
      source: probeAgent,
      env: { PROBE_LOG: log, SCENARIO: "official-only", CHECK_PATCH: "true" },
    });
    const host = yield* HostProcess.Environment;
    const settings = decode({
      binaryPath: bare ? "dsh" : `./bin/${path.basename(binaryPath)}`,
      dshHome: blank ? "" : "./dsh-store",
      extraArgs: cli === undefined ? "" : '--patch "./custom patch.yml" --patch=./also.yml',
    });
    const delimiter = (yield* HostProcess.Platform) === "win32" ? ";" : ":";
    const env = {
      PATH: [bare ? bin : server, host.PATH ?? host.Path].filter(Boolean).join(delimiter),
      HOME: blank ? "" : server,
      DEEPSEEK_API_KEY: invalid ? "fake-placeholder-key" : undefined,
    };
    let result;
    if (cli === "[]") {
      // Run the checker in a separate Node process so the fixture .env really is
      // in the server process's OS cwd, without changing the test runner's cwd.
      const node = yield* HostProcess.ExecutablePath;
      const command = ChildProcess.make(
        node,
        [
          "--input-type=module",
          "-e",
          `
import * as Effect from ${JSON.stringify(import.meta.resolve("effect/Effect"))};
import * as NodeServices from ${JSON.stringify(import.meta.resolve("@effect/platform-node/NodeServices"))};
import { checkDshProviderStatus } from ${JSON.stringify(import.meta.resolve("../testing.ts"))};
const result = await Effect.runPromise(checkDshProviderStatus(
  ${JSON.stringify(settings)}, process.env
).pipe(Effect.provide(NodeServices.layer)));
console.log(JSON.stringify(result));
`,
        ],
        { cwd: server, env, extendEnv: false },
      );
      const output = yield* spawnAndCollect(node, command);
      expect(output.code, output.stderr).toBe(0);
      result = JSON.parse(output.stdout);
    } else {
      result = yield* checkDshProviderStatus(settings, env).pipe(
        Effect.provideService(HostProcess.HomeDirectory, server),
        Effect.provideService(HostProcess.WorkingDirectory, server),
      );
    }
    const [version, acp] = (yield* fs.readFileString(log))
      .trim()
      .split("\n")
      .map((entry) => JSON.parse(entry));
    const probeHome = acp.home as string;
    const cwd = path.join(probeHome, "cwd");
    // macOS can canonicalize /var to /private/var when the child reports process.cwd().
    expect(path.normalize(version.cwd).endsWith(path.basename(probeHome) + path.sep + "cwd")).toBe(
      true,
    );
    expect(acp.cwd).toBe(version.cwd);
    expect(version).toMatchObject({
      args: ["--version"],
      hasDotenv: false,
      hasKey: Boolean(invalid),
    });
    expect(acp).toMatchObject({ hasDotenv: false, hasKey: Boolean(invalid) });
    expect(acp.links).toEqual(
      blank ? [] : ["storages", ...(patch === undefined ? [] : ["cordis.patch.yml"])],
    );
    if (cli !== undefined)
      expect(acp.args).toEqual([
        "--profile",
        "acp",
        "--patch",
        path.join(server, "custom patch.yml"),
        `--patch=${path.join(server, "also.yml")}`,
      ]);
    expect(yield* fs.exists(cwd)).toBe(false);
    if (blank) {
      expect(result).toMatchObject({
        status: "warning",
        message: expect.stringContaining("empty HOME"),
      });
    } else if (invalid) {
      expect(result).toMatchObject({
        status: "warning",
        message: expect.stringContaining("YAML array of loader patch entries"),
      });
    } else if (ready) {
      expect(result).toMatchObject({ status: "ready", auth: { status: "unknown" } });
    } else {
      expect(result).toMatchObject({ status: "warning", auth: { status: "unauthenticated" } });
    }
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live("reports the same missing-key warning for a hook-only patch with or without comments", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const home = yield* fs.makeTempDirectoryScoped();
    const binaryPath = writeFakeCli({
      directory: home,
      name: "dsh",
      source: probeAgent,
      env: { PROBE_LOG: path.join(home, "wire.jsonl"), SCENARIO: "official-only" },
    });
    const host = yield* HostProcess.Environment;
    const env = { PATH: host.PATH ?? host.Path, DSH_HOME: home };
    for (const prefix of ["", "# provider: deepseek-official (unchanged)\n"]) {
      yield* fs.writeFileString(
        path.join(home, "cordis.patch.yml"),
        `${prefix}- id: hooks\n  config: { timeout: 30 }\n`,
      );
      expect(yield* checkDshProviderStatus(decode({ binaryPath }), env)).toMatchObject({
        status: "warning",
        auth: { status: "unauthenticated" },
      });
    }
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.live.each([
  { label: "with a key", key: "placeholder-key" },
  { label: "without a key", key: undefined },
])("classifies aliased and expanded hook patches identically $label", ({ key }) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const home = yield* fs.makeTempDirectoryScoped();
    const binaryPath = writeFakeCli({
      directory: home,
      name: "dsh",
      source: probeAgent,
      env: { PROBE_LOG: path.join(home, "wire.jsonl"), SCENARIO: "official-only" },
    });
    const host = yield* HostProcess.Environment;
    const env = { PATH: host.PATH ?? host.Path, DSH_HOME: home, DEEPSEEK_API_KEY: key };
    for (const patch of [
      "- &hook {id: hooks, config: {timeout: 30}}\n- *hook",
      "- {id: hooks, config: {timeout: 30}}\n- {id: hooks, config: {timeout: 30}}",
      "- id: hooks\n  config: &config {timeout: 30, nested: *config}\n",
      "- id: hooks\n  config: &config {timeout: 30}\n- id: hooks\n  config: {<<: *config}\n",
    ]) {
      yield* fs.writeFileString(path.join(home, "cordis.patch.yml"), patch);
      expect(yield* checkDshProviderStatus(decode({ binaryPath }), env)).toMatchObject(
        key === undefined
          ? { status: "warning", auth: { status: "unauthenticated" } }
          : { status: "ready" },
      );
    }
  }).pipe(Effect.provide(NodeServices.layer)),
);
