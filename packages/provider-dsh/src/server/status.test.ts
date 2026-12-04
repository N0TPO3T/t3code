import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ACP_EMPTY_OPTION_VALUE } from "@t3tools/provider-acp/server/sessionConfig";
import { writeFakeCli } from "@t3tools/provider-testing/fakeCli";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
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
import { appendFileSync, lstatSync, mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";
const log = (value) => appendFileSync(process.env.PROBE_LOG, JSON.stringify(value) + "\n");
const args = process.argv.slice(2);
const home = process.env.DSH_HOME;
if (args[0] === "--version") {
  console.log("dsh 0.2.2-rc.5");
  process.exit(0);
}
log({ args, home, links: [".credentials.yaml", "storages", "cordis.patch.yml", "sessions", "profiles"].filter((name) => lstatSync(join(home, name), { throwIfNoEntry: false })?.isSymbolicLink()) });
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
      yield* fs.writeFileString(path.join(home, "cordis.patch.yml"), "{}\n");
      yield* fs.writeFileString(path.join(sessions, "existing.jsonl"), "original");
      const binaryPath = writeFakeCli({
        directory: home,
        name: "dsh",
        source: probeAgent,
        env: { PROBE_LOG: log, SCENARIO: scenario },
      });
      const host = yield* HostProcess.Environment;
      const status = yield* checkDshProviderStatus(
        decode({ binaryPath, profile: "configured-acp", extraArgs: '--patch "custom patch.yml"' }),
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
      const probeHome = entries[0]?.home as string;
      expect(entries[0]).toEqual({
        home: probeHome,
        args: ["--profile", "configured-acp", "--patch", "custom patch.yml"],
        links: [".credentials.yaml", "storages", "cordis.patch.yml"],
      });
      expect(probeHome).not.toBe(home);
      expect(yield* fs.exists(probeHome)).toBe(false);
      expect(yield* fs.readDirectory(sessions)).toEqual(["existing.jsonl"]);
      expect(yield* fs.readFileString(path.join(sessions, "existing.jsonl"))).toBe("original");
      expect(entries[2]).toEqual({
        method: "session/new",
        params: { cwd: probeHome, mcpServers: [] },
      });
      expect(entries.at(-1)).toEqual({ eof: true });
      expect(status).toMatchObject({ installed: true, version: "0.2.2-rc.5" });
      if (scenario === "account" || scenario === "key") {
        expect(entries[3]).toEqual({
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
