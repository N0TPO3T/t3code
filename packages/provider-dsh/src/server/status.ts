// @effect-diagnostics nodeBuiltinImport:off - use the same dotenv parser as the DSH CLI.
import * as NodeUtil from "node:util";
import type { ProviderOptionDescriptor, ServerProviderModel } from "@t3tools/contracts";
import { acpProviderOptionDescriptors } from "@t3tools/provider-acp/server/sessionConfig";
import {
  buildServerProvider,
  DEFAULT_TIMEOUT_MS,
  isCommandMissingCause,
  parseCliVersionResult,
  providerModelsFromSettings,
  providerProbeEnvironment,
  resolveProviderProbeTimeoutMs,
  spawnAndCollect,
  type ProviderProbeResult,
} from "@t3tools/provider-core/server/snapshotProbe";
import { fromYaml } from "@t3tools/shared/schemaYaml";
import { createModelCapabilities } from "@t3tools/shared/model";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Sink from "effect/Sink";
import * as Stdio from "effect/Stdio";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as AcpClient from "effect-acp/client";
import type { SessionConfigOption } from "effect-acp/compat";
import { DSH_DEFAULT_PROFILE, type DshSettings } from "../settings.ts";
import {
  DSH_DEFAULT_MODEL_SLUG,
  DSH_DRIVER_KIND,
  DSH_MODEL_CONFIG_ID,
  DSH_REASONING_CONFIG_ID,
  DSH_SUPPORTED_RUNTIME_MODES,
  formatDshModelSlug,
  parseDshModelValue,
  resolveDshBinaryPath,
  resolveDshHome,
  resolveDshLaunchArgs,
} from "./acpSupport.ts";

const FALLBACK_REASONING = {
  id: DSH_REASONING_CONFIG_ID,
  label: "Reasoning effort",
  type: "select",
  role: "reasoning",
  options: [
    { id: "off", label: "Off" },
    { id: "low", label: "Low" },
    { id: "high", label: "High" },
    { id: "max", label: "Max" },
  ],
} satisfies ProviderOptionDescriptor;

const presentation = {
  displayName: "DSH",
  showInteractionModeToggle: false,
  supportedRuntimeModes: DSH_SUPPORTED_RUNTIME_MODES,
  supportsConversationRollback: false,
};

function snapshot(
  settings: DshSettings,
  checkedAt: string,
  probe: ProviderProbeResult,
  options: ReadonlyArray<SessionConfigOption> = [],
  hasApiKey = false,
) {
  const model = options.find(({ id }) => id === DSH_MODEL_CONFIG_ID);
  const reasoning = options.find(({ id }) => id === DSH_REASONING_CONFIG_ID);
  const [descriptor] =
    reasoning?.type === "select"
      ? acpProviderOptionDescriptors({
          configOptions: [{ ...reasoning, category: "thought_level" }],
          modeState: undefined,
        })
      : [];
  const fallback = createModelCapabilities({
    optionDescriptors: [descriptor ?? FALLBACK_REASONING],
  });
  const capabilities = createModelCapabilities({
    optionDescriptors: descriptor ? [descriptor] : [],
  });
  const catalog: ServerProviderModel[] = [];
  const seen = new Set<string>();
  let current: string | undefined;
  const accountModels: string[] = [];
  if (model?.type === "select") {
    for (const group of model.options) {
      for (const option of "value" in group ? [group] : group.options) {
        const parsed = parseDshModelValue(option.value);
        if (!parsed) continue;
        const slug = formatDshModelSlug(parsed.provider, parsed.model);
        if (option.value === model.currentValue) current = slug;
        if (seen.has(slug)) continue;
        seen.add(slug);
        if (parsed.provider === "deepseek-account") accountModels.push(slug);
        catalog.push({
          slug,
          name: option.name.trim() || parsed.model,
          subProvider:
            ("name" in group && !("value" in group) ? group.name.trim() : "") || parsed.provider,
          isCustom: false,
          capabilities,
        });
      }
    }
  }
  const accountDefault =
    ["deepseek-account/deepseek-flash", "deepseek-account/deepseek-v4-pro"].find((slug) =>
      accountModels.includes(slug),
    ) ?? accountModels[0];
  const defaultSlug = (hasApiKey ? undefined : accountDefault) ?? current;
  const currentName = catalog.find(({ slug }) => slug === current)?.name;
  const outcome: ProviderProbeResult =
    probe.status === "ready" && catalog.length === 0
      ? { ...probe, status: "warning", message: DSH_DISCOVERY_WARNING }
      : probe;
  return {
    ...buildServerProvider({
      driver: DSH_DRIVER_KIND,
      presentation,
      enabled: settings.enabled,
      checkedAt,
      models: providerModelsFromSettings(
        [
          {
            slug: DSH_DEFAULT_MODEL_SLUG,
            name: currentName ? `Default (${currentName})` : "Default",
            ...(defaultSlug === undefined ? { isDefault: true } : {}),
            isCustom: false,
            capabilities: fallback,
          },
          ...catalog.map((entry) =>
            entry.slug === defaultSlug ? { ...entry, isDefault: true } : entry,
          ),
        ],
        settings.customModels,
        fallback,
      ),
      probe: outcome,
    }),
    supportsTextGeneration: false,
  };
}

const DSH_DISCOVERY_WARNING =
  "DSH is installed, but ACP model discovery failed. Check the ACP profile, sign in via `dsh`, or configure DEEPSEEK_API_KEY for this instance.";
const DSH_OFFICIAL_AUTH_WARNING =
  "DSH found only DeepSeek API models, but no usable API key for this instance. Sign in via `dsh` or configure DEEPSEEK_API_KEY in the provider instance environment.";
const DSH_CREDENTIALS_FILE = ".credentials.yaml";
const DSH_PATCH_FILE = "cordis.patch.yml";
const readOfficialKey = Schema.decodeUnknownOption(
  fromYaml(
    Schema.Struct({
      version: Schema.Literal(1),
      refs: Schema.optionalKey(
        Schema.NullOr(
          Schema.Struct({
            DEEPSEEK_API_KEY: Schema.optionalKey(Schema.String),
          }),
        ),
      ),
    }),
  ),
);

const hasDshOfficialCredential = Effect.fn("hasDshOfficialCredential")(function* (
  sourceHome: string,
  probeHome: string,
  env: NodeJS.ProcessEnv,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  // ACP can list the static route before authenticating. DSH resolves the v1 store's
  // refs before the launch environment and then falls back to dotenv. The store in
  // the probe home points at the source, or is the migrated legacy copy DSH just loaded.
  const stored = yield* fs.readFileString(path.join(probeHome, DSH_CREDENTIALS_FILE)).pipe(
    Effect.option,
    Effect.map(
      (text) =>
        Option.getOrUndefined(Option.flatMap(text, readOfficialKey))?.refs?.DEEPSEEK_API_KEY,
    ),
  );
  const inherited = env.DEEPSEEK_API_KEY;
  const key =
    stored ||
    inherited ||
    (yield* fs.readFileString(path.join(sourceHome, ".env")).pipe(
      Effect.map((text) => NodeUtil.parseEnv(text).DEEPSEEK_API_KEY),
      Effect.orElseSucceed(() => undefined),
    ));
  // DSH requires a printable ASCII key with no internal spaces. No secret leaves this check.
  return /^[\x21-\x7e]+$/.test(key?.trim() ?? "");
});

const disabled: ProviderProbeResult = {
  installed: false,
  version: null,
  status: "warning",
  auth: { status: "unknown" },
  message: "DSH is disabled in T3 Code settings.",
};

export const buildInitialDshProviderSnapshot = Effect.fn("buildInitialDshProviderSnapshot")(
  function* (settings: DshSettings) {
    const checkedAt = DateTime.formatIso(yield* DateTime.now);
    return snapshot(
      settings,
      checkedAt,
      settings.enabled
        ? { installed: true, version: null, status: "warning", auth: { status: "unknown" } }
        : disabled,
    );
  },
);

const probeDshConfig = Effect.fn("probeDshConfig")(function* (
  binary: string,
  settings: DshSettings,
  env: NodeJS.ProcessEnv,
  cwd: string,
) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const args = yield* resolveSpawnCommand(binary, resolveDshLaunchArgs(settings), { env });
  const child = yield* spawner.spawn(
    ChildProcess.make(args.command, args.args, {
      env,
      extendEnv: false,
      shell: args.shell,
      forceKillAfter: "1 second",
    }),
  );
  const input = yield* Queue.unbounded<Uint8Array, Cause.Done>();
  const encoder = new TextEncoder();
  yield* Stream.fromQueue(input).pipe(Stream.run(child.stdin), Effect.ignore, Effect.forkScoped);
  yield* child.stderr.pipe(Stream.runDrain, Effect.ignore, Effect.forkScoped);

  // The stdin writer stays alive until EOF, also when a request fails or is interrupted.
  return yield* Effect.gen(function* () {
    const acp = yield* AcpClient.make(
      Stdio.make({
        args: Effect.succeed([]),
        stdin: child.stdout,
        stdout: () =>
          Sink.forEach((chunk: string | Uint8Array) =>
            Queue.offer(input, typeof chunk === "string" ? encoder.encode(chunk) : chunk),
          ),
        stderr: () => Sink.drain,
      }),
    );
    yield* acp.agent.initialize({
      protocolVersion: 1,
      clientCapabilities: {},
      clientInfo: { name: "t3-code-dsh-probe", version: "1.0.0" },
    });
    const session = yield* acp.agent.createSession({ cwd, mcpServers: [] });
    yield* acp.agent.closeSession({ sessionId: session.sessionId });
    return session.configOptions ?? [];
  }).pipe(
    Effect.ensuring(
      Queue.end(input).pipe(
        Effect.andThen(child.exitCode.pipe(Effect.interruptible, Effect.timeoutOption("1 second"))),
        Effect.ignore,
      ),
    ),
  );
}, Effect.scoped);

export const checkDshProviderStatus = Effect.fn("checkDshProviderStatus")(function* (
  settings: DshSettings,
  processEnv: NodeJS.ProcessEnv,
) {
  const checkedAt = DateTime.formatIso(yield* DateTime.now);
  if (!settings.enabled) return snapshot(settings, checkedAt, disabled);
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const sourceDshHome = yield* resolveDshHome(settings.dshHome, processEnv);
  const binary = yield* resolveDshBinaryPath(settings.binaryPath, processEnv);
  const tmp = yield* fs.makeTempDirectoryScoped({ prefix: "t3-dsh-probe-" }).pipe(Effect.option);
  if (Option.isNone(tmp)) {
    return snapshot(settings, checkedAt, {
      installed: false,
      version: null,
      status: "error",
      auth: { status: "unknown" },
      message: "Could not create an isolated DSH probe directory.",
    });
  }
  const tmpDshHome = tmp.value;
  const env = providerProbeEnvironment({ ...processEnv, DSH_HOME: tmpDshHome });
  const versionProbe = yield* Effect.gen(function* () {
    const spawn = yield* resolveSpawnCommand(binary, ["--version"], { env });
    return yield* spawnAndCollect(
      binary,
      ChildProcess.make(spawn.command, spawn.args, {
        env,
        extendEnv: false,
        shell: spawn.shell,
      }),
    );
  }).pipe(
    Effect.timeoutOption(resolveProviderProbeTimeoutMs("dsh", DEFAULT_TIMEOUT_MS, processEnv)),
    Effect.result,
  );
  const output = Result.isSuccess(versionProbe)
    ? Option.getOrUndefined(versionProbe.success)
    : undefined;
  if (output?.code !== 0) {
    const missing = Result.isFailure(versionProbe) && isCommandMissingCause(versionProbe.failure);
    return snapshot(settings, checkedAt, {
      installed: !missing,
      version: null,
      status: missing ? "warning" : "error",
      auth: { status: "unknown" },
      message: missing
        ? "DSH is not installed or not on PATH. Install @deepseek-ai/dsh or configure its binary path."
        : "Failed to run `dsh --version`.",
    });
  }
  const version = parseCliVersionResult(
    output,
    (text) => text.match(/\bv?(\d+\.\d+\.\d+(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?)/)?.[1] ?? null,
  );
  const config = yield* Effect.gen(function* () {
    // session/new writes to sessions/. Only forward the configuration needed for discovery.
    for (const name of [DSH_CREDENTIALS_FILE, "storages", DSH_PATCH_FILE]) {
      const source = path.join(sourceDshHome, name);
      if (yield* fs.exists(source)) yield* fs.symlink(source, path.join(tmpDshHome, name));
    }
    return yield* probeDshConfig(binary, settings, env, tmpDshHome);
  }).pipe(
    Effect.timeoutOption(resolveProviderProbeTimeoutMs("dsh", 12_000, processEnv)),
    Effect.orElseSucceed(() => Option.none()),
  );
  const discovered = snapshot(
    settings,
    checkedAt,
    Option.isSome(config)
      ? { installed: true, version, status: "ready", auth: { status: "unknown" } }
      : {
          installed: true,
          version,
          status: "warning",
          auth: { status: "unknown" },
          message: DSH_DISCOVERY_WARNING,
        },
    Option.getOrUndefined(config),
    Boolean(processEnv.DEEPSEEK_API_KEY?.trim()),
  );
  if (discovered.status !== "ready") return discovered;
  const concrete = discovered.models.filter(
    ({ slug, isCustom }) => !isCustom && slug !== DSH_DEFAULT_MODEL_SLUG,
  );
  if (!concrete.every(({ slug }) => slug.startsWith("deepseek-official/"))) return discovered;
  // Only diagnose the built-in route's default credential reference. Custom launch
  // configuration can change that reference or even the credential store itself.
  if (
    (settings.profile || DSH_DEFAULT_PROFILE) !== DSH_DEFAULT_PROFILE ||
    settings.extraArgs !== "" ||
    (yield* fs.exists(path.join(tmpDshHome, DSH_PATCH_FILE)).pipe(Effect.orElseSucceed(() => true)))
  ) {
    return discovered;
  }
  return (yield* hasDshOfficialCredential(sourceDshHome, tmpDshHome, processEnv))
    ? discovered
    : {
        ...discovered,
        status: "warning" as const,
        auth: { status: "unauthenticated" as const },
        message: DSH_OFFICIAL_AUTH_WARNING,
      };
}, Effect.scoped);
