import {
  TrimmedNonEmptyString,
  type ProviderOptionDescriptor,
  type ServerProviderModel,
} from "@t3tools/contracts";
import {
  AUTH_PROBE_TIMEOUT_MS,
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
import { createModelCapabilities } from "@t3tools/shared/model";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as ChildProcess from "effect/process/ChildProcess";
import type { OmpSettings } from "../settings.ts";
import {
  extractOmpProbeConfigArgs,
  OMP_DEFAULT_MODEL_SLUG,
  OMP_DRIVER_KIND,
  OMP_SUPPORTED_RUNTIME_MODES,
  OMP_THINKING_CONFIG_ID,
  OMP_THINKING_LABELS,
  OMP_THINKING_LEVEL_ORDER,
  resolveOmpBinaryPath,
  resolveOmpLaunchArgs,
} from "./acpSupport.ts";

const OmpModels = Schema.fromJsonString(
  Schema.Struct({
    models: Schema.Array(
      Schema.Struct({
        provider: TrimmedNonEmptyString,
        selector: TrimmedNonEmptyString,
        name: TrimmedNonEmptyString,
        reasoning: Schema.optional(Schema.Boolean),
        thinking: Schema.optional(Schema.Array(Schema.String)),
      }),
    ),
  }),
);
const decodeModels = Schema.decodeUnknownOption(OmpModels);
const decodeRoles = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      value: Schema.Struct({ default: Schema.optional(Schema.String) }),
    }),
  ),
);
const decodeThinking = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      value: Schema.String,
    }),
  ),
);

function buildOmpThinkingDescriptor(
  levels: ReadonlyArray<string>,
  configuredDefault?: string,
): ProviderOptionDescriptor {
  const available = OMP_THINKING_LEVEL_ORDER.filter(
    (level) => level === "off" || level === "auto" || levels.includes(level),
  );
  const defaultLevel =
    available.find((level) => level === configuredDefault) ??
    available.find((level) => level === "high") ??
    available.find((level) => level === "medium") ??
    available[0];
  return {
    id: OMP_THINKING_CONFIG_ID,
    label: "Thinking",
    type: "select",
    role: "reasoning",
    options: available.map((id) => ({
      id,
      label: OMP_THINKING_LABELS[id],
      ...(id === defaultLevel ? { isDefault: true } : {}),
    })),
  };
}

const presentation = {
  displayName: "OMP",
  showInteractionModeToggle: false,
  supportedRuntimeModes: OMP_SUPPORTED_RUNTIME_MODES,
  supportsConversationRollback: false,
};

function snapshot(
  settings: OmpSettings,
  checkedAt: string,
  probe: ProviderProbeResult,
  models: typeof OmpModels.Type.models = [],
  defaultModel?: string,
  defaultThinking?: string,
) {
  const fallback = createModelCapabilities({
    optionDescriptors: [buildOmpThinkingDescriptor(OMP_THINKING_LEVEL_ORDER, defaultThinking)],
  });
  const catalog: ServerProviderModel[] = [];
  const seen = new Set([OMP_DEFAULT_MODEL_SLUG]);
  for (const model of models) {
    if (seen.has(model.selector)) continue;
    seen.add(model.selector);
    const levels = model.thinking ?? [];
    catalog.push({
      slug: model.selector,
      name: model.name,
      subProvider: model.provider,
      isCustom: false,
      capabilities: createModelCapabilities({
        optionDescriptors:
          model.reasoning === true || levels.length > 0
            ? [buildOmpThinkingDescriptor(levels, defaultThinking)]
            : [],
      }),
    });
  }
  const configuredDefault = catalog.find((model) => model.slug === defaultModel);
  return {
    ...buildServerProvider({
      driver: OMP_DRIVER_KIND,
      presentation,
      enabled: settings.enabled,
      checkedAt,
      models: providerModelsFromSettings(
        [
          {
            slug: OMP_DEFAULT_MODEL_SLUG,
            name:
              configuredDefault === undefined ? "Default" : `Default (${configuredDefault.name})`,
            isDefault: true,
            isCustom: false,
            capabilities: configuredDefault?.capabilities ?? fallback,
          },
          ...catalog,
        ],
        settings.customModels,
        fallback,
      ),
      probe,
    }),
    supportsTextGeneration: false,
  };
}

const disabled: ProviderProbeResult = {
  installed: false,
  version: null,
  status: "warning",
  auth: { status: "unknown" },
  message: "OMP is disabled in T3 Code settings.",
};

export const buildInitialOmpProviderSnapshot = Effect.fn("buildInitialOmpProviderSnapshot")(
  function* (settings: OmpSettings) {
    const checkedAt = DateTime.formatIso(yield* DateTime.now);
    return snapshot(
      settings,
      checkedAt,
      settings.enabled
        ? {
            installed: true,
            version: null,
            status: "warning",
            auth: { status: "unknown" },
          }
        : disabled,
    );
  },
);

const runOmpProbe = Effect.fn("runOmpProbe")(function* (
  binary: string,
  args: ReadonlyArray<string>,
  env: NodeJS.ProcessEnv,
) {
  const spawn = yield* resolveSpawnCommand(binary, args, { env });
  return yield* spawnAndCollect(
    binary,
    ChildProcess.make(spawn.command, spawn.args, {
      env,
      extendEnv: false,
      shell: spawn.shell,
    }),
  );
});

export const checkOmpProviderStatus = Effect.fn("checkOmpProviderStatus")(function* (
  settings: OmpSettings,
  environment: NodeJS.ProcessEnv,
) {
  const checkedAt = DateTime.formatIso(yield* DateTime.now);
  if (!settings.enabled) return snapshot(settings, checkedAt, disabled);
  const args = resolveOmpLaunchArgs(settings.launchArgs);
  if (Result.isFailure(args)) {
    return snapshot(settings, checkedAt, {
      installed: false,
      version: null,
      status: "error",
      auth: { status: "unknown" },
      message: args.failure,
    });
  }
  const binary = yield* resolveOmpBinaryPath(settings.binaryPath, environment);
  const env = providerProbeEnvironment(environment);
  const versionProbe = yield* runOmpProbe(binary, ["--version"], env).pipe(
    Effect.timeoutOption(resolveProviderProbeTimeoutMs("omp", DEFAULT_TIMEOUT_MS, environment)),
    Effect.result,
  );
  const versionOutput = Result.isSuccess(versionProbe)
    ? Option.getOrUndefined(versionProbe.success)
    : undefined;
  if (versionOutput === undefined || versionOutput.code !== 0) {
    const missing = Result.isFailure(versionProbe) && isCommandMissingCause(versionProbe.failure);
    return snapshot(settings, checkedAt, {
      installed: !missing,
      version: null,
      status: "error",
      auth: { status: "unknown" },
      message: missing ? "OMP is not installed or not on PATH." : "Failed to run `omp --version`.",
    });
  }
  const version = parseCliVersionResult(versionOutput);
  const configArgs = extractOmpProbeConfigArgs(args.success);
  const readJson = (command: ReadonlyArray<string>) =>
    runOmpProbe(binary, [...command, "--json", ...configArgs], env).pipe(
      Effect.timeoutOption(
        resolveProviderProbeTimeoutMs("omp", AUTH_PROBE_TIMEOUT_MS, environment),
      ),
      Effect.orElseSucceed(() => Option.none()),
      Effect.map((output) =>
        Option.flatMap(output, (result) =>
          result.code === 0 ? Option.some(result.stdout) : Option.none(),
        ),
      ),
    );
  const [modelsOutput, rolesOutput, thinkingOutput] = yield* Effect.all(
    [
      readJson(["models"]),
      readJson(["config", "get", "modelRoles"]),
      readJson(["config", "get", "defaultThinkingLevel"]),
    ],
    { concurrency: "unbounded" },
  );
  const models = Option.getOrUndefined(Option.flatMap(modelsOutput, decodeModels))?.models;
  const defaultModel = Option.getOrUndefined(
    Option.flatMap(rolesOutput, decodeRoles),
  )?.value.default?.trim();
  const defaultThinking = Option.getOrUndefined(
    Option.flatMap(thinkingOutput, decodeThinking),
  )?.value;
  const outcome =
    models === undefined
      ? ({
          status: "warning",
          auth: { status: "unknown" },
          message: "OMP is installed, but listing models failed.",
        } as const)
      : models.length === 0
        ? ({
            status: "error",
            auth: { status: "unauthenticated" },
            message:
              "No authenticated OMP models found. Run `omp login` or configure provider API keys.",
          } as const)
        : ({ status: "ready", auth: { status: "authenticated" } } as const);
  return snapshot(
    settings,
    checkedAt,
    { installed: true, version, ...outcome },
    models,
    defaultModel,
    defaultThinking,
  );
});
