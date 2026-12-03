import {
  type ModelSelection,
  type OrchestrationV2UserInputQuestion,
  type ProviderInstanceEnvironment,
  ProviderDriverKind,
  type RuntimeMode,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import type {
  AcpAdapterV2Flavor,
  AcpAdapterV2RuntimeInput,
} from "@t3tools/provider-acp/server/adapter";
import { acpPermissionDisposition } from "@t3tools/provider-acp/server/clientPolicy";
import { mergeProviderInstanceEnvironment } from "@t3tools/provider-core/server/instanceEnvironment";
import type { ProviderAdapterV2RuntimePolicy } from "@t3tools/provider-core/server/ProviderAdapter";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import { tokenizeCliArgs } from "@t3tools/shared/cliArgs";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { compareSemverVersions } from "@t3tools/shared/semver";
import { resolveCommandPath } from "@t3tools/shared/shell";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as AcpErrors from "effect-acp/errors";

export const OMP_DRIVER_KIND = ProviderDriverKind.make("omp");
export const OMP_DEFAULT_MODEL_SLUG = "default";
export const OMP_MODEL_CONFIG_ID = "model";
export const OMP_THINKING_CONFIG_ID = "thinking";
const OMP_ACP_CANCEL_BEHAVIOR = "wait-for-prompt" as const;
export const OMP_SUPPORTED_RUNTIME_MODES = [
  "approval-required",
  "auto-accept-edits",
  "full-access",
] as const satisfies ReadonlyArray<RuntimeMode>;

export const OMP_THINKING_LEVEL_ORDER = [
  "off",
  "auto",
  "minimal",
  "low",
  "medium",
  "high",
  "xhigh",
  "max",
] as const;
export const OMP_THINKING_LABELS = {
  off: "Off",
  auto: "Auto",
  minimal: "Minimal",
  low: "Low",
  medium: "Medium",
  high: "High",
  xhigh: "Extra High",
  max: "Max",
} as const;

const OMP_HOST_CREDENTIAL_ENV = {
  ELECTRON_RUN_AS_NODE: true,
  OPENAI_API_KEY: true,
  OPENAI_BASE_URL: true,
  ANTHROPIC_API_KEY: true,
  ANTHROPIC_OAUTH_TOKEN: true,
  ANTHROPIC_AUTH_TOKEN: true,
  ANTHROPIC_FOUNDRY_API_KEY: true,
  ANTHROPIC_BASE_URL: true,
  ANTHROPIC_CUSTOM_HEADERS: true,
  ANTHROPIC_SEARCH_API_KEY: true,
  CLAUDE_CODE_USE_FOUNDRY: true,
  FOUNDRY_BASE_URL: true,
  GEMINI_API_KEY: true,
  GOOGLE_API_KEY: true,
  COPILOT_GITHUB_TOKEN: true,
  AZURE_OPENAI_API_KEY: true,
  GROQ_API_KEY: true,
  CEREBRAS_API_KEY: true,
  XAI_API_KEY: true,
  OPENROUTER_API_KEY: true,
  KILO_API_KEY: true,
  MISTRAL_API_KEY: true,
  ZAI_API_KEY: true,
  UMANS_AI_CODING_PLAN_API_KEY: true,
  ABLITERATION_API_KEY: true,
  KIRO_API_KEY: true,
  MINIMAX_API_KEY: true,
  OPENCODE_API_KEY: true,
  CURSOR_ACCESS_TOKEN: true,
  CLINE_API_KEY: true,
  COMMAND_CODE_API_KEY: true,
  CHARM_HYPER_API_KEY: true,
  AI_GATEWAY_API_KEY: true,
  STEPFUN_API_KEY: true,
  HELMCODE_API_KEY: true,
  WAFER_SERVERLESS_API_KEY: true,
  YOLO_AUTO_API_KEY: true,
  SINGULARITYAPI_DEV_API_KEY: true,
  SINGULARITYAPI_TECH_API_KEY: true,
  ARKANECLOUD_API_KEY: true,
  SCW_SECRET_KEY: true,
  OTARI_API_KEY: true,
  AWS_ACCESS_KEY_ID: true,
  AWS_SECRET_ACCESS_KEY: true,
  AWS_SESSION_TOKEN: true,
  AWS_PROFILE: true,
  GOOGLE_APPLICATION_CREDENTIALS: true,
  EXA_API_KEY: true,
  BRAVE_API_KEY: true,
  PERPLEXITY_API_KEY: true,
  PERPLEXITY_COOKIES: true,
  TAVILY_API_KEY: true,
  TINYFISH_API_KEY: true,
  KEENABLE_API_KEY: true,
  SOFYA_API_KEY: true,
  FIRECRAWL_API_KEY: true,
  TYPESAFE_API_KEY: true,
  OMP_PROFILE: true,
} as const;

export const mergeOmpInstanceEnvironment = Effect.fn("mergeOmpInstanceEnvironment")(function* (
  instanceEnvironment: ProviderInstanceEnvironment | undefined,
  hostEnvironment: NodeJS.ProcessEnv,
) {
  const windows = (yield* HostProcess.Platform) === "win32";
  const sanitizedHostEnv = { ...hostEnvironment };
  for (const name of Object.keys(sanitizedHostEnv)) {
    if (Object.hasOwn(OMP_HOST_CREDENTIAL_ENV, windows ? name.toUpperCase() : name)) {
      delete sanitizedHostEnv[name];
    }
  }
  return yield* mergeProviderInstanceEnvironment(instanceEnvironment, sanitizedHostEnv);
});

const RUNTIME_VERSION = /^\d+\.\d+\.\d+(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$/;

export const resolveOmpBinaryPath = Effect.fn("resolveOmpBinaryPath")(function* (
  binaryPath: string,
  environment: NodeJS.ProcessEnv,
) {
  const home = yield* HostProcess.HomeDirectory;
  const explicit = binaryPath.trim();
  if (explicit !== "" && explicit !== "omp") return expandHomePath(explicit, home);
  const path = yield* Path.Path;
  const fromPath = yield* resolveCommandPath("omp", { env: environment });
  if (fromPath !== null) return path.resolve(fromPath);
  if ((yield* HostProcess.Platform) !== "darwin") return "omp";

  const fs = yield* FileSystem.FileSystem;
  const runtimeRoot = path.join(
    home,
    "Library",
    "Application Support",
    "orca",
    "agent-runtimes",
    "omp",
  );
  const versions = yield* fs.readDirectory(runtimeRoot).pipe(Effect.orElseSucceed(() => []));
  let fallback: string | undefined;
  for (const version of versions
    .filter((name) => RUNTIME_VERSION.test(name))
    .sort((a, b) => compareSemverVersions(b, a))) {
    const directory = path.join(runtimeRoot, version);
    const executable = path.resolve(directory, "bin", "omp");
    if ((yield* resolveCommandPath(executable, { env: environment })) === null) continue;
    const complete = yield* fs
      .stat(path.join(directory, ".install-complete.json"))
      .pipe(Effect.option);
    if (Option.isSome(complete) && complete.value.type === "File") return executable;
    fallback ??= executable;
  }
  return fallback ?? "omp";
});

function ompApprovalModeForPolicy(policy: ProviderAdapterV2RuntimePolicy) {
  if (policy.approvalPolicy !== undefined || policy.sandboxPolicy !== undefined)
    return "always-ask";
  switch (policy.runtimeMode) {
    case "auto-accept-edits":
      return "write";
    case "full-access":
      return "yolo";
    default:
      return "always-ask";
  }
}

// Allow only flags that cannot replace the protocol entry point, resume target, or approval mode.
const VALUE_FLAGS = [
  "--profile",
  "--config",
  "--preset",
  "--smol",
  "--slow",
  "--plan",
  "--add-dir",
  "--service-tier",
  "--extension",
  "-e",
  "--skills",
  "--plugin-dir",
];
const SWITCH_FLAGS = [
  "--no-lsp",
  "--no-pty",
  "--offline",
  "--no-extensions",
  "--no-skills",
  "--no-rules",
  "--no-context-files",
  "--no-title",
  "--no-prewalk",
  "--no-judge",
  "--no-spotlight",
];

export function resolveOmpLaunchArgs(
  launchArgs: string,
): Result.Result<ReadonlyArray<string>, string> {
  const args = tokenizeCliArgs(launchArgs);
  for (let index = 0; index < args.length; index++) {
    const token = args[index]!;
    const equals = token.indexOf("=");
    const flag = equals === -1 ? token : token.slice(0, equals);
    if (VALUE_FLAGS.includes(flag)) {
      const value = equals === -1 ? args[++index] : token.slice(equals + 1);
      if (!value?.trim() || (equals === -1 && value.startsWith("-"))) {
        return Result.fail(`OMP launch argument ${flag} requires a value.`);
      }
    } else if (equals !== -1 || !SWITCH_FLAGS.includes(flag)) {
      return Result.fail(
        token.startsWith("-")
          ? `OMP launch flag ${flag} is not supported by T3 Code.`
          : "OMP launch arguments must be flags, not positional arguments.",
      );
    }
  }
  return Result.succeed(args);
}

export function extractOmpProbeConfigArgs(args: ReadonlyArray<string>): ReadonlyArray<string> {
  const configArgs: string[] = [];
  for (let index = 0; index < args.length; index++) {
    const token = args[index]!;
    if (token.startsWith("--config=")) {
      configArgs.push(token);
    } else if (token === "--config" && args[index + 1] !== undefined) {
      configArgs.push(token, args[++index]!);
    }
  }
  return configArgs;
}

export function buildOmpAcpArgs(
  policy: ProviderAdapterV2RuntimePolicy,
  args: ReadonlyArray<string>,
) {
  return ["acp", `--approval-mode=${ompApprovalModeForPolicy(policy)}`, ...args];
}

export const ompPermissionDisposition: NonNullable<AcpAdapterV2Flavor["permissionDisposition"]> = (
  policy,
  request,
) =>
  acpPermissionDisposition(
    ompApprovalModeForPolicy(policy) === "always-ask"
      ? { ...policy, runtimeMode: "approval-required" }
      : policy,
    request,
  );

const isForm = Schema.is(
  Schema.Struct({ properties: Schema.Record(Schema.String, Schema.Unknown) }),
);
const choice = Schema.Struct({
  const: TrimmedNonEmptyString,
  title: TrimmedNonEmptyString,
  description: Schema.optional(Schema.String),
});
const isQuestion = Schema.is(
  Schema.Struct({
    title: TrimmedNonEmptyString,
    description: Schema.optional(Schema.String),
    type: Schema.Literal("string"),
    oneOf: Schema.Array(choice),
  }),
);
const isCompanion = Schema.is(
  Schema.Struct({ type: Schema.Literal("string"), title: Schema.Literal("Other (type your own)") }),
);

/** OMP askDialog pairs qN choices with qN__other and puts the question in title. */
export const extractOmpElicitationForm: NonNullable<
  AcpAdapterV2Flavor["extractElicitationForm"]
> = (request) => {
  if (request.mode !== "form" || !isForm(request.requestedSchema)) return undefined;
  const { properties } = request.requestedSchema;
  const questions: OrchestrationV2UserInputQuestion[] = [];
  for (const [id, field] of Object.entries(properties)) {
    if (!/^q\d+$/.test(id)) continue;
    if (!isQuestion(field) || !isCompanion(properties[`${id}__other`])) return undefined;
    const choices = field.oneOf;
    if (choices.length === 0) return undefined;
    questions.push({
      id,
      header: field.description?.trim() || `Question ${questions.length + 1}`,
      question: field.title,
      options: choices.map((option) => ({
        label: option.title,
        value: option.const,
        description: option.description?.trim() || option.title,
      })),
    });
  }
  // Do not hide unknown fields or partially reinterpret a different form.
  if (questions.length === 0 || Object.keys(properties).length !== questions.length * 2)
    return undefined;
  return {
    questions,
    respond: (answers) => {
      const content: Record<string, string> = {};
      for (const question of questions) {
        const answer = Object.hasOwn(answers, question.id) ? answers[question.id] : undefined;
        if (answer === undefined) continue;
        if (typeof answer !== "string" || !answer.trim()) return { action: "cancel" };
        if (question.options.some((option) => option.value === answer))
          content[question.id] = answer;
        else content[`${question.id}__other`] = answer;
      }
      return { action: "accept", content };
    },
  };
};

export const applyOmpModelSelection = Effect.fn("applyOmpModelSelection")(function* (
  {
    runtime,
    startResult,
    modelSelection,
  }: {
    readonly runtime: Pick<
      AcpSessionRuntime.AcpSessionRuntime["Service"],
      "getConfigOptions" | "setConfigOption"
    >;
    readonly startResult: AcpSessionRuntime.AcpSessionRuntimeStartResult;
    readonly modelSelection: ModelSelection;
  },
  customModels: ReadonlySet<string>,
) {
  const requested = modelSelection.model.trim();
  const useBaseline = requested === "" || requested === OMP_DEFAULT_MODEL_SLUG;
  const baseline = startResult.sessionSetupResult.configOptions?.find(
    (option) => option.id === OMP_MODEL_CONFIG_ID,
  );
  const target = useBaseline
    ? baseline?.type === "select"
      ? baseline.currentValue
      : undefined
    : requested;
  if (target === undefined || target === "" || target === OMP_DEFAULT_MODEL_SLUG) return undefined;
  const current = (yield* runtime.getConfigOptions).find(
    (option) => option.id === OMP_MODEL_CONFIG_ID,
  );
  if (current?.type === "select" && current.currentValue === target) return target;
  yield* runtime.setConfigOption(OMP_MODEL_CONFIG_ID, target, {
    allowUnlistedValue: customModels.has(target),
  });
  return target;
});

export const makeOmpAcpRuntime = Effect.fn("makeOmpAcpRuntime")(function* (
  { runtimePolicy, processEnvironment, ...input }: AcpAdapterV2RuntimeInput,
  settings: { readonly binaryPath: string; readonly launchArgs: string },
  environment: NodeJS.ProcessEnv,
) {
  const args = resolveOmpLaunchArgs(settings.launchArgs);
  if (Result.isFailure(args)) {
    return yield* new AcpErrors.AcpRequestError({ code: -32602, errorMessage: args.failure });
  }
  const env = { ...environment, ...processEnvironment };
  const command = yield* resolveOmpBinaryPath(settings.binaryPath, env);
  const context = yield* Layer.build(
    AcpSessionRuntime.layer({
      ...input,
      spawn: { command, args: buildOmpAcpArgs(runtimePolicy, args.success), cwd: input.cwd, env },
      cancelBehavior: OMP_ACP_CANCEL_BEHAVIOR,
    }),
  );
  return yield* Effect.service(AcpSessionRuntime.AcpSessionRuntime).pipe(Effect.provide(context));
});
