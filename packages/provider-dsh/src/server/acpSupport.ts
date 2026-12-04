import {
  type ModelSelection,
  type ProviderInstanceEnvironment,
  ProviderDriverKind,
  type RuntimeMode,
} from "@t3tools/contracts";
import * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import type {
  AcpAdapterV2Flavor,
  AcpAdapterV2RuntimeInput,
} from "@t3tools/provider-acp/server/adapter";
import { acpPermissionDisposition } from "@t3tools/provider-acp/server/clientPolicy";
import {
  ACP_EMPTY_OPTION_VALUE,
  ACP_LITERAL_EMPTY_OPTION_VALUE,
  flattenSelectChoices,
} from "@t3tools/provider-acp/server/sessionConfig";
import { mergeProviderInstanceEnvironment } from "@t3tools/provider-core/server/instanceEnvironment";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import { tokenizeCliArgs } from "@t3tools/shared/cliArgs";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { resolveCommandPath } from "@t3tools/shared/shell";
import * as Effect from "effect/Effect";
import * as Path from "effect/Path";
import type { SessionConfigOption } from "effect-acp/compat";
import * as AcpErrors from "effect-acp/errors";
import { DSH_DEFAULT_PROFILE, type DshSettings } from "../settings.ts";

export const DSH_DRIVER_KIND = ProviderDriverKind.make("dsh");
export const DSH_DEFAULT_MODEL_SLUG = "default";
export const DSH_MODEL_CONFIG_ID = "model";
export const DSH_REASONING_CONFIG_ID = "reasoning_effort";
export const DSH_SUPPORTED_RUNTIME_MODES = [
  "approval-required",
  "auto-accept-edits",
  "full-access",
] as const satisfies ReadonlyArray<RuntimeMode>;

// New provider credentials are instance-only unless explicitly admitted here.
const DSH_OPERATIONAL_HOST_ENV = {
  // OS, shell, paths and terminal
  PATH: true,
  HOME: true,
  USER: true,
  LOGNAME: true,
  SHELL: true,
  TERM: true,
  COLORTERM: true,
  TERM_PROGRAM: true,
  TERM_PROGRAM_VERSION: true,
  TMPDIR: true,
  TEMP: true,
  TMP: true,
  LANG: true,
  LANGUAGE: true,
  TZ: true,
  EDITOR: true,
  VISUAL: true,
  PAGER: true,
  PWD: true,
  SHLVL: true,
  DISPLAY: true,
  WAYLAND_DISPLAY: true,
  DBUS_SESSION_BUS_ADDRESS: true,
  SSH_AUTH_SOCK: true,
  GPG_TTY: true,
  GPG_AGENT_INFO: true,
  NO_COLOR: true,
  FORCE_COLOR: true,
  CLICOLOR: true,
  CLICOLOR_FORCE: true,
  CI: true,
  // macOS
  __CF_USER_TEXT_ENCODING: true,
  COMMAND_MODE: true,
  APPLE_PUBSUB_SOCKET_RENDER: true,
  // Windows
  SYSTEMROOT: true,
  WINDIR: true,
  COMSPEC: true,
  PATHEXT: true,
  APPDATA: true,
  LOCALAPPDATA: true,
  USERPROFILE: true,
  HOMEDRIVE: true,
  HOMEPATH: true,
  PROGRAMFILES: true,
  "PROGRAMFILES(X86)": true,
  PROGRAMW6432: true,
  PROGRAMDATA: true,
  COMMONPROGRAMFILES: true,
  "COMMONPROGRAMFILES(X86)": true,
  COMMONPROGRAMW6432: true,
  OS: true,
  NUMBER_OF_PROCESSORS: true,
  PROCESSOR_ARCHITECTURE: true,
  COMPUTERNAME: true,
  USERNAME: true,
  USERDOMAIN: true,
  USERDOMAIN_ROAMINGPROFILE: true,
  PSMODULEPATH: true,
  PUBLIC: true,
  ALLUSERSPROFILE: true,
  SYSTEMDRIVE: true,
  ONEDRIVE: true,
  // Proxy and TLS
  HTTP_PROXY: true,
  HTTPS_PROXY: true,
  ALL_PROXY: true,
  NO_PROXY: true,
  http_proxy: true,
  https_proxy: true,
  all_proxy: true,
  no_proxy: true,
  SSL_CERT_FILE: true,
  SSL_CERT_DIR: true,
  REQUESTS_CA_BUNDLE: true,
  CURL_CA_BUNDLE: true,
  NODE_EXTRA_CA_CERTS: true,
  NODE_OPTIONS: true,
  NODE_TLS_REJECT_UNAUTHORIZED: true,
  // Developer toolchain
  CARGO_HOME: true,
  RUSTUP_HOME: true,
  GOPATH: true,
  GOMODCACHE: true,
  GOROOT: true,
  NVM_DIR: true,
  FNM_DIR: true,
  FNM_MULTISHELL_PATH: true,
  VOLTA_HOME: true,
  ASDF_DIR: true,
  ASDF_DATA_DIR: true,
  MISE_DATA_DIR: true,
  MISE_CONFIG_DIR: true,
  MISE_CACHE_DIR: true,
  PNPM_HOME: true,
  BUN_INSTALL: true,
  DENO_DIR: true,
  PYENV_ROOT: true,
  VIRTUAL_ENV: true,
  CONDA_PREFIX: true,
  UV_CACHE_DIR: true,
  JAVA_HOME: true,
  ANDROID_HOME: true,
  ANDROID_SDK_ROOT: true,
  HOMEBREW_PREFIX: true,
  HOMEBREW_CELLAR: true,
  HOMEBREW_REPOSITORY: true,
  NIX_PROFILES: true,
  NIX_SSL_CERT_FILE: true,
  GIT_EXEC_PATH: true,
  GIT_SSH: true,
  GIT_SSH_COMMAND: true,

  DSH_HOME: true,
  T3CODE_DSH_PROBE_TIMEOUT_MS: true,
} as const;

export const mergeDshInstanceEnvironment = Effect.fn("mergeDshInstanceEnvironment")(function* (
  dshHome: string,
  instanceEnvironment: ProviderInstanceEnvironment | undefined,
  hostEnvironment: NodeJS.ProcessEnv,
) {
  const windows = (yield* HostProcess.Platform) === "win32";
  const operationalHostEnv: NodeJS.ProcessEnv = {};
  for (const [name, value] of Object.entries(hostEnvironment)) {
    const key = windows ? name.toUpperCase() : name;
    if (
      Object.hasOwn(DSH_OPERATIONAL_HOST_ENV, key) ||
      key.startsWith("LC_") ||
      key.startsWith("XDG_")
    ) {
      operationalHostEnv[
        key === "DSH_HOME" || key === "HOME" || key === "USERPROFILE" ? key : name
      ] = value;
    }
  }
  if (dshHome !== "") operationalHostEnv.DSH_HOME = dshHome;
  return yield* mergeProviderInstanceEnvironment(instanceEnvironment, operationalHostEnv);
});

export const resolveDshHome = Effect.fn("resolveDshHome")(function* (
  settingsHome: string,
  environment: NodeJS.ProcessEnv,
) {
  const path = yield* Path.Path;
  const cwd = yield* HostProcess.WorkingDirectory;
  // Resolve against the server before launching in a project so both processes see one store.
  // An explicitly empty DSH_HOME clears the setting; a tilde requires a usable HOME.
  const configured = (environment.DSH_HOME ?? settingsHome).trim();
  if (configured !== "" && !/^~(?:$|[/\\])/.test(configured)) {
    return path.resolve(cwd, configured);
  }
  const windows = (yield* HostProcess.Platform) === "win32";
  const configuredHome = environment.HOME ?? (windows ? environment.USERPROFILE : undefined);
  if (configuredHome?.trim() === "") return null;
  const home = path.resolve(cwd, configuredHome ?? (yield* HostProcess.HomeDirectory));
  return configured === ""
    ? path.join(home, ".dsh")
    : path.resolve(cwd, expandHomePath(configured, home));
});

export const resolveDshBinaryPath = Effect.fn("resolveDshBinaryPath")(function* (
  binaryPath: string,
  environment: NodeJS.ProcessEnv,
) {
  const home = yield* HostProcess.HomeDirectory;
  if (binaryPath !== "") return expandHomePath(binaryPath, home);
  const path = yield* Path.Path;
  const onPath = yield* resolveCommandPath("dsh", { env: environment });
  if (onPath !== null) return path.resolve(onPath);
  for (const directory of [".local/bin", "bin", ".npm-global/bin", ".bun/bin"]) {
    const resolved = yield* resolveCommandPath(path.join(home, directory, "dsh"), {
      env: environment,
    });
    if (resolved !== null) return resolved;
  }
  return "dsh";
});

export function resolveDshLaunchArgs(settings: Pick<DshSettings, "profile" | "extraArgs">) {
  return [
    "--profile",
    settings.profile || DSH_DEFAULT_PROFILE,
    ...tokenizeCliArgs(settings.extraArgs),
  ];
}

export function formatDshModelSlug(provider: string, model: string): string {
  return `${provider}/${model}`;
}

export function parseDshModelValue(rawValue: string): { provider: string; model: string } | null {
  try {
    const tuple: unknown = JSON.parse(rawValue);
    if (!Array.isArray(tuple) || tuple.length !== 2) return null;
    const [provider, model] = tuple;
    return typeof provider === "string" &&
      provider.trim() !== "" &&
      typeof model === "string" &&
      model.trim() !== ""
      ? { provider, model }
      : null;
  } catch {
    return null;
  }
}

export function resolveDshModelConfigValue(
  slug: string,
  options: ReadonlyArray<SessionConfigOption>,
  customModelSet?: ReadonlySet<string>,
): string | null {
  if (slug === DSH_DEFAULT_MODEL_SLUG) return null;
  const modelOption = options.find((option) => option.id === DSH_MODEL_CONFIG_ID);
  const choices = modelOption?.type === "select" ? flattenSelectChoices(modelOption.options) : [];
  if (choices.some(({ value }) => value === slug)) return slug;

  const slash = slug.indexOf("/");
  const qualified = slash > 0 && slash < slug.length - 1;
  const modelTuple = qualified
    ? JSON.stringify([slug.slice(0, slash), slug.slice(slash + 1)])
    : null;
  const normalized = slug.toLowerCase();
  let alias: string | null = null;
  let ambiguous = false;
  for (const { value, name } of choices) {
    const parsed = parseDshModelValue(value);
    if (
      value === modelTuple ||
      (parsed && formatDshModelSlug(parsed.provider, parsed.model) === slug)
    ) {
      return value;
    }
    if (parsed?.model.toLowerCase() === normalized || name.toLowerCase() === normalized) {
      if (alias !== null && alias !== value) ambiguous = true;
      alias = value;
    }
  }
  if (ambiguous) return null;
  if (alias !== null) return alias;
  return customModelSet?.has(slug) === true ? modelTuple : null;
}

export const applyDshModelSelection = Effect.fn("applyDshModelSelection")(function* (
  {
    runtime,
    modelSelection,
  }: {
    readonly runtime: Pick<
      AcpSessionRuntime.AcpSessionRuntime["Service"],
      "getConfigOptions" | "setConfigOption"
    >;
    readonly modelSelection: ModelSelection;
  },
  customModelSet: ReadonlySet<string>,
) {
  let options = yield* runtime.getConfigOptions;
  const value = resolveDshModelConfigValue(modelSelection.model, options, customModelSet);
  if (value === null && modelSelection.model !== DSH_DEFAULT_MODEL_SLUG) {
    return yield* AcpErrors.AcpRequestError.invalidParams(
      `DSH model "${modelSelection.model}" is unavailable or ambiguous. Select an advertised provider/model.`,
    );
  }
  const current = options.find(({ id }) => id === DSH_MODEL_CONFIG_ID);
  if (value !== null && value !== current?.currentValue) {
    const updated = yield* runtime.setConfigOption(DSH_MODEL_CONFIG_ID, value, {
      allowUnlistedValue: customModelSet.has(modelSelection.model),
    });
    options = updated.configOptions;
  }

  const requested = modelSelection.options?.find(({ id }) => id === DSH_REASONING_CONFIG_ID)?.value;
  const effort =
    requested === ACP_EMPTY_OPTION_VALUE
      ? ""
      : requested === ACP_LITERAL_EMPTY_OPTION_VALUE
        ? ACP_EMPTY_OPTION_VALUE
        : requested;
  const reasoning = options.find(({ id }) => id === DSH_REASONING_CONFIG_ID);
  if (
    typeof effort === "string" &&
    reasoning?.type === "select" &&
    effort !== reasoning.currentValue &&
    flattenSelectChoices(reasoning.options).some(({ value }) => value === effort)
  ) {
    yield* runtime.setConfigOption(DSH_REASONING_CONFIG_ID, effort);
  }
  const applied = value === null ? null : parseDshModelValue(value);
  return applied ? formatDshModelSlug(applied.provider, applied.model) : (value ?? undefined);
});

export const dshPermissionDisposition: NonNullable<AcpAdapterV2Flavor["permissionDisposition"]> = (
  policy,
  request,
) =>
  policy.runtimeMode === "full-access" &&
  policy.approvalPolicy === undefined &&
  policy.sandboxPolicy === undefined &&
  request.options.some(({ kind }) => kind === "allow_once")
    ? "allow"
    : acpPermissionDisposition(policy, request);

export const DSH_INVALID_HOME_MESSAGE =
  "DSH cannot use an empty HOME. Set HOME to a directory or configure DSH_HOME for this provider instance.";

export const makeDshAcpRuntime = Effect.fn("makeDshAcpRuntime")(function* (
  { runtimePolicy: _runtimePolicy, processEnvironment, ...input }: AcpAdapterV2RuntimeInput,
  settings: Pick<DshSettings, "binaryPath" | "profile" | "extraArgs" | "dshHome">,
  environment: NodeJS.ProcessEnv,
) {
  const dshHome = yield* resolveDshHome(settings.dshHome, environment);
  if (dshHome === null)
    return yield* AcpErrors.AcpRequestError.invalidParams(DSH_INVALID_HOME_MESSAGE);
  const env = {
    ...environment,
    ...processEnvironment,
    DSH_HOME: dshHome,
  };
  const command = yield* resolveDshBinaryPath(settings.binaryPath, env);
  return yield* AcpSessionRuntime.make({
    ...input,
    spawn: { command, args: resolveDshLaunchArgs(settings), cwd: input.cwd, env, extendEnv: false },
    resumeMethod: "resume",
    cancelBehavior: "wait-for-prompt",
  });
});
