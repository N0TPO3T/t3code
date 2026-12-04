import type { OrchestrationV2ProviderCapabilities } from "@t3tools/contracts";
import {
  AcpProviderCapabilitiesV2,
  makeAcpAdapterV2,
  type AcpAdapterV2Flavor,
} from "@t3tools/provider-acp/server/adapter";
import { makeAcpNativeLoggerFactory } from "@t3tools/provider-acp/server/nativeLogging";
import {
  ProviderAdapterDriverCreateError,
  type ProviderAdapterDriver,
  type ProviderAdapterDriverCreateInput,
} from "@t3tools/provider-core/server/adapterDriver";
import type * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import type * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { readCustomModelEntries } from "@t3tools/shared/model";
import { resolveSelfInvocation } from "@t3tools/shared/nodeRuntime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { DshSettings } from "../settings.ts";
import type * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import type * as SecureRandom from "effect/crypto/SecureRandom";
import {
  applyDshModelSelection,
  makeDshAcpRuntime,
  mergeDshInstanceEnvironment,
  dshPermissionDisposition,
  DSH_DRIVER_KIND,
  DSH_MODEL_CONFIG_ID,
  DSH_REASONING_CONFIG_ID,
} from "./acpSupport.ts";

const defaultSettings = Schema.decodeSync(DshSettings)({});

const capabilities = {
  ...AcpProviderCapabilitiesV2,
  sessions: {
    ...AcpProviderCapabilitiesV2.sessions,
    supportsModelSwitchInSession: true,
    supportsRuntimeModeSwitchInSession: false,
    supportsProviderSwitchingViaHandoff: true,
  },
  threads: { ...AcpProviderCapabilitiesV2.threads, canReadThreadSnapshot: true },
  tools: { ...AcpProviderCapabilitiesV2.tools, supportsMcpTools: true },
  checkpointing: {
    ...AcpProviderCapabilitiesV2.checkpointing,
    providerCanReadConversationSnapshot: true,
  },
} satisfies OrchestrationV2ProviderCapabilities;

interface DshAdapterV2Options extends Omit<Parameters<typeof makeAcpAdapterV2>[0], "flavor"> {
  readonly settings: DshSettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly makeRuntime?: AcpAdapterV2Flavor["makeRuntime"];
}

export const makeDshAdapterV2 = Effect.fn("makeDshAdapterV2")(function* ({
  settings,
  environment,
  makeRuntime,
  ...options
}: DshAdapterV2Options) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const customModels = readCustomModelEntries(settings.customModels).map((entry) => entry.slug);
  const customModelSet = new Set(customModels);
  return yield* makeAcpAdapterV2({
    ...options,
    flavor: {
      driver: DSH_DRIVER_KIND,
      runtimeHarness: "dsh",
      capabilities,
      customModels,
      applyModelSelection: (input) => applyDshModelSelection(input, customModelSet),
      ownedModelOptionIds: [DSH_MODEL_CONFIG_ID, DSH_REASONING_CONFIG_ID],
      answerablePermissionOptions: (request) =>
        request.options.filter(({ kind }) => kind === "allow_once" || kind === "reject_once"),
      permissionDisposition: dshPermissionDisposition,
      mcpOverHttp: true,
      makeRuntime:
        makeRuntime ??
        ((input) =>
          makeDshAcpRuntime(input, settings, environment).pipe(
            Effect.provideService(FileSystem.FileSystem, fs),
            Effect.provideService(Path.Path, path),
          )),
    },
  });
});

const create = Effect.fn("DshAdapterV2Driver.create")(
  function* (input: ProviderAdapterDriverCreateInput<DshSettings>) {
    const environment = yield* mergeDshInstanceEnvironment(
      input.config.dshHome,
      input.environment,
      yield* HostProcess.Environment,
    );
    const selfInvocation = yield* resolveSelfInvocation();
    const loggers = yield* ProviderEventLoggers.ProviderEventLoggers;
    const makeNativeLogger = yield* makeAcpNativeLoggerFactory();
    return yield* makeDshAdapterV2({
      instanceId: input.instanceId,
      settings: { ...input.config, enabled: input.enabled },
      environment,
      selfInvocation,
      nativeLogging: (threadId) =>
        makeNativeLogger({
          nativeEventLogger: loggers.native,
          provider: DSH_DRIVER_KIND,
          threadId,
        }),
    });
  },
  (effect, input) =>
    effect.pipe(
      Effect.mapError(
        (cause) =>
          new ProviderAdapterDriverCreateError({
            driver: DSH_DRIVER_KIND,
            instanceId: input.instanceId,
            detail: "Failed to create the DSH ACP adapter.",
            cause,
          }),
      ),
    ),
);

export type DshAdapterV2DriverEnv =
  | ChildProcessSpawner.ChildProcessSpawner
  | FileSystem.FileSystem
  | Path.Path
  | SecureRandom.SecureRandom
  | IdAllocator.IdAllocatorV2
  | McpProviderSessions.McpProviderSessions
  | ProviderEventLoggers.ProviderEventLoggers
  | ProviderHost.ProviderHost;

export const makeDshAdapterV2Driver = (): ProviderAdapterDriver<
  DshSettings,
  DshAdapterV2DriverEnv
> => ({
  driverKind: DSH_DRIVER_KIND,
  configSchema: DshSettings,
  defaultConfig: () => defaultSettings,
  create,
});
