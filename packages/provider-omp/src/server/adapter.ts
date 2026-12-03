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
import { mergeProviderInstanceEnvironment } from "@t3tools/provider-core/server/instanceEnvironment";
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
import { OmpSettings } from "../settings.ts";
import type * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import type * as SecureRandom from "effect/crypto/SecureRandom";
import {
  applyOmpModelSelection,
  extractOmpElicitationForm,
  makeOmpAcpRuntime,
  ompPermissionDisposition,
  OMP_DRIVER_KIND,
  OMP_MODEL_CONFIG_ID,
} from "./acpSupport.ts";

const defaultSettings = Schema.decodeSync(OmpSettings)({});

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

interface OmpAdapterV2Options extends Omit<Parameters<typeof makeAcpAdapterV2>[0], "flavor"> {
  readonly settings: OmpSettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly makeRuntime?: AcpAdapterV2Flavor["makeRuntime"];
}

export const makeOmpAdapterV2 = Effect.fn("makeOmpAdapterV2")(function* ({
  settings,
  environment,
  makeRuntime,
  ...options
}: OmpAdapterV2Options) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const customModels = readCustomModelEntries(settings.customModels).map((entry) => entry.slug);
  const customModelSet = new Set(customModels);
  return yield* makeAcpAdapterV2({
    ...options,
    flavor: {
      driver: OMP_DRIVER_KIND,
      runtimeHarness: "omp",
      capabilities,
      customModels,
      compactViaAdvertisedCommand: true,
      extractElicitationForm: extractOmpElicitationForm,
      applyModelSelection: (input) => applyOmpModelSelection(input, customModelSet),
      ownedModelOptionIds: [OMP_MODEL_CONFIG_ID],
      permissionDisposition: ompPermissionDisposition,
      mcpOverHttp: true,
      makeRuntime:
        makeRuntime ??
        ((input) =>
          makeOmpAcpRuntime(input, settings, environment).pipe(
            Effect.provideService(FileSystem.FileSystem, fs),
            Effect.provideService(Path.Path, path),
          )),
    },
  });
});

const create = Effect.fn("OmpAdapterV2Driver.create")(
  function* (input: ProviderAdapterDriverCreateInput<OmpSettings>) {
    const environment = yield* mergeProviderInstanceEnvironment(
      input.environment,
      yield* HostProcess.Environment,
    );
    const selfInvocation = yield* resolveSelfInvocation();
    const loggers = yield* ProviderEventLoggers.ProviderEventLoggers;
    const makeNativeLogger = yield* makeAcpNativeLoggerFactory();
    return yield* makeOmpAdapterV2({
      instanceId: input.instanceId,
      settings: { ...input.config, enabled: input.enabled },
      environment,
      selfInvocation,
      nativeLogging: (threadId) =>
        makeNativeLogger({
          nativeEventLogger: loggers.native,
          provider: OMP_DRIVER_KIND,
          threadId,
        }),
    });
  },
  (effect, input) =>
    effect.pipe(
      Effect.mapError(
        (cause) =>
          new ProviderAdapterDriverCreateError({
            driver: OMP_DRIVER_KIND,
            instanceId: input.instanceId,
            detail: "Failed to create the OMP ACP adapter.",
            cause,
          }),
      ),
    ),
);

export type OmpAdapterV2DriverEnv =
  | ChildProcessSpawner.ChildProcessSpawner
  | FileSystem.FileSystem
  | Path.Path
  | SecureRandom.SecureRandom
  | IdAllocator.IdAllocatorV2
  | McpProviderSessions.McpProviderSessions
  | ProviderEventLoggers.ProviderEventLoggers
  | ProviderHost.ProviderHost;

export const makeOmpAdapterV2Driver = (): ProviderAdapterDriver<
  OmpSettings,
  OmpAdapterV2DriverEnv
> => ({
  driverKind: OMP_DRIVER_KIND,
  configSchema: OmpSettings,
  defaultConfig: () => defaultSettings,
  create,
});
