import { CustomModelSetting, makeProviderSettingsSchema, TrimmedString } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export const DSH_DEFAULT_PROFILE = "acp";

export const DshSettings = makeProviderSettingsSchema(
  {
    enabled: Schema.Boolean.pipe(
      Schema.withDecodingDefault(Effect.succeed(true)),
      Schema.annotateKey({ providerSettingsForm: { hidden: true } }),
    ),
    binaryPath: TrimmedString.pipe(
      Schema.withDecodingDefault(Effect.succeed("")),
      Schema.annotateKey({
        title: "Binary path",
        description:
          "Custom DSH binary path. When omitted, T3 checks PATH and common user bin directories.",
        providerSettingsForm: { placeholder: "dsh", clearWhenEmpty: "omit" },
      }),
    ),
    profile: TrimmedString.pipe(
      Schema.withDecodingDefault(Effect.succeed(DSH_DEFAULT_PROFILE)),
      Schema.annotateKey({
        title: "ACP profile",
        description: "DSH profile passed to --profile. It must start an ACP agent over stdio.",
        providerSettingsForm: { placeholder: "acp", clearWhenEmpty: "omit" },
      }),
    ),
    dshHome: TrimmedString.pipe(
      Schema.withDecodingDefault(Effect.succeed("")),
      Schema.annotateKey({
        title: "DSH_HOME path",
        description:
          "Overrides the DSH home for this instance. Defaults to ~/.dsh when DSH_HOME is not set.",
        providerSettingsForm: { placeholder: "~/.dsh", clearWhenEmpty: "omit" },
      }),
    ),
    extraArgs: TrimmedString.pipe(
      Schema.withDecodingDefault(Effect.succeed("")),
      Schema.annotateKey({
        title: "Launch arguments",
        description: "Extra CLI flags passed to DSH (for example --patch ./custom.yml).",
        providerSettingsForm: { clearWhenEmpty: "omit" },
      }),
    ),
    customModels: Schema.Array(CustomModelSetting).pipe(
      Schema.withDecodingDefault(Effect.succeed([])),
      Schema.annotateKey({ providerSettingsForm: { hidden: true } }),
    ),
  },
  { order: ["binaryPath", "profile", "dshHome", "extraArgs"] },
);
export type DshSettings = typeof DshSettings.Type;
