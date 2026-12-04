import { ProviderDriverKind } from "@t3tools/contracts";
import { defineProviderClient } from "@t3tools/provider-core/client";
import { DshSettings } from "./settings.ts";

export const dshClient = defineProviderClient({
  driverKind: ProviderDriverKind.make("dsh"),
  label: "DSH",
  settingsSchema: DshSettings,
  icon: {
    viewBox: "0 0 24 24",
    fill: { light: "#0F0F0F", dark: "#F5F5F5" },
    paths: [
      { d: "M3 6h4v2H4v8h3v2H3l-1-1V7zm18 0 1 1v10l-1 1h-4v-2h3V8h-3V6z" },
      { d: "M8 7h4a5 5 0 0 1 0 10H8zm2 2v6h2a3 3 0 0 0 0-6z" },
    ],
  },
});
