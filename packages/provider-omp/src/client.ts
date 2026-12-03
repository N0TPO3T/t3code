import { ProviderDriverKind } from "@t3tools/contracts";
import { defineProviderClient } from "@t3tools/provider-core/client";
import { OmpSettings } from "./settings.ts";

export const ompClient = defineProviderClient({
  driverKind: ProviderDriverKind.make("omp"),
  label: "OMP",
  settingsSchema: OmpSettings,
  icon: {
    viewBox: "0 0 24 24",
    fill: { light: "#0F0F0F", dark: "#F5F5F5" },
    paths: [
      { d: "M3 6h4v2H4v8h3v2H3l-1-1V7zm18 0 1 1v10l-1 1h-4v-2h3V8h-3V6z" },
      { d: "M7 17V7h2l3 5 3-5h2v10h-2v-6l-3 5-3-5v6z" },
    ],
  },
});
