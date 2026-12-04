import type { PreparedConnection } from "@t3tools/client-runtime/connection";
import type { ThreadId } from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import {
  SidebarChanged,
  SidebarSubagentEntry,
  SidebarSubagents,
} from "../../../server/src/subagentCleanup/SubagentCleanupContracts";
import { authorizedFetch, consumeEvents, waitForReconnect } from "./environmentHttp";

export type {
  SidebarSubagentEntry,
  SidebarSubagents,
} from "../../../server/src/subagentCleanup/SubagentCleanupContracts";

const decodeSidebar = Schema.decodeUnknownSync(SidebarSubagents);
const decodeEntry = Schema.decodeUnknownSync(SidebarSubagentEntry);
const isChanged = Schema.decodeUnknownOption(Schema.fromJsonString(SidebarChanged));
const root = "/api/subagents/";

export async function readSidebar(prepared: PreparedConnection, signal: AbortSignal) {
  const response = await authorizedFetch(
    prepared,
    root + "sidebar",
    "GET",
    "application/json",
    undefined,
    signal,
  );
  if (!response.ok) {
    await response.body?.cancel();
    throw new Error(`Subagent sidebar HTTP ${response.status}`);
  }
  return decodeSidebar(await response.json());
}

export type SubagentSidebarAction = "reveal" | "dismiss" | { readonly keepOpen: boolean };

export async function updateSubagent(
  prepared: PreparedConnection,
  id: ThreadId,
  action: SubagentSidebarAction,
) {
  const path =
    root + encodeURIComponent(id) + "/" + (typeof action === "string" ? action : "keep-open");
  const response = await authorizedFetch(
    prepared,
    path,
    "POST",
    "application/json",
    typeof action === "object" ? action : undefined,
  );
  if (!response.ok) {
    await response.body?.cancel();
    throw new Error(`Subagent sidebar HTTP ${response.status}`);
  }
  return decodeEntry(await response.json());
}

export async function sendHeartbeat(
  prepared: PreparedConnection,
  id: ThreadId,
  signal: AbortSignal,
) {
  const response = await authorizedFetch(
    prepared,
    root + encodeURIComponent(id) + "/heartbeat",
    "POST",
    "application/json",
    undefined,
    signal,
  );
  await response.body?.cancel();
}

export async function subscribeSidebar(
  prepared: PreparedConnection,
  refresh: () => void,
  signal: AbortSignal,
) {
  let delay = 1_000;
  while (!signal.aborted) {
    try {
      const response = await authorizedFetch(
        prepared,
        root + "events",
        "GET",
        "text/event-stream",
        undefined,
        signal,
      );
      if ([401, 403, 404].includes(response.status)) {
        await response.body?.cancel();
        return;
      }
      if (!response.ok || !response.body || signal.aborted) {
        await response.body?.cancel();
      } else {
        refresh();
        await consumeEvents(
          response.body,
          (data) => {
            if (isChanged(data)._tag === "Some") {
              delay = 1_000;
              refresh();
            }
          },
          signal,
        );
      }
    } catch {
      // Reconnect after a transient network/relay disconnect; abort cancels the wait and reader.
    }
    await waitForReconnect(delay, signal);
    delay = Math.min(delay * 2, 15_000);
  }
}
