import { useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  type EnvironmentId,
  type ScopedThreadRef,
} from "@t3tools/contracts";
import { Atom } from "effect/reactivity";
import { useEffect } from "react";
import {
  readSidebar,
  sendHeartbeat,
  subscribeSidebar,
  type SidebarSubagents,
} from "~/lib/subagentSidebarClient";
import { selectActiveRightPanelSurface, useRightPanelStore } from "~/rightPanelStore";
import { environmentAtomList, environmentIdsKey } from "~/state/environmentAtomList";
import {
  environmentSession,
  sessionHasScope,
  useEnvironmentScope,
  usePreparedConnection,
} from "~/state/session";

const sidebarReadScope = Atom.family((id: EnvironmentId) =>
  environmentSession
    .sessionStateAtom(id)
    .pipe(Atom.map((session) => sessionHasScope(session, AuthOrchestrationReadScope))),
);
const subagentSidebarAtom = Atom.family((id: EnvironmentId) =>
  Atom.make<readonly [EnvironmentId, SidebarSubagents] | null>((get) => {
    if (!get(sidebarReadScope(id))) return null;
    const prepared = get(environmentSession.preparedConnectionValueAtom(id));
    if (prepared._tag === "None") return null;
    const connection = prepared.value;
    const abort = new AbortController();
    get.addFinalizer(() => abort.abort());
    let reading = false;
    let pending = false;
    const refresh = () => {
      if (abort.signal.aborted) return;
      if (reading) {
        pending = true;
        return;
      }
      reading = true;
      void readSidebar(connection, abort.signal)
        .then((snapshot) => {
          if (!abort.signal.aborted) get.setSelf([id, snapshot]);
        })
        .catch(() => {
          // Reconnects or subsequent events refresh a temporarily unavailable snapshot.
        })
        .finally(() => {
          reading = false;
          if (pending) {
            pending = false;
            refresh();
          }
        });
    };
    refresh();
    void subscribeSidebar(connection, refresh, abort.signal);
    return null;
  }),
);
const subagentSidebarAtoms = environmentAtomList("subagent-sidebar", subagentSidebarAtom);

export function useSidebarSubagents(environmentIds: readonly EnvironmentId[]) {
  const snapshots = useAtomValue(subagentSidebarAtoms(environmentIdsKey(environmentIds)));
  return new Map(snapshots.filter((snapshot) => snapshot !== null));
}

function useChildHeartbeat(
  ref: ScopedThreadRef | null,
  snapshots: ReadonlyMap<EnvironmentId, SidebarSubagents>,
) {
  const environmentId = ref?.environmentId ?? null;
  const threadId = ref?.threadId ?? null;
  const prepared = usePreparedConnection(environmentId);
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const snapshot = environmentId === null ? undefined : snapshots.get(environmentId);
  const tracked =
    snapshot !== undefined &&
    Object.values(snapshot.byParent).some(
      ({ visible, hidden }) =>
        visible.some((entry) => entry.threadId === threadId) ||
        hidden.some((entry) => entry.threadId === threadId),
    );
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Keep the viewed-thread lease alive on the remote server while this surface is mounted.
  useEffect(() => {
    if (!canOperate || !tracked || threadId === null || prepared._tag === "None") return;
    const abort = new AbortController();
    const beat = () => {
      if (document.visibilityState !== "hidden")
        void sendHeartbeat(prepared.value, threadId, abort.signal).catch(() => undefined);
    };
    beat();
    const timer = window.setInterval(beat, 20_000);
    document.addEventListener("visibilitychange", beat);
    return () => {
      abort.abort();
      window.clearInterval(timer);
      document.removeEventListener("visibilitychange", beat);
    };
  }, [canOperate, tracked, threadId, prepared]);
}

export function useSidebarSubagentHeartbeats(
  main: ScopedThreadRef | null,
  snapshots: ReadonlyMap<EnvironmentId, SidebarSubagents>,
) {
  const side = useRightPanelStore((state) =>
    selectActiveRightPanelSurface(state.byThreadKey, main),
  );
  useChildHeartbeat(main, snapshots);
  useChildHeartbeat(
    main && side?.kind === "thread" ? scopeThreadRef(main.environmentId, side.threadId) : null,
    snapshots,
  );
}
