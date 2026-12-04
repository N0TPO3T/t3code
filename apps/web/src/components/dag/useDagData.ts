import { useAtomValue } from "@effect/atom-react";
import type { PreparedConnection } from "@t3tools/client-runtime/connection";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  type EnvironmentId,
} from "@t3tools/contracts";
import type { DagInboxSnapshot, DagRun, DagRunId } from "@t3tools/dag-orchestration/contracts";
import { Atom } from "effect/reactivity";
import * as Option from "effect/Option";
import { msg } from "gt-react";
import { useState } from "react";

import { m } from "~/i18n/messages";
import { getRunSnapshot, listInbox, listRuns, subscribeDagEvents } from "~/lib/dagClient";
import { readEnvironmentScope, useEnvironmentScope, usePreparedConnection } from "~/state/session";

export type DagMutation = <A>(
  action: (prepared: PreparedConnection) => Promise<A>,
) => Promise<A | undefined>;

type MutationScope = `run:${DagRunId}` | `drawer:${string}` | `dialog:${number}`;

interface LiveInbox {
  readonly inbox: DagInboxSnapshot | null;
  readonly error: Error | null;
  readonly revision: number;
  readonly refresh: () => void;
}

const EMPTY: LiveInbox = { inbox: null, error: null, revision: 0, refresh: () => undefined };
const emptyAtom = Atom.make(EMPTY);

function asError(error: unknown) {
  return error instanceof Error ? error : new Error(m(msg("The DAG request failed.")));
}

// One stream per prepared environment, shared by the sidebar and the workspace. The atom's
// finalizer cancels network work when the last consumer leaves or the connection changes.
const liveInboxAtom = Atom.family((prepared: PreparedConnection) =>
  Atom.make<LiveInbox>((get) => {
    const controller = new AbortController();
    const { signal } = controller;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let loading = false;
    let dirty = false;
    let current: LiveInbox = { ...EMPTY, refresh };
    const publish = (patch: Partial<LiveInbox>) => {
      if (signal.aborted) return;
      current = { ...current, ...patch };
      get.setSelf(current);
    };
    async function load() {
      timer = undefined;
      dirty = false;
      loading = true;
      publish({ revision: current.revision + 1 });
      try {
        publish({ inbox: await listInbox(prepared, signal), error: null });
      } catch (error) {
        publish({ error: asError(error) });
      } finally {
        loading = false;
        if (dirty) refresh();
      }
    }
    function refresh() {
      if (signal.aborted) return;
      dirty = true;
      if (!loading) timer ??= setTimeout(() => void load(), 40);
    }
    get.addFinalizer(() => {
      controller.abort();
      clearTimeout(timer);
    });
    refresh();
    void subscribeDagEvents(prepared, {
      signal,
      onEvent: refresh,
      onConnectionChange: (connected) => {
        // Close the initial read/subscribe race; also catch up on events missed while disconnected.
        if (connected) refresh();
      },
    }).catch((error: unknown) => publish({ error: asError(error) }));
    return current;
  }),
);

function useLiveInbox(environmentId: EnvironmentId | null) {
  const connection = usePreparedConnection(environmentId);
  const canRead = useEnvironmentScope(environmentId, AuthOrchestrationReadScope);
  const prepared = canRead ? Option.getOrNull(connection) : null;
  return {
    prepared,
    live: useAtomValue(prepared === null ? emptyAtom : liveInboxAtom(prepared)),
  };
}

export function useDagInboxSummary(environmentId: EnvironmentId | null) {
  const { live } = useLiveInbox(environmentId);
  const { inbox } = live;
  return {
    inbox,
    needsYouCount:
      inbox === null ? 0 : inbox.questions.length + inbox.gates.length + inbox.attention.length,
  };
}

interface LoadState<Data> {
  readonly data: Data | null;
  readonly error: Error | null;
}

function dagReadAtom<Data>(
  prepared: PreparedConnection,
  read: (signal: AbortSignal) => Promise<Data>,
) {
  return Atom.make<LoadState<Data> | null>((get) => {
    const controller = new AbortController();
    const { signal } = controller;
    let current: LoadState<Data> | null = null;
    let reading = false;
    let dirty = false;
    let seenRevision = -1;
    async function load() {
      if (reading) {
        dirty = true;
        return;
      }
      reading = true;
      dirty = false;
      try {
        current = { data: await read(signal), error: null };
      } catch (error) {
        current = { data: current?.data ?? null, error: asError(error) };
      } finally {
        reading = false;
      }
      if (signal.aborted) return;
      get.setSelf(current);
      if (dirty) void load();
    }
    get.addFinalizer(() => controller.abort());
    get.subscribe(
      liveInboxAtom(prepared),
      ({ revision }) => {
        if (revision === seenRevision) return;
        seenRevision = revision;
        void load();
      },
      { immediate: true },
    );
    return current;
  });
}

const emptyReadAtom = Atom.make(null);
const runsAtom = Atom.family((prepared: PreparedConnection) =>
  dagReadAtom(prepared, (signal) => listRuns(prepared, signal)),
);
const snapshotAtoms = Atom.family((prepared: PreparedConnection) =>
  Atom.family((id: DagRunId) =>
    dagReadAtom(prepared, (signal) => getRunSnapshot(prepared, id, signal)),
  ),
);
const NO_RUNS: readonly DagRun[] = [];

export function useDagWorkspace(
  environmentId: EnvironmentId | null,
  selectedRunId: DagRunId | undefined,
) {
  const { prepared, live } = useLiveInbox(environmentId);
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const runList = useAtomValue(prepared === null ? emptyReadAtom : runsAtom(prepared));
  const runs = runList?.data ?? NO_RUNS;
  const snapshot = useAtomValue(
    prepared === null || selectedRunId === undefined
      ? emptyReadAtom
      : snapshotAtoms(prepared)(selectedRunId),
  );
  const [mutation, setMutation] = useState<{
    readonly prepared: PreparedConnection;
    readonly scope: MutationScope;
    readonly pending: boolean;
    readonly error: Error | null;
  } | null>(null);
  const activeMutation = mutation?.prepared === prepared ? mutation : null;
  const mutateIn =
    (scope: MutationScope): DagMutation =>
    async (action) => {
      if (
        prepared === null ||
        activeMutation?.pending ||
        !readEnvironmentScope(prepared.environmentId, AuthOrchestrationOperateScope)
      )
        return undefined;
      setMutation({ prepared, scope, pending: true, error: null });
      try {
        const value = await action(prepared);
        setMutation({ prepared, scope, pending: false, error: null });
        live.refresh();
        return value;
      } catch (error) {
        setMutation({ prepared, scope, pending: false, error: asError(error) });
        live.refresh();
        return undefined;
      }
    };
  return {
    canOperate,
    runs,
    inbox: live.inbox,
    selectedSnapshot: snapshot?.data ?? null,
    loadingRuns: prepared === null || runList === null,
    loadingSnapshot: selectedRunId !== undefined && snapshot === null,
    readError: runList?.error ?? snapshot?.error ?? live.error,
    errorFor: (scope: MutationScope) =>
      activeMutation?.scope === scope ? activeMutation.error : null,
    mutating: activeMutation?.pending ?? false,
    mutateIn,
  };
}
