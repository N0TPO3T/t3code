import { CommandId, type OrchestrationV2ThreadShell, type ThreadId } from "@t3tools/contracts";
import type { ServerSettings } from "@t3tools/contracts/settings";
import type { DagRunSnapshot, DagTask } from "@t3tools/dag-orchestration/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import { DagService } from "../dag/DagService.ts";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import { ProviderSessionManagerV2 } from "../orchestration-v2/ProviderSessionManager.ts";
import { threadHasQueuedTurnStart } from "../orchestration-v2/ThreadSettlementService.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import {
  SubagentConflict,
  SubagentNotFound,
  type SidebarSubagentEntry,
  SidebarSubagents,
} from "./SubagentCleanupContracts.ts";
import { SubagentCleanupStore, type ThreadState } from "./SubagentCleanupStore.ts";
import { SubagentDeleteGuard } from "./SubagentDeleteGuard.ts";

const encodeSnapshot = Schema.encodeEffect(Schema.fromJsonString(SidebarSubagents));
const VIEW_WINDOW_MS = 45_000;
const workingRunStatuses = ["queued", "preparing", "starting", "running", "waiting"] as const;
const workingStatuses: ReadonlySet<string> = new Set(workingRunStatuses);
type CleanupSettings = Pick<
  ServerSettings,
  "subagentAutoCleanupMinutes" | "subagentAutoDeleteDagWorkers"
>;
const sameSettings = (left: CleanupSettings, right: CleanupSettings) =>
  left.subagentAutoCleanupMinutes === right.subagentAutoCleanupMinutes &&
  left.subagentAutoDeleteDagWorkers === right.subagentAutoDeleteDagWorkers;
const workingRecordsFilter = {
  runStatuses: workingRunStatuses,
  runtimeRequestStatuses: ["pending"],
} as const;
const iso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
const nullableIso = (date: DateTime.Utc | null | undefined) =>
  date == null ? null : DateTime.formatIso(date);

type DagLink = { readonly task: DagTask; readonly attention: boolean };
type Child = {
  readonly shell: OrchestrationV2ThreadShell;
  readonly parentThreadId: ThreadId;
  readonly dag?: DagLink;
  readonly isParent: boolean;
};

function dagLinks(snapshot: DagRunSnapshot) {
  const attention = new Set([
    ...snapshot.questions
      .filter((q) => q.status === "open" || q.status === "escalated")
      .map((q) => q.taskId),
    ...snapshot.gates
      .filter((g) => g.status === "pending" || g.status === "open")
      .map((g) => g.taskId),
  ]);
  return snapshot.tasks.map((task) => ({
    task,
    attention: attention.has(task.id) || task.status === "needs_attention",
  }));
}

function dagTerminal(status: DagTask["status"]) {
  // The DAG API calls its completed state 'succeeded'; rejection is not implicit consent to delete.
  return status === "succeeded" || status === "failed" || status === "cancelled";
}

function pendingAttention(child: Child) {
  return (
    child.shell.pendingRuntimeRequest !== null ||
    (child.shell.pendingGuestMessageCount ?? 0) > 0 ||
    child.dag?.attention === true
  );
}

function active(child: Child) {
  const { shell, dag } = child;
  return (
    shell.activeRunId !== null ||
    shell.activityRunStatus != null ||
    workingStatuses.has(shell.status) ||
    (shell.pendingBackgroundTasks?.length ?? 0) > 0 ||
    pendingAttention(child) ||
    (dag !== undefined && (dag.task.activeRunId !== null || !dagTerminal(dag.task.status)))
  );
}

function status(child: Child): SidebarSubagentEntry["status"] {
  if (
    pendingAttention(child) ||
    child.shell.status === "waiting" ||
    child.dag?.task.status === "waiting_answer" ||
    child.dag?.task.status === "waiting_gate"
  )
    return "waiting";
  if (
    child.shell.activeRunId !== null ||
    child.shell.activityRunStatus != null ||
    workingStatuses.has(child.shell.status) ||
    (child.shell.pendingBackgroundTasks?.length ?? 0) > 0 ||
    child.dag?.task.status === "running"
  )
    return "running";
  switch (child.dag?.task.status ?? child.shell.status) {
    case "succeeded":
    case "completed":
      return "completed";
    case "failed":
    case "rejected":
      return "failed";
    case "interrupted":
    case "cancelled":
      return "cancelled";
    default:
      return "idle";
  }
}

function settledAt(child: Child) {
  let latest = child.dag?.task.endedAt ?? null;
  for (const date of [child.shell.settledAt, child.shell.latestRunCompletedAt]) {
    const value = nullableIso(date);
    if (value !== null && (latest === null || value > latest)) latest = value;
  }
  return latest;
}

function activity(child: Child) {
  return JSON.stringify([
    child.parentThreadId,
    child.shell.latestRunId,
    child.dag?.task.attempt,
    child.dag?.task.endedAt,
  ]);
}

const fresh = (child: Child): ThreadState => ({
  keepOpen: false,
  sidebarHiddenAt: null,
  cleanupDueAt: null,
  armedForDelete: false,
  activity: activity(child),
  delayMs: null,
});

function toEntry(child: Child, state = fresh(child)): SidebarSubagentEntry {
  const { shell, dag } = child;
  return {
    threadId: shell.id,
    parentThreadId: child.parentThreadId,
    projectId: shell.projectId,
    title: shell.title,
    kind: dag
      ? "dag_worker"
      : shell.creationSource === "provider"
        ? "provider_native"
        : "delegated_subagent",
    status: status(child),
    hasPendingAttention: pendingAttention(child),
    createdAt: DateTime.formatIso(shell.createdAt),
    updatedAt: DateTime.formatIso(shell.updatedAt),
    settledAt: active(child) ? null : settledAt(child),
    autoCleanupAt: state.cleanupDueAt === null ? null : iso(state.cleanupDueAt),
    keepOpen: state.keepOpen,
    sidebarHiddenAt: state.sidebarHiddenAt,
    isPinned: shell.pinnedAt != null,
    ...(dag
      ? {
          dagRunId: dag.task.runId,
          dagTaskId: dag.task.id,
          dagTaskKey: dag.task.key,
          dagTaskStatus: dag.task.status,
        }
      : {}),
  };
}

const make = Effect.gen(function* () {
  const projections = yield* ProjectionStoreV2;
  const dag = yield* DagService;
  const settings = yield* ServerSettingsService;
  const sessions = yield* ProviderSessionManagerV2;
  const guard = yield* SubagentDeleteGuard;
  const random = yield* SecureRandom.SecureRandom;
  const store = yield* SubagentCleanupStore;
  const semaphore = yield* Semaphore.make(1);
  const events = yield* PubSub.sliding<{ readonly type: "changed" }>(1);
  const settingsChanges = yield* settings.subscribeChanges;
  let configured: CleanupSettings = yield* settings.getSettings;
  let revision = 0;
  let cleanupChange = { at: -Infinity, revision: 0 };
  let deleteChange = { at: yield* Clock.currentTimeMillis, revision: 0 };
  const armRevisions = new WeakMap<ThreadState, number>();
  const settingsUpdates = yield* Semaphore.make(1);
  const onSettingsChanged = (next: CleanupSettings) =>
    settingsUpdates.withPermits(1)(
      Effect.gen(function* () {
        const timestamp = yield* Clock.currentTimeMillis;
        if (sameSettings(configured, next)) return false;
        revision += 1;
        if (configured.subagentAutoCleanupMinutes !== next.subagentAutoCleanupMinutes)
          cleanupChange = { at: timestamp, revision };
        if (configured.subagentAutoDeleteDagWorkers !== next.subagentAutoDeleteDagWorkers)
          deleteChange = { at: timestamp, revision };
        configured = next;
        // The sweeper compares each arming against both the transition and its timestamp.
        return true;
      }),
    );
  let state = new Map(Object.entries(store.initial));
  let known = new Set<ThreadId>();
  const viewing = new Map<ThreadId, number>();
  let snapshotSignature: string | undefined;
  const publishSnapshot = Effect.fn("SubagentCleanup.publishSnapshot")(function* (
    snapshot: SidebarSubagents,
  ) {
    const signature = yield* encodeSnapshot(snapshot).pipe(Effect.orDie);
    if (signature === snapshotSignature) return;
    snapshotSignature = signature;
    yield* PubSub.publish(events, { type: "changed" } as const);
  });
  const save = (next: Map<string, ThreadState>) =>
    store.save(Object.fromEntries(next)).pipe(
      Effect.tap(() =>
        Effect.sync(() => {
          state = next;
        }),
      ),
    );
  const viewed = (id: ThreadId, now: number) =>
    (viewing.get(id) ?? -Infinity) + VIEW_WINDOW_MS > now;
  const hasLiveWork = (id: ThreadId) =>
    projections.getThreadRecords(id, ["runs", "runtimeRequests"], workingRecordsFilter).pipe(
      Effect.map(({ runs, runtimeRequests }) => runs.length > 0 || runtimeRequests.length > 0),
      Effect.catchTags({ ProjectionStoreThreadNotFoundError: () => Effect.succeed(true) }),
    );
  const hasWork = (child: Child, nowMs: number) =>
    active(child) || threadHasQueuedTurnStart(child.shell, nowMs)
      ? Effect.succeed(true)
      : hasLiveWork(child.shell.id);

  const loadIndex = Effect.gen(function* () {
    const shellSnapshot = yield* projections.getShellSnapshot();
    const shells = new Map(
      [...shellSnapshot.threads, ...shellSnapshot.archivedThreads]
        .filter((t) => t.deletedAt === null)
        .map((t) => [t.id, t]),
    );
    const parentIds = new Set<ThreadId>();
    const native = new Map<ThreadId, ThreadId>();
    for (const shell of shells.values()) {
      const parentId = shell.lineage.parentThreadId;
      if (parentId === null || parentId === shell.id || !shells.has(parentId)) continue;
      if (shell.lineage.relationshipToParent === "subagent" || shell.lineage.sideChat)
        parentIds.add(parentId);
      if (shell.lineage.relationshipToParent === "subagent") native.set(shell.id, parentId);
    }
    const workerIds = new Set<ThreadId>();
    const workers = new Map<ThreadId, { parentThreadId: ThreadId; dag: DagLink }>();
    const runs = yield* dag.listRuns();
    for (const run of runs) {
      const snapshot = yield* dag.getRunSnapshot(run.id);
      const parentId = snapshot.run.coordinatorThreadId;
      if (parentId !== null) parentIds.add(parentId);
      const parent = parentId === null ? undefined : shells.get(parentId);
      for (const link of dagLinks(snapshot)) {
        const id = link.task.threadId;
        if (id === null || id === parentId) continue;
        workerIds.add(id);
        if (parent !== undefined && parent.archivedAt === null)
          workers.set(id, { parentThreadId: parent.id, dag: link });
      }
    }
    const index = new Map<ThreadId, Child>();
    for (const [id, parentThreadId] of native) {
      if (workerIds.has(id)) continue;
      index.set(id, { shell: shells.get(id)!, parentThreadId, isParent: parentIds.has(id) });
    }
    for (const [id, link] of workers) {
      const shell = shells.get(id);
      if (shell !== undefined) index.set(id, { shell, ...link, isParent: parentIds.has(id) });
    }
    known = new Set(index.keys());
    return index;
  });

  const recheck = Effect.fnUntraced(function* (child: Child, auto: boolean) {
    const id = child.shell.id;
    const shell = yield* projections.getThreadShell(id);
    const parent = yield* projections.getThreadShell(child.parentThreadId);
    if (shell === null || shell.deletedAt !== null || parent === null || parent.deletedAt !== null)
      return null;
    let current = { ...child, shell };
    if (child.dag) {
      if (parent.archivedAt !== null) return null;
      const snapshot = yield* dag.getRunSnapshot(child.dag.task.runId);
      const link = dagLinks(snapshot).find(
        ({ task }) => task.id === child.dag?.task.id && task.threadId === id,
      );
      if (!link || snapshot.run.coordinatorThreadId !== parent.id) return null;
      current = { ...current, dag: link };
    } else if (
      shell.lineage.parentThreadId !== parent.id ||
      shell.lineage.relationshipToParent !== "subagent"
    )
      return null;
    const now = yield* Clock.currentTimeMillis;
    if (
      active(current) ||
      threadHasQueuedTurnStart(shell, now) ||
      current.isParent ||
      shell.pinnedAt != null ||
      (auto && viewed(id, now)) ||
      activity(current) !== activity(child)
    )
      return null;
    return yield* projections
      .getThreadRecords(id, ["runs", "runtimeRequests", "providerSessions"], workingRecordsFilter)
      .pipe(
        Effect.map((records) =>
          records.thread.deletedAt !== null ||
          records.thread.pinnedAt != null ||
          records.runs.length > 0 ||
          records.runtimeRequests.length > 0
            ? null
            : records,
        ),
        Effect.catchTags({ ProjectionStoreThreadNotFoundError: () => Effect.succeed(null) }),
      );
  });

  const cleanup = Effect.fnUntraced(function* (
    child: Child,
    mode: "dismiss" | "hide" | "delete",
    expectedRevision = revision,
  ) {
    const id = child.shell.id;
    const auto = mode !== "dismiss";
    if (state.get(id)?.keepOpen) return false;
    const records = yield* recheck(child, auto);
    if (records === null) return false;
    for (const session of records.providerSessions) {
      if (!(yield* sessions.isLive(session.id))) continue;
      const shared = sessions.otherWorkingThreads({ providerSessionId: session.id, threadId: id });
      if ((yield* shared).length > 0) {
        if (mode === "delete") return false;
        continue;
      }
      const released = yield* sessions.releaseUnlessBusy({
        providerSessionId: session.id,
        ownProviderThreadIds: [],
        throughRunOrdinal: 0,
        reason: "idle_timeout",
        keepIf: Effect.zipWith(
          shared,
          recheck(child, auto),
          (others, current) => others.length > 0 || current === null,
        ).pipe(Effect.orElseSucceed(() => true)),
      });
      if (mode === "delete" && !released && (yield* sessions.isLive(session.id))) return false;
    }
    // Settings materialization may read disk/secrets. Do not do that with the dispatch lock held.
    if (auto && !sameSettings(yield* settings.getSettings, configured)) return false;
    const verify = Effect.gen(function* () {
      // Deleting a parent can cascade. These are local projection reads; provider
      // teardown above deliberately happens outside the command lock.
      if (
        (yield* projections.listLiveNestedThreads(id)).some(
          (nested) => nested.parentThreadId === id,
        ) ||
        (yield* dag.listRuns()).some((run) => run.coordinatorThreadId === id)
      )
        return false;
      const current = yield* recheck(child, auto);
      if (current === null) return false;
      if (mode === "delete") {
        if (
          current.thread.lineage.relationshipToParent === "subagent" ||
          current.thread.lineage.sideChat
        )
          return false;
        for (const session of current.providerSessions) {
          if (
            (yield* sessions.isLive(session.id)) ||
            (yield* sessions.otherWorkingThreads({ providerSessionId: session.id, threadId: id }))
              .length > 0
          )
            return false;
        }
      }
      if (
        auto &&
        (configured.subagentAutoCleanupMinutes === null ||
          revision !== expectedRevision ||
          (mode === "delete" && !configured.subagentAutoDeleteDagWorkers))
      )
        return false;
      return !state.get(id)?.keepOpen && (!auto || !viewed(id, yield* Clock.currentTimeMillis));
    });
    if (mode !== "delete") return yield* verify;
    const commandId = CommandId.make(yield* random.uuidV4());
    return yield* guard.runGuardedDelete(
      { type: "thread.delete", threadId: id, commandId },
      verify,
    );
  });

  const sweep = semaphore.withPermits(1)(
    Effect.gen(function* () {
      const settingsNow = configured;
      const sweepRevision = revision;
      const cleanupEpoch = cleanupChange;
      const deleteEpoch =
        deleteChange.revision >= cleanupEpoch.revision ? deleteChange : cleanupEpoch;
      const delay =
        settingsNow.subagentAutoCleanupMinutes === null
          ? null
          : settingsNow.subagentAutoCleanupMinutes * 60_000;
      const index = yield* loadIndex;
      const now = yield* Clock.currentTimeMillis;
      const next = new Map(state);
      for (const id of viewing.keys()) if (!viewed(id, now)) viewing.delete(id);
      for (const id of state.keys()) if (!index.has(id as ThreadId)) next.delete(id);
      for (const [id, child] of index) {
        const before = state.get(id);
        let row = before ?? fresh(child);
        const deleteWorker =
          child.dag !== undefined &&
          settingsNow.subagentAutoDeleteDagWorkers &&
          child.shell.lineage.relationshipToParent !== "subagent" &&
          !child.shell.lineage.sideChat;
        const working = yield* hasWork(child, now);
        const changedActivity = row.activity !== activity(child);
        if (working || changedActivity || child.shell.pinnedAt != null) {
          if (
            row.sidebarHiddenAt !== null ||
            row.cleanupDueAt !== null ||
            changedActivity ||
            row.armedForDelete
          ) {
            row = { ...fresh(child), keepOpen: row.keepOpen };
          }
        }
        if (
          delay === null ||
          working ||
          child.isParent ||
          child.shell.pinnedAt != null ||
          row.keepOpen ||
          viewed(id, now) ||
          (row.sidebarHiddenAt !== null && !deleteWorker)
        ) {
          if (row.cleanupDueAt !== null || row.armedForDelete)
            row = { ...row, cleanupDueAt: null, armedForDelete: false };
        } else {
          const epoch = deleteWorker ? deleteEpoch : cleanupEpoch;
          const armRevision = armRevisions.get(row);
          const staleDeadline =
            row.cleanupDueAt !== null &&
            ((armRevision !== undefined && armRevision < epoch.revision) ||
              row.cleanupDueAt - (row.delayMs ?? delay) < epoch.at ||
              (armRevision === undefined && deleteWorker));
          if (
            row.cleanupDueAt === null ||
            row.armedForDelete !== deleteWorker ||
            staleDeadline ||
            row.delayMs !== delay
          ) {
            const settled = Date.parse(settledAt(child) ?? "");
            const base =
              staleDeadline &&
              row.armedForDelete === deleteWorker &&
              Number.isFinite(epoch.at) &&
              (armRevision !== undefined || !deleteWorker)
                ? Math.max(epoch.at, Number.isFinite(settled) ? settled : -Infinity)
                : before === undefined && !deleteWorker && Number.isFinite(settled)
                  ? Math.max(settled, cleanupEpoch.at)
                  : Math.max(now, deleteWorker && Number.isFinite(settled) ? settled : -Infinity);
            row = {
              ...row,
              cleanupDueAt: base + delay,
              armedForDelete: deleteWorker,
              delayMs: delay,
            };
            armRevisions.set(row, sweepRevision);
          }
          if (row.cleanupDueAt !== null && row.cleanupDueAt <= now) {
            const done = yield* cleanup(
              child,
              deleteWorker ? "delete" : "hide",
              sweepRevision,
            ).pipe(
              Effect.catch((cause) =>
                Effect.logWarning("Subagent cleanup failed", { threadId: id, cause }).pipe(
                  Effect.as(false),
                ),
              ),
            );
            if (done && deleteWorker) {
              next.delete(id);
              index.delete(id);
              known.delete(id);
              continue;
            }
            if (done) row = { ...row, cleanupDueAt: null, sidebarHiddenAt: iso(now) };
          }
        }
        next.set(id, row);
      }
      if (next.size !== state.size || [...next].some(([key, value]) => state.get(key) !== value))
        yield* save(next);
      yield* publishSnapshot(buildSnapshot(index, settingsNow));
    }),
  );

  function buildSnapshot(
    index: ReadonlyMap<ThreadId, Child>,
    settingsNow: CleanupSettings,
  ): SidebarSubagents {
    const byParent: Record<
      string,
      { visible: SidebarSubagentEntry[]; hidden: SidebarSubagentEntry[] }
    > = Object.create(null);
    const nestedDagWorkerThreadIds: ThreadId[] = [];
    for (const [id, child] of index) {
      const entry = toEntry(child, state.get(id));
      const siblings = (byParent[child.parentThreadId] ??= { visible: [], hidden: [] });
      (entry.sidebarHiddenAt === null ? siblings.visible : siblings.hidden).push(entry);
      if (child.dag) nestedDagWorkerThreadIds.push(id);
    }
    return {
      byParent,
      nestedDagWorkerThreadIds,
      settings: {
        autoCleanupMinutes: settingsNow.subagentAutoCleanupMinutes,
        autoDeleteDagWorkers: settingsNow.subagentAutoDeleteDagWorkers,
      },
    };
  }

  const sidebar = semaphore.withPermits(1)(
    Effect.gen(function* () {
      const index = yield* loadIndex;
      const now = yield* Clock.currentTimeMillis;
      let next: Map<string, ThreadState> | undefined;
      for (const [id, child] of index) {
        const row = state.get(id);
        if (!row || (row.sidebarHiddenAt === null && row.cleanupDueAt === null)) continue;
        if (
          row.activity !== activity(child) ||
          child.shell.pinnedAt != null ||
          (yield* hasWork(child, now))
        ) {
          (next ??= new Map(state)).set(id, { ...fresh(child), keepOpen: row.keepOpen });
        }
      }
      if (next) yield* save(next);
      const snapshot = buildSnapshot(index, configured);
      yield* publishSnapshot(snapshot);
      return snapshot;
    }),
  );

  const action = (id: ThreadId, operation: boolean | "dismiss") =>
    semaphore.withPermits(1)(
      Effect.gen(function* () {
        const index = yield* loadIndex;
        const child = index.get(id);
        if (child === undefined) return yield* new SubagentNotFound();
        const row = state.get(id) ?? fresh(child);
        if (operation === "dismiss" && !(yield* cleanup(child, "dismiss")))
          return yield* new SubagentConflict();
        const timestamp = yield* Clock.currentTimeMillis;
        const settingsNow = operation === false ? configured : null;
        const minutes = settingsNow?.subagentAutoCleanupMinutes ?? null;
        const deleteWorker =
          operation === false &&
          child.dag !== undefined &&
          settingsNow?.subagentAutoDeleteDagWorkers === true &&
          child.shell.lineage.relationshipToParent !== "subagent" &&
          !child.shell.lineage.sideChat;
        const delayMs =
          minutes !== null &&
          (row.sidebarHiddenAt === null || deleteWorker) &&
          (yield* recheck(child, true)) !== null
            ? minutes * 60_000
            : null;
        const updated: ThreadState = {
          ...row,
          ...(operation === "dismiss"
            ? { sidebarHiddenAt: iso(timestamp) }
            : { keepOpen: operation, ...(operation ? { sidebarHiddenAt: null } : {}) }),
          cleanupDueAt: delayMs === null ? null : timestamp + delayMs,
          armedForDelete: delayMs !== null && deleteWorker,
          delayMs,
          activity: activity(child),
        };
        if (delayMs !== null) armRevisions.set(updated, revision);
        yield* save(new Map(state).set(id, updated));
        yield* publishSnapshot(buildSnapshot(index, configured));
        return toEntry(child, updated);
      }),
    );

  const heartbeat = Effect.fnUntraced(function* (id: ThreadId) {
    // Pause an in-flight cleanup before waiting for the index/state semaphore, but never
    // acknowledge a stale membership entry.
    const beat = yield* Clock.currentTimeMillis;
    viewing.set(id, beat);
    yield* semaphore.withPermits(1)(
      Effect.gen(function* () {
        const index = yield* loadIndex;
        if (!index.has(id)) {
          if (viewing.get(id) === beat) viewing.delete(id);
          return yield* new SubagentNotFound();
        }
        const row = state.get(id);
        if (row?.cleanupDueAt == null) return;
        yield* save(new Map(state).set(id, { ...row, cleanupDueAt: null, armedForDelete: false }));
        yield* publishSnapshot(buildSnapshot(index, configured));
      }),
    );
  });

  return {
    sidebar,
    sweep,
    action,
    heartbeat,
    settingsChanges,
    onSettingsChanged,
    events: Stream.fromPubSub(events),
    isTracked: (id: ThreadId) => known.has(id),
  };
});

export class SubagentCleanupService extends Context.Service<
  SubagentCleanupService,
  Effect.Success<typeof make>
>()("t3/subagentCleanup/SubagentCleanupService") {}
export const layer = Layer.effect(SubagentCleanupService, make);
