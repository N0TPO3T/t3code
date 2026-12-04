import { CommandId, type OrchestrationV2ThreadShell, type ThreadId } from "@t3tools/contracts";
import type { DagRunSnapshot, DagTask } from "@t3tools/dag-orchestration/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import { DagService } from "../dag/DagService.ts";
import { OrchestratorV2 } from "../orchestration-v2/Orchestrator.ts";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import { ProviderSessionManagerV2 } from "../orchestration-v2/ProviderSessionManager.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import {
  SubagentConflict,
  SubagentNotFound,
  type SidebarSubagentEntry,
  type SidebarSubagents,
} from "./SubagentCleanupContracts.ts";
import { SubagentCleanupStore, type ThreadState } from "./SubagentCleanupStore.ts";

const VIEW_WINDOW_MS = 45_000;
const workingRunStatuses = ["queued", "preparing", "starting", "running", "waiting"] as const;
const workingStatuses: ReadonlySet<string> = new Set(workingRunStatuses);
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
  const orchestrator = yield* OrchestratorV2;
  const random = yield* SecureRandom.SecureRandom;
  const store = yield* SubagentCleanupStore;
  const semaphore = yield* Semaphore.make(1);
  const events = yield* PubSub.sliding<{ readonly type: "changed" }>(1);
  let state = new Map(Object.entries(store.initial));
  let known = new Set<ThreadId>();
  const viewing = new Map<ThreadId, number>();
  const changed = PubSub.publish(events, { type: "changed" } as const);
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
    if (
      active(current) ||
      current.isParent ||
      shell.pinnedAt != null ||
      (auto && viewed(id, yield* Clock.currentTimeMillis)) ||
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

  const cleanup = Effect.fnUntraced(function* (child: Child, mode: "dismiss" | "hide" | "delete") {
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
    if (
      mode === "delete" &&
      (records.thread.lineage.relationshipToParent === "subagent" ||
        records.thread.lineage.sideChat)
    )
      return false;
    // Recheck ownership: thread.delete cascades to side chats and subagents.
    if (
      (yield* projections.listLiveNestedThreads(id)).some(
        (nested) => nested.parentThreadId === id,
      ) ||
      (yield* dag.listRuns()).some((run) => run.coordinatorThreadId === id)
    )
      return false;
    if (auto) {
      const currentSettings = yield* settings.getSettings;
      if (
        currentSettings.subagentAutoCleanupMinutes === null ||
        (mode === "delete" && !currentSettings.subagentAutoDeleteDagWorkers)
      )
        return false;
    }
    const current = yield* recheck(child, auto);
    if (current === null || (auto && viewed(id, yield* Clock.currentTimeMillis))) return false;
    if (
      mode === "delete" &&
      (current.thread.lineage.relationshipToParent === "subagent" ||
        current.thread.lineage.sideChat)
    )
      return false;
    if (mode === "delete") {
      yield* orchestrator.dispatch({
        type: "thread.delete",
        threadId: id,
        commandId: CommandId.make(yield* random.uuidV4()),
      });
    }
    return true;
  });

  const sweep = semaphore.withPermits(1)(
    Effect.gen(function* () {
      const settingsNow = yield* settings.getSettings;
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
        // Some queued or silent runs and runtime requests are deliberately not represented in the shell.
        const working =
          active(child) ||
          ((row.sidebarHiddenAt === null || deleteWorker) && (yield* hasLiveWork(id)));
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
          if (
            row.cleanupDueAt === null ||
            row.armedForDelete !== deleteWorker ||
            row.delayMs !== delay
          ) {
            const settled = Date.parse(settledAt(child) ?? "");
            const base =
              before === undefined && Number.isFinite(settled)
                ? deleteWorker
                  ? Math.max(now, settled)
                  : settled
                : now;
            row = {
              ...row,
              cleanupDueAt: base + delay,
              armedForDelete: deleteWorker,
              delayMs: delay,
            };
          }
          if (row.cleanupDueAt !== null && row.cleanupDueAt <= now) {
            const done = yield* cleanup(child, deleteWorker ? "delete" : "hide").pipe(
              Effect.catch((cause) =>
                Effect.logWarning("Subagent cleanup failed", { threadId: id, cause }).pipe(
                  Effect.as(false),
                ),
              ),
            );
            if (done && deleteWorker) {
              next.delete(id);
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
      yield* changed;
    }),
  );

  const sidebar = semaphore.withPermits(1)(
    Effect.gen(function* () {
      const configured = yield* settings.getSettings;
      const index = yield* loadIndex;
      const byParent: Record<
        string,
        { visible: SidebarSubagentEntry[]; hidden: SidebarSubagentEntry[] }
      > = Object.create(null);
      const nestedDagWorkerThreadIds: ThreadId[] = [];
      for (const [id, child] of index) {
        const row = state.get(id);
        const entry = toEntry(
          child,
          row !== undefined && (active(child) || row.activity !== activity(child))
            ? { ...row, sidebarHiddenAt: null, cleanupDueAt: null }
            : row,
        );
        const siblings = (byParent[child.parentThreadId] ??= { visible: [], hidden: [] });
        (entry.sidebarHiddenAt === null ? siblings.visible : siblings.hidden).push(entry);
        if (child.dag) nestedDagWorkerThreadIds.push(id);
      }
      return {
        byParent,
        nestedDagWorkerThreadIds,
        settings: {
          autoCleanupMinutes: configured.subagentAutoCleanupMinutes,
          autoDeleteDagWorkers: configured.subagentAutoDeleteDagWorkers,
        },
      } satisfies SidebarSubagents;
    }),
  );

  const action = (id: ThreadId, operation: boolean | "dismiss") =>
    semaphore.withPermits(1)(
      Effect.gen(function* () {
        const child = (yield* loadIndex).get(id);
        if (child === undefined) return yield* new SubagentNotFound();
        const row = state.get(id) ?? fresh(child);
        if (operation === "dismiss" && !(yield* cleanup(child, "dismiss")))
          return yield* new SubagentConflict();
        const timestamp = yield* Clock.currentTimeMillis;
        const configured = operation === false ? yield* settings.getSettings : null;
        const minutes = configured?.subagentAutoCleanupMinutes ?? null;
        const deleteWorker =
          operation === false &&
          child.dag !== undefined &&
          configured?.subagentAutoDeleteDagWorkers === true &&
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
        yield* save(new Map(state).set(id, updated));
        yield* changed;
        return toEntry(child, updated);
      }),
    );

  const heartbeat = Effect.fnUntraced(function* (id: ThreadId) {
    if (!known.has(id) && !(yield* semaphore.withPermits(1)(loadIndex)).has(id))
      return yield* new SubagentNotFound();
    // Record before waiting for a sweep that might be about to release a session.
    viewing.set(id, yield* Clock.currentTimeMillis);
    yield* semaphore.withPermits(1)(
      Effect.gen(function* () {
        const row = state.get(id);
        if (row?.cleanupDueAt == null) return;
        yield* save(new Map(state).set(id, { ...row, cleanupDueAt: null, armedForDelete: false }));
        yield* changed;
      }),
    );
  });

  return {
    sidebar,
    sweep,
    action,
    heartbeat,
    events: Stream.fromPubSub(events),
    isTracked: (id: ThreadId) => known.has(id),
  };
});

export class SubagentCleanupService extends Context.Service<
  SubagentCleanupService,
  Effect.Success<typeof make>
>()("t3/subagentCleanup/SubagentCleanupService") {}
export const layer = Layer.effect(SubagentCleanupService, make);
