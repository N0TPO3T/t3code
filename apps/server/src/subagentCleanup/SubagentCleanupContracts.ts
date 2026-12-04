import { ProjectId, ThreadId } from "@t3tools/contracts";
import { DagRunId, DagTaskId, DagTaskStatus } from "@t3tools/dag-orchestration/contracts";
import * as Schema from "effect/Schema";

const SidebarSubagentStatus = Schema.Literals([
  "running",
  "waiting",
  "completed",
  "failed",
  "cancelled",
  "idle",
]);
export const SidebarSubagentEntry = Schema.Struct({
  threadId: ThreadId,
  parentThreadId: ThreadId,
  projectId: ProjectId,
  kind: Schema.Literals(["provider_native", "delegated_subagent", "dag_worker"]),
  title: Schema.String,
  status: SidebarSubagentStatus,
  hasPendingAttention: Schema.Boolean,
  createdAt: Schema.String,
  updatedAt: Schema.String,
  settledAt: Schema.NullOr(Schema.String),
  autoCleanupAt: Schema.NullOr(Schema.String),
  keepOpen: Schema.Boolean,
  sidebarHiddenAt: Schema.NullOr(Schema.String),
  isPinned: Schema.Boolean,
  dagRunId: Schema.optionalKey(DagRunId),
  dagTaskId: Schema.optionalKey(DagTaskId),
  dagTaskKey: Schema.optionalKey(Schema.String),
  dagTaskStatus: Schema.optionalKey(DagTaskStatus),
});
export type SidebarSubagentEntry = typeof SidebarSubagentEntry.Type;

export const SidebarSubagents = Schema.Struct({
  byParent: Schema.Record(
    Schema.String,
    Schema.Struct({
      visible: Schema.Array(SidebarSubagentEntry),
      hidden: Schema.Array(SidebarSubagentEntry),
    }),
  ),
  nestedDagWorkerThreadIds: Schema.Array(ThreadId),
  settings: Schema.Struct({
    autoCleanupMinutes: Schema.NullOr(Schema.Literals([2, 5, 15, 30, 60])),
    autoDeleteDagWorkers: Schema.Boolean,
  }),
});
export type SidebarSubagents = typeof SidebarSubagents.Type;
export const KeepOpen = Schema.Struct({ keepOpen: Schema.Boolean });
export const SidebarChanged = Schema.Struct({ type: Schema.Literal("changed") });
export class SubagentNotFound extends Schema.TaggedError<
  SubagentNotFound,
  { readonly brand: unique symbol }
>()("SubagentNotFound", {}) {}
export class SubagentConflict extends Schema.TaggedError<
  SubagentConflict,
  { readonly brand: unique symbol }
>()("SubagentConflict", {}) {}
