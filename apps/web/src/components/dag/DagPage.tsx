import { AuthOrchestrationReadScope, type EnvironmentId } from "@t3tools/contracts";
import { DagRunId, type DagRun, type DagTaskId } from "@t3tools/dag-orchestration/contracts";
import { useNavigate, useSearch } from "@tanstack/react-router";
import { T, Var, useGT, useMessages } from "gt-react";
import { PlusIcon } from "lucide-react";
import { useLayoutEffect, useRef, useState } from "react";

import { isElectron } from "~/env";
import { cancelRun } from "~/lib/dagClient";
import { cn } from "~/lib/utils";
import {
  useConnectedEnvironmentIds,
  useEnvironments,
  usePrimaryEnvironmentId,
} from "~/state/environments";
import { useEnvironmentScopeDenied } from "~/state/session";
import { formatRelativeTimeLabel } from "~/timestampFormat";
import { WorkspacePageHeader } from "../WorkspacePageHeader";
import { Badge } from "../ui/badge";
import { Button } from "../ui/button";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { SidebarInset } from "../ui/sidebar";
import { AddDagTasksDialog } from "./AddDagTasksDialog";
import { CreateDagRunDialog } from "./CreateDagRunDialog";
import { DagGraphView } from "./DagGraphView";
import { DagInboxList, DagNeedsYouTray, EMPTY_INBOX, dagInboxEntries } from "./DagNeedsYouTray";
import { DagDispatchBadge, DagStatusBadge } from "./DagPresentation";
import { DagThreadDrawer } from "./DagThreadDrawer";
import { useDagWorkspace } from "./useDagData";

export interface DagSearch {
  readonly env?: string | undefined;
  readonly run?: string | undefined;
  readonly task?: string | undefined;
  readonly filter?: "all" | "running" | "needs_you" | undefined;
}

const isLiveRun = (run: DagRun) => run.status === "active" || run.status === "waiting_human";

type DialogTarget = { readonly mode: "create" } | { readonly mode: "add"; readonly run: DagRunId };

export function DagPage() {
  const gt = useGT();
  const navigate = useNavigate();
  const search = useSearch({ from: "/_chat/dag" });
  const primary = usePrimaryEnvironmentId();
  const connected = useConnectedEnvironmentIds();
  const { environments, isReady } = useEnvironments();
  const choices = environments.filter((environment) =>
    connected.includes(environment.environmentId),
  );
  const environmentId =
    search.env === undefined
      ? primary !== null && connected.includes(primary)
        ? primary
        : (connected[0] ?? null)
      : (connected.find((id) => id === search.env) ?? null);
  return (
    <SidebarInset className="flex min-h-0 min-w-0 flex-col overflow-hidden">
      <WorkspacePageHeader electron={isElectron} className="border-b border-border">
        <h1 className="min-w-0 flex-1 truncate text-sm font-semibold">
          <T>DAG orchestration</T>
        </h1>
        {(choices.length > 1 || (environmentId === null && choices.length > 0)) && (
          <Select
            value={environmentId}
            onValueChange={(value) => {
              if (value !== null) void navigate({ to: "/dag", search: { env: value } });
            }}
          >
            <SelectTrigger
              aria-label={gt({ context: "a T3 Code server to pick" })`Environment`}
              size="sm"
              className="w-auto max-w-56"
            >
              <SelectValue>
                {choices.find(({ environmentId: id }) => id === environmentId)?.label ??
                  gt`Select environment`}
              </SelectValue>
            </SelectTrigger>
            <SelectPopup>
              {choices.map(({ environmentId: id, label }) => (
                <SelectItem key={id} value={id}>
                  {label}
                </SelectItem>
              ))}
            </SelectPopup>
          </Select>
        )}
      </WorkspacePageHeader>
      {environmentId === null ? (
        <p className="p-6 text-sm text-muted-foreground" role="status">
          {!isReady || (search.env === undefined && primary !== null) ? (
            <T>Connecting to the environment…</T>
          ) : search.env !== undefined ? (
            <T>The selected environment is not connected.</T>
          ) : (
            <T>No environment connected</T>
          )}
        </p>
      ) : (
        <DagWorkspace key={environmentId} environmentId={environmentId} search={search} />
      )}
    </SidebarInset>
  );
}

function DagWorkspace({
  environmentId,
  search,
}: {
  readonly environmentId: EnvironmentId;
  readonly search: DagSearch;
}) {
  const gt = useGT();
  const resolve = useMessages();
  const navigate = useNavigate();
  const runId = search.run === undefined ? undefined : DagRunId.make(search.run);
  const readDenied = useEnvironmentScopeDenied(environmentId, AuthOrchestrationReadScope);
  const workspace = useDagWorkspace(environmentId, runId);
  const { selectedSnapshot: snapshot, canOperate, mutateIn, errorFor } = workspace;
  const [dialog, setDialog] = useState<(DialogTarget & { readonly id: number }) | null>(null);
  const nextDialogId = useRef(0);
  const activeDialogId = useRef<number | null>(null);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- retire pending dialog callbacks before a departing workspace can navigate
  useLayoutEffect(
    () => () => {
      activeDialogId.current = null;
    },
    [],
  );
  const openDialog = (target: DialogTarget) => {
    const id = ++nextDialogId.current;
    activeDialogId.current = id;
    setDialog({ ...target, id });
  };
  const isDialogCurrent = (id: number) => activeDialogId.current === id;
  const closeDialog = (id: number) => {
    if (!isDialogCurrent(id)) return false;
    activeDialogId.current = null;
    setDialog(null);
    return true;
  };
  const [focused, setFocused] = useState<{ readonly run: DagRunId; readonly key: string } | null>(
    null,
  );
  const change = (next: DagSearch) =>
    void navigate({ to: "/dag", search: { ...next, env: environmentId } });
  const select = (id: DagRunId) => {
    setFocused(null);
    change({ ...search, run: id, task: undefined });
  };
  const inspect = (id: DagTaskId) => change({ ...search, task: id });
  const filter = search.filter ?? "all";
  const inbox = workspace.inbox ?? EMPTY_INBOX;
  const counts = new Map<DagRunId, number>();
  for (const { item } of dagInboxEntries(inbox))
    counts.set(item.runId, (counts.get(item.runId) ?? 0) + 1);
  const needsYouCount = inbox.questions.length + inbox.gates.length + inbox.attention.length;
  const runs = workspace.runs.filter(
    (run) => filter === "all" || (filter === "running" ? isLiveRun(run) : counts.has(run.id)),
  );
  const task = snapshot?.tasks.find(({ id }) => id === search.task);
  const disabled = !canOperate || workspace.mutating;
  const runError = runId === undefined ? null : errorFor(`run:${runId}`);

  if (readDenied)
    return (
      <p role="status" className="p-6 text-sm text-muted-foreground">
        <T>This session does not have permission to view DAG runs.</T>
      </p>
    );
  return (
    <div className="flex min-h-0 flex-1 flex-col overflow-hidden md:flex-row">
      <aside
        aria-label={gt`DAG runs`}
        className="flex max-h-[36%] min-h-0 shrink-0 flex-col border-b border-border md:max-h-none md:w-56 md:border-e md:border-b-0"
      >
        <div className="space-y-2 border-b border-border p-3">
          <Button
            size="sm"
            className="w-full"
            disabled={!canOperate}
            onClick={() => openDialog({ mode: "create" })}
          >
            <PlusIcon />
            <T>New DAG</T>
          </Button>
          <div
            aria-label={gt`Filter DAG runs`}
            role="group"
            className="flex flex-wrap gap-1 md:justify-between"
          >
            <Button
              size="xs"
              variant={filter === "needs_you" ? "secondary" : "ghost"}
              aria-pressed={filter === "needs_you"}
              onClick={() => change({ ...search, filter: "needs_you" })}
            >
              <T>Needs you</T>
              {needsYouCount > 0 && (
                <Badge variant="warning" size="sm">
                  {needsYouCount}
                </Badge>
              )}
            </Button>
            <Button
              size="xs"
              variant={filter === "running" ? "secondary" : "ghost"}
              aria-pressed={filter === "running"}
              onClick={() => change({ ...search, filter: "running" })}
            >
              <T>Running</T>
            </Button>
            <Button
              size="xs"
              variant={filter === "all" ? "secondary" : "ghost"}
              aria-pressed={filter === "all"}
              onClick={() => change({ ...search, filter: "all" })}
            >
              <T>All</T>
            </Button>
          </div>
        </div>
        <div className="min-h-0 space-y-3 overflow-y-auto p-2">
          {filter === "needs_you" && (
            <DagInboxList
              inbox={inbox}
              onFocus={(id, key) => {
                setFocused({ run: id, key });
                change({ ...search, run: id, task: undefined });
              }}
            />
          )}
          {workspace.loadingRuns ? (
            <p className="p-2 text-xs text-muted-foreground" role="status">
              <T>Loading DAG runs…</T>
            </p>
          ) : (
            runs.length === 0 && (
              <p className="p-2 text-xs text-muted-foreground">
                <T>No matching DAG runs.</T>
              </p>
            )
          )}
          <ul className="space-y-1.5">
            {runs.map((run) => (
              <li key={run.id}>
                <button
                  type="button"
                  aria-current={runId === run.id || undefined}
                  className={cn(
                    "block w-full rounded-lg border border-border p-2 text-start hover:bg-muted focus-visible:outline-2 focus-visible:outline-ring",
                    runId === run.id && "border-primary bg-muted",
                  )}
                  onClick={() => select(run.id)}
                >
                  <span className="block truncate text-sm font-medium">{run.title}</span>
                  <span className="my-1 flex flex-wrap gap-1">
                    <DagStatusBadge status={run.status} />
                    <DagDispatchBadge mode={run.dispatchMode} />
                    {counts.has(run.id) && (
                      <Badge variant="warning" size="sm" aria-label={gt`Pending user actions`}>
                        {counts.get(run.id)}
                      </Badge>
                    )}
                  </span>
                  <time dateTime={run.updatedAt} className="text-xs text-muted-foreground">
                    {formatRelativeTimeLabel(run.updatedAt, undefined, resolve)}
                  </time>
                </button>
              </li>
            ))}
          </ul>
        </div>
      </aside>
      <section
        aria-label={gt`DAG run details`}
        className="min-h-0 min-w-0 flex-1 space-y-4 overflow-auto p-4"
      >
        {!canOperate && !workspace.loadingRuns && (
          <p className="rounded-md border border-border p-2 text-sm text-muted-foreground">
            <T>
              This session is read-only. You can inspect runs and threads but cannot make changes.
            </T>
          </p>
        )}
        {workspace.readError && (
          <p role="alert" className="text-sm text-destructive-foreground">
            {workspace.readError.message}
          </p>
        )}
        {runError && (
          <p role="alert" className="text-sm text-destructive-foreground">
            {runError.message}
          </p>
        )}
        {snapshot === null ? (
          workspace.loadingSnapshot ? (
            <p role="status" className="text-sm text-muted-foreground">
              <T>Loading DAG run…</T>
            </p>
          ) : (
            runId === undefined && (
              <p className="text-sm text-muted-foreground">
                <T>Select a DAG run to inspect its tasks.</T>
              </p>
            )
          )
        ) : (
          <>
            <header className="flex flex-wrap items-start justify-between gap-3">
              <div className="min-w-0 space-y-2">
                <h2 className="text-lg font-semibold wrap-anywhere">{snapshot.run.title}</h2>
                <div className="flex flex-wrap gap-1.5">
                  <DagStatusBadge status={snapshot.run.status} />
                  <DagDispatchBadge mode={snapshot.run.dispatchMode} />
                  <Badge variant="secondary" size="sm">
                    <T>
                      Max concurrency: <Var>{snapshot.run.maxConcurrency}</Var>
                    </T>
                  </Badge>
                </div>
                <p className="whitespace-pre-wrap wrap-anywhere text-sm text-muted-foreground">
                  {snapshot.run.objective}
                </p>
              </div>
              {isLiveRun(snapshot.run) && (
                <div className="flex shrink-0 flex-wrap gap-1.5">
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={!canOperate}
                    onClick={() => openDialog({ mode: "add", run: snapshot.run.id })}
                  >
                    <PlusIcon />
                    <T>Add task</T>
                  </Button>
                  <Button
                    size="sm"
                    variant="ghost"
                    disabled={disabled}
                    onClick={() =>
                      void mutateIn(`run:${snapshot.run.id}`)((prepared) =>
                        cancelRun(prepared, snapshot.run.id),
                      )
                    }
                  >
                    <T>Cancel run</T>
                  </Button>
                </div>
              )}
            </header>
            <DagNeedsYouTray
              snapshot={snapshot}
              inbox={inbox}
              environmentId={environmentId}
              focus={focused?.run === runId ? (focused?.key ?? null) : null}
              onInspect={inspect}
              disabled={disabled}
              mutate={mutateIn(`run:${snapshot.run.id}`)}
            />
            <DagGraphView
              snapshot={snapshot}
              selected={task?.id ?? null}
              onSelect={inspect}
              disabled={disabled}
              mutate={mutateIn(`run:${snapshot.run.id}`)}
            />
          </>
        )}
      </section>
      {task && snapshot && (
        <DagThreadDrawer
          key={task.id}
          task={task}
          snapshot={snapshot}
          environmentId={environmentId}
          onClose={() => change({ ...search, task: undefined })}
          disabled={disabled}
          error={errorFor(`drawer:${task.id}`)}
          mutate={mutateIn(`drawer:${task.id}`)}
        />
      )}
      {dialog?.mode === "create" && (
        <CreateDagRunDialog
          key={dialog.id}
          environmentId={environmentId}
          disabled={disabled}
          error={errorFor(`dialog:${dialog.id}`)}
          mutate={mutateIn(`dialog:${dialog.id}`)}
          isCurrent={() => isDialogCurrent(dialog.id)}
          onClose={() => {
            closeDialog(dialog.id);
          }}
          onCreated={(id) => {
            if (closeDialog(dialog.id)) select(id);
          }}
        />
      )}
      {dialog?.mode === "add" && snapshot?.run.id === dialog.run && (
        <AddDagTasksDialog
          key={dialog.id}
          environmentId={environmentId}
          disabled={disabled || !isLiveRun(snapshot.run)}
          snapshot={snapshot}
          error={errorFor(`dialog:${dialog.id}`)}
          mutate={mutateIn(`dialog:${dialog.id}`)}
          isCurrent={() => isDialogCurrent(dialog.id)}
          onClose={() => {
            closeDialog(dialog.id);
          }}
        />
      )}
    </div>
  );
}
