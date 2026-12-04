import type { EnvironmentId, ModelSelection, ProjectId } from "@t3tools/contracts";
import {
  DagRunId,
  DagTaskId,
  type CreateRunInput,
  type DagRunSnapshot,
  type DagTask,
  type TaskInput,
} from "@t3tools/dag-orchestration/contracts";
import { validateDagEdges } from "@t3tools/dag-orchestration/graph";
import { T, Var, useGT } from "gt-react";
import { PlusIcon } from "lucide-react";
import { useId, useLayoutEffect, useRef, useState } from "react";

import { useProjects, useThreadShells } from "~/state/entities";
import { useEnvironmentProviders } from "~/state/environments";
import { Button } from "../ui/button";
import {
  Dialog,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
} from "../ui/dialog";
import { Input } from "../ui/input";
import { Textarea } from "../ui/textarea";

interface TaskDraft {
  readonly id: DagTaskId;
  readonly key: string;
  readonly title: string;
  readonly spec: string;
  readonly kind: "agent" | "gate";
  readonly workspaceMode: DagTask["workspaceMode"];
  readonly workspaceAccess: DagTask["workspaceAccess"];
  readonly model: string;
  readonly deps: readonly DagTaskId[];
}

function freshTask(sequence: number): TaskDraft {
  return {
    id: DagTaskId.make(`draft:${sequence}`),
    key: "",
    title: "",
    spec: "",
    kind: "agent",
    workspaceMode: "shared",
    workspaceAccess: "write",
    model: "",
    deps: [],
  };
}

const DRAFT_RUN_ID = DagRunId.make("draft");
const SELECT_CLASS =
  "h-8 w-full rounded-md border border-input bg-background px-2 text-sm focus-visible:outline-2 focus-visible:outline-ring";

function inspectDraft(rows: readonly TaskDraft[], existing?: DagRunSnapshot) {
  const runId = existing?.run.id ?? DRAFT_RUN_ID;
  const tasks: DagTask[] = [
    ...(existing?.tasks ?? []),
    ...rows.map((row): DagTask => ({
      id: row.id,
      runId,
      key: row.key.trim() || row.id,
      kind: row.kind,
      title: row.title.trim(),
      spec: row.spec.trim(),
      workspaceMode: row.workspaceMode,
      workspaceAccess: row.workspaceAccess,
      status: "pending",
      model: null,
      runtimeMode: null,
      interactionMode: null,
      completionPolicy: "explicit",
      threadId: null,
      activeRunId: null,
      attempt: 0,
      resultSummary: null,
      artifacts: [],
      errorDetail: null,
      createdAt: "",
      startedAt: null,
      endedAt: null,
    })),
  ];
  const deps = [
    ...(existing?.deps ?? []),
    ...rows.flatMap((row) =>
      row.deps.map((id) => ({ runId, taskId: row.id, dependsOnTaskId: id })),
    ),
  ];
  const taskKeys = new Map(tasks.map(({ id, key }) => [id, key]));
  const seenKeys = new Set((existing?.tasks ?? []).flatMap(({ id, key }) => [id, key]));
  for (const row of rows) {
    const key = row.key.trim();
    if (!key) continue;
    if (seenKeys.has(key)) return { issue: "duplicate", taskKeys } as const;
    seenKeys.add(key);
  }
  if (deps.some(({ dependsOnTaskId }) => !taskKeys.has(dependsOnTaskId)))
    return { issue: "unknown", taskKeys } as const;
  try {
    validateDagEdges(tasks, deps);
  } catch {
    return { issue: "cycle", taskKeys } as const;
  }
  return { issue: null, taskKeys } as const;
}

interface ModelOption {
  readonly key: string;
  readonly model: ModelSelection;
  readonly name: string;
}

function TaskFields({
  index,
  row,
  dependencies,
  models,
  onChange,
  onRemove,
}: {
  readonly index: number;
  readonly row: TaskDraft;
  readonly dependencies: readonly { readonly id: DagTaskId; readonly key: string }[];
  readonly models: readonly { readonly name: string; readonly options: readonly ModelOption[] }[];
  readonly onChange: (patch: Partial<Omit<TaskDraft, "id">>) => void;
  readonly onRemove: (() => void) | undefined;
}) {
  return (
    <fieldset className="grid min-w-0 gap-3 rounded-lg border border-border p-3 sm:grid-cols-2">
      <legend className="px-1 text-xs font-medium">
        <T>
          Task <Var>{index + 1}</Var>
        </T>
      </legend>
      <label className="grid gap-1 text-xs">
        <T>Task key</T>
        <Input
          value={row.key}
          onChange={(event) => onChange({ key: event.target.value })}
          required
        />
      </label>
      <label className="grid gap-1 text-xs">
        <T>Task title</T>
        <Input
          value={row.title}
          onChange={(event) => onChange({ title: event.target.value })}
          required
        />
      </label>
      <label className="grid gap-1 text-xs">
        <T>Task kind</T>
        <select
          className={SELECT_CLASS}
          value={row.kind}
          onChange={(event) => onChange({ kind: event.target.value === "gate" ? "gate" : "agent" })}
        >
          <option value="agent">
            <T>Agent task</T>
          </option>
          <option value="gate">
            <T>Decision gate</T>
          </option>
        </select>
      </label>
      {row.kind === "agent" && (
        <label className="grid min-w-0 gap-1 text-xs">
          <T>Provider and model</T>
          <select
            className={SELECT_CLASS}
            value={row.model}
            onChange={(event) => onChange({ model: event.target.value })}
          >
            <option value="">
              <T>Project default</T>
            </option>
            {models.map(({ name, options }) => (
              <optgroup key={options[0]?.model.instanceId} label={name}>
                {options.map(({ key, name: label }) => (
                  <option key={key} value={key}>
                    {label}
                  </option>
                ))}
              </optgroup>
            ))}
          </select>
        </label>
      )}
      <label className="grid gap-1 text-xs sm:col-span-2">
        <T>Task specification</T>
        <Textarea
          value={row.spec}
          onChange={(event) => onChange({ spec: event.target.value })}
          required
          rows={2}
        />
      </label>
      {row.kind === "agent" && (
        <>
          <label className="grid gap-1 text-xs">
            <T>Workspace</T>
            <select
              className={SELECT_CLASS}
              value={row.workspaceMode}
              onChange={(event) =>
                onChange({
                  workspaceMode: event.target.value === "worktree" ? "worktree" : "shared",
                })
              }
            >
              <option value="shared">
                <T>Shared project directory</T>
              </option>
              <option value="worktree">
                <T>Isolated worktree</T>
              </option>
            </select>
          </label>
          <label className="grid gap-1 text-xs">
            <T>Workspace access</T>
            <select
              className={SELECT_CLASS}
              value={row.workspaceAccess}
              onChange={(event) =>
                onChange({ workspaceAccess: event.target.value === "read" ? "read" : "write" })
              }
            >
              <option value="read">
                <T>Read</T>
              </option>
              <option value="write">
                <T>Write</T>
              </option>
            </select>
          </label>
        </>
      )}
      {dependencies.length > 0 && (
        <fieldset className="space-y-1 sm:col-span-2">
          <legend className="text-xs">
            <T>Dependencies</T>
          </legend>
          <div className="flex flex-wrap gap-1.5">
            {dependencies.map(({ id, key }) => (
              <label
                key={id}
                className="flex items-center gap-1.5 rounded border border-border px-2 py-1 text-xs"
              >
                <input
                  type="checkbox"
                  checked={row.deps.includes(id)}
                  onChange={(event) =>
                    onChange({
                      deps: event.target.checked
                        ? [...row.deps, id]
                        : row.deps.filter((dep) => dep !== id),
                    })
                  }
                />
                <code>{key}</code>
              </label>
            ))}
          </div>
        </fieldset>
      )}
      {onRemove && (
        <div className="sm:col-span-2">
          <Button type="button" variant="ghost" size="xs" onClick={onRemove}>
            <T>Remove task</T>
          </Button>
        </div>
      )}
    </fieldset>
  );
}

type FormMode =
  | {
      readonly mode: "create";
      readonly onSubmit: (input: CreateRunInput, isMounted: () => boolean) => Promise<void>;
    }
  | {
      readonly mode: "add";
      readonly snapshot: DagRunSnapshot;
      readonly onSubmit: (tasks: readonly TaskInput[], isMounted: () => boolean) => Promise<void>;
    };

export function DagRunForm({
  form,
  environmentId,
  disabled,
  error,
  onClose,
}: {
  readonly form: FormMode;
  readonly environmentId: EnvironmentId;
  readonly disabled: boolean;
  readonly error: Error | null;
  readonly onClose: () => void;
}) {
  const gt = useGT();
  const formId = useId();
  const mounted = useRef(false);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- invalidate async completions when the form leaves the DOM
  useLayoutEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
    };
  }, []);
  const projects = useProjects().filter(
    (project) =>
      project.environmentId === environmentId && !project.isScratch && !project.archivedAt,
  );
  const providers = useEnvironmentProviders().get(environmentId) ?? [];
  const [selection, setSelection] = useState<ProjectId | null>(null);
  const project = projects.find(({ id }) => id === selection) ?? projects[0];
  const [dispatchMode, setDispatchMode] = useState<DagRunSnapshot["run"]["dispatchMode"]>("auto");
  const [coordinatorId, setCoordinatorId] = useState("");
  const threads = useThreadShells(form.mode === "create" && dispatchMode === "coordinator").filter(
    (thread) =>
      thread.environmentId === environmentId &&
      thread.projectId === project?.id &&
      !thread.archivedAt,
  );
  const coordinator = threads.find(({ id }) => id === coordinatorId);
  const [title, setTitle] = useState("");
  const [objective, setObjective] = useState("");
  const [concurrency, setConcurrency] = useState("3");
  const [draft, setDraft] = useState({ rows: [freshTask(1)], next: 2 });
  const [submitted, setSubmitted] = useState(false);
  const { rows } = draft;
  const existing = form.mode === "add" ? form.snapshot : undefined;
  const { issue, taskKeys } = inspectDraft(rows, existing);
  const max = Number(concurrency);
  const invalidRun =
    form.mode === "create" &&
    (!project ||
      !title.trim() ||
      !objective.trim() ||
      !Number.isSafeInteger(max) ||
      max < 1 ||
      (dispatchMode === "coordinator" && !coordinator));
  const models = providers
    .filter((provider) => provider.enabled && provider.models.length > 0)
    .map((provider) => ({
      name: provider.displayName ?? provider.instanceId,
      options: provider.models.map((model) => ({
        key: JSON.stringify([provider.instanceId, model.slug]),
        model: { instanceId: provider.instanceId, model: model.slug },
        name: model.name,
      })),
    }));
  const modelByKey = new Map(
    models.flatMap(({ options }) => options.map(({ key, model }) => [key, model] as const)),
  );
  const invalidTasks = rows.some(
    (row) =>
      !row.key.trim() ||
      !row.title.trim() ||
      !row.spec.trim() ||
      (row.kind === "agent" && row.model !== "" && !modelByKey.has(row.model)),
  );
  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open) onClose();
      }}
    >
      <DialogPopup className="flex max-w-2xl flex-col">
        <DialogHeader>
          <DialogTitle>
            {form.mode === "create" ? <T>New DAG</T> : <T>Add DAG tasks</T>}
          </DialogTitle>
          <DialogDescription>
            {form.mode === "create" ? (
              <T>Set the objective and define the first tasks for this run.</T>
            ) : (
              <T>
                Add agents or decision gates to this run. Dependencies can include existing tasks.
              </T>
            )}
          </DialogDescription>
        </DialogHeader>
        <DialogPanel className="min-h-0">
          <form
            id={formId}
            className="space-y-3"
            noValidate
            onSubmit={async (event) => {
              event.preventDefault();
              setSubmitted(true);
              if (disabled || issue !== null || invalidRun || invalidTasks) return;
              const tasks = rows.map((row): TaskInput => {
                const model = row.kind === "agent" ? modelByKey.get(row.model) : undefined;
                return {
                  key: row.key.trim(),
                  title: row.title.trim(),
                  spec: row.spec.trim(),
                  kind: row.kind,
                  deps: row.deps.map((id) => taskKeys.get(id) ?? id),
                  ...(row.kind === "agent"
                    ? { workspaceMode: row.workspaceMode, workspaceAccess: row.workspaceAccess }
                    : {}),
                  ...(model === undefined ? {} : { model }),
                };
              });
              const isMounted = () => mounted.current;
              if (form.mode === "add") await form.onSubmit(tasks, isMounted);
              else if (project)
                await form.onSubmit(
                  {
                    projectId: project.id,
                    title: title.trim(),
                    objective: objective.trim(),
                    dispatchMode,
                    maxConcurrency: max,
                    tasks,
                    ...(dispatchMode === "coordinator" && coordinator
                      ? { coordinatorThreadId: coordinator.id }
                      : {}),
                  },
                  isMounted,
                );
            }}
          >
            <fieldset className="min-w-0 space-y-3" disabled={disabled}>
              {form.mode === "create" && (
                <div className="grid gap-3 sm:grid-cols-2">
                  <label className="grid gap-1 text-xs">
                    <T>Project</T>
                    <select
                      className={SELECT_CLASS}
                      value={project?.id ?? ""}
                      onChange={(event) => {
                        setSelection(
                          projects.find(({ id }) => id === event.target.value)?.id ?? null,
                        );
                        setCoordinatorId("");
                      }}
                      required
                    >
                      {!project && (
                        <option value="">
                          <T>No projects available</T>
                        </option>
                      )}
                      {projects.map(({ id, title: name }) => (
                        <option key={id} value={id}>
                          {name}
                        </option>
                      ))}
                    </select>
                  </label>
                  <label className="grid gap-1 text-xs">
                    <T>Run title</T>
                    <Input
                      value={title}
                      onChange={(event) => setTitle(event.target.value)}
                      required
                    />
                  </label>
                  <label className="grid gap-1 text-xs sm:col-span-2">
                    <T>Objective</T>
                    <Textarea
                      value={objective}
                      onChange={(event) => setObjective(event.target.value)}
                      required
                      rows={2}
                    />
                  </label>
                  <label className="grid gap-1 text-xs">
                    <T>Dispatch mode</T>
                    <select
                      className={SELECT_CLASS}
                      value={dispatchMode}
                      onChange={(event) =>
                        setDispatchMode(
                          event.target.value === "coordinator" ? "coordinator" : "auto",
                        )
                      }
                    >
                      <option value="auto">
                        <T>Automatic</T>
                      </option>
                      <option value="coordinator">
                        <T>Coordinator</T>
                      </option>
                    </select>
                  </label>
                  <label className="grid gap-1 text-xs">
                    <T>Max concurrency</T>
                    <Input
                      type="number"
                      min={1}
                      step={1}
                      value={concurrency}
                      onChange={(event) => setConcurrency(event.target.value)}
                      required
                    />
                  </label>
                  {dispatchMode === "coordinator" && (
                    <label className="grid gap-1 text-xs sm:col-span-2">
                      <T>Coordinator thread</T>
                      <select
                        className={SELECT_CLASS}
                        value={coordinator?.id ?? ""}
                        onChange={(event) => setCoordinatorId(event.target.value)}
                        required
                      >
                        <option value="">
                          <T>Select a thread in this project</T>
                        </option>
                        {threads.map(({ id, title: name }) => (
                          <option key={id} value={id}>
                            {name}
                          </option>
                        ))}
                      </select>
                    </label>
                  )}
                </div>
              )}
              {rows.map((row, index) => (
                <TaskFields
                  key={row.id}
                  index={index}
                  row={row}
                  models={models}
                  dependencies={[...taskKeys]
                    .filter(([id]) => id !== row.id)
                    .filter(
                      ([id]) =>
                        !rows.some((candidate) => candidate.id === id && !candidate.key.trim()),
                    )
                    .map(([id, key]) => ({ id, key }))}
                  onChange={(patch) =>
                    setDraft((prior) => ({
                      ...prior,
                      rows: prior.rows.map((candidate) =>
                        candidate.id === row.id ? { ...candidate, ...patch } : candidate,
                      ),
                    }))
                  }
                  onRemove={
                    rows.length > (form.mode === "create" ? 0 : 1)
                      ? () =>
                          setDraft((prior) => ({
                            ...prior,
                            rows: prior.rows
                              .filter(({ id }) => id !== row.id)
                              .map((candidate) => ({
                                ...candidate,
                                deps: candidate.deps.filter((id) => id !== row.id),
                              })),
                          }))
                      : undefined
                  }
                />
              ))}
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={() =>
                  setDraft((prior) => ({
                    rows: [...prior.rows, freshTask(prior.next)],
                    next: prior.next + 1,
                  }))
                }
              >
                <PlusIcon />
                <T>Add task row</T>
              </Button>
            </fieldset>
            {(issue !== null || (submitted && (invalidRun || invalidTasks)) || error) && (
              <div role="alert" className="text-sm text-destructive-foreground">
                {issue === "duplicate" ? (
                  <T>Each task must have a unique key.</T>
                ) : issue === "unknown" ? (
                  <T>A dependency no longer exists. Select another task.</T>
                ) : issue === "cycle" ? (
                  <T>These dependencies form a cycle. Remove a dependency to continue.</T>
                ) : submitted && (invalidRun || invalidTasks) ? (
                  gt`Complete the required fields and choose valid project, thread, model, and concurrency values.`
                ) : (
                  error?.message
                )}
              </div>
            )}
          </form>
        </DialogPanel>
        <DialogFooter>
          <Button type="button" variant="ghost" onClick={onClose}>
            <T>Cancel</T>
          </Button>
          <Button type="submit" form={formId} disabled={disabled || issue !== null}>
            {form.mode === "create" ? <T>Create run</T> : <T>Add tasks</T>}
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}
