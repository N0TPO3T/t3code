import type { DagRun, DagRunSnapshot, DagTask, DagTaskDep, DagTaskId } from "./contracts.ts";

export function computeTopologicalLayers(
  tasks: readonly DagTask[],
  deps: readonly DagTaskDep[],
): DagTask[][] {
  const byId = new Map(tasks.map((task) => [task.id, task]));
  const indegrees = new Map<DagTaskId, number>();
  const children = new Map<DagTaskId, DagTask[]>();
  for (const { taskId, dependsOnTaskId, runId } of deps) {
    const task = byId.get(taskId);
    const parent = byId.get(dependsOnTaskId);
    if (!task || !parent || task.runId !== runId || parent.runId !== runId) {
      throw new Error(
        `Dependency ${taskId} -> ${dependsOnTaskId} must reference tasks in the same run.`,
      );
    }
    if (taskId === dependsOnTaskId) throw new Error(`Cycle: ${task.key} depends on itself.`);
    indegrees.set(taskId, (indegrees.get(taskId) ?? 0) + 1);
    const siblings = children.get(dependsOnTaskId);
    if (siblings) siblings.push(task);
    else children.set(dependsOnTaskId, [task]);
  }
  let remaining = tasks.length;
  let layer = tasks.filter((task) => !indegrees.has(task.id));
  const layers: DagTask[][] = [];
  while (layer.length) {
    layer.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
    layers.push(layer);
    remaining -= layer.length;
    const next: DagTask[] = [];
    for (const task of layer) {
      for (const child of children.get(task.id) ?? []) {
        const degree = (indegrees.get(child.id) ?? 0) - 1;
        indegrees.set(child.id, degree);
        if (degree === 0) next.push(child);
      }
    }
    layer = next;
  }
  if (remaining) {
    const blocked = tasks
      .filter((task) => (indegrees.get(task.id) ?? 0) > 0)
      .map((task) => task.key);
    throw new Error(`Dependency cycle blocks: ${blocked.sort().join(", ")}.`);
  }
  return layers;
}

export function validateDagEdges(tasks: readonly DagTask[], deps: readonly DagTaskDep[]): void {
  computeTopologicalLayers(tasks, deps);
}

export function findUnlockableTasks(
  tasks: readonly DagTask[],
  deps: readonly DagTaskDep[],
): DagTask[] {
  const succeeded = new Set(
    tasks.filter((task) => task.status === "succeeded").map((task) => task.id),
  );
  const blocked = new Set(
    deps.filter((dep) => !succeeded.has(dep.dependsOnTaskId)).map((dep) => dep.taskId),
  );
  return tasks.filter((task) => task.status === "pending" && !blocked.has(task.id));
}

export const isSharedWriter = (task: DagTask) =>
  task.workspaceMode === "shared" && task.workspaceAccess === "write";
export const occupiesSlot = (task: DagTask) =>
  task.kind === "agent" &&
  (task.status === "running" || task.status === "waiting_answer" || task.status === "waiting_gate");

export function selectDispatchableTasks(
  run: DagRun,
  tasks: readonly DagTask[],
  projectTasks = tasks,
  projectHasWriterHold = false,
): DagTask[] {
  let slots = run.maxConcurrency - tasks.filter(occupiesSlot).length;
  let writer =
    projectHasWriterHold || projectTasks.some((task) => isSharedWriter(task) && occupiesSlot(task));
  const selected: DagTask[] = [];
  for (const task of tasks) {
    if (slots <= 0) break;
    if (task.kind !== "agent" || task.status !== "ready" || (writer && isSharedWriter(task)))
      continue;
    selected.push(task);
    writer ||= isSharedWriter(task);
    slots--;
  }
  return selected;
}

const isOpenQuestion = (question: DagRunSnapshot["questions"][number]) =>
  question.status === "open" || question.status === "escalated";

export function computeRunStatus({
  run,
  tasks,
  deps,
  questions,
  gates,
}: DagRunSnapshot): DagRun["status"] {
  if (run.status === "cancelled") return "cancelled";
  if (
    questions.some((q) => q.target === "user" && isOpenQuestion(q)) ||
    gates.some((gate) => gate.owner === "user" && gate.status === "open")
  )
    return "waiting_human";
  if (!tasks.length) return "active";
  if (tasks.every((task) => task.status === "succeeded")) return "completed";
  const parents = new Map<DagTaskId, DagTaskId[]>();
  for (const dep of deps) {
    const ids = parents.get(dep.taskId);
    if (ids) ids.push(dep.dependsOnTaskId);
    else parents.set(dep.taskId, [dep.dependsOnTaskId]);
  }
  const possible = new Set<DagTaskId>();
  for (const layer of computeTopologicalLayers(tasks, deps)) {
    for (const task of layer) {
      if (task.status === "failed" || task.status === "rejected" || task.status === "cancelled")
        continue;
      if (
        task.status !== "pending" ||
        (parents.get(task.id) ?? []).every((id) => possible.has(id))
      ) {
        if (task.status !== "succeeded") return "active";
        possible.add(task.id);
      }
    }
  }
  return "failed";
}
