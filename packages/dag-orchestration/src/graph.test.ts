import { ProjectId } from "@t3tools/contracts";
import { expect, it } from "vite-plus/test";
import { DagRunId, DagTaskId, type DagRun, type DagTask, type DagTaskDep } from "./contracts.ts";
import {
  computeRunStatus,
  computeTopologicalLayers,
  findUnlockableTasks,
  selectDispatchableTasks,
  validateDagEdges,
} from "./graph.ts";

const runId = DagRunId.make("run");
const run: DagRun = {
  id: runId,
  title: "run",
  objective: "test",
  projectId: ProjectId.make("project"),
  coordinatorThreadId: null,
  dispatchMode: "auto",
  maxConcurrency: 3,
  status: "active",
  createdAt: "",
  updatedAt: "",
  endedAt: null,
};
function task(key: string, patch: Partial<DagTask> = {}): DagTask {
  return {
    id: DagTaskId.make(key),
    runId,
    key,
    kind: "agent",
    title: key,
    spec: key,
    status: "pending",
    model: null,
    runtimeMode: null,
    interactionMode: null,
    workspaceMode: "shared",
    workspaceAccess: "write",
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
    ...patch,
  };
}
const dep = (child: DagTask, parent: DagTask): DagTaskDep => ({
  runId,
  taskId: child.id,
  dependsOnTaskId: parent.id,
});

it("deterministically layers a diamond and unlocks only fully satisfied nodes", () => {
  const [a, b, c, d] = [
    task("a", { status: "succeeded" }),
    task("b"),
    task("c"),
    task("d"),
  ] as const;
  const deps = [dep(d, c), dep(b, a), dep(d, b), dep(c, a)];
  expect(
    computeTopologicalLayers([c, d, a, b], deps).map((layer) => layer.map(({ key }) => key)),
  ).toEqual([["a"], ["b", "c"], ["d"]]);
  expect(findUnlockableTasks([a, b, c, d], deps)).toEqual([b, c]);
  expect(findUnlockableTasks([a, { ...b, status: "succeeded" }, c, d], deps)).toEqual([c]);
});

it("rejects foreign targets and cycles", () => {
  const a = task("a");
  const b = task("b");
  expect(() => validateDagEdges([a], [dep(a, b)])).toThrow("same run");
  expect(() => validateDagEdges([a], [dep(a, a)])).toThrow("depends on itself");
  expect(() => validateDagEdges([a, b], [dep(a, b), dep(b, a)])).toThrow("cycle");
});

it("keeps the shared writer reserved while it waits for a reply", () => {
  const writer = task("writer", { status: "ready" });
  const reader = task("reader", { status: "ready", workspaceAccess: "read" });
  const worktree = task("worktree", { status: "ready", workspaceMode: "worktree" });
  const otherRunWriter = task("other", { status: "waiting_answer" });
  expect(selectDispatchableTasks(run, [writer, reader, worktree], [otherRunWriter])).toEqual([
    reader,
    worktree,
  ]);
  expect(selectDispatchableTasks(run, [writer, reader, worktree], [], true)).toEqual([
    reader,
    worktree,
  ]);
  expect(
    selectDispatchableTasks({ ...run, maxConcurrency: 1 }, [writer, reader, worktree]),
  ).toEqual([writer]);
});

it("fails a blocked branch without hiding an independent live task", () => {
  const a = task("a", { status: "rejected" });
  const b = task("b");
  const snapshot = { run, tasks: [a, b], deps: [dep(b, a)], questions: [], gates: [] };
  expect(computeRunStatus(snapshot)).toBe("failed");
  expect(
    computeRunStatus({ ...snapshot, tasks: [...snapshot.tasks, task("c", { status: "running" })] }),
  ).toBe("active");
});
