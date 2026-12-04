import { createMemoryHistory } from "@tanstack/react-router";
import { AuthOrchestrationReadScope, ThreadId } from "@t3tools/contracts";
import { DEFAULT_CLIENT_SETTINGS } from "@t3tools/contracts/settings";
import * as C from "@t3tools/dag-orchestration/contracts";
import type * as Context from "effect/Context";
import { expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";

import { AppRoot } from "~/AppRoot";
import { __setClientSettingsForTests } from "~/hooks/useSettings";
import { getRouter } from "~/router";
import { appAtomRegistry } from "~/rpc/atomRegistry";
import { environmentSession } from "~/state/session";
import {
  ENVIRONMENT_ID,
  PROJECT_ID,
  installFakeEnvironment,
  threadWithHistory,
  type FakeDriver,
} from "../../../test/fakeEnvironment";
import { render } from "../../../test/render";

vi.mock(
  "../../../../../packages/client-runtime/src/connection/driver.ts",
  async (importOriginal) => {
    const [actual, { fakeDriver }, Layer] = await Promise.all([
      importOriginal<{ readonly ConnectionDriver: Context.Key<unknown, FakeDriver> }>(),
      import("../../../test/fakeEnvironment"),
      import("effect/Layer"),
    ]);
    return { ...actual, layer: Layer.succeed(actual.ConnectionDriver, fakeDriver) };
  },
);

const ATTEMPTED = "2026-07-01T12:30:00.000Z";
const runId = C.DagRunId.make("example-run");
const worker = threadWithHistory("dag-worker", 1);
const run: C.DagRun = {
  id: runId,
  title: "Release pipeline",
  objective: "Prepare a release for review",
  projectId: PROJECT_ID,
  coordinatorThreadId: null,
  dispatchMode: "auto",
  maxConcurrency: 3,
  status: "waiting_human",
  createdAt: ATTEMPTED,
  updatedAt: ATTEMPTED,
  endedAt: null,
};

function task(
  key: string,
  title: string,
  status: C.DagTask["status"],
  patch: Partial<C.DagTask> = {},
): C.DagTask {
  return {
    id: C.DagTaskId.make(key),
    runId,
    key,
    kind: "agent",
    title,
    spec: `Specification for ${title}`,
    status,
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
    createdAt: ATTEMPTED,
    startedAt: null,
    endedAt: null,
    ...patch,
  };
}

const t1 = task("T1", "Survey", "succeeded", {
  workspaceAccess: "read",
  threadId: worker.id,
  resultSummary: "Survey complete",
});
const t2 = task("T2", "Implement", "waiting_answer", { threadId: ThreadId.make("implementation") });
const t3 = task("T3", "Verify", "needs_attention", {
  workspaceMode: "worktree",
  attempt: 1,
  errorDetail: "Worker stopped before reporting",
});
const g1 = task("G1", "Review", "pending", { kind: "gate" });
const t4 = task("T4", "Release", "pending");
const question: C.DagQuestion = {
  id: C.DagQuestionId.make("question-1"),
  runId,
  taskId: t2.id,
  fromThreadId: ThreadId.make("implementation"),
  target: "user",
  question: "Which release branch should I use?",
  choices: ["release/next"],
  context: null,
  status: "open",
  answer: null,
  answeredBy: null,
  createdAt: ATTEMPTED,
  answeredAt: null,
};
const gate: C.DagGate = {
  id: C.DagGateId.make("gate-1"),
  runId,
  taskId: g1.id,
  owner: "user",
  title: "Release sign-off",
  prompt: "Review the verification evidence.",
  choices: [
    { id: "approve", label: "Approve", action: "approve" },
    { id: "rework", label: "Request rework", action: "rework", requireReason: true },
  ],
  reworkTargetTaskIds: null,
  links: [{ label: "Verification report", uri: "https://example.test/report" }],
  status: "pending",
  decisionChoice: null,
  decisionReason: null,
  decidedBy: null,
  createdAt: ATTEMPTED,
  openedAt: null,
  decidedAt: null,
};
const initial: C.DagRunSnapshot = {
  run,
  tasks: [t1, t2, t3, g1, t4],
  questions: [question],
  gates: [gate],
  deps: [
    [t1, t2],
    [t1, t3],
    [t2, g1],
    [t3, g1],
    [g1, t4],
  ].map(([upstream, downstream]) => ({
    runId,
    taskId: downstream!.id,
    dependsOnTaskId: upstream!.id,
  })),
};

const otherRun: C.DagRun = {
  ...run,
  id: C.DagRunId.make("other-run"),
  title: "Independent pipeline",
  status: "active",
};
const GATE_CONFLICT = "Gate has no eligible upstream rework targets.";

interface DagApiOptions {
  readonly readOnly?: boolean;
  readonly gateConflict?: boolean;
  readonly includeOtherRun?: boolean;
  readonly beforeMutation?: (path: string) => Promise<void> | undefined;
}

function installDagApi({
  readOnly,
  gateConflict,
  includeOtherRun,
  beforeMutation,
}: DagApiOptions = {}) {
  const previousFetch = globalThis.fetch;
  const mutations: { path: string; body: unknown }[] = [];
  const snapshots = new Map<C.DagRunId, C.DagRunSnapshot>([[runId, initial]]);
  if (includeOtherRun) {
    snapshots.set(otherRun.id, { run: otherRun, tasks: [], deps: [], questions: [], gates: [] });
  }
  const streams = new Set<ReadableStreamDefaultController<Uint8Array>>();
  let subscriptionCount = 0;
  const emit = (id: C.DagRunId) => {
    for (const stream of streams)
      stream.enqueue(
        new TextEncoder().encode(`data: ${JSON.stringify({ type: "run_changed", runId: id })}\n\n`),
      );
  };
  const save = (value: C.DagRunSnapshot) => {
    snapshots.set(value.run.id, value);
    emit(value.run.id);
  };
  function replaceTask(value: C.DagRunSnapshot, updated: C.DagTask) {
    return value.tasks.map((item) => (item.id === updated.id ? updated : item));
  }
  const api: typeof fetch = async (input, init) => {
    const path = new URL(input instanceof Request ? input.url : String(input), location.href)
      .pathname;
    if (readOnly && path === "/api/auth/session") {
      const response = await previousFetch(input, init);
      const body: Record<string, unknown> = await response.json();
      return Response.json({ ...body, scopes: [AuthOrchestrationReadScope] });
    }
    if (!path.startsWith("/api/dag/")) return previousFetch(input, init);
    if (init?.credentials !== "include")
      return Response.json({ error: "Missing cookie credentials" }, { status: 401 });
    const route = path.slice("/api/dag/".length);
    if (route === "events") {
      subscriptionCount++;
      let controller: ReadableStreamDefaultController<Uint8Array>;
      return new Response(
        new ReadableStream({
          start(stream) {
            controller = stream;
            streams.add(stream);
          },
          cancel() {
            streams.delete(controller);
          },
        }),
        { headers: { "Content-Type": "text/event-stream" } },
      );
    }
    if (route === "inbox") {
      const inbox: {
        questions: C.DagQuestion[];
        gates: C.DagGate[];
        attention: C.DagAttentionItem[];
      } = { questions: [], gates: [], attention: [] };
      for (const value of snapshots.values()) {
        inbox.questions.push(...value.questions.filter((item) => item.status === "open"));
        inbox.gates.push(...value.gates.filter((item) => item.status === "open"));
        for (const item of value.tasks)
          if (item.status === "needs_attention")
            inbox.attention.push({
              kind: "task_attention",
              runId: value.run.id,
              runTitle: value.run.title,
              taskId: item.id,
              taskKey: item.key,
              taskTitle: item.title,
              threadId: item.threadId,
              gateId: null,
              questionId: null,
              reason: item.errorDetail ?? "Worker needs attention",
              updatedAt: ATTEMPTED,
            });
      }
      return Response.json(inbox);
    }
    const [resource, id, action] = route.split("/");
    if (init.method !== "POST") {
      if (route === "runs") return Response.json([...snapshots.values()].map((value) => value.run));
      if (resource === "runs" && id) {
        const found = snapshots.get(C.DagRunId.make(id));
        if (found) return Response.json(found);
      }
      return Response.json({ error: "Unknown DAG route" }, { status: 404 });
    }
    const body: unknown = typeof init.body === "string" ? JSON.parse(init.body) : undefined;
    mutations.push({ path, body });
    if (readOnly) return Response.json({ error: "Scope required" }, { status: 403 });
    await beforeMutation?.(path);
    const current = snapshots.get(runId)!;
    if (resource === "questions" && id === question.id && action === "reply") {
      const answer = (body as typeof C.ReplyInput.Type).answer;
      const updated: C.DagQuestion = {
        ...question,
        status: "answered",
        answer,
        answeredBy: "user",
      };
      save({
        ...current,
        questions: [updated],
        tasks: replaceTask(current, { ...t2, status: "succeeded" }),
      });
      return Response.json(updated);
    }
    if (resource === "tasks" && id === t3.id && action === "retry") {
      const updated: C.DagTask = {
        ...t3,
        status: "succeeded",
        errorDetail: null,
        attempt: t3.attempt + 1,
      };
      save({
        ...current,
        tasks: replaceTask(current, updated).map((item) =>
          item.id === g1.id ? { ...item, status: "waiting_gate" } : item,
        ),
        gates: [{ ...gate, status: "open" }],
      });
      return Response.json(updated);
    }
    if (resource === "gates" && id === gate.id && action === "decide") {
      const { choice, reason } = body as typeof C.DecideInput.Type;
      if (gateConflict && choice === "rework") {
        return Response.json({ error: GATE_CONFLICT }, { status: 409 });
      }
      const updated: C.DagGate = {
        ...gate,
        status: choice === "approve" ? "decided" : "pending",
        decisionChoice: choice,
        decisionReason: reason ?? null,
      };
      save({
        ...current,
        gates: [updated],
        tasks: replaceTask(current, {
          ...g1,
          status: choice === "approve" ? "succeeded" : "pending",
        }),
      });
      return Response.json(updated);
    }
    if (route === "runs" || (resource === "runs" && id && action === "tasks")) {
      const input = body as C.CreateRunInput;
      const value = id === undefined ? undefined : snapshots.get(C.DagRunId.make(id));
      const savedRun: C.DagRun = value?.run ?? {
        ...run,
        id: C.DagRunId.make("new-run"),
        title: input.title,
        objective: input.objective,
        status: "active",
      };
      const tasks = (input.tasks ?? []).map((row) =>
        task(row.key, row.title, "pending", { kind: row.kind ?? "agent", runId: savedRun.id }),
      );
      const saved: C.DagRunSnapshot = {
        run: savedRun,
        tasks: [...(value?.tasks ?? []), ...tasks],
        deps: value?.deps ?? [],
        gates: [],
        questions: [],
      };
      save(saved);
      return Response.json(saved);
    }
    return Response.json({ error: "Unknown DAG mutation" }, { status: 404 });
  };
  globalThis.fetch = api;
  return {
    mutations,
    subscriptions: () => subscriptionCount,
    reopenGate() {
      const current = snapshots.get(runId)!;
      save({
        ...current,
        gates: [{ ...gate, status: "open" }],
        tasks: replaceTask(current, { ...g1, status: "waiting_gate" }),
      });
    },
    [Symbol.dispose]() {
      globalThis.fetch = previousFetch;
    },
  };
}

async function mountDag() {
  await page.viewport(1500, 900);
  __setClientSettingsForTests({ ...DEFAULT_CLIENT_SETTINGS, onboardingCompletedAt: ATTEMPTED });
  const router = getRouter(createMemoryHistory({ initialEntries: ["/dag"] }));
  await router.load();
  return render(<AppRoot router={router} />, { router: false });
}

it("shares the live inbox, lays out dependencies, handles human actions, and embeds the worker thread", async () => {
  using _environment = installFakeEnvironment([worker]);
  using server = installDagApi();
  await using screen = await mountDag();
  const sidebar = screen.getByRole("button", { name: "DAG orchestration", exact: true });
  await expect.element(sidebar.getByText("2", { exact: true })).toBeVisible();
  const filter = screen.getByRole("button", { name: /^Needs you/ });
  await expect.element(filter.getByText("2", { exact: true })).toBeVisible();
  expect(server.subscriptions()).toBe(1);
  await filter.click();
  await screen.getByRole("button", { name: /Question Which release branch/ }).click();
  const tray = screen.getByRole("region", { name: "Run actions that need you" });
  const topology = screen.getByRole("region", { name: "DAG topology" });
  await expect.element(tray.getByText(question.question)).toBeVisible();
  expect(tray.getByText(question.question).element().closest("article")).toHaveFocus();
  await expect.element(topology.getByText("shared · read")).toBeVisible();
  await expect.element(topology.getByText("shared · write").first()).toBeVisible();
  await expect.element(topology.getByText("worktree")).toBeVisible();
  await expect
    .poll(() =>
      [...topology.element().querySelectorAll("[data-dag-layer]")].map((layer) =>
        [...layer.querySelectorAll("code")].map((key) => key.textContent),
      ),
    )
    .toEqual([["T1"], ["T2", "T3"], ["G1"], ["T4"]]);
  await expect
    .poll(() => topology.element().querySelectorAll("svg > path[d^='M '][d*=' C ']").length)
    .toBe(5);

  await tray.getByRole("button", { name: "release/next" }).click();
  await tray.getByRole("button", { name: "Reply", exact: true }).click();
  await expect.element(tray.getByText(question.question)).not.toBeInTheDocument();
  expect(server.mutations[0]).toEqual({
    path: "/api/dag/questions/question-1/reply",
    body: { answer: "release/next" },
  });
  await expect.element(sidebar.getByText("1", { exact: true })).toBeVisible();
  await tray.getByRole("button", { name: "Retry", exact: true }).click();
  await expect.element(tray.getByRole("button", { name: "Request rework" })).toBeVisible();
  const gateHeading = tray.getByRole("heading", { name: /Release sign-off$/ });
  expect(server.mutations[1]?.path).toBe("/api/dag/tasks/T3/retry");
  await tray.getByRole("button", { name: "Request rework" }).click();
  await expect
    .element(tray.getByRole("textbox", { name: "Reason for this decision" }))
    .toHaveFocus();
  await tray.getByRole("button", { name: "Submit decision" }).click();
  await expect.element(tray.getByText("Enter a reason for this decision.")).toBeVisible();
  expect(server.mutations).toHaveLength(2);
  await tray.getByRole("textbox", { name: "Reason for this decision" }).fill("Repeat verification");
  await tray.getByRole("button", { name: "Submit decision" }).click();
  await expect.element(gateHeading).not.toBeInTheDocument();
  expect(server.mutations[2]).toEqual({
    path: "/api/dag/gates/gate-1/decide",
    body: { choice: "rework", reason: "Repeat verification" },
  });
  server.reopenGate();
  await expect.element(sidebar.getByText("1", { exact: true })).toBeVisible();
  await tray.getByRole("button", { name: "Approve", exact: true }).click();
  await expect.element(gateHeading).not.toBeInTheDocument();
  await expect.element(sidebar.getByText("1", { exact: true })).not.toBeInTheDocument();
  expect(server.mutations[3]).toEqual({
    path: "/api/dag/gates/gate-1/decide",
    body: { choice: "approve" },
  });

  await topology.getByRole("button", { name: "Survey T1" }).click();
  const drawer = screen.getByRole("complementary", { name: "Task inspector" });
  const fullThread = drawer.getByRole("link", { name: "Open full thread" });
  await expect.element(fullThread).toHaveAttribute("href", `/${ENVIRONMENT_ID}/${worker.id}`);
  await expect
    .element(drawer.getByText("Answer 0 for dag-worker.", { exact: false }))
    .toBeVisible();
  expect(drawer.element().querySelector("[data-side-chat-pane]")).not.toBeNull();
  await topology.getByRole("button", { name: "Review G1" }).click();
  await expect.element(drawer.getByText("Specification for Review")).toBeVisible();
  await expect.element(drawer.getByText("This task has no worker thread.")).toBeVisible();
  await expect.element(fullThread).not.toBeInTheDocument();
});

it("blocks cycles before creating a run and submits dependencies on existing tasks", async () => {
  using _environment = installFakeEnvironment([worker]);
  using server = installDagApi();
  await using screen = await mountDag();
  await screen.getByRole("button", { name: "New DAG", exact: true }).click();
  const dialog = page.getByRole("dialog", { name: "New DAG" });
  await dialog.getByRole("textbox", { name: "Run title" }).fill("UI run");
  await dialog.getByRole("textbox", { name: "Objective" }).fill("Create a graph");
  await dialog.getByRole("button", { name: "Add task row" }).click();
  const first = dialog.getByRole("group", { name: "Task 1", exact: true });
  const second = dialog.getByRole("group", { name: "Task 2", exact: true });
  await first.getByRole("textbox", { name: "Task key" }).fill("alpha");
  await first.getByRole("textbox", { name: "Task title" }).fill("Alpha task");
  await first.getByRole("textbox", { name: "Task specification" }).fill("Inspect the input");
  await second.getByRole("textbox", { name: "Task key" }).fill("beta");
  await second.getByRole("textbox", { name: "Task title" }).fill("Beta task");
  await second.getByRole("textbox", { name: "Task specification" }).fill("Use the output");
  await first.getByRole("checkbox", { name: "beta" }).click();
  await second.getByRole("checkbox", { name: "alpha" }).click();
  await expect
    .element(dialog.getByText("These dependencies form a cycle. Remove a dependency to continue."))
    .toBeVisible();
  await expect.element(dialog.getByRole("button", { name: "Create run" })).toBeDisabled();
  expect(server.mutations).toHaveLength(0);
  await first.getByRole("checkbox", { name: "beta" }).click();
  await dialog.getByRole("button", { name: "Create run" }).click();
  await expect.element(screen.getByRole("heading", { name: "UI run" })).toBeVisible();
  expect(server.mutations[0]).toMatchObject({
    path: "/api/dag/runs",
    body: {
      projectId: PROJECT_ID,
      title: "UI run",
      dispatchMode: "auto",
      maxConcurrency: 3,
      tasks: [
        { key: "alpha", deps: [] },
        { key: "beta", deps: ["alpha"] },
      ],
    },
  });
  await screen.getByRole("button", { name: "Add task", exact: true }).click();
  const add = page.getByRole("dialog", { name: "Add DAG tasks" });
  await add.getByRole("textbox", { name: "Task key" }).fill("gamma");
  await add.getByRole("textbox", { name: "Task title" }).fill("Gamma task");
  await add.getByRole("textbox", { name: "Task specification" }).fill("Verify the result");
  await add.getByRole("checkbox", { name: "beta" }).click();
  await add.getByRole("button", { name: "Add tasks", exact: true }).click();
  await expect.element(screen.getByRole("button", { name: "Gamma task gamma" })).toBeVisible();
  expect(server.mutations[1]).toMatchObject({
    path: "/api/dag/runs/new-run/tasks",
    body: { tasks: [{ key: "gamma", deps: ["beta"] }] },
  });
});

it("keeps later navigation and dialogs when dismissed mutations succeed", async () => {
  const created = Promise.withResolvers<void>();
  const added = Promise.withResolvers<void>();
  const createPath = "/api/dag/runs";
  const addPath = `/api/dag/runs/${otherRun.id}/tasks`;
  using _environment = installFakeEnvironment([worker]);
  using server = installDagApi({
    includeOtherRun: true,
    beforeMutation: (path) =>
      path === createPath ? created.promise : path === addPath ? added.promise : undefined,
  });
  await using screen = await mountDag();
  await screen.getByRole("button", { name: /^Release pipeline/ }).click();
  await screen.getByRole("button", { name: "New DAG", exact: true }).click();
  const create = page.getByRole("dialog", { name: "New DAG" });
  await create.getByRole("textbox", { name: "Run title" }).fill("Delayed creation");
  await create
    .getByRole("textbox", { name: "Objective" })
    .fill("Persist without changing the view");
  await create.getByRole("textbox", { name: "Task key" }).fill("prepare");
  await create.getByRole("textbox", { name: "Task title" }).fill("Prepare");
  await create.getByRole("textbox", { name: "Task specification" }).fill("Prepare inputs");
  await create.getByRole("button", { name: "Create run" }).click();
  await expect.poll(() => server.mutations[0]?.path).toBe(createPath);
  await create.getByRole("button", { name: "Cancel", exact: true }).click();
  await screen.getByRole("button", { name: /^Independent pipeline/ }).click();
  const selectedRun = screen.getByRole("heading", { name: otherRun.title });
  await expect.element(selectedRun).toBeVisible();

  created.resolve();
  await expect.element(screen.getByRole("button", { name: /^Delayed creation/ })).toBeVisible();
  await expect.element(selectedRun).toBeVisible();
  await expect
    .element(screen.getByRole("heading", { name: "Delayed creation" }))
    .not.toBeInTheDocument();

  await screen.getByRole("button", { name: "Add task", exact: true }).click();
  const add = page.getByRole("dialog", { name: "Add DAG tasks" });
  await add.getByRole("textbox", { name: "Task key" }).fill("persist");
  await add.getByRole("textbox", { name: "Task title" }).fill("Persist task");
  await add.getByRole("textbox", { name: "Task specification" }).fill("Keep the task");
  await add.getByRole("button", { name: "Add tasks", exact: true }).click();
  await expect.poll(() => server.mutations[1]?.path).toBe(addPath);
  await add.getByRole("button", { name: "Cancel", exact: true }).click();
  await screen.getByRole("button", { name: "New DAG", exact: true }).click();
  const newerSubmit = create.getByRole("button", { name: "Create run" });
  await expect.element(newerSubmit).toBeDisabled();

  added.resolve();
  await expect.element(newerSubmit).toBeEnabled();
  await create.getByRole("button", { name: "Cancel", exact: true }).click();
  await expect.element(screen.getByRole("button", { name: "Persist task persist" })).toBeVisible();
  await expect.element(selectedRun).toBeVisible();
});

it("keeps gate conflicts out of new dialogs, the inspector, and other runs", async () => {
  using _environment = installFakeEnvironment([worker]);
  using server = installDagApi({ gateConflict: true, includeOtherRun: true });
  server.reopenGate();
  await using screen = await mountDag();
  await screen.getByRole("button", { name: /^Release pipeline/ }).click();
  const tray = screen.getByRole("region", { name: "Run actions that need you" });
  await tray.getByRole("button", { name: "Request rework" }).click();
  await tray.getByRole("textbox", { name: "Reason for this decision" }).fill("Try again");
  await tray.getByRole("button", { name: "Submit decision" }).click();
  const details = screen.getByRole("region", { name: "DAG run details" });
  const conflict = details.getByRole("alert").and(details.getByText(GATE_CONFLICT));
  await expect.element(conflict).toBeVisible();

  for (const [button, title] of [
    ["New DAG", "New DAG"],
    ["Add task", "Add DAG tasks"],
  ] as const) {
    await screen.getByRole("button", { name: button, exact: true }).click();
    const dialog = page.getByRole("dialog", { name: title });
    await expect.element(dialog.getByRole("heading", { name: title })).toBeVisible();
    await expect.element(dialog.getByRole("alert")).not.toBeInTheDocument();
    await dialog.getByRole("button", { name: "Cancel", exact: true }).click();
  }
  await screen.getByRole("button", { name: "Review G1" }).click();
  const drawer = screen.getByRole("complementary", { name: "Task inspector" });
  await expect.element(drawer.getByText("Specification for Review")).toBeVisible();
  await expect.element(drawer.getByRole("alert")).not.toBeInTheDocument();
  await expect.element(conflict).toBeVisible();

  await screen.getByRole("button", { name: /^Independent pipeline/ }).click();
  await expect.element(screen.getByRole("heading", { name: otherRun.title })).toBeVisible();
  await expect.element(details.getByRole("alert")).not.toBeInTheDocument();
});

it("keeps run, inbox, and thread inspection available to a read-only session", async () => {
  using _environment = installFakeEnvironment([worker]);
  using server = installDagApi({ readOnly: true });
  await using screen = await mountDag();
  // The app intentionally keeps successful grants warm between views. Revalidate this
  // fixture's changed server session instead of inheriting the previous test's grants.
  appAtomRegistry.refresh(environmentSession.sessionStateAtom(ENVIRONMENT_ID));
  await screen.getByRole("button", { name: /^Release pipeline/ }).click();
  await expect
    .element(screen.getByText("This session is read-only.", { exact: false }))
    .toBeVisible();
  for (const name of ["New DAG", "Add task", "Cancel run"])
    await expect.element(screen.getByRole("button", { name, exact: true })).toBeDisabled();
  const tray = screen.getByRole("region", { name: "Run actions that need you" });
  await expect.element(tray.getByRole("textbox", { name: "Answer" })).toBeDisabled();
  await expect.element(tray.getByRole("button", { name: "Retry", exact: true })).toBeDisabled();
  await screen
    .getByRole("region", { name: "DAG topology" })
    .getByRole("button", { name: "Survey T1" })
    .click();
  await expect.element(screen.getByRole("link", { name: "Open full thread" })).toBeVisible();
  await expect.element(screen.getByRole("button", { name: "Reopen task" })).toBeDisabled();
  expect(server.mutations).toEqual([]);
});
