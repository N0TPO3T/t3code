import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as C from "./contracts.ts";
import { validateDagEdges } from "./graph.ts";

const migration = [
  `CREATE TABLE dag_runs (
    id TEXT PRIMARY KEY, title TEXT NOT NULL, objective TEXT NOT NULL, project_id TEXT NOT NULL,
    coordinator_thread_id TEXT, dispatch_mode TEXT NOT NULL DEFAULT 'auto',
    max_concurrency INTEGER NOT NULL DEFAULT 3 CHECK (max_concurrency > 0), status TEXT NOT NULL,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL, ended_at TEXT
  )`,
  `CREATE TABLE dag_tasks (
    id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES dag_runs(id) ON DELETE CASCADE,
    key TEXT NOT NULL, kind TEXT NOT NULL, title TEXT NOT NULL, spec TEXT NOT NULL, status TEXT NOT NULL,
    provider_instance_id TEXT, model TEXT, model_options_json TEXT, runtime_mode TEXT, interaction_mode TEXT,
    workspace_mode TEXT NOT NULL DEFAULT 'shared', workspace_access TEXT NOT NULL DEFAULT 'write',
    completion_policy TEXT NOT NULL DEFAULT 'explicit', thread_id TEXT, active_run_id TEXT,
    attempt INTEGER NOT NULL DEFAULT 0, result_summary TEXT, artifacts_json TEXT, error_detail TEXT,
    created_at TEXT NOT NULL, started_at TEXT, ended_at TEXT, UNIQUE(run_id, key), UNIQUE(run_id, id)
  )`,
  `CREATE TABLE dag_task_deps (
    run_id TEXT NOT NULL REFERENCES dag_runs(id) ON DELETE CASCADE,
    task_id TEXT NOT NULL, depends_on_task_id TEXT NOT NULL, PRIMARY KEY(task_id, depends_on_task_id),
    FOREIGN KEY(run_id, task_id) REFERENCES dag_tasks(run_id,id) ON DELETE CASCADE,
    FOREIGN KEY(run_id, depends_on_task_id) REFERENCES dag_tasks(run_id,id) ON DELETE CASCADE
  )`,
  `CREATE TABLE dag_questions (
    id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES dag_runs(id) ON DELETE CASCADE,
    task_id TEXT NOT NULL, from_thread_id TEXT NOT NULL, target TEXT NOT NULL, question TEXT NOT NULL,
    choices_json TEXT, context_json TEXT, status TEXT NOT NULL, answer TEXT, answered_by TEXT,
    created_at TEXT NOT NULL, answered_at TEXT,
    FOREIGN KEY(run_id, task_id) REFERENCES dag_tasks(run_id,id) ON DELETE CASCADE
  )`,
  `CREATE TABLE dag_gates (
    id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES dag_runs(id) ON DELETE CASCADE,
    task_id TEXT NOT NULL, owner TEXT NOT NULL DEFAULT 'user', title TEXT NOT NULL, prompt TEXT NOT NULL,
    choices_json TEXT NOT NULL, rework_target_task_ids_json TEXT, links_json TEXT,
    status TEXT NOT NULL, decision_choice TEXT, decision_reason TEXT, decided_by TEXT,
    created_at TEXT NOT NULL, opened_at TEXT, decided_at TEXT,
    FOREIGN KEY(run_id, task_id) REFERENCES dag_tasks(run_id,id) ON DELETE CASCADE
  )`,
  `CREATE INDEX dag_runs_status ON dag_runs(status, created_at)`,
  `CREATE INDEX dag_tasks_thread ON dag_tasks(thread_id) WHERE thread_id IS NOT NULL`,
  `CREATE INDEX dag_tasks_status ON dag_tasks(status, run_id)`,
  `CREATE INDEX dag_deps_run ON dag_task_deps(run_id)`,
  `CREATE INDEX dag_deps_upstream ON dag_task_deps(run_id, depends_on_task_id)`,
  `CREATE INDEX dag_questions_run ON dag_questions(run_id, created_at)`,
  `CREATE INDEX dag_questions_inbox ON dag_questions(target, status, created_at)`,
  `CREATE INDEX dag_gates_run ON dag_gates(run_id, created_at)`,
  `CREATE INDEX dag_gates_inbox ON dag_gates(owner, status, created_at)`,
  `CREATE UNIQUE INDEX dag_question_wait ON dag_questions(task_id) WHERE status IN ('open','escalated')`,
  `CREATE UNIQUE INDEX dag_gate_wait ON dag_gates(task_id) WHERE status IN ('pending','open')`,
];

export class DagConflict extends Schema.TaggedError<
  DagConflict,
  { readonly brand: unique symbol }
>()("DagConflict", {
  message: Schema.String,
}) {}
export class DagNotFound extends Schema.TaggedError<
  DagNotFound,
  { readonly brand: unique symbol }
>()("DagNotFound", {
  id: Schema.String,
}) {
  override get message() {
    return `DAG resource ${this.id} does not exist.`;
  }
}

const snake = (name: string) => name.replace(/[A-Z]/g, (char) => `_${char.toLowerCase()}`);
const camel = (name: string) => name.replace(/_([a-z])/g, (_, char: string) => char.toUpperCase());
const columns = (record: object) =>
  Object.fromEntries(Object.entries(record).map(([key, value]) => [snake(key), value]));
const rowFields = (row: Record<string, unknown>) =>
  Object.fromEntries(Object.entries(row).map(([key, value]) => [camel(key), value]));
const asJson = (value: unknown) => (value == null ? null : JSON.stringify(value));
const fromJson = (value: unknown): unknown =>
  typeof value === "string" ? JSON.parse(value) : null;
const runRow = Schema.decodeUnknownSync(C.DagRun);
const decodeTask = Schema.decodeUnknownSync(C.DagTask);
const decodeQuestion = Schema.decodeUnknownSync(C.DagQuestion);
const decodeGate = Schema.decodeUnknownSync(C.DagGate);
const depRow = Schema.decodeUnknownSync(C.DagTaskDep);
const taskRow = (row: Record<string, unknown>) =>
  decodeTask({
    ...rowFields(row),
    model:
      row.provider_instance_id == null
        ? null
        : {
            instanceId: row.provider_instance_id,
            model: row.model,
            ...(row.model_options_json == null
              ? {}
              : { options: fromJson(row.model_options_json) }),
          },
    artifacts: fromJson(row.artifacts_json) ?? [],
  });
const questionRow = (row: Record<string, unknown>) =>
  decodeQuestion({
    ...rowFields(row),
    choices: fromJson(row.choices_json) ?? [],
    context: fromJson(row.context_json),
  });
const gateRow = (row: Record<string, unknown>) =>
  decodeGate({
    ...rowFields(row),
    choices: fromJson(row.choices_json),
    links: fromJson(row.links_json) ?? [],
    reworkTargetTaskIds: fromJson(row.rework_target_task_ids_json),
  });
const taskColumns = ({ model, artifacts, ...task }: Partial<C.DagTask>) => ({
  ...columns(task),
  ...(model === undefined
    ? {}
    : {
        provider_instance_id: model?.instanceId ?? null,
        model: model?.model ?? null,
        model_options_json: asJson(model?.options),
      }),
  ...(artifacts === undefined ? {} : { artifacts_json: asJson(artifacts) }),
});
const questionColumns = ({ choices, context, ...q }: Partial<C.DagQuestion>) => ({
  ...columns(q),
  ...(choices === undefined ? {} : { choices_json: asJson(choices) }),
  ...(context === undefined ? {} : { context_json: asJson(context) }),
});
const gateColumns = ({ choices, reworkTargetTaskIds, links, ...gate }: Partial<C.DagGate>) => ({
  ...columns(gate),
  ...(choices === undefined ? {} : { choices_json: asJson(choices) }),
  ...(links === undefined ? {} : { links_json: asJson(links) }),
  ...(reworkTargetTaskIds === undefined
    ? {}
    : { rework_target_task_ids_json: asJson(reworkTargetTaskIds) }),
});

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`PRAGMA busy_timeout = 5000`;
  yield* sql`PRAGMA foreign_keys = ON`;
  yield* sql`PRAGMA journal_mode = WAL`;
  yield* sql.withTransaction(
    Effect.gen(function* () {
      yield* sql`CREATE TABLE IF NOT EXISTS dag_schema_migrations (version INTEGER PRIMARY KEY)`;
      const versions = yield* sql<{
        version: number;
      }>`SELECT version FROM dag_schema_migrations ORDER BY version`;
      if (versions.length === 1 && versions[0]?.version === 1) return;
      if (versions.length)
        return yield* new DagConflict({ message: "Unsupported DAG database version." });
      for (const statement of migration) yield* sql.unsafe(statement);
      yield* sql`INSERT INTO dag_schema_migrations VALUES (1)`;
    }),
  );

  const getRun = Effect.fn("DagStore.getRun")(function* (id: C.DagRunId) {
    const [row] = yield* sql`SELECT * FROM dag_runs WHERE id = ${id}`;
    if (!row) return yield* new DagNotFound({ id });
    return runRow(rowFields(row));
  });
  const getTask = Effect.fn("DagStore.getTask")(function* (id: C.DagTaskId) {
    const [row] = yield* sql`SELECT * FROM dag_tasks WHERE id = ${id}`;
    if (!row) return yield* new DagNotFound({ id });
    return taskRow(row);
  });
  const getQuestion = Effect.fn("DagStore.getQuestion")(function* (id: C.DagQuestionId) {
    const [row] = yield* sql`SELECT * FROM dag_questions WHERE id = ${id}`;
    if (!row) return yield* new DagNotFound({ id });
    return questionRow(row);
  });
  const getGate = Effect.fn("DagStore.getGate")(function* (id: C.DagGateId) {
    const [row] = yield* sql`SELECT * FROM dag_gates WHERE id = ${id}`;
    if (!row) return yield* new DagNotFound({ id });
    return gateRow(row);
  });
  const getRunSnapshot = Effect.fn("DagStore.getRunSnapshot")(function* (runId: C.DagRunId) {
    const run = yield* getRun(runId);
    const tasks = (yield* sql`SELECT * FROM dag_tasks WHERE run_id = ${runId} ORDER BY rowid`).map(
      taskRow,
    );
    const deps =
      (yield* sql`SELECT * FROM dag_task_deps WHERE run_id = ${runId} ORDER BY rowid`).map((row) =>
        depRow(rowFields(row)),
      );
    const questions =
      (yield* sql`SELECT * FROM dag_questions WHERE run_id = ${runId} ORDER BY rowid`).map(
        questionRow,
      );
    const gates = (yield* sql`SELECT * FROM dag_gates WHERE run_id = ${runId} ORDER BY rowid`).map(
      gateRow,
    );
    return { run, tasks, deps, questions, gates } satisfies C.DagRunSnapshot;
  }, sql.withTransaction);
  const addTasks = Effect.fn("DagStore.addTasks")(function* (
    runId: C.DagRunId,
    tasks: readonly C.DagTask[],
    deps: readonly C.DagTaskDep[],
    gates: readonly C.DagGate[],
  ) {
    const snapshot = yield* getRunSnapshot(runId);
    const allTasks = [...snapshot.tasks, ...tasks];
    if (
      snapshot.run.status === "cancelled" ||
      tasks.some((task) => task.runId !== runId) ||
      new Set(allTasks.map((task) => task.key)).size !== allTasks.length ||
      new Set(allTasks.map((task) => task.id)).size !== allTasks.length
    ) {
      return yield* new DagConflict({
        message: "Cannot add duplicate or foreign tasks, or modify a cancelled run.",
      });
    }
    const mutable = new Set(
      [...snapshot.tasks.filter((task) => task.status === "pending"), ...tasks].map(
        (task) => task.id,
      ),
    );
    if (deps.some((dep) => dep.runId !== runId || !mutable.has(dep.taskId))) {
      return yield* new DagConflict({
        message: "Dependencies can only be added to pending tasks in this run.",
      });
    }
    yield* Effect.try({
      try: () => validateDagEdges(allTasks, [...snapshot.deps, ...deps]),
      catch: (error) => new DagConflict({ message: String(error) }),
    });
    for (const task of tasks) yield* sql`INSERT INTO dag_tasks ${sql.insert(taskColumns(task))}`;
    for (const dep of deps) yield* sql`INSERT INTO dag_task_deps ${sql.insert(columns(dep))}`;
    for (const gate of gates) yield* sql`INSERT INTO dag_gates ${sql.insert(gateColumns(gate))}`;
  }, sql.withTransaction);
  const createRun = Effect.fn("DagStore.createRun")(function* (
    run: C.DagRun,
    tasks: readonly C.DagTask[] = [],
    deps: readonly C.DagTaskDep[] = [],
    gates: readonly C.DagGate[] = [],
  ) {
    yield* sql`INSERT INTO dag_runs ${sql.insert(columns(run))}`;
    if (tasks.length || deps.length || gates.length) yield* addTasks(run.id, tasks, deps, gates);
  }, sql.withTransaction);
  const setRunStatus = Effect.fn("DagStore.setRunStatus")(function* (
    id: C.DagRunId,
    status: C.DagRun["status"],
    now: string,
  ) {
    const endedAt = status === "active" || status === "waiting_human" ? null : now;
    yield* sql`UPDATE dag_runs SET status = ${status}, updated_at = ${now}, ended_at = ${endedAt} WHERE id = ${id}`;
  });
  const transitionTask = Effect.fn("DagStore.transitionTask")(function* (
    id: C.DagTaskId,
    expected: C.DagTask["status"],
    patch: Partial<Omit<C.DagTask, "id" | "runId" | "key" | "kind">>,
  ) {
    const [row] =
      yield* sql`UPDATE dag_tasks SET ${sql.update(taskColumns(patch))} WHERE id = ${id} AND status = ${expected} RETURNING *`;
    if (!row) return yield* new DagConflict({ message: `Task ${id} is no longer ${expected}.` });
    return taskRow(row);
  });
  const createQuestion = Effect.fn("DagStore.createQuestion")(function* (question: C.DagQuestion) {
    yield* transitionTask(question.taskId, "running", { status: "waiting_answer" });
    yield* sql`INSERT INTO dag_questions ${sql.insert(questionColumns(question))}`;
    return question;
  }, sql.withTransaction);
  const escalateQuestion = Effect.fn("DagStore.escalateQuestion")(function* (id: C.DagQuestionId) {
    const [row] =
      yield* sql`UPDATE dag_questions SET target = 'user', status = 'escalated' WHERE id = ${id} AND status = 'open' AND target = 'coordinator' RETURNING *`;
    if (!row)
      return yield* new DagConflict({ message: `Question ${id} is not open for the coordinator.` });
    return questionRow(row);
  });
  const replyQuestion = Effect.fn("DagStore.replyQuestion")(function* (
    id: C.DagQuestionId,
    answer: string,
    answeredBy: C.DagQuestion["target"],
    now: string,
  ) {
    const [row] =
      yield* sql`UPDATE dag_questions SET status = 'answered', answer = ${answer}, answered_by = ${answeredBy}, answered_at = ${now}
      WHERE id = ${id} AND status IN ('open','escalated') AND target = ${answeredBy} RETURNING *`;
    if (!row)
      return yield* new DagConflict({ message: `Question ${id} is not open for ${answeredBy}.` });
    const question = questionRow(row);
    yield* transitionTask(question.taskId, "waiting_answer", {
      status: "running",
      activeRunId: null,
    });
    return question;
  }, sql.withTransaction);
  const closeWaits = Effect.fn("DagStore.closeWaits")(function* (taskId: C.DagTaskId) {
    yield* sql`UPDATE dag_questions SET status = 'withdrawn' WHERE task_id = ${taskId} AND status IN ('open','escalated')`;
    yield* sql`UPDATE dag_gates SET status = 'cancelled' WHERE task_id = ${taskId} AND status IN ('pending','open')`;
  }, sql.withTransaction);
  const createGate = Effect.fn("DagStore.createGate")(function* (gate: C.DagGate) {
    yield* sql`INSERT INTO dag_gates ${sql.insert(gateColumns(gate))}`;
  });
  const transitionGate = Effect.fn("DagStore.transitionGate")(function* (
    id: C.DagGateId,
    expected: C.DagGate["status"],
    patch: Partial<Omit<C.DagGate, "id" | "runId" | "taskId">>,
  ) {
    const [row] =
      yield* sql`UPDATE dag_gates SET ${sql.update(gateColumns(patch))} WHERE id = ${id} AND status = ${expected} RETURNING *`;
    if (!row) return yield* new DagConflict({ message: `Gate ${id} is no longer ${expected}.` });
    return gateRow(row);
  });
  const listRuns = Effect.fn("DagStore.listRuns")(function* () {
    return (yield* sql`SELECT * FROM dag_runs ORDER BY rowid DESC`).map((row) =>
      runRow(rowFields(row)),
    );
  });
  const listActiveRuns = Effect.fn("DagStore.listActiveRuns")(function* () {
    return (yield* sql`SELECT * FROM dag_runs WHERE status IN ('active','waiting_human') ORDER BY rowid`).map(
      (row) => runRow(rowFields(row)),
    );
  });
  const listRecoverableTasks = Effect.fn("DagStore.listRecoverableTasks")(function* () {
    return (yield* sql`SELECT * FROM dag_tasks WHERE status = 'running' ORDER BY rowid`).map(
      taskRow,
    );
  });
  const findThreadTask = Effect.fn("DagStore.findThreadTask")(function* (threadId: string) {
    const [row] = yield* sql`SELECT * FROM dag_tasks WHERE thread_id = ${threadId}`;
    return row ? taskRow(row) : undefined;
  });
  const listProjectActiveTasks = Effect.fn("DagStore.listProjectActiveTasks")(function* (
    projectId: string,
  ) {
    return (yield* sql`SELECT t.* FROM dag_tasks t JOIN dag_runs r ON r.id = t.run_id
      WHERE r.project_id = ${projectId} AND t.kind = 'agent' AND t.status IN ('running','waiting_answer','waiting_gate')`).map(
      taskRow,
    );
  });
  const listInbox = Effect.fn("DagStore.listInbox")(function* (target: C.DagQuestion["target"]) {
    return {
      questions:
        (yield* sql`SELECT * FROM dag_questions WHERE target = ${target} AND status IN ('open','escalated') ORDER BY rowid`).map(
          questionRow,
        ),
      gates:
        (yield* sql`SELECT * FROM dag_gates WHERE owner = ${target} AND status = 'open' ORDER BY rowid`).map(
          gateRow,
        ),
    } satisfies C.DagInboxSnapshot;
  }, sql.withTransaction);
  return {
    getRun,
    getTask,
    getQuestion,
    getGate,
    getRunSnapshot,
    addTasks,
    createRun,
    setRunStatus,
    transitionTask,
    createQuestion,
    escalateQuestion,
    replyQuestion,
    closeWaits,
    createGate,
    transitionGate,
    listRuns,
    listActiveRuns,
    listRecoverableTasks,
    findThreadTask,
    listProjectActiveTasks,
    listInbox,
    transaction: sql.withTransaction,
  };
});

export class DagStore extends Context.Service<DagStore, Effect.Success<typeof make>>()(
  "@t3tools/dag-orchestration/store/DagStore",
) {}
export const layer = (filename: string) =>
  Layer.effect(DagStore, make).pipe(
    Layer.provide(NodeSqliteClient.layer({ filename, writerWorker: filename !== ":memory:" })),
  );
