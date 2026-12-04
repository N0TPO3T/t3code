---
name: t3-dag
description: Coordinate native T3 agent threads with dependency graphs, worker questions, and decision gates.
---

# T3 DAG orchestration

## Coordinator

From a T3 thread, call `t3_dag` with `action: "run_create"`, `title`, `objective`, and optional `tasks`. The calling thread becomes the coordinator. To extend the graph, call `task_add` with `runId` and more `tasks`; each `deps` entry can be a task key or ID. Give each task a unique `key`, `title`, and concrete `spec` with acceptance criteria. Keep dependencies explicit so a join waits for all of its inputs.

```json
{
  "action": "run_create",
  "title": "Improve search",
  "objective": "Validate and ship a relevant result ranking change",
  "tasks": [
    {
      "key": "inspect",
      "title": "Inspect ranking",
      "spec": "Find the smallest correct ranking change and report affected files.",
      "workspaceAccess": "read"
    },
    {
      "key": "approve",
      "kind": "gate",
      "title": "Approve ranking plan",
      "spec": "Review the proposed ranking change.",
      "deps": ["inspect"]
    },
    {
      "key": "implement",
      "title": "Implement and verify",
      "spec": "Apply the approved ranking change and run focused tests.",
      "deps": ["approve"]
    }
  ]
}
```

- `dispatchMode: "auto"` starts ready agent tasks. For manual control, choose `"coordinator"` and call `task_start` with `taskId` after a ready notification. Use `run_show` to inspect status and launch errors.
- `workspaceMode: "shared"` runs from the project root. Shared writers serialize across runs in a project. Set `workspaceAccess: "read"` for research or review that writes no files. Set `workspaceMode: "worktree"` only if concurrent edits need isolation; plan how to integrate their results.
- Omit `model` to inherit the coordinator's selection. To override it, use a configured instance and one of its model IDs, e.g. `{"instanceId":"omp","model":"openai-codex/gpt-5.6-luna"}` or `{"instanceId":"codex","model":"gpt-6.1-sol"}`. The worker cannot exceed the coordinator's permission modes.
- Answer a coordinator question with `reply` (`questionId`, `answer`), or `escalate_question` (`questionId`) if only the user can decide. `send` can steer, queue, or restart work; `reopen: true` starts follow-up work on a settled worker.
- A `kind: "gate"` node opens after its dependencies succeed and blocks dependents. Gates default to the user. Set `gate.owner: "coordinator"` for a coordinator decision with `gate_decide` (`gateId`, `choice`, optional `reason`). `approve` unlocks; `reject` blocks; `rework` sends the reason to upstream workers and reopens the gate after they finish again. Use `gate.reworkTargets` to name which direct upstream agents should redo their work.

## Worker

Use the `taskId` from your initial prompt. The prompt includes dependency summaries, artifacts, and thread IDs.

- If blocked, call `ask` with `taskId`, `to: "coordinator"` or `"user"`, `question`, and optional `choices`, then end the turn. The server queues the answer as a new message in your thread; don't poll or call `task_done` while waiting.
- To pause for a decision, call `gate_open` with `runId`, `taskId`, `title`, and `prompt`; then end the turn. The decision will arrive in your thread.
- When done, call `task_done` with `taskId`, `outcome: "succeeded"` or `"failed"`, `summary`, and optional `artifacts: [{"label":"Test report","uri":"path/to/report"}]`. End the turn without further edits. Unless `completionPolicy` is `"turn_end"`, stopping without `task_done` requires coordinator attention and does not unblock dependents.
