import type { DagRun, DagTask, DagTaskArtifact } from "@t3tools/dag-orchestration/contracts";
import { msg, T, useMessages } from "gt-react";

import { cancelTask, retryTask, startTask } from "~/lib/dagClient";
import { Badge } from "../ui/badge";
import { Button } from "../ui/button";
import type { DagMutation } from "./useDagData";

const statuses = {
  active: [msg("Active"), "info"],
  waiting_human: [msg("Waiting for you"), "warning"],
  completed: [msg("Completed"), "success"],
  failed: [msg("Failed"), "error"],
  cancelled: [msg("Cancelled"), "secondary"],
  pending: [msg("Waiting for dependencies"), "secondary"],
  ready: [msg("Ready"), "info"],
  running: [msg("Running"), "info"],
  waiting_answer: [msg("Waiting for an answer"), "warning"],
  waiting_gate: [msg("Waiting for a decision"), "warning"],
  needs_attention: [msg("Needs attention"), "error"],
  succeeded: [msg("Succeeded"), "success"],
  rejected: [msg("Rejected"), "error"],
} as const satisfies Record<DagTask["status"] | DagRun["status"], readonly [string, string]>;

export function DagStatusBadge({ status }: { readonly status: keyof typeof statuses }) {
  const resolve = useMessages();
  const [label, variant] = statuses[status];
  return (
    <Badge variant={variant} size="sm">
      {status === "running" && (
        <span className="size-1.5 rounded-full bg-current motion-safe:animate-pulse" />
      )}
      {resolve(label)}
    </Badge>
  );
}

export function DagDispatchBadge({ mode }: { readonly mode: DagRun["dispatchMode"] }) {
  return (
    <Badge variant="outline" size="sm">
      {mode === "auto" ? <T>Automatic</T> : <T>Coordinator</T>}
    </Badge>
  );
}

export function DagWorkspaceBadge({ task }: { readonly task: DagTask }) {
  return (
    <Badge variant="outline" size="sm">
      {task.workspaceMode === "worktree" ? (
        <T>worktree</T>
      ) : task.workspaceAccess === "read" ? (
        <T>shared · read</T>
      ) : (
        <T>shared · write</T>
      )}
    </Badge>
  );
}

export function DagLinks({ links }: { readonly links: readonly DagTaskArtifact[] }) {
  if (!links.length) return null;
  const unique = new Map(links.map((link) => [JSON.stringify([link.uri, link.label]), link]));
  return (
    <ul className="flex flex-wrap gap-x-3 gap-y-1 text-xs">
      {[...unique].map(([key, { label, uri }]) => (
        <li key={key} className="min-w-0 wrap-anywhere">
          {/^https?:\/\//i.test(uri) ? (
            <a href={uri} target="_blank" rel="noreferrer" className="underline underline-offset-2">
              {label}
            </a>
          ) : (
            <span>
              {label} <code>{uri}</code>
            </span>
          )}
        </li>
      ))}
    </ul>
  );
}

export function DagTaskActions({
  task,
  run,
  disabled,
  mutate,
}: {
  readonly task: DagTask;
  readonly run: DagRun;
  readonly disabled: boolean;
  readonly mutate: DagMutation;
}) {
  if (run.status === "cancelled") return null;
  const { status, id } = task;
  return (
    <div className="flex flex-wrap gap-1">
      {run.dispatchMode === "coordinator" && task.kind === "agent" && status === "ready" && (
        <Button
          size="xs"
          variant="outline"
          disabled={disabled}
          onClick={() => void mutate((prepared) => startTask(prepared, id))}
        >
          <T>Start</T>
        </Button>
      )}
      {task.kind === "agent" && (status === "failed" || status === "needs_attention") && (
        <Button
          size="xs"
          variant="outline"
          disabled={disabled}
          onClick={() => void mutate((prepared) => retryTask(prepared, id))}
        >
          <T>Retry</T>
        </Button>
      )}
      {status !== "succeeded" &&
        status !== "failed" &&
        status !== "rejected" &&
        status !== "cancelled" && (
          <Button
            size="xs"
            variant="ghost"
            disabled={disabled}
            onClick={() => void mutate((prepared) => cancelTask(prepared, id))}
          >
            <T>Cancel</T>
          </Button>
        )}
    </div>
  );
}
