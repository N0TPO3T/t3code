import type { EnvironmentId } from "@t3tools/contracts";
import type { DagRunSnapshot, DagTask } from "@t3tools/dag-orchestration/contracts";
import { Link } from "@tanstack/react-router";
import { T, useGT } from "gt-react";
import { ExternalLinkIcon, XIcon } from "lucide-react";
import { lazy, Suspense, useState } from "react";

import { useMediaQuery } from "~/hooks/useMediaQuery";
import { sendToTask } from "~/lib/dagClient";
import { buildThreadRouteParams } from "~/threadRoutes";
import { Button } from "../ui/button";
import { Dialog, DialogPopup, DialogTitle } from "../ui/dialog";
import { Input } from "../ui/input";
import { DagLinks, DagStatusBadge, DagTaskActions, DagWorkspaceBadge } from "./DagPresentation";
import type { DagMutation } from "./useDagData";

const WorkflowThreadPane = lazy(() => import("../workflows/WorkflowThreadPane"));

export function DagThreadDrawer({
  task,
  snapshot,
  environmentId,
  onClose,
  disabled,
  error,
  mutate,
}: {
  readonly task: DagTask;
  readonly snapshot: DagRunSnapshot;
  readonly environmentId: EnvironmentId;
  readonly onClose: () => void;
  readonly disabled: boolean;
  readonly error: Error | null;
  readonly mutate: DagMutation;
}) {
  const gt = useGT();
  const wide = useMediaQuery("lg");
  const [message, setMessage] = useState("");
  const { run } = snapshot;
  const threadRef = task.threadId === null ? null : { environmentId, threadId: task.threadId };
  const gate = snapshot.gates.find(({ taskId }) => taskId === task.id);
  const parents = new Set(
    snapshot.deps
      .filter(({ taskId }) => taskId === task.id)
      .map(({ dependsOnTaskId }) => dependsOnTaskId),
  );
  const dependencies = snapshot.tasks.filter(({ id }) => parents.has(id));
  const reopen =
    task.status === "succeeded" || task.status === "failed" || task.status === "needs_attention";
  const sendDisabled =
    disabled || run.status === "cancelled" || !(reopen || task.status === "running");
  const heading = wide ? (
    <h2 className="truncate text-sm font-semibold">{task.title}</h2>
  ) : (
    <DialogTitle>
      <span className="block truncate">{task.title}</span>
    </DialogTitle>
  );
  const content = (
    <>
      <header className="flex shrink-0 items-start gap-2 border-b border-border p-3">
        <div className="min-w-0 flex-1">
          {heading}
          <div className="mt-1 flex flex-wrap items-center gap-1.5">
            <code className="text-xs text-muted-foreground">{task.key}</code>
            <DagStatusBadge status={task.status} />
            <DagWorkspaceBadge task={task} />
          </div>
        </div>
        <Button
          size="icon-sm"
          variant="ghost"
          aria-label={gt`Close task inspector`}
          onClick={onClose}
        >
          <XIcon />
        </Button>
      </header>
      <div className="max-h-[45%] shrink-0 space-y-2 overflow-y-auto border-b border-border p-3 text-xs">
        <div className="flex flex-wrap items-center gap-1">
          {threadRef && (
            <Button
              size="xs"
              variant="outline"
              render={
                <Link to="/$environmentId/$threadId" params={buildThreadRouteParams(threadRef)} />
              }
            >
              <ExternalLinkIcon />
              <T>Open full thread</T>
            </Button>
          )}
          <DagTaskActions task={task} run={run} disabled={disabled} mutate={mutate} />
        </div>
        {error && (
          <p role="alert" className="text-destructive-foreground">
            {error.message}
          </p>
        )}
        <dl className="space-y-2 wrap-anywhere">
          <div>
            <dt className="font-semibold">
              <T>Task specification</T>
            </dt>
            <dd className="whitespace-pre-wrap text-muted-foreground">{task.spec}</dd>
          </div>
          {dependencies.length > 0 && (
            <div>
              <dt className="font-semibold">
                <T>Dependencies</T>
              </dt>
              <dd className="text-muted-foreground">
                {dependencies.map(({ key }) => key).join(", ")}
              </dd>
            </div>
          )}
          {task.resultSummary && (
            <div>
              <dt className="font-semibold">
                <T>Result summary</T>
              </dt>
              <dd className="whitespace-pre-wrap text-muted-foreground">{task.resultSummary}</dd>
            </div>
          )}
          {task.errorDetail && (
            <div>
              <dt className="font-semibold">
                <T>Error details</T>
              </dt>
              <dd className="whitespace-pre-wrap text-destructive-foreground">
                {task.errorDetail}
              </dd>
            </div>
          )}
          {task.artifacts.length > 0 && (
            <div>
              <dt className="font-semibold">
                <T>Artifacts</T>
              </dt>
              <dd>
                <DagLinks links={task.artifacts} />
              </dd>
            </div>
          )}
          {gate && (
            <div>
              <dt className="font-semibold">
                <T>Decision gate</T>
              </dt>
              <dd className="space-y-1 text-muted-foreground">
                <p>{gate.title}</p>
                <p className="whitespace-pre-wrap">{gate.prompt}</p>
                <p>{gate.choices.map(({ label }) => label).join(", ")}</p>
                {gate.decisionReason && <p>{gate.decisionReason}</p>}
                <DagLinks links={gate.links} />
              </dd>
            </div>
          )}
        </dl>
        {threadRef && (
          <form
            className="flex gap-1.5"
            onSubmit={async (event) => {
              event.preventDefault();
              if (sendDisabled || !message.trim()) return;
              const sent = await mutate((prepared) =>
                sendToTask(prepared, task.id, { message: message.trim(), reopen }),
              );
              if (sent) setMessage("");
            }}
          >
            <Input
              aria-label={gt`Message to worker`}
              value={message}
              className="min-w-0 flex-1"
              disabled={sendDisabled}
              onChange={(event) => setMessage(event.target.value)}
            />
            <Button size="sm" type="submit" disabled={sendDisabled || !message.trim()}>
              {reopen ? <T>Reopen task</T> : <T>Send</T>}
            </Button>
          </form>
        )}
      </div>
      {threadRef ? (
        <Suspense
          fallback={
            <p className="p-3 text-xs text-muted-foreground" role="status">
              <T>Loading worker thread…</T>
            </p>
          }
        >
          <WorkflowThreadPane
            key={threadRef.threadId}
            viaEnvironmentId={environmentId}
            threadRef={threadRef}
          />
        </Suspense>
      ) : (
        <p className="p-3 text-xs text-muted-foreground">
          <T>This task has no worker thread.</T>
        </p>
      )}
    </>
  );
  return wide ? (
    <aside
      aria-label={gt`Task inspector`}
      className="flex h-full w-[min(42vw,38rem)] min-w-80 shrink-0 flex-col border-s border-border bg-background"
    >
      {content}
    </aside>
  ) : (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open) onClose();
      }}
    >
      <DialogPopup
        showCloseButton={false}
        bottomStickOnMobile={false}
        className="flex h-full w-full max-w-none flex-col overflow-hidden"
      >
        {content}
      </DialogPopup>
    </Dialog>
  );
}
