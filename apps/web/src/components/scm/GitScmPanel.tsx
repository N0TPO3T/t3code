import type { PreparedConnection } from "@t3tools/client-runtime/connection";
import {
  AuthOrchestrationReadScope,
  AuthSourceControlWriteScope,
  type EnvironmentId,
} from "@t3tools/contracts";
import * as Option from "effect/Option";
import { T, useGT, Var } from "gt-react";
import { ArrowDownIcon, ArrowUpIcon, GitBranchIcon, RefreshCwIcon } from "lucide-react";
import { useState } from "react";

import {
  AlertDialog,
  AlertDialogClose,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogPopup,
  AlertDialogTitle,
} from "~/components/ui/alert-dialog";
import { Button } from "~/components/ui/button";
import { Textarea } from "~/components/ui/textarea";
import * as scm from "~/lib/scmClient";
import { useEnvironmentScope, usePreparedConnection } from "~/state/session";
import { GitScmBranchPicker } from "./GitScmBranchPicker";
import { GitScmDiffPreview } from "./GitScmDiffPreview";
import { GitScmFileList } from "./GitScmFileList";
import { type ScmSelection, useGitScm } from "./useGitScm";

interface GitScmPanelProps {
  environmentId: EnvironmentId;
  cwd: string | null;
  workspaceRevision: string | null;
  workspaceMutationId: string | null;
}

export default function GitScmPanel(props: GitScmPanelProps) {
  const { environmentId, cwd } = props;
  const prepared = Option.getOrNull(usePreparedConnection(environmentId));
  const canRead = useEnvironmentScope(environmentId, AuthOrchestrationReadScope);
  const canWrite = useEnvironmentScope(environmentId, AuthSourceControlWriteScope);
  if (cwd === null)
    return (
      <GitScmEmpty>
        <T>Open a workspace to use Git.</T>
      </GitScmEmpty>
    );
  if (!canRead)
    return (
      <GitScmEmpty>
        <T>This session cannot read source control.</T>
      </GitScmEmpty>
    );
  if (prepared === null)
    return (
      <GitScmEmpty>
        <T>Connecting to the Git workspace…</T>
      </GitScmEmpty>
    );
  return (
    <ConnectedGitScmPanel
      {...props}
      key={JSON.stringify([environmentId, cwd])}
      cwd={cwd}
      prepared={prepared}
      canWrite={canWrite}
    />
  );
}

function GitScmEmpty({ children }: { children: React.ReactNode }) {
  return (
    <div className="m-auto flex flex-col items-center gap-2 p-4 text-center text-sm text-muted-foreground">
      <GitBranchIcon aria-hidden className="size-5" />
      {children}
    </div>
  );
}

function ConnectedGitScmPanel(
  props: Omit<GitScmPanelProps, "cwd"> & {
    cwd: string;
    prepared: PreparedConnection;
    canWrite: boolean;
  },
) {
  const gt = useGT();
  const { cwd, prepared, canWrite, workspaceRevision, workspaceMutationId } = props;
  const {
    status,
    branches,
    statusError,
    branchError,
    mutationError,
    busy,
    refreshId,
    refresh,
    mutate,
  } = useGitScm(props);
  const [message, setMessage] = useState("");
  const [commitResult, setCommitResult] = useState<{
    commitSha: string;
    pushError: string | null;
  } | null>(null);
  const [selected, setSelected] = useState<ScmSelection | null>(null);
  const [discard, setDiscard] = useState<scm.ScmFileEntry | null>(null);
  const writesDisabled = !canWrite || busy;
  const stagedCount = status?.staged.length ?? 0;
  const unstagedCount = status?.unstaged.length ?? 0;
  const stageAll = stagedCount === 0 && unstagedCount > 0;
  const hasConflicts = status?.hasConflicts === true;
  const commitDisabled =
    writesDisabled || hasConflicts || stagedCount + unstagedCount === 0 || message.trim() === "";
  const pushDisabled = writesDisabled || status?.hasPrimaryRemote !== true || status.isDetached;
  const activeSelection =
    selected !== null && status?.[selected.scope].some((entry) => entry.path === selected.path)
      ? selected
      : null;
  const discardStillMatches =
    discard !== null &&
    status?.unstaged.some(
      (entry) =>
        entry.path === discard.path &&
        (entry.code === "?") === (discard.code === "?") &&
        entry.code !== "U",
    ) === true;

  function run(action: () => Promise<scm.ScmStatus>) {
    setCommitResult(null);
    void mutate(action);
  }

  function changeFile(selection: ScmSelection) {
    run(async () => {
      const operation = selection.scope === "staged" ? scm.unstage : scm.stage;
      const next = await operation(prepared, { cwd, paths: [selection.path] });
      const otherScope = selection.scope === "staged" ? "unstaged" : "staged";
      setSelected((current) =>
        current?.path === selection.path &&
        current.scope === selection.scope &&
        !next[selection.scope].some((entry) => entry.path === selection.path)
          ? next[otherScope].some((entry) => entry.path === selection.path)
            ? { scope: otherScope, path: selection.path }
            : null
          : current,
      );
      return next;
    });
  }

  function submitCommit(push: boolean) {
    if (commitDisabled || (push && pushDisabled)) return;
    run(async () => {
      const result = await scm.commit(prepared, { cwd, message, stageAll, push });
      setMessage("");
      setCommitResult({ commitSha: result.commitSha, pushError: result.pushError });
      return result.status;
    });
  }

  return (
    <div
      className="@container flex h-full min-h-0 min-w-0 flex-col bg-background text-foreground"
      aria-label={gt`Git source control`}
    >
      <header className="flex shrink-0 flex-wrap items-center justify-between gap-1.5 border-b border-border px-2 py-1.5">
        {status?.isRepo ? (
          <div className="min-w-0 max-w-full @max-[280px]:w-full">
            <GitScmBranchPicker
              status={status}
              branches={branches}
              error={branchError}
              disabled={writesDisabled}
              onSwitch={(branch) => run(() => scm.switchBranch(prepared, { cwd, branch }))}
              onCreate={(branch) => run(() => scm.createBranch(prepared, { cwd, branch }))}
            />
          </div>
        ) : null}
        <div className="ml-auto flex min-w-0 flex-wrap items-center gap-0.5 @max-[280px]:ml-0">
          {status?.isRepo ? (
            <>
              <Button
                size="compact"
                variant="ghost"
                disabled={pushDisabled || status.upstream === null}
                onClick={() => run(async () => (await scm.pull(prepared, cwd)).scmStatus)}
              >
                <ArrowDownIcon aria-hidden />
                <T>Pull</T>
                {status.behind > 0 ? (
                  <span className="rounded bg-muted px-1 font-mono text-info-foreground">
                    ↓{status.behind}
                  </span>
                ) : null}
              </Button>
              <Button
                size="compact"
                variant="ghost"
                disabled={pushDisabled || status.isUnborn}
                onClick={() => run(() => scm.push(prepared, cwd))}
              >
                <ArrowUpIcon aria-hidden />
                <T>Push</T>
                {status.ahead > 0 ? (
                  <span className="rounded bg-muted px-1 font-mono text-success-foreground">
                    ↑{status.ahead}
                  </span>
                ) : null}
              </Button>
              <Button
                size="compact"
                variant="ghost"
                disabled={writesDisabled || !status.hasPrimaryRemote}
                onClick={() => run(() => scm.fetchRemote(prepared, cwd))}
              >
                <T>Fetch</T>
              </Button>
            </>
          ) : null}
          <Button
            size="icon-xs"
            variant="ghost-muted"
            disabled={busy}
            aria-label={gt`Refresh Git status`}
            title={gt`Refresh Git status`}
            onClick={() => {
              setCommitResult(null);
              refresh();
            }}
          >
            <RefreshCwIcon aria-hidden />
          </Button>
        </div>
      </header>
      {statusError || mutationError ? (
        <p role="alert" className="shrink-0 border-b border-border p-2 text-xs text-destructive">
          {mutationError ?? statusError}
        </p>
      ) : null}
      {status?.isRepo ? (
        <>
          <form
            className="min-w-0 shrink-0 space-y-2 break-words border-b border-border p-2"
            onSubmit={(event) => {
              event.preventDefault();
              submitCommit(false);
            }}
          >
            <Textarea
              size="sm"
              rows={2}
              maxLength={10_000}
              value={message}
              disabled={writesDisabled}
              aria-label={gt`Commit message`}
              placeholder={gt`Commit message`}
              onChange={(event) => setMessage(event.currentTarget.value)}
              onKeyDown={(event) => {
                if (
                  event.key === "Enter" &&
                  (event.metaKey || event.ctrlKey) &&
                  !event.nativeEvent.isComposing
                ) {
                  event.preventDefault();
                  event.stopPropagation();
                  submitCommit(false);
                }
              }}
            />
            <div className="flex flex-wrap gap-1.5">
              <Button size="compact" type="submit" disabled={commitDisabled}>
                {stageAll ? (
                  <T>Stage all &amp; Commit</T>
                ) : (
                  <T>
                    Commit (<Var>{stagedCount}</Var>)
                  </T>
                )}
              </Button>
              <Button
                size="compact"
                variant="outline"
                disabled={commitDisabled || pushDisabled}
                onClick={() => submitCommit(true)}
              >
                {stageAll ? <T>Stage all &amp; Push</T> : <T>Commit &amp; Push</T>}
              </Button>
            </div>
            {commitResult?.pushError ? (
              <p role="alert" className="text-xs text-warning-foreground">
                <T>
                  Created commit <Var>{commitResult.commitSha}</Var>, but push failed:{" "}
                  <Var>{commitResult.pushError}</Var>
                </T>
              </p>
            ) : commitResult !== null ? (
              <p role="status" className="text-xs text-muted-foreground">
                <T>
                  Created commit <Var>{commitResult.commitSha}</Var>.
                </T>
              </p>
            ) : null}
            {hasConflicts ? (
              <p className="text-xs text-warning-foreground">
                <T>Resolve merge conflicts before committing.</T>
              </p>
            ) : null}
            {!canWrite ? (
              <p className="text-xs text-muted-foreground">
                <T>Read-only source control</T>
              </p>
            ) : null}
          </form>
          <div className="min-h-0 flex-1 overflow-auto">
            <GitScmFileList
              scope="staged"
              entries={status.staged}
              disabled={writesDisabled}
              selected={activeSelection}
              onSelect={setSelected}
              onChange={changeFile}
              onDiscard={setDiscard}
              onAll={() => run(() => scm.unstage(prepared, { cwd, all: true }))}
            />
            <GitScmFileList
              scope="unstaged"
              entries={status.unstaged}
              disabled={writesDisabled}
              disableAll={hasConflicts}
              selected={activeSelection}
              onSelect={setSelected}
              onChange={changeFile}
              onDiscard={setDiscard}
              onAll={() => run(() => scm.stage(prepared, { cwd, all: true }))}
            />
          </div>
          {activeSelection !== null ? (
            <GitScmDiffPreview
              key={JSON.stringify([
                activeSelection.scope,
                activeSelection.path,
                workspaceRevision,
                workspaceMutationId,
                refreshId,
              ])}
              prepared={prepared}
              cwd={cwd}
              selection={activeSelection}
              disabled={writesDisabled}
              onChange={() => changeFile(activeSelection)}
              onClose={() => setSelected(null)}
            />
          ) : null}
        </>
      ) : status !== null ? (
        <GitScmEmpty>
          <T>This workspace is not a Git repository.</T>
        </GitScmEmpty>
      ) : statusError === null ? (
        <GitScmEmpty>
          <T>Loading Git status…</T>
        </GitScmEmpty>
      ) : null}
      <AlertDialog
        open={discard !== null}
        onOpenChange={(open) => {
          if (!open) setDiscard(null);
        }}
      >
        {discard !== null ? (
          <AlertDialogPopup>
            <AlertDialogHeader>
              <AlertDialogTitle>
                <T>Discard changes?</T>
              </AlertDialogTitle>
              <AlertDialogDescription className="wrap-anywhere">
                {discard.code === "?" ? (
                  <T>
                    Permanently delete the untracked file <Var>{discard.path}</Var>? This cannot be
                    undone.
                  </T>
                ) : (
                  <T>
                    Revert worktree changes to <Var>{discard.path}</Var>? Staged changes will be
                    kept.
                  </T>
                )}
              </AlertDialogDescription>
            </AlertDialogHeader>
            <AlertDialogFooter>
              <AlertDialogClose render={<Button variant="outline" />}>
                <T>Cancel</T>
              </AlertDialogClose>
              <Button
                variant="destructive"
                disabled={writesDisabled || !discardStillMatches}
                onClick={() => {
                  setDiscard(null);
                  run(() =>
                    scm.discard(prepared, {
                      cwd,
                      paths: [discard.path],
                      expectedUntracked: discard.code === "?",
                    }),
                  );
                }}
              >
                <T>Discard</T>
              </Button>
            </AlertDialogFooter>
          </AlertDialogPopup>
        ) : null}
      </AlertDialog>
    </div>
  );
}
