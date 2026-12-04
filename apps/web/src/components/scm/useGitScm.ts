import { useAtomValue } from "@effect/atom-react";
import type { PreparedConnection } from "@t3tools/client-runtime/connection";
import type { EnvironmentId } from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import { Atom } from "effect/reactivity";
import { msg } from "gt-react";

import { useWorkspaceMutationRefresh } from "~/hooks/useWorkspaceMutationRefresh";
import { m } from "~/i18n/messages";
import { subscribeDocumentReturn } from "~/lib/documentActivity";
import * as scm from "~/lib/scmClient";
import { useAtomCommand } from "~/state/use-atom-command";
import { vcsEnvironment } from "~/state/vcs";

export interface ScmSelection {
  path: string;
  scope: scm.ScmDiffScope;
}

const isScmHttpError = Schema.is(scm.ScmHttpError);

export function scmErrorMessage(error: unknown): string {
  return isScmHttpError(error) ? error.message : m(msg("Could not complete the Git request."));
}

interface ScmSnapshot {
  readonly status: scm.ScmStatus | null;
  readonly branches: scm.ScmBranchesResult | null;
  readonly statusError: string | null;
  readonly branchError: string | null;
  readonly mutationError: string | null;
  readonly busy: boolean;
  readonly refreshId: number;
  readonly refresh: (clearMutationError?: boolean) => void;
  readonly begin: () => boolean;
  readonly finish: (status: scm.ScmStatus | null, error: string | null) => void;
}

function repositoryAtom(prepared: PreparedConnection, cwd: string) {
  return Atom.make<ScmSnapshot>((get) => {
    let controller: AbortController | null = null;
    let disposed = false;
    const publish = (patch: Partial<ScmSnapshot>) => {
      current = { ...current, ...patch };
      get.setSelf(current);
    };
    function load() {
      controller?.abort();
      controller = new AbortController();
      const { signal } = controller;
      void scm.getStatus(prepared, cwd, signal).then(
        (status) => {
          if (!signal.aborted) publish({ status, statusError: null });
        },
        (error: unknown) => {
          if (!signal.aborted) publish({ statusError: scmErrorMessage(error) });
        },
      );
      void scm.listBranches(prepared, cwd, signal).then(
        (branches) => {
          if (!signal.aborted) publish({ branches, branchError: null });
        },
        (error: unknown) => {
          if (!signal.aborted) publish({ branchError: scmErrorMessage(error) });
        },
      );
    }
    let current: ScmSnapshot = {
      status: null,
      branches: null,
      statusError: null,
      branchError: null,
      mutationError: null,
      busy: false,
      refreshId: 0,
      refresh(clearMutationError = false) {
        if (disposed || current.busy) return;
        publish({
          statusError: null,
          branchError: null,
          refreshId: current.refreshId + 1,
          ...(clearMutationError ? { mutationError: null } : {}),
        });
        load();
      },
      begin() {
        if (disposed || current.busy) return false;
        controller?.abort();
        publish({ busy: true, mutationError: null, statusError: null, branchError: null });
        return true;
      },
      finish(status, mutationError) {
        if (disposed) return;
        publish({ busy: false, mutationError, ...(status === null ? {} : { status }) });
        current.refresh();
      },
    };
    const unsubscribe = subscribeDocumentReturn(() => current.refresh());
    get.addFinalizer(() => {
      disposed = true;
      controller?.abort();
      unsubscribe();
    });
    load();
    return current;
  });
}

export function useGitScm(input: {
  environmentId: EnvironmentId;
  prepared: PreparedConnection;
  cwd: string;
  canWrite: boolean;
  workspaceRevision: string | null;
  workspaceMutationId: string | null;
}) {
  const { environmentId, prepared, cwd, canWrite, workspaceRevision, workspaceMutationId } = input;
  const repository = useAtomValue(repositoryAtom(prepared, cwd));
  useWorkspaceMutationRefresh({
    resourceKey: cwd,
    mutationId: JSON.stringify([workspaceRevision, workspaceMutationId]),
    refresh: repository.refresh,
  });
  const refreshStatus = useAtomCommand(vcsEnvironment.refreshStatus, { reportFailure: false });
  const refreshBranch = useAtomCommand(vcsEnvironment.refreshBranch, { reportFailure: false });

  // The HTTP and built-in VCS caches are independent; refresh both on partial failure too.
  async function mutate(action: () => Promise<scm.ScmStatus>): Promise<void> {
    if (!canWrite || !repository.begin()) return;
    let next: scm.ScmStatus | null = null;
    let error: string | null = null;
    try {
      next = await action();
    } catch (cause) {
      error = scmErrorMessage(cause);
    }
    repository.finish(next, error);
    for (const target of new Set([cwd, next?.repoRoot ?? repository.status?.repoRoot ?? cwd])) {
      void Promise.allSettled([
        refreshStatus({ environmentId, input: { cwd: target } }),
        refreshBranch({ environmentId, input: { cwd: target } }),
      ]);
    }
  }

  return { ...repository, refresh: () => repository.refresh(true), mutate };
}
