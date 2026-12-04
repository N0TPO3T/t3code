import { GitCommandError, GitManagerError } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import * as GitWorkflow from "../git/GitWorkflowService.ts";
import { assertCheckoutIdle, busyThreadsInCheckout } from "../git/sharedCheckoutGuard.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as Project from "../project/ProjectService.ts";
import * as GitVcs from "../vcs/GitVcsDriver.ts";
import { withWorkspaceLease } from "../workspace/workspaceLease.ts";
import type * as C from "./ScmContracts.ts";

const errorFields = { message: Schema.String };
export class ScmBadRequest extends Schema.TaggedError<ScmBadRequest>()(
  "ScmBadRequest",
  errorFields,
) {}
export class ScmForbidden extends Schema.TaggedError<ScmForbidden>()("ScmForbidden", errorFields) {}
export class ScmNotFound extends Schema.TaggedError<ScmNotFound>()("ScmNotFound", errorFields) {}
export class ScmConflict extends Schema.TaggedError<ScmConflict>()("ScmConflict", errorFields) {}

const emptyStatus: C.ScmStatus = {
  isRepo: false,
  repoRoot: null,
  branch: null,
  headOid: null,
  isUnborn: false,
  isDetached: false,
  upstream: null,
  hasPrimaryRemote: false,
  ahead: 0,
  behind: 0,
  staged: [],
  unstaged: [],
  hasConflicts: false,
};

const diffLimit = 512 * 1024;
const noRemote = () => new ScmConflict({ message: "No remote configured for this repository." });
const conflictCommitMessage = "Resolve merge conflicts before committing.";
const code = Schema.is(Schema.Literals(["A", "M", "D", "R", "C", "U", "T", "?"]));

export function gitErrorDetail(error: GitCommandError | GitManagerError): string {
  return error._tag === "GitCommandError" && error.reason !== undefined
    ? `${error.detail} (${error.reason.replaceAll("_", " ")})`
    : error.detail;
}

function parseStatus(repoRoot: string, text: string, hasPrimaryRemote: boolean): C.ScmStatus {
  const staged: C.ScmFileEntry[] = [];
  const unstaged: C.ScmFileEntry[] = [];
  const status = { ...emptyStatus, isRepo: true, repoRoot, hasPrimaryRemote, staged, unstaged };
  const records = text.split("\0");
  for (let i = 0; i < records.length; i++) {
    const record = records[i]!;
    if (record.startsWith("# branch.")) {
      const space = record.indexOf(" ", 2);
      const value = record.slice(space + 1);
      switch (record.slice(2, space)) {
        case "branch.oid":
          status.isUnborn = value === "(initial)";
          status.headOid = status.isUnborn ? null : value;
          break;
        case "branch.head":
          status.isDetached = value === "(detached)";
          status.branch = status.isDetached ? null : value;
          break;
        case "branch.upstream":
          status.upstream = value;
          break;
        case "branch.ab": {
          const [ahead, behind] = value.split(" ");
          status.ahead = Number(ahead?.slice(1) ?? 0);
          status.behind = Number(behind?.slice(1) ?? 0);
          break;
        }
      }
      continue;
    }
    const kind = record[0];
    if (kind === "?") {
      unstaged.push({ path: record.slice(2), code: "?" });
      continue;
    }
    if (kind !== "1" && kind !== "2" && kind !== "u") continue;
    // Skip fixed fields without splitting the path (which may itself contain spaces/newlines).
    const fields = kind === "1" ? 8 : kind === "2" ? 9 : 10;
    let space = -1;
    for (let j = 0; j < fields; j++) space = record.indexOf(" ", space + 1);
    const path = record.slice(space + 1);
    const origPath = kind === "2" ? records[++i] : undefined;
    if (kind === "u") {
      status.hasConflicts = true;
      unstaged.push({ path, code: "U" });
      continue;
    }
    const [index, worktree] = [record[2], record[3]];
    const add = (list: C.ScmFileEntry[], entryCode: unknown) => {
      if (!code(entryCode)) return;
      list.push({
        path,
        code: entryCode,
        ...(origPath !== undefined && (entryCode === "R" || entryCode === "C") ? { origPath } : {}),
      });
    };
    add(staged, index);
    add(unstaged, worktree);
  }
  return status;
}

const make = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const git = yield* GitVcs.GitVcsDriver;
  const workflow = yield* GitWorkflow.GitWorkflowService;
  const projects = yield* Project.ProjectService;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const isGitAdmin = (segment: string) => /^(?:\.git|git~1)[. ]*$/i.test(segment);
  const contains = (root: string, target: string) => {
    const relative = path.relative(root, target);
    return (
      !path.isAbsolute(relative) &&
      !relative.split(path.sep).some((segment) => segment === ".." || isGitAdmin(segment))
    );
  };

  const authorize = Effect.fn("ScmService.authorize")(function* (cwd: string) {
    if (!path.isAbsolute(cwd) || cwd.includes("\0")) {
      return yield* new ScmBadRequest({ message: "Expected an absolute workspace directory." });
    }
    const realCwd = yield* fs
      .realPath(cwd)
      .pipe(Effect.mapError(() => new ScmNotFound({ message: "Workspace directory not found." })));
    const [projectSnapshot, threadSnapshot] = yield* Effect.all(
      [projects.snapshot, threads.getShellSnapshot({})],
      { concurrency: 2 },
    );
    const candidates = new Set<string>();
    for (const project of projectSnapshot.projects) {
      if (project.deletedAt !== null) continue;
      candidates.add(project.workspaceRoot);
      for (const folder of project.trackedFolders ?? []) candidates.add(folder.path);
    }
    for (const thread of threadSnapshot.threads) {
      if (thread.worktreePath !== null) candidates.add(thread.worktreePath);
    }
    const canonicalRoots = yield* Effect.forEach(
      candidates,
      (root) => fs.realPath(root).pipe(Effect.orElseSucceed(() => null)),
      { concurrency: 8 },
    );
    const allowed = canonicalRoots.filter(
      (root): root is string => root !== null && contains(root, realCwd),
    );
    const forbidden = () =>
      new ScmForbidden({ message: "The checkout is outside registered workspaces." });
    if (allowed.length === 0) return yield* forbidden();
    const stat = yield* fs
      .stat(realCwd)
      .pipe(Effect.mapError(() => new ScmNotFound({ message: "Workspace directory not found." })));
    if (stat.type !== "Directory") {
      return yield* new ScmBadRequest({ message: "Expected a workspace directory." });
    }
    const root = yield* workflow.repositoryRoot(realCwd);
    if (root === null) return { cwd: realCwd, root: null };
    const realRoot = yield* fs
      .realPath(root)
      .pipe(Effect.mapError(() => new ScmNotFound({ message: "Git checkout not found." })));
    // Status and all-file mutations operate on the entire checkout, never an unregistered parent.
    if (!allowed.some((allowedRoot) => contains(allowedRoot, realRoot))) return yield* forbidden();
    return { cwd: realCwd, root: realRoot };
  });

  const requireRepo = Effect.fn("ScmService.requireRepo")(function* (cwd: string) {
    const checkout = yield* authorize(cwd);
    if (checkout.root === null) return yield* new ScmConflict({ message: "Not a Git checkout." });
    return { cwd: checkout.cwd, root: checkout.root };
  });
  const run = (
    cwd: string,
    args: readonly string[],
    options?: Omit<GitVcs.ExecuteGitInput, "operation" | "cwd" | "args" | "env">,
  ) =>
    git.execute({
      operation: `scm.${args[0]}`,
      cwd,
      args: ["--literal-pathspecs", "-c", "core.fsmonitor=false", ...args],
      timeoutMs: 30_000,
      ...options,
    });
  const readOnly = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(Effect.provideService(GitVcs.RepositoryHooks, { _tag: "none" }));
  const readStatus = Effect.fn("ScmService.readStatus")(function* (root: string) {
    const [porcelain, remote] = yield* readOnly(
      Effect.all(
        [
          run(
            root,
            [
              "status",
              "--porcelain=v2",
              "--branch",
              "--ahead-behind",
              "-z",
              "--untracked-files=all",
              "--renames",
            ],
            {
              maxOutputBytes: 16 * 1024 * 1024,
              appendTruncationMarker: true,
            },
          ),
          run(root, ["remote"]),
        ],
        { concurrency: 2 },
      ),
    );
    if (porcelain.stdoutTruncated) {
      return yield* new ScmConflict({
        message: "Git status exceeds the source control panel limit.",
      });
    }
    return parseStatus(root, porcelain.stdout, remote.stdout.trim().length > 0);
  });

  const invalidate = (requestedCwd: string, cwd: string, root: string) =>
    Effect.andThen(
      Effect.forEach(new Set([requestedCwd, cwd, root]), workflow.invalidateStatus, {
        discard: true,
      }),
      git.invalidateRefs(root).pipe(Effect.ignore),
    );

  const mutate = <A, E>(cwd: string, action: (root: string) => Effect.Effect<A, E>) =>
    Effect.flatMap(requireRepo(cwd), (checkout) =>
      withWorkspaceLease(
        checkout.root,
        Effect.suspend(() => action(checkout.root)),
      ).pipe(Effect.ensuring(invalidate(cwd, checkout.cwd, checkout.root))),
    );

  const validatePaths = Effect.fn("ScmService.validatePaths")(function* (paths: readonly string[]) {
    if (paths.length === 0)
      return yield* new ScmBadRequest({ message: "Select at least one file." });
    for (const file of paths) {
      const segments = file.split(path.sep === "\\" ? /[\\/]/ : "/");
      if (
        file.includes("\0") ||
        path.isAbsolute(file) ||
        segments.some(
          (segment) =>
            !segment ||
            segment === "." ||
            segment === ".." ||
            isGitAdmin(segment) ||
            (path.sep === "\\" && (segment.includes(":") || /[. ]$/.test(segment))),
        )
      ) {
        return yield* new ScmBadRequest({ message: "Invalid repository-relative file path." });
      }
    }
  });

  const assertSafeParent = Effect.fn("ScmService.assertSafeParent")(function* (
    root: string,
    file: string,
  ) {
    const absolute = path.join(root, file);
    const parent = path.dirname(absolute);
    const realParent = yield* fs.realPath(parent).pipe(
      // A staged deletion can legitimately have no parent directory left on disk.
      Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed(parent)),
    );
    if (
      !contains(root, realParent) ||
      path.relative(realParent, parent) !== "" ||
      path.relative(root, absolute) === ""
    ) {
      return yield* new ScmForbidden({
        message: "The file is outside the checkout or has a symbolic-link parent.",
      });
    }
  });

  const safeUntrackedFile = Effect.fn("ScmService.safeUntrackedFile")(function* (
    root: string,
    file: string,
  ) {
    yield* assertSafeParent(root, file);
    const absolute = path.join(root, file);
    const stat = yield* fs
      .lstat(absolute)
      .pipe(
        Effect.mapError(() => new ScmNotFound({ message: "The untracked file no longer exists." })),
      );
    // Never recurse into nested Git repositories. Untracked symlinks are unlinked, not followed.
    if (stat.type !== "File" && stat.type !== "SymbolicLink") {
      return yield* new ScmConflict({
        message: "Only untracked files and symbolic links are supported.",
      });
    }
    return { absolute, isSymlink: stat.type === "SymbolicLink" };
  });

  const pushBranch = Effect.fn("ScmService.pushBranch")(function* (
    root: string,
    status: C.ScmStatus,
  ) {
    if (status.isDetached || status.branch === null) {
      return yield* new ScmConflict({ message: "Switch to a branch before pushing." });
    }
    if (!status.hasPrimaryRemote) return yield* noRemote();
    if (status.upstream !== null) {
      yield* run(root, ["push"], { pushes: true, timeoutMs: 120_000 });
      return;
    }
    const remote = yield* workflow.resolvePrimaryRemoteName(root);
    yield* run(root, ["push", "-u", "--", remote, `HEAD:refs/heads/${status.branch}`], {
      pushes: true,
      writesSharedConfig: true,
      timeoutMs: 120_000,
    });
  });

  const assertCanonicalCheckoutIdle = Effect.fn("ScmService.assertCanonicalCheckoutIdle")(
    function* (operation: string, requestedCwd: string, cwd: string, root: string) {
      yield* assertCheckoutIdle(operation, requestedCwd).pipe(
        Effect.provideService(GitWorkflow.GitWorkflowService, workflow),
        Effect.provideService(Project.ProjectService, projects),
        Effect.provideService(ThreadManagement.ThreadManagementService, threads),
      );
      const [projectSnapshot, threadSnapshot] = yield* Effect.all(
        [projects.snapshot, threads.getShellSnapshot({})],
        { concurrency: 2 },
      );
      const canonical = (directory: string) =>
        fs.realPath(directory).pipe(Effect.orElseSucceed(() => directory));
      const checkoutPaths = [root, cwd];
      const inCheckout = Effect.fn("ScmService.inCheckout")(function* (directory: string) {
        const realPath = yield* canonical(directory);
        if (checkoutPaths.includes(realPath)) return true;
        if (!contains(root, realPath)) return false;
        // A subfolder shares this checkout unless it is a separate nested repository.
        const repo = yield* workflow.repositoryRoot(realPath);
        return repo !== null && (yield* canonical(repo)) === root;
      });
      const projectIds = new Set(
        yield* Effect.filter(
          projectSnapshot.projects,
          (project) => inCheckout(project.workspaceRoot),
          {
            concurrency: 8,
          },
        ).pipe(Effect.map((matches) => matches.map(({ id }) => id))),
      );
      const occupants = yield* Effect.forEach(
        [...threadSnapshot.threads, ...threadSnapshot.archivedThreads].filter(
          (thread) => thread.activityRunStatus != null,
        ),
        (thread) =>
          thread.worktreePath === null
            ? Effect.succeed(thread)
            : inCheckout(thread.worktreePath).pipe(
                Effect.map((sameCheckout) =>
                  sameCheckout ? { ...thread, worktreePath: root } : thread,
                ),
              ),
        { concurrency: 8 },
      );
      const busy = busyThreadsInCheckout({ checkoutPaths, projectIds, threads: occupants });
      if (busy.length === 0) return;
      const titles = [...new Map(busy.map((thread) => [thread.id, thread.title])).values()];
      return yield* new ScmConflict({
        message: `Checkout in use by ${titles.map((title) => `'${title}'`).join(", ")}. Wait for active runs to finish before switching branches.`,
      });
    },
  );
  const branchMutation = Effect.fn("ScmService.branchMutation")(function* (
    input: typeof C.ScmBranchInput.Type,
    create: boolean,
  ) {
    const refName = input.branch.trim();
    if (refName.length === 0 || refName.startsWith("-") || refName.includes("\0")) {
      return yield* new ScmBadRequest({ message: "Invalid branch name." });
    }
    const { cwd, root } = yield* requireRepo(input.cwd);
    const operation = create ? "scm.createBranch" : "scm.switchBranch";
    // These two workflow methods already acquire the checkout lease; it is not reentrant.
    yield* assertCanonicalCheckoutIdle(operation, input.cwd, cwd, root);
    yield* (
      create
        ? workflow.createRef({ cwd: root, refName, switchRef: true })
        : workflow.switchRef({ cwd: root, refName })
    ).pipe(Effect.ensuring(invalidate(input.cwd, cwd, root)));
    return yield* readStatus(root);
  });

  return {
    getStatus: Effect.fn("ScmService.getStatus")(function* ({ cwd }: typeof C.ScmCwdInput.Type) {
      const { root } = yield* authorize(cwd);
      return root === null ? emptyStatus : yield* readStatus(root);
    }),
    getDiff: Effect.fn("ScmService.getDiff")(function* (input: typeof C.ScmDiffInput.Type) {
      const { root } = yield* requireRepo(input.cwd);
      yield* validatePaths([input.path]);
      yield* assertSafeParent(root, input.path);
      const status = yield* readStatus(root);
      const entry = status[input.scope].find((entry) => entry.path === input.path);
      if (entry === undefined) return { diff: "", isBinary: false, isTruncated: false };
      const common = ["--no-color", "--no-ext-diff", "--no-textconv"];
      const options = { maxOutputBytes: diffLimit, appendTruncationMarker: true };
      const result = yield* readOnly(
        Effect.gen(function* () {
          if (entry.code === "?") {
            const { absolute, isSymlink } = yield* safeUntrackedFile(root, entry.path);
            if (isSymlink) {
              // Git's --no-index directory detection can follow a directory symlink. Read the
              // link itself instead; its target is only a path string, never file contents.
              const target = yield* fs
                .readLink(absolute)
                .pipe(
                  Effect.mapError(
                    () => new ScmConflict({ message: "Unable to read the symbolic link." }),
                  ),
                );
              const displayTarget = target.replace(/[\r\n]/g, (newline) =>
                newline === "\r" ? "\\r" : "\\n",
              );
              const displayPath = entry.path.replace(/\r/g, "\\r").replace(/\n/g, "\\n");
              return {
                stdout: `new file mode 120000\n--- /dev/null\n+++ b/${displayPath}\n@@ -0,0 +1 @@\n+${displayTarget}\n\\ No newline at end of file\n`,
                stdoutTruncated: false,
              };
            }
            const preview = yield* run(
              root,
              ["diff", "--no-index", ...common, "--", "/dev/null", absolute],
              {
                ...options,
                allowNonZeroExit: true,
              },
            );
            if (preview.exitCode !== 0 && (preview.exitCode !== 1 || preview.stdout === "")) {
              return yield* new ScmConflict({ message: "Unable to read the untracked diff." });
            }
            return preview;
          }
          return yield* run(
            root,
            [
              "diff",
              ...(input.scope === "staged" ? ["--cached"] : []),
              ...common,
              "--",
              entry.path,
              ...(entry.origPath === undefined ? [] : [entry.origPath]),
            ],
            options,
          );
        }),
      );
      return {
        diff: result.stdout,
        isBinary: /^(?:Binary files .* differ|GIT binary patch)$/m.test(result.stdout),
        isTruncated: result.stdoutTruncated,
      } satisfies C.ScmDiffResult;
    }),
    listBranches: Effect.fn("ScmService.listBranches")(function* ({
      cwd,
    }: typeof C.ScmCwdInput.Type) {
      const checkout = yield* authorize(cwd);
      return yield* readOnly(
        workflow.listRefs({ cwd: checkout.root ?? checkout.cwd, refKind: "all", limit: 200 }),
      );
    }),
    stage: (input: typeof C.ScmSelectionInput.Type) =>
      mutate(
        input.cwd,
        Effect.fn("ScmService.stage")(function* (root) {
          const paths = input.paths ?? [];
          if (input.all) {
            const before = yield* readStatus(root);
            if (before.hasConflicts) {
              return yield* new ScmConflict({
                message: "Resolve and stage conflicted files individually.",
              });
            }
          } else {
            yield* validatePaths(paths);
          }
          yield* run(root, input.all ? ["add", "-A"] : ["add", "--", ...paths]);
          return yield* readStatus(root);
        }),
      ),
    unstage: (input: typeof C.ScmSelectionInput.Type) =>
      mutate(
        input.cwd,
        Effect.fn("ScmService.unstage")(function* (root) {
          const paths = input.paths ?? [];
          if (!input.all) yield* validatePaths(paths);
          const status = yield* readStatus(root);
          if (status.staged.length === 0 && !status.hasConflicts) return status;
          const selection = [
            ...new Set(
              paths.flatMap((file) => {
                const original = status.staged.find(
                  (entry) => entry.path === file && entry.code === "R",
                )?.origPath;
                return original === undefined ? [file] : [file, original];
              }),
            ),
          ];
          yield* run(
            root,
            status.isUnborn
              ? ["rm", "--cached", "-r", "-f", "--", ...(input.all ? ["."] : selection)]
              : ["reset", "-q", "HEAD", ...(input.all ? [] : ["--", ...selection])],
          );
          return yield* readStatus(root);
        }),
      ),
    discard: (input: typeof C.ScmDiscardInput.Type) =>
      mutate(
        input.cwd,
        Effect.fn("ScmService.discard")(function* (root) {
          yield* validatePaths(input.paths);
          const status = yield* readStatus(root);
          const entries = new Map(status.unstaged.map((entry) => [entry.path, entry]));
          for (const file of input.paths) {
            yield* assertSafeParent(root, file);
            const entry = entries.get(file);
            if (entry === undefined || entry.code === "U") {
              return yield* new ScmConflict({
                message: "No discardable worktree changes for the selected file.",
              });
            }
            if (
              input.expectedUntracked !== undefined &&
              input.expectedUntracked !== (entry.code === "?")
            ) {
              return yield* new ScmConflict({
                message: "The file's Git status changed. Review it before discarding.",
              });
            }
            if (entry.code === "?") yield* safeUntrackedFile(root, file);
          }
          for (const file of new Set(input.paths)) {
            if (entries.get(file)?.code === "?") {
              const { absolute } = yield* safeUntrackedFile(root, file);
              // Let Git recheck the literal path against its worktree and index. Never force
              // nested repositories or ignored files; Git may report a skipped path as success.
              yield* run(root, ["clean", "-f", "--", file]);
              const remaining = yield* fs
                .lstat(absolute)
                .pipe(Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed(null)));
              if (remaining !== null) {
                return yield* new ScmConflict({ message: "Could not remove the untracked file." });
              }
            } else {
              yield* run(root, ["checkout", "--", file]);
            }
          }
          return yield* readStatus(root);
        }),
      ),
    commit: (input: typeof C.ScmCommitInput.Type) =>
      mutate(
        input.cwd,
        Effect.fn("ScmService.commit")(function* (root) {
          const message = input.message.trim();
          if (message.length === 0 || message.length > 10_000 || message.includes("\0")) {
            return yield* new ScmBadRequest({
              message: "Enter a commit message of at most 10,000 characters.",
            });
          }
          const initial = yield* readStatus(root);
          if (initial.hasConflicts)
            return yield* new ScmConflict({ message: conflictCommitMessage });
          if (input.stageAll) yield* run(root, ["add", "-A"]);
          const before = input.stageAll ? yield* readStatus(root) : initial;
          if (before.hasConflicts)
            return yield* new ScmConflict({ message: conflictCommitMessage });
          if (before.staged.length === 0)
            return yield* new ScmConflict({ message: "No staged changes to commit." });
          yield* run(root, ["commit", "-F", "-"], { stdin: message });
          const commitSha = (yield* run(root, ["rev-parse", "--short", "HEAD"])).stdout.trim();
          const pushResult = input.push
            ? yield* pushBranch(root, before).pipe(Effect.result)
            : null;
          const pushError =
            pushResult?._tag === "Failure"
              ? pushResult.failure._tag === "GitCommandError"
                ? gitErrorDetail(pushResult.failure)
                : pushResult.failure.message
              : null;
          return {
            committed: true,
            commitSha,
            pushed: pushResult?._tag === "Success",
            pushError,
            status: yield* readStatus(root),
          } satisfies C.ScmCommitResult;
        }),
      ),
    push: ({ cwd }: typeof C.ScmCwdInput.Type) =>
      mutate(
        cwd,
        Effect.fn("ScmService.push")(function* (root) {
          yield* pushBranch(root, yield* readStatus(root));
          return yield* readStatus(root);
        }),
      ),
    pull: ({ cwd }: typeof C.ScmCwdInput.Type) =>
      mutate(
        cwd,
        Effect.fn("ScmService.pull")(function* (root) {
          const result = yield* workflow.pullCurrentBranch(root);
          return { ...result, scmStatus: yield* readStatus(root) };
        }),
      ),
    fetch: ({ cwd }: typeof C.ScmCwdInput.Type) =>
      mutate(
        cwd,
        Effect.fn("ScmService.fetch")(function* (root) {
          if (!(yield* readStatus(root)).hasPrimaryRemote) return yield* noRemote();
          yield* run(root, ["fetch", "--prune"], { timeoutMs: 120_000 });
          return yield* readStatus(root);
        }),
      ),
    switchBranch: (input: typeof C.ScmBranchInput.Type) => branchMutation(input, false),
    createBranch: (input: typeof C.ScmBranchInput.Type) => branchMutation(input, true),
  };
});

export class ScmService extends Context.Service<ScmService, Effect.Success<typeof make>>()(
  "t3/scm/ScmService",
) {}

export const layer = Layer.effect(ScmService, make);
