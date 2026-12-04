import { VcsListRefsResult, VcsPullResult } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

const cwd = Schema.String.check(Schema.isMinLength(1));
const paths = Schema.Array(Schema.String);
export const ScmDiffScope = Schema.Literals(["staged", "unstaged"]);
export type ScmDiffScope = typeof ScmDiffScope.Type;
export const ScmCwdInput = Schema.Struct({ cwd });
export const ScmDiffInput = Schema.Struct({ cwd, path: Schema.String, scope: ScmDiffScope });
export const ScmSelectionInput = Schema.Struct({
  cwd,
  paths: Schema.optional(paths),
  all: Schema.optional(Schema.Boolean),
});
export const ScmDiscardInput = Schema.Struct({
  cwd,
  paths,
  expectedUntracked: Schema.optional(Schema.Boolean),
});
export const ScmBranchInput = Schema.Struct({ cwd, branch: Schema.String });
export const ScmCommitInput = Schema.Struct({
  cwd,
  message: Schema.String.check(Schema.isMaxLength(10_000)),
  stageAll: Schema.optional(Schema.Boolean),
  push: Schema.optional(Schema.Boolean),
});

export const ScmFileEntry = Schema.Struct({
  path: Schema.String,
  origPath: Schema.optional(Schema.String),
  code: Schema.Literals(["A", "M", "D", "R", "C", "U", "T", "?"]),
});
export type ScmFileEntry = typeof ScmFileEntry.Type;
export const ScmStatus = Schema.Struct({
  isRepo: Schema.Boolean,
  repoRoot: Schema.NullOr(Schema.String),
  branch: Schema.NullOr(Schema.String),
  headOid: Schema.NullOr(Schema.String),
  isUnborn: Schema.Boolean,
  isDetached: Schema.Boolean,
  upstream: Schema.NullOr(Schema.String),
  hasPrimaryRemote: Schema.Boolean,
  ahead: Schema.Number,
  behind: Schema.Number,
  staged: Schema.Array(ScmFileEntry),
  unstaged: Schema.Array(ScmFileEntry),
  hasConflicts: Schema.Boolean,
});
export type ScmStatus = typeof ScmStatus.Type;
export const ScmDiffResult = Schema.Struct({
  diff: Schema.String,
  isBinary: Schema.Boolean,
  isTruncated: Schema.Boolean,
});
export type ScmDiffResult = typeof ScmDiffResult.Type;
export const ScmBranchesResult = VcsListRefsResult;
export type ScmBranchesResult = typeof ScmBranchesResult.Type;
export const ScmCommitResult = Schema.Struct({
  committed: Schema.Literal(true),
  commitSha: Schema.String,
  pushed: Schema.Boolean,
  pushError: Schema.NullOr(Schema.String),
  status: ScmStatus,
});
export type ScmCommitResult = typeof ScmCommitResult.Type;
export const ScmPullResult = Schema.Struct({ ...VcsPullResult.fields, scmStatus: ScmStatus });
