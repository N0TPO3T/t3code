import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  AuthSessionId,
  ProjectId,
  ThreadId,
  type OrchestrationV2ThreadShell,
  type Project as ProjectRecord,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import { HttpRouter } from "effect/http";

import * as Auth from "../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../config.ts";
import * as GitManager from "../git/GitManager.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as Project from "../project/ProjectService.ts";
import * as GitVcs from "../vcs/GitVcsDriver.ts";
import * as VcsRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as ScmHttp from "./ScmHttp.ts";
import * as Scm from "./ScmService.ts";

const platform = Layer.merge(GitVcs.layer, VcsRegistry.layer).pipe(
  Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-scm-config-" })),
  Layer.provide(VcsProcess.layer),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

const fixture = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const git = yield* GitVcs.GitVcsDriver;
  const base = yield* fs
    .makeTempDirectoryScoped({ prefix: "t3-scm-test-" })
    .pipe(Effect.flatMap(fs.realPath));
  const cwd = path.join(base, "project");
  yield* fs.makeDirectory(cwd);
  const projectId = ProjectId.make("scm-project");
  const createdAt = "2026-01-01T00:00:00.000Z";
  const activeThreads: OrchestrationV2ThreadShell[] = [];
  const project: ProjectRecord = {
    id: projectId,
    title: "SCM",
    workspaceRoot: cwd,
    scripts: [],
    defaultModelSelection: null,
    createdAt,
    updatedAt: createdAt,
    deletedAt: null,
  };
  const projects = [project];
  const invalidated: string[] = [];
  const services = yield* Layer.build(
    Scm.layer.pipe(
      Layer.provide(
        GitWorkflow.layer.pipe(
          Layer.provide(
            Layer.mock(GitManager.GitManager)({
              invalidateStatus: (path) =>
                Effect.sync(() => {
                  invalidated.push(path);
                }),
            }),
          ),
        ),
      ),
      Layer.provide(
        Layer.mock(Project.ProjectService)({
          snapshot: Effect.sync(() => ({ projects, updatedAt: createdAt })),
        }),
      ),
      Layer.provide(
        Layer.mock(ThreadManagement.ThreadManagementService)({
          getShellSnapshot: () =>
            Effect.sync(() => ({
              schemaVersion: 1,
              snapshotSequence: 0,
              threads: activeThreads,
              archivedThreads: [],
            })),
        }),
      ),
    ),
  );
  const scm = yield* Scm.ScmService.pipe(Effect.provideContext(services));
  const run = (args: readonly string[], inDirectory = cwd) =>
    git
      .execute({
        cwd: inDirectory,
        args,
        operation: "scm.test.git",
        timeoutMs: 10_000,
      })
      .pipe(Effect.map((result) => result.stdout));
  const setupIdentity = Effect.fn("ScmTest.setupIdentity")(function* (repo: string) {
    for (const [key, value] of [
      ["user.name", "SCM Test"],
      ["user.email", "scm@example.test"],
      ["commit.gpgsign", "false"],
    ] as const) {
      yield* run(["config", key, value], repo);
    }
  });
  const write = (file: string, contents: string) =>
    fs.writeFileString(path.join(cwd, file), contents);
  const read = (file: string) => fs.readFileString(path.join(cwd, file));
  const seed = Effect.fn("ScmTest.seed")(function* () {
    yield* write("tracked.txt", "original\n");
    yield* run(["add", "--", "tracked.txt"]);
    yield* run(["commit", "-m", "initial"]);
  });
  const bareRemote = Effect.fn("ScmTest.bareRemote")(function* () {
    const remote = path.join(base, "remote.git");
    yield* fs.makeDirectory(remote);
    yield* run(["init", "--bare", "--template=", "-b", "main"], remote);
    yield* run(["remote", "add", "origin", remote]);
    return remote;
  });
  const thread = (
    worktreePath: string | null,
    activityRunStatus: OrchestrationV2ThreadShell["activityRunStatus"],
  ) => {
    activeThreads.push({
      id: ThreadId.make(`thread-${activeThreads.length}`),
      title: "Working thread",
      projectId,
      worktreePath,
      activityRunStatus,
    } as OrchestrationV2ThreadShell);
  };
  yield* run(["init", "--template=", "-b", "main"]);
  const routes = ScmHttp.layer.pipe(
    Layer.provide(Layer.succeedContext(services)),
    Layer.provide(
      Layer.mock(Auth.EnvironmentAuth)({
        authenticateHttpRequest: (request) => {
          const token = request.headers.authorization;
          if (!token) return Effect.fail(new Auth.ServerAuthMissingCredentialError());
          return Effect.succeed({
            sessionId: AuthSessionId.make("scm-session"),
            subject: "test",
            method: "bearer-access-token",
            scopes:
              token === "Bearer writer"
                ? ["orchestration:read", "source-control:write"]
                : token === "Bearer reader"
                  ? ["orchestration:read", "orchestration:operate"]
                  : [],
          });
        },
      }),
    ),
  );
  const { handler, dispose } = HttpRouter.toWebHandler(routes, { disableLogger: true });
  yield* Effect.addFinalizer(() => Effect.promise(dispose));
  const request = (route: string, token?: string, body?: string) =>
    Effect.promise(() =>
      handler(
        new Request(`http://localhost/api/scm/${route}`, {
          method: body === undefined ? "GET" : "POST",
          headers: {
            ...(token === undefined ? {} : { authorization: `Bearer ${token}` }),
            "content-type": "application/json",
          },
          ...(body === undefined ? {} : { body }),
        }),
      ),
    );
  const post = (route: string, input: object) =>
    request(route, "writer", JSON.stringify({ cwd, ...input }));
  const diff = (file: string) =>
    request(`diff?${new URLSearchParams({ cwd, path: file, scope: "unstaged" })}`, "reader");
  yield* setupIdentity(cwd);
  return {
    fs,
    path,
    cwd,
    base,
    projects,
    scm,
    invalidated,
    run,
    write,
    read,
    seed,
    bareRemote,
    setupIdentity,
    thread,
    request,
    post,
    diff,
  };
});

it.layer(platform)("native Git SCM", (it) => {
  it.effect(
    "stages literal filenames, diffs and unstages in an unborn checkout, and commits multiline text",
    () =>
      Effect.gen(function* () {
        const { scm, cwd, run, write, invalidated } = yield* fixture;
        yield* write("-flag.txt", "first\n");
        yield* write("space 中文.txt", "second\n");
        yield* write(":(glob)*", "literal\n");
        expect(yield* scm.getStatus({ cwd })).toMatchObject({
          branch: "main",
          headOid: null,
          isUnborn: true,
          unstaged: expect.arrayContaining([{ path: "space 中文.txt", code: "?" }]),
        });
        expect(
          yield* scm.getDiff({ cwd, path: "space 中文.txt", scope: "unstaged" }),
        ).toMatchObject({
          diff: expect.stringContaining("+second"),
          isTruncated: false,
          isBinary: false,
        });
        expect((yield* scm.stage({ cwd, paths: ["-flag.txt", ":(glob)*"] })).staged).toEqual([
          { path: "-flag.txt", code: "A" },
          { path: ":(glob)*", code: "A" },
        ]);
        expect((yield* scm.unstage({ cwd, paths: [":(glob)*"] })).staged).toEqual([
          { path: "-flag.txt", code: "A" },
        ]);
        expect((yield* scm.getDiff({ cwd, path: "-flag.txt", scope: "staged" })).diff).toContain(
          "+first",
        );
        expect((yield* scm.unstage({ cwd, all: true })).staged).toEqual([]);
        yield* scm.stage({ cwd, paths: ["-flag.txt"] });
        const message = "Subject with 'quotes'\n\nDetailed body 中文";
        const committed = yield* scm.commit({ cwd, message });
        expect(committed).toMatchObject({
          committed: true,
          pushed: false,
          status: { isUnborn: false },
        });
        expect((yield* run(["log", "-1", "--format=%B"])).trim()).toBe(message);
        expect((yield* run(["ls-tree", "--name-only", "HEAD"])).trim()).toBe("-flag.txt");
        expect(invalidated).toContain(cwd);
        yield* run(["checkout", "--detach"]);
        expect(yield* scm.getStatus({ cwd })).toMatchObject({ isDetached: true, branch: null });
        const detachedPush = yield* scm.push({ cwd }).pipe(Effect.flip);
        expect(detachedPush._tag).toBe("ScmConflict");
      }),
  );

  it.effect("reports renames, dual staged/worktree edits, binary diffs, and truncated diffs", () =>
    Effect.gen(function* () {
      const { scm, cwd, fs, path, write, run, seed } = yield* fixture;
      yield* seed();
      yield* write("old path.txt", "rename contents\n");
      yield* scm.commit({ cwd, message: "track rename source", stageAll: true });
      yield* run(["mv", "--", "old path.txt", "新 path.txt"]);
      yield* write("tracked.txt", "staged\n");
      yield* scm.stage({ cwd, paths: ["tracked.txt"] });
      yield* write("tracked.txt", "unstaged\n");
      const status = yield* scm.getStatus({ cwd });
      expect(status.staged).toEqual(
        expect.arrayContaining([
          { path: "新 path.txt", origPath: "old path.txt", code: "R" },
          { path: "tracked.txt", code: "M" },
        ]),
      );
      expect(status.unstaged).toEqual([{ path: "tracked.txt", code: "M" }]);
      expect((yield* scm.getDiff({ cwd, path: "新 path.txt", scope: "staged" })).diff).toContain(
        "rename from old path.txt",
      );
      expect((yield* scm.getDiff({ cwd, path: "tracked.txt", scope: "unstaged" })).diff).toContain(
        "+unstaged",
      );
      yield* fs.writeFile(path.join(cwd, "binary"), Uint8Array.of(0, 1, 2));
      yield* write("large", `${"a".repeat(800)}\n`.repeat(1_000));
      expect((yield* scm.getDiff({ cwd, path: "binary", scope: "unstaged" })).isBinary).toBe(true);
      expect((yield* scm.getDiff({ cwd, path: "large", scope: "unstaged" })).isTruncated).toBe(
        true,
      );
    }),
  );

  it.effect(
    "rejects unresolved merge commits and bulk staging until the file is explicitly resolved",
    () =>
      Effect.gen(function* () {
        const { scm, cwd, run, write, post } = yield* fixture;
        yield* write("merge.txt", "base\n");
        yield* run(["add", "--", "merge.txt"]);
        yield* run(["commit", "-m", "base"]);
        yield* run(["switch", "-c", "side"]);
        yield* write("merge.txt", "side\n");
        yield* run(["commit", "-am", "side"]);
        yield* run(["switch", "main"]);
        yield* write("merge.txt", "main\n");
        yield* run(["commit", "-am", "main"]);
        const head = yield* run(["rev-parse", "HEAD"]);
        yield* run(["merge", "side"]).pipe(Effect.flip);
        const unmerged = yield* run(["ls-files", "-u", "--", "merge.txt"]);
        expect(unmerged.trim().split("\n")).toHaveLength(3);
        for (const stageAll of [true, false]) {
          const response = yield* post("commit", { message: "not resolved", stageAll });
          expect(response.status).toBe(409);
          expect(yield* Effect.promise(() => response.json())).toEqual({
            error: "Resolve merge conflicts before committing.",
          });
        }
        const response = yield* post("stage", { all: true });
        expect(response.status).toBe(409);
        expect(yield* Effect.promise(() => response.json())).toEqual({
          error: "Resolve and stage conflicted files individually.",
        });
        expect(yield* run(["rev-parse", "HEAD"])).toBe(head);
        expect(yield* run(["ls-files", "-u", "--", "merge.txt"])).toBe(unmerged);
        expect(yield* scm.getStatus({ cwd })).toMatchObject({
          hasConflicts: true,
          unstaged: expect.arrayContaining([{ code: "U", path: "merge.txt" }]),
        });
        yield* write("merge.txt", "resolved\n");
        expect((yield* post("stage", { paths: ["merge.txt"] })).status).toBe(200);
        expect((yield* post("commit", { message: "resolved merge" })).status).toBe(200);
        expect(yield* run(["show", "HEAD:merge.txt"])).toBe("resolved\n");
        expect(
          (yield* run(["rev-list", "--parents", "-n", "1", "HEAD"])).trim().split(" "),
        ).toHaveLength(3);
      }),
  );

  it.effect(
    "reverts tracked content to the index and only deletes confirmed, safe untracked files",
    () =>
      Effect.gen(function* () {
        const { scm, cwd, fs, path, run, write, read, seed } = yield* fixture;
        yield* seed();
        yield* write("tracked.txt", "keep staged\n");
        yield* scm.stage({ cwd, all: true });
        yield* write("tracked.txt", "discard this\n");
        yield* scm.discard({ cwd, paths: ["tracked.txt"], expectedUntracked: false });
        expect(yield* read("tracked.txt")).toBe("keep staged\n");
        expect((yield* run(["show", ":tracked.txt"])).trim()).toBe("keep staged");
        yield* write("new.txt", "untracked");
        expect(
          (yield* scm
            .discard({ cwd, paths: ["new.txt"], expectedUntracked: false })
            .pipe(Effect.flip))._tag,
        ).toBe("ScmConflict");
        yield* scm.discard({ cwd, paths: ["new.txt"], expectedUntracked: true });
        expect(yield* fs.exists(path.join(cwd, "new.txt"))).toBe(false);
        expect((yield* scm.discard({ cwd, paths: [""] }).pipe(Effect.flip))._tag).toBe(
          "ScmBadRequest",
        );
        expect((yield* scm.unstage({ cwd }).pipe(Effect.flip))._tag).toBe("ScmBadRequest");
        expect((yield* scm.unstage({ cwd, paths: ["tracked.txt"] })).staged).toEqual([]);
      }),
  );

  it.effect(
    "rejects unsafe paths at all four HTTP routes and confines untracked diff and discard",
    () =>
      Effect.gen(function* () {
        const { cwd, base, fs, path, seed, run, write, post, diff } = yield* fixture;
        yield* seed();
        for (const file of ["../outside.txt", "/etc/passwd", ".git/config", ".git/HEAD", "a\0b"]) {
          expect((yield* diff(file)).status, `diff ${JSON.stringify(file)}`).toBe(400);
          for (const route of ["stage", "unstage", "discard"]) {
            expect(
              (yield* post(route, { paths: [file] })).status,
              `${route} ${JSON.stringify(file)}`,
            ).toBe(400);
          }
        }
        const outside = path.join(base, "outside");
        const target = path.join(outside, "secret.txt");
        const secret = "SCM private fixture text";
        yield* fs.makeDirectory(outside);
        yield* fs.writeFileString(target, secret);
        const links = [
          ["file-link", target],
          ["dir-link", outside],
        ] as const;
        for (const [link, destination] of links)
          yield* fs.symlink(destination, path.join(cwd, link));
        for (const [link, destination] of links) {
          const response = yield* diff(link);
          expect(response.status).toBe(200);
          const body = yield* Effect.promise(() => response.text());
          expect(body).toContain(`+${destination}`);
          expect(body).not.toContain(secret);
        }
        const denied = yield* diff("dir-link/secret.txt");
        expect(denied.status).toBe(403);
        expect(yield* Effect.promise(() => denied.text())).not.toContain(secret);
        expect((yield* post("discard", { paths: ["dir-link/secret.txt"] })).status).toBe(403);
        for (const [link] of links) {
          expect((yield* post("discard", { paths: [link], expectedUntracked: true })).status).toBe(
            200,
          );
          expect(yield* fs.exists(path.join(cwd, link))).toBe(false);
        }
        expect(yield* fs.readFileString(target)).toBe(secret);

        for (const file of ["-flag", "中文 file.txt"]) yield* write(file, "untracked");
        expect(
          (yield* post("discard", { paths: ["-flag", "中文 file.txt"], expectedUntracked: true }))
            .status,
        ).toBe(200);
        for (const file of ["-flag", "中文 file.txt"])
          expect(yield* fs.exists(path.join(cwd, file))).toBe(false);

        const nested = path.join(cwd, "nested");
        yield* fs.makeDirectory(nested);
        yield* run(["init", "--template=", "-b", "main"], nested);
        yield* write("nested/keep.txt", "nested repo");
        yield* fs.makeDirectory(path.join(cwd, "plain"));
        yield* write("plain/keep.txt", "untracked folder");
        for (const [directory, contents] of [
          ["plain", "untracked folder"],
          ["nested", "nested repo"],
        ] as const) {
          expect((yield* post("discard", { paths: [directory] })).status).toBe(409);
          expect(yield* fs.readFileString(path.join(cwd, directory, "keep.txt"))).toBe(contents);
        }
      }),
  );

  it.effect("restricts cwd and the discovered checkout to canonical registered roots", () =>
    Effect.gen(function* () {
      const { scm, cwd, base, fs, path, projects, thread, run, seed } = yield* fixture;
      yield* seed();
      const plain = path.join(base, "plain");
      const outside = path.join(base, "outside");
      const worktree = path.join(base, "worktree");
      const nested = path.join(cwd, "subdir");
      for (const folder of [plain, outside, nested]) yield* fs.makeDirectory(folder);
      yield* run(["init", "--template=", "-b", "main"], outside);
      yield* fs.symlink(outside, path.join(cwd, "outside-link"));
      for (const denied of [outside, path.join(cwd, "outside-link"), path.join(cwd, ".git")]) {
        expect((yield* scm.getStatus({ cwd: denied }).pipe(Effect.flip))._tag).toBe("ScmForbidden");
      }
      expect(
        (yield* scm.getStatus({ cwd: path.join(base, "missing") }).pipe(Effect.flip))._tag,
      ).toBe("ScmNotFound");
      expect((yield* scm.getStatus({ cwd: nested })).repoRoot).toBe(cwd);
      projects[0] = { ...projects[0]!, workspaceRoot: nested };
      expect((yield* scm.getStatus({ cwd: nested }).pipe(Effect.flip))._tag).toBe("ScmForbidden");
      projects[0] = {
        ...projects[0],
        workspaceRoot: cwd,
        trackedFolders: [{ path: plain, name: "Plain" }],
      };
      expect(yield* scm.getStatus({ cwd: plain })).toMatchObject({
        isRepo: false,
        repoRoot: null,
        staged: [],
        unstaged: [],
      });
      yield* run(["worktree", "add", "-b", "worktree", worktree]);
      thread(worktree, null);
      expect((yield* scm.getStatus({ cwd: worktree })).branch).toBe("worktree");
    }),
  );

  it.effect("refuses branch changes under registered project and worktree path aliases", () =>
    Effect.gen(function* () {
      const { cwd, base, fs, path, projects, seed, run, thread, post } = yield* fixture;
      yield* seed();
      yield* run(["branch", "existing"]);
      const alias = path.join(base, "project-alias");
      yield* fs.symlink(cwd, alias);
      projects[0] = { ...projects[0]!, workspaceRoot: alias };
      thread(null, "running");
      const worktree = path.join(base, "worktree");
      yield* run(["worktree", "add", "-b", "worktree", worktree]);
      const worktreeAlias = path.join(base, "worktree-alias");
      yield* fs.symlink(worktree, worktreeAlias);
      thread(worktreeAlias, "running");
      for (const checkout of [cwd, worktree]) {
        for (const [route, branch] of [
          ["branch/switch", "existing"],
          ["branch/create", "blocked"],
        ] as const) {
          const response = yield* post(route, { cwd: checkout, branch });
          expect(response.status).toBe(409);
          expect(yield* Effect.promise(() => response.json())).toEqual({
            error:
              "Checkout in use by 'Working thread'. Wait for active runs to finish before switching branches.",
          });
        }
      }
      expect((yield* run(["branch", "--show-current"])).trim()).toBe("main");
      expect((yield* run(["branch", "--show-current"], worktree)).trim()).toBe("worktree");
      expect(yield* run(["branch", "--list", "blocked"])).toBe("");
    }),
  );

  it.effect(
    "switches branches, publishes the upstream, fetches and pulls, and preserves a commit when push fails",
    () =>
      Effect.gen(function* () {
        const {
          scm,
          cwd,
          base,
          fs,
          path,
          write,
          run,
          read,
          seed,
          bareRemote,
          setupIdentity,
          thread,
        } = yield* fixture;
        yield* seed();
        const remote = yield* bareRemote();
        expect((yield* scm.push({ cwd })).upstream).toBe("origin/main");
        expect((yield* scm.createBranch({ cwd, branch: "feature/test" })).branch).toBe(
          "feature/test",
        );
        expect((yield* scm.push({ cwd })).upstream).toBe("origin/feature/test");
        expect((yield* scm.switchBranch({ cwd, branch: "main" })).branch).toBe("main");
        const clone = path.join(base, "clone");
        yield* run(["clone", remote, clone], base);
        yield* setupIdentity(clone);
        yield* fs.writeFileString(path.join(clone, "tracked.txt"), "remote update\n");
        yield* run(["commit", "-am", "remote update"], clone);
        yield* run(["push"], clone);
        yield* run(["switch", "-c", "remote-only"], clone);
        yield* run(["push", "-u", "origin", "remote-only"], clone);
        expect((yield* scm.fetch({ cwd })).behind).toBe(1);
        expect((yield* scm.pull({ cwd })).status).toBe("pulled");
        expect(yield* read("tracked.txt")).toBe("remote update\n");
        expect((yield* scm.listBranches({ cwd })).refs).toEqual(
          expect.arrayContaining([
            expect.objectContaining({ name: "origin/remote-only", isRemote: true }),
          ]),
        );
        expect((yield* scm.switchBranch({ cwd, branch: "origin/remote-only" })).branch).toBe(
          "remote-only",
        );
        yield* run(["remote", "set-url", "--push", "origin", path.join(base, "missing-remote")]);
        yield* write("tracked.txt", "local content\n");
        const partial = yield* scm.commit({
          cwd,
          message: "kept locally",
          stageAll: true,
          push: true,
        });
        expect(partial).toMatchObject({
          committed: true,
          pushed: false,
          pushError: expect.any(String),
          status: { ahead: 1 },
        });
        expect(partial.commitSha).toBe((yield* run(["rev-parse", "--short", "HEAD"])).trim());
        thread(null, "running");
        for (const mutation of [
          scm.switchBranch({ cwd, branch: "main" }),
          scm.createBranch({ cwd, branch: "blocked" }),
        ]) {
          expect(yield* mutation.pipe(Effect.flip)).toMatchObject({
            _tag: "GitCommandError",
            detail: expect.stringContaining("Working thread"),
          });
        }
        expect((yield* scm.getStatus({ cwd })).branch).toBe("remote-only");
      }),
  );

  it.effect(
    "checks auth before all route payloads and accepts the source-control writer scope",
    () =>
      Effect.gen(function* () {
        const { cwd, request, post, seed, write, bareRemote, run, base } = yield* fixture;
        yield* seed();
        yield* bareRemote();
        for (const path of ["status", "diff", "branches"]) {
          expect((yield* request(path)).status).toBe(401);
          expect((yield* request(path, "no-scope")).status).toBe(403);
        }
        const posts = [
          "stage",
          "unstage",
          "discard",
          "commit",
          "push",
          "pull",
          "fetch",
          "branch/switch",
          "branch/create",
        ];
        for (const route of posts) {
          expect((yield* request(route, undefined, "{")).status).toBe(401);
          expect((yield* request(route, "reader", "{")).status).toBe(403);
        }
        expect((yield* request("status", "reader")).status).toBe(400);
        expect(
          (yield* request(`status?${new URLSearchParams({ cwd: base })}`, "reader")).status,
        ).toBe(403);
        expect(
          (yield* request(`status?${new URLSearchParams({ cwd: `${cwd}/missing` })}`, "reader"))
            .status,
        ).toBe(404);
        const query = new URLSearchParams({ cwd, path: "tracked.txt", scope: "unstaged" });
        for (const route of [`status?${query}`, `diff?${query}`, `branches?${query}`]) {
          const response = yield* request(route, "reader");
          expect(response.status).toBe(200);
          expect(response.headers.get("cache-control")).toBe("no-store");
        }
        expect(
          (yield* request("stage", "writer", JSON.stringify({ cwd, paths: [".git/config"] })))
            .status,
        ).toBe(400);
        yield* write("tracked.txt", "changed\n");
        yield* write("discard.txt", "untracked");
        for (const [route, data] of [
          ["stage", { paths: ["tracked.txt"] }],
          ["unstage", { all: true }],
          ["discard", { paths: ["discard.txt"] }],
          ["commit", { message: "route commit", stageAll: true }],
          ["push", {}],
          ["pull", {}],
          ["fetch", {}],
          ["branch/create", { branch: "http-branch" }],
          ["branch/switch", { branch: "main" }],
        ] as const) {
          const response = yield* post(route, data);
          expect(response.status, `${route}: ${yield* Effect.promise(() => response.text())}`).toBe(
            200,
          );
        }
        expect((yield* run(["log", "-1", "--format=%s"])).trim()).toBe("route commit");
      }),
  );
});
