import "~/index.css";

import { RegistryContext, useAtomSet } from "@effect/atom-react";
import { scopeProjectRef, scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  PrimaryConnectionTarget,
  type PreparedConnection,
} from "@t3tools/client-runtime/connection";
import {
  AuthSourceControlWriteScope,
  EnvironmentId,
  ProjectId,
  ThreadId,
} from "@t3tools/contracts";
import * as Option from "effect/Option";
import { AsyncResult, Atom, AtomRegistry } from "effect/reactivity";
import { useState } from "react";
import { expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import { RightPanelTabs } from "~/components/RightPanelTabs";
import { PanelLayoutControls } from "~/components/chat/PanelLayoutControls";
import { SidebarProjectFolderHeader } from "~/components/sidebar/SidebarProjectFolderHeader";
import type { ScmFileEntry, ScmStatus } from "~/lib/scmClient";
import { selectThreadRightPanelState, useRightPanelStore } from "~/rightPanelStore";
import type { SidebarProjectSnapshot } from "~/sidebarProjectGrouping";
import { render, stubGlobal } from "../../../test/render";
import type * as SessionModule from "~/state/session";
import type * as VcsModule from "~/state/vcs";
import type * as AtomCommandModule from "~/state/use-atom-command";
import GitScmPanel from "./GitScmPanel";

const mocks = vi.hoisted(() => ({
  canWrite: true,
  branch: "feat/demo",
  refreshStatus: vi.fn(),
  refreshBranch: vi.fn(),
}));
const environmentId = EnvironmentId.make("scm-browser");
const projectId = ProjectId.make("scm-project");
const threadRef = scopeThreadRef(environmentId, ThreadId.make("scm-thread"));
const cwd = "/workspace/demo";
const descriptor = {
  environmentId,
  label: "Test",
  httpBaseUrl: window.location.origin,
  wsBaseUrl: "ws://localhost",
};
const prepared: PreparedConnection = {
  ...descriptor,
  target: new PrimaryConnectionTarget(descriptor),
  socketUrl: descriptor.wsBaseUrl,
  httpAuthorization: null,
};

vi.mock("~/state/session", async (importOriginal) => ({
  ...(await importOriginal<typeof SessionModule>()),
  usePreparedConnection: () => Option.some(prepared),
  useEnvironmentScope: (_environment: EnvironmentId, scope: string) =>
    scope !== AuthSourceControlWriteScope || mocks.canWrite,
}));

const badgeAtom = Atom.make(AsyncResult.success({ isRepo: true, refName: "feat/demo" }));
vi.mock("~/state/vcs", async (importOriginal) => {
  const actual = await importOriginal<typeof VcsModule>();
  return {
    ...actual,
    vcsEnvironment: {
      ...actual.vcsEnvironment,
      branch: () => badgeAtom,
      refreshStatus: mocks.refreshStatus,
      refreshBranch: mocks.refreshBranch,
    },
    vcsBranchRevalidation: () => badgeAtom,
  };
});
vi.mock("~/state/use-atom-command", async (importOriginal) => {
  const actual = await importOriginal<typeof AtomCommandModule>();
  return {
    ...actual,
    useAtomCommand: function useTestAtomCommand(command: unknown) {
      const set = useAtomSet(badgeAtom);
      if (command === mocks.refreshStatus) return async () => mocks.refreshStatus();
      if (command === mocks.refreshBranch)
        return async () => {
          mocks.refreshBranch();
          set(AsyncResult.success({ isRepo: true, refName: mocks.branch }));
        };
      return async () => ({ _tag: "Success" });
    },
  };
});

const project = {
  id: projectId,
  environmentId,
  title: "Demo",
  workspaceRoot: cwd,
  scripts: [],
  defaultModelSelection: null,
  createdAt: "2026-01-01T00:00:00Z",
  updatedAt: "2026-01-01T00:00:00Z",
  physicalProjectKey: "project-key",
  environmentLabel: null,
};
const group: SidebarProjectSnapshot = {
  ...project,
  projectKey: "group-key",
  displayName: "Demo Project",
  groupedProjectCount: 1,
  environmentPresence: "local-only",
  allRemoteMembersAreDesktopLocal: false,
  allRemoteMembersAreWsl: false,
  memberProjects: [project],
  memberProjectRefs: [scopeProjectRef(environmentId, projectId)],
  remoteEnvironmentLabels: [],
  pinned: false,
  archived: false,
};

const changed: ScmFileEntry = { path: "next.txt", code: "M" };
const untracked: ScmFileEntry = { path: "中文 & file.txt", code: "?" };
const staged: ScmFileEntry = { path: "ready.txt", code: "A" };

function simulateScm(initial: Partial<ScmStatus> = {}) {
  let status: ScmStatus = {
    isRepo: true,
    repoRoot: cwd,
    branch: "feat/demo",
    headOid: "abcdef",
    isUnborn: false,
    isDetached: false,
    upstream: "origin/feat/demo",
    hasPrimaryRemote: true,
    ahead: 1,
    behind: 2,
    staged: [staged],
    unstaged: [changed, untracked],
    hasConflicts: false,
    ...initial,
  };
  const posts: Array<{ route: string; body: Record<string, unknown> }> = [];
  let statusReads = 0;
  let failCommit = false;
  let refs = ["feat/demo", "main", "origin/release"];
  const original = globalThis.fetch;
  const fetch = vi.fn<typeof globalThis.fetch>(async (input, init) => {
    const url = new URL(
      input instanceof Request ? input.url : String(input),
      window.location.origin,
    );
    if (!url.pathname.startsWith("/api/scm/")) return original(input, init);
    const route = url.pathname.slice("/api/scm/".length);
    if (route === "status") {
      statusReads++;
      return Response.json(status);
    }
    if (route === "diff")
      return Response.json({
        diff: `@@ -1 +1 @@\n+${url.searchParams.get("scope")}:${url.searchParams.get("path")}`,
        isBinary: false,
        isTruncated: false,
      });
    if (route === "branches")
      return Response.json({
        isRepo: true,
        hasPrimaryRemote: true,
        nextCursor: null,
        totalCount: refs.length,
        refs: refs.map((name) => ({
          name,
          current: name === status.branch,
          isDefault: name === "main",
          isRemote: name.startsWith("origin/"),
          worktreePath: null,
        })),
      });
    const body = JSON.parse(String(init?.body)) as {
      paths?: string[];
      all?: boolean;
      branch?: string;
      push?: boolean;
      stageAll?: boolean;
    };
    posts.push({ route, body });
    switch (route) {
      case "stage": {
        const matches = status.unstaged.filter(
          (entry) => body.all || body.paths?.includes(entry.path),
        );
        status = {
          ...status,
          unstaged: status.unstaged.filter((entry) => !matches.includes(entry)),
          staged: [
            ...status.staged,
            ...matches.map((entry) => ({
              ...entry,
              code: entry.code === "?" ? ("A" as const) : entry.code,
            })),
          ],
        };
        break;
      }
      case "unstage": {
        const matches = status.staged.filter(
          (entry) => body.all || body.paths?.includes(entry.path),
        );
        status = {
          ...status,
          staged: status.staged.filter((entry) => !matches.includes(entry)),
          unstaged: [
            ...status.unstaged,
            ...matches.map((entry) => ({
              ...entry,
              code: entry.code === "A" ? ("?" as const) : entry.code,
            })),
          ],
        };
        break;
      }
      case "discard":
        status = {
          ...status,
          unstaged: status.unstaged.filter((entry) => !body.paths?.includes(entry.path)),
        };
        break;
      case "commit":
        if (failCommit) return Response.json({ error: "Commit hook refused." }, { status: 409 });
        status = {
          ...status,
          staged: [],
          unstaged: body.stageAll ? [] : status.unstaged,
          ahead: status.ahead + 1,
        };
        return Response.json({
          committed: true,
          commitSha: "cafef00",
          pushed: false,
          pushError: body.push ? "Remote rejected the push." : null,
          status,
        });
      case "branch/create":
        refs = [...refs, body.branch!];
      // falls through
      case "branch/switch":
        mocks.branch = body.branch!;
        status = { ...status, branch: mocks.branch };
        break;
      case "push":
        status = { ...status, ahead: 0 };
        break;
      case "pull":
        status = { ...status, behind: 0 };
        return Response.json({
          status: "pulled",
          refName: status.branch,
          upstreamRef: status.upstream,
          scmStatus: status,
        });
    }
    return Response.json(status);
  });
  return {
    fetch,
    posts,
    statusReads: () => statusReads,
    failNextCommit: (value: boolean) => {
      failCommit = value;
    },
  };
}

const noop = () => {};
function Workspace({
  revision = "r1",
  mutationId = null,
}: {
  revision?: string;
  mutationId?: string | null;
}) {
  const [collapsed, setCollapsed] = useState(false);
  return (
    <div className="flex h-[600px]">
      <ul className="w-48 shrink-0">
        <SidebarProjectFolderHeader
          group={group}
          collapsed={collapsed}
          hiddenThreads={[]}
          onToggle={() => setCollapsed((current) => !current)}
          onNewThread={noop}
          onContextMenu={noop}
        />
      </ul>
      <section className="min-w-0 flex-1">
        <GitScmPanel
          environmentId={environmentId}
          cwd={cwd}
          workspaceRevision={revision}
          workspaceMutationId={mutationId}
        />
      </section>
    </div>
  );
}

function scopedWorkspace(canWrite = true): Disposable {
  mocks.canWrite = canWrite;
  return {
    [Symbol.dispose]() {
      mocks.canWrite = true;
      mocks.branch = "feat/demo";
      useRightPanelStore.getState().removeThread(threadRef);
    },
  };
}

it("shows the branch badge, stages and unstages files, and previews each scope before discarding", async () => {
  using _workspace = scopedWorkspace();
  const api = simulateScm();
  using _fetch = stubGlobal("fetch", api.fetch);
  const registry = AtomRegistry.make();
  await using screen = await render(
    <RegistryContext value={registry}>
      <Workspace />
    </RegistryContext>,
  );
  const projectRow = screen.getByTestId("sidebar-project-folder");
  await expect.element(projectRow.getByText("feat/demo")).toBeVisible();
  await expect
    .element(projectRow.getByRole("button", { name: /Demo Project feat\/demo/ }))
    .toHaveAttribute("aria-expanded", "true");
  await projectRow.getByText("feat/demo").click();
  await expect
    .element(projectRow.getByRole("button", { name: /Demo Project feat\/demo/ }))
    .toHaveAttribute("aria-expanded", "false");
  await expect.element(screen.getByText("↑1")).toBeVisible();
  await expect.element(screen.getByText("↓2")).toBeVisible();
  const changes = screen.getByRole("region", { name: "Changes", exact: true });
  const index = screen.getByRole("region", { name: "Staged Changes", exact: true });
  await changes.getByText("next.txt", { exact: true }).click();
  await expect.element(screen.getByText("+unstaged:next.txt")).toBeVisible();
  await changes.getByRole("button", { name: "Stage next.txt" }).click();
  await expect.element(index.getByText("next.txt")).toBeVisible();
  await expect.element(screen.getByText("+staged:next.txt")).toBeVisible();
  await index.getByText("ready.txt", { exact: true }).click();
  await expect.element(screen.getByText("+staged:ready.txt")).toBeVisible();
  await index.getByRole("button", { name: "Unstage next.txt" }).click();
  await expect.element(changes.getByText("next.txt")).toBeVisible();
  await changes.getByRole("button", { name: "Stage all", exact: true }).click();
  await expect.element(changes.getByText("No unstaged changes.")).toBeVisible();
  await index.getByRole("button", { name: "Unstage all", exact: true }).click();
  await expect.element(index.getByText("No staged changes.")).toBeVisible();
  const discard = changes.getByRole("button", { name: `Discard changes to ${untracked.path}` });
  // The fixture moves a staged add back as an untracked file when all are unstaged.
  await discard.click();
  const dialog = page.getByRole("alertdialog");
  await expect.element(dialog.getByText(untracked.path, { exact: false })).toBeVisible();
  await dialog.getByRole("button", { name: "Cancel" }).click();
  expect(api.posts.some(({ route }) => route === "discard")).toBe(false);
  await discard.click();
  await dialog.getByRole("button", { name: "Discard", exact: true }).click();
  await expect.element(discard).not.toBeInTheDocument();
  expect(api.posts.map(({ route }) => route)).toEqual([
    "stage",
    "unstage",
    "stage",
    "unstage",
    "discard",
  ]);
  expect(api.posts.at(-1)?.body).toMatchObject({ cwd, paths: [untracked.path] });
});

it("commits staged files only, keeps failed messages, reports a partial push, and switches branches", async () => {
  using _workspace = scopedWorkspace();
  const api = simulateScm();
  using _fetch = stubGlobal("fetch", api.fetch);
  const registry = AtomRegistry.make();
  await using screen = await render(
    <RegistryContext value={registry}>
      <Workspace />
    </RegistryContext>,
  );
  const message = screen.getByRole("textbox", { name: "Commit message" });
  await message.fill("Subject\n\nDetails");
  api.failNextCommit(true);
  await screen.getByRole("button", { name: "Commit (1)", exact: true }).click();
  await expect.element(screen.getByRole("alert")).toHaveTextContent("Commit hook refused.");
  await expect.element(message).toHaveValue("Subject\n\nDetails");
  api.failNextCommit(false);
  await screen.getByRole("button", { name: "Commit & Push", exact: true }).click();
  await expect
    .element(screen.getByRole("alert"))
    .toHaveTextContent("Created commit cafef00, but push failed: Remote rejected the push.");
  await expect.element(message).toHaveValue("");
  await expect.element(screen.getByText("↑2")).toBeVisible();
  await expect.element(screen.getByText("next.txt", { exact: true })).toBeVisible();
  await message.fill("All changes");
  await screen.getByRole("button", { name: "Stage all & Commit", exact: true }).click();
  await expect.element(message).toHaveValue("");
  expect(api.posts.filter(({ route }) => route === "commit").map(({ body }) => body)).toMatchObject(
    [
      { stageAll: false, push: false },
      { message: "Subject\n\nDetails", stageAll: false, push: true },
      { stageAll: true, push: false },
    ],
  );
  for (const name of ["Push", "Pull", "Fetch"]) {
    await screen.getByRole("button", { name: new RegExp(`^${name}`) }).click();
    await expect.element(screen.getByRole("button", { name: "Refresh Git status" })).toBeEnabled();
  }
  await screen.getByRole("button", { name: "Git branch: feat/demo" }).click();
  await page.getByRole("textbox", { name: "Search branches" }).fill("main");
  await page.getByRole("button", { name: "main", exact: true }).click();
  await expect
    .element(screen.getByTestId("sidebar-project-folder").getByText("main", { exact: true }))
    .toBeVisible();
  await screen.getByRole("button", { name: "Git branch: main" }).click();
  await page.getByRole("textbox", { name: "New branch name" }).fill("topic/fresh");
  await page.getByRole("button", { name: "Create & switch branch" }).click();
  await expect
    .element(screen.getByRole("button", { name: "Git branch: topic/fresh" }))
    .toBeVisible();
  expect(api.posts.slice(-5).map(({ route }) => route)).toEqual([
    "push",
    "pull",
    "fetch",
    "branch/switch",
    "branch/create",
  ]);
});

it("blocks bulk staging and commits while allowing explicit staging of a conflicted file", async () => {
  using _workspace = scopedWorkspace();
  const api = simulateScm({
    hasConflicts: true,
    staged: [],
    unstaged: [{ path: "merge.txt", code: "U" }],
  });
  using _fetch = stubGlobal("fetch", api.fetch);
  await using screen = await render(
    <RegistryContext value={AtomRegistry.make()}>
      <Workspace />
    </RegistryContext>,
  );
  await screen.getByRole("textbox", { name: "Commit message" }).fill("Merge changes");
  for (const name of ["Stage all & Commit", "Stage all & Push", "Stage all"]) {
    const button = screen.getByRole("button", { name, exact: true });
    await expect.element(button).toBeDisabled();
    await button.click({ force: true });
  }
  await userEvent.keyboard("{Control>}{Enter}{/Control}");
  expect(api.posts).toEqual([]);
  const stageFile = screen.getByRole("button", { name: "Stage merge.txt", exact: true });
  await expect.element(stageFile).toBeEnabled();
  await stageFile.click();
  expect(api.posts).toMatchObject([{ route: "stage", body: { paths: ["merge.txt"] } }]);
});

it("keeps SCM read-only while refreshing on revisions, mutations and focus return", async () => {
  using _workspace = scopedWorkspace(false);
  const api = simulateScm();
  using _fetch = stubGlobal("fetch", api.fetch);
  const registry = AtomRegistry.make();
  await using screen = await render(
    <RegistryContext value={registry}>
      <Workspace />
    </RegistryContext>,
  );
  for (const name of [
    "Stage next.txt",
    "Unstage ready.txt",
    "Stage all",
    "Unstage all",
    "Discard changes to next.txt",
    "Commit (1)",
    "Commit & Push",
    "Fetch",
  ]) {
    await expect.element(screen.getByRole("button", { name, exact: true })).toBeDisabled();
  }
  await expect.element(screen.getByRole("textbox", { name: "Commit message" })).toBeDisabled();
  await screen.getByText("next.txt", { exact: true }).click();
  await expect.element(screen.getByText("+unstaged:next.txt")).toBeVisible();
  await screen.getByRole("button", { name: "Git branch: feat/demo" }).click();
  await expect
    .element(page.getByRole("button", { name: "origin/release", exact: true }))
    .toBeDisabled();
  await expect.element(page.getByRole("textbox", { name: "New branch name" })).toBeDisabled();
  await userEvent.keyboard("{Escape}");
  const before = api.statusReads();
  await screen.rerender(
    <RegistryContext value={registry}>
      <Workspace revision="r2" />
    </RegistryContext>,
  );
  await expect.poll(api.statusReads).toBeGreaterThan(before);
  const afterRevision = api.statusReads();
  await screen.rerender(
    <RegistryContext value={registry}>
      <Workspace revision="r2" mutationId="agent-edited" />
    </RegistryContext>,
  );
  await expect.poll(api.statusReads).toBeGreaterThan(afterRevision);
  const afterMutation = api.statusReads();
  window.dispatchEvent(new Event("focus"));
  await expect.poll(api.statusReads).toBeGreaterThan(afterMutation);
  expect(api.posts).toEqual([]);
});

function Launcher() {
  const panel = useRightPanelStore((state) =>
    selectThreadRightPanelState(state.byThreadKey, threadRef),
  );
  return (
    <div className="flex h-80 w-120 flex-col">
      <PanelLayoutControls
        showThreadPanelControl={false}
        showTerminalControl={false}
        gitAvailable
        gitOpen={panel.isOpen && panel.activeSurfaceId === "git"}
        onToggleGit={() => useRightPanelStore.getState().toggle(threadRef, "git")}
        terminalAvailable={false}
        terminalOpen={false}
        terminalShortcutLabel={null}
        onToggleTerminal={noop}
        threadPanelOpen={false}
        threadPanelPresentation="inline"
        threadPanelShortcutLabel={null}
        onToggleThreadPanel={noop}
        rightPanelAvailable
        rightPanelOpen={panel.isOpen}
        rightPanelShortcutLabel={null}
        onToggleRightPanel={noop}
      />
      <RightPanelTabs
        mode="inline"
        open={panel.isOpen}
        keybindings={[]}
        getShortcutContext={() => ({
          terminalFocus: false,
          terminalOpen: false,
          previewFocus: false,
          previewOpen: false,
          isWeb: true,
          isDesktop: false,
        })}
        surfaces={panel.surfaces}
        activeSurfaceId={panel.activeSurfaceId}
        environmentId={environmentId}
        pendingSurfaceIds={new Set()}
        previewSessions={{}}
        desktopByTabId={{}}
        terminalLabelsById={new Map()}
        onActivate={noop}
        onCloseSurface={(surface) =>
          useRightPanelStore.getState().closeSurface(threadRef, surface.id)
        }
        onCloseSelectedSurfaces={noop}
        onCloseOtherSurfaces={noop}
        onCloseAllSurfaces={noop}
        onCloseSurfacesToRight={noop}
        onCopyFilePath={noop}
        onAddBrowser={noop}
        onAddBrowserInProfile={noop}
        onAddTerminal={noop}
        onAddDiff={noop}
        onAddFiles={noop}
        onAddGit={() => useRightPanelStore.getState().openGit(threadRef)}
        onAddPullRequest={noop}
        onAddPullRequests={noop}
        onAddDevice={noop}
        browserAvailable={false}
        terminalAvailable={false}
        diffAvailable={false}
        filesAvailable={false}
        gitAvailable
        pullRequestAvailable={false}
        pullRequestsAvailable={false}
        deviceAvailable={false}
      >
        {null}
      </RightPanelTabs>
    </div>
  );
}

it("opens a singleton Git tab from the titlebar, empty-state G shortcut and add menu", async () => {
  using _workspace = scopedWorkspace();
  useRightPanelStore.getState().show(threadRef);
  await using screen = await render(<Launcher />);
  const toggle = screen.getByRole("button", { name: "Toggle Git panel" });
  await toggle.click();
  const tab = screen.getByRole("button", { name: "Git", exact: true });
  await expect.element(tab).toHaveAttribute("aria-pressed", "true");
  await toggle.click();
  await expect.element(toggle).toHaveAttribute("aria-pressed", "false");
  await toggle.click();
  useRightPanelStore.getState().closeSurface(threadRef, "git");
  useRightPanelStore.getState().show(threadRef);
  await expect.element(screen.getByRole("button", { name: /^Git/ })).toBeVisible();
  await userEvent.keyboard("g");
  await expect.element(tab).toBeVisible();
  await screen.getByRole("button", { name: "Add panel surface" }).click();
  await page.getByRole("menuitem", { name: /^Git/ }).click();
  await expect.element(tab).toHaveAttribute("aria-pressed", "true");
  expect(
    selectThreadRightPanelState(useRightPanelStore.getState().byThreadKey, threadRef).surfaces,
  ).toEqual([{ id: "git", kind: "git" }]);
});
