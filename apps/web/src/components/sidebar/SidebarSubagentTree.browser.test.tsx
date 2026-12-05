import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import { useState } from "react";
import { expect, it, vi } from "vite-plus/test";
import { userEvent } from "vite-plus/test/browser";
import { render } from "../../../test/render";
import type { SidebarSubagentEntry } from "~/lib/subagentSidebarClient";
import { selectActiveRightPanelSurface, useRightPanelStore } from "~/rightPanelStore";
import { SidebarSubagentTree } from "./SidebarSubagentTree";

const environment = EnvironmentId.make("sidebar-subagent-ui");
const parent = scopeThreadRef(environment, ThreadId.make("parent"));
const child = scopeThreadRef(environment, ThreadId.make("child"));
const parentKey = scopedThreadKey(parent);
const entry: SidebarSubagentEntry = {
  threadId: child.threadId,
  parentThreadId: parent.threadId,
  projectId: ProjectId.make("project"),
  kind: "delegated_subagent",
  title: "Nested code reviewer",
  status: "running",
  hasPendingAttention: false,
  createdAt: "2026-01-01T00:00:00.000Z",
  updatedAt: "2026-01-01T00:00:00.000Z",
  settledAt: null,
  autoCleanupAt: null,
  keepOpen: false,
  sidebarHiddenAt: null,
  isPinned: false,
};

it("opens active children in main chat by default and in the parent's split on modifier or quick action", async () => {
  const initial = useRightPanelStore.getState();
  using _cleanup = {
    [Symbol.dispose]: () => {
      useRightPanelStore.setState(initial, true);
      localStorage.removeItem("t3code:sidebar-subagents:" + parentKey);
    },
  };
  const other = scopeThreadRef(environment, ThreadId.make("other"));
  function Workspace() {
    const [route, navigate] = useState(other);
    return (
      <>
        <output aria-label="Main chat">{route.threadId}</output>
        <SidebarSubagentTree
          parent={parent}
          activeThreadKey={scopedThreadKey(route)}
          navigate={navigate}
          groups={{ [parent.threadId]: { visible: [entry], hidden: [] } }}
          canOperate
          onAction={vi.fn()}
        />
      </>
    );
  }
  await using view = await render(<Workspace />);
  const row = view.getByRole("button", { name: entry.title });
  await expect.element(row).toBeVisible();
  await userEvent.click(row);
  await expect.element(view.getByLabelText("Main chat")).toHaveTextContent("child");
  await expect.element(row).toHaveAttribute("aria-current", "page");
  expect(
    selectActiveRightPanelSurface(useRightPanelStore.getState().byThreadKey, parent),
  ).toBeNull();

  await userEvent.click(row, { modifiers: ["Meta"] });
  await expect.element(view.getByLabelText("Main chat")).toHaveTextContent("parent");
  expect(
    selectActiveRightPanelSurface(useRightPanelStore.getState().byThreadKey, parent),
  ).toMatchObject({ kind: "thread", threadId: child.threadId });
  useRightPanelStore.getState().close(parent);
  await userEvent.click(row);
  await userEvent.click(view.getByRole("button", { name: "Open in right panel" }));
  await expect.element(view.getByLabelText("Main chat")).toHaveTextContent("parent");
  expect(
    selectActiveRightPanelSurface(useRightPanelStore.getState().byThreadKey, parent),
  ).toMatchObject({ kind: "thread", threadId: child.threadId });
});

it("persists manual collapse against activity, ignores hidden children in counts, and disappears once all children settle away", async () => {
  using _cleanup = {
    [Symbol.dispose]: () => localStorage.removeItem("t3code:sidebar-subagents:" + parentKey),
  };
  const onAction = vi.fn();
  const settledHidden: SidebarSubagentEntry = {
    ...entry,
    threadId: ThreadId.make("hidden-child"),
    title: "Already collapsed child",
    status: "completed",
    sidebarHiddenAt: entry.updatedAt,
  };
  const tree = (childEntry: SidebarSubagentEntry, extraHidden: SidebarSubagentEntry[] = []) => (
    <SidebarSubagentTree
      parent={parent}
      activeThreadKey={null}
      navigate={vi.fn()}
      groups={{
        [parent.threadId]: {
          visible: childEntry.sidebarHiddenAt === null ? [childEntry] : [],
          hidden: childEntry.sidebarHiddenAt === null ? extraHidden : [childEntry, ...extraHidden],
        },
      }}
      canOperate
      onAction={onAction}
    />
  );
  await using view = await render(tree(entry, [settledHidden]));
  const toggle = view.getByRole("button", { name: /1 subagents/ });
  const row = view.getByRole("button", { name: entry.title });
  await expect.element(toggle).toBeVisible();
  await expect
    .element(view.getByRole("button", { name: /collapsed subagents/i }))
    .not.toBeInTheDocument();
  await expect
    .element(view.getByRole("button", { name: settledHidden.title }))
    .not.toBeInTheDocument();
  await expect.element(view.getByRole("button", { name: "Hide now" })).not.toBeInTheDocument();
  await userEvent.click(toggle);
  await view.rerender(tree({ ...entry, status: "waiting" }, [settledHidden]));
  await expect.element(row).not.toBeInTheDocument();
  await userEvent.click(toggle);
  await view.rerender(tree({ ...entry, status: "completed" }, [settledHidden]));
  await expect.element(row).toBeVisible();
  await userEvent.click(view.getByRole("button", { name: "Keep open" }));
  expect(onAction).toHaveBeenLastCalledWith(child.threadId, { keepOpen: true });
  await view.rerender(tree({ ...entry, status: "completed", keepOpen: true }, [settledHidden]));
  await userEvent.click(view.getByRole("button", { name: "Allow auto-close" }));
  expect(onAction).toHaveBeenLastCalledWith(child.threadId, { keepOpen: false });
  await view.rerender(tree({ ...entry, status: "completed" }, [settledHidden]));
  await userEvent.click(view.getByRole("button", { name: "Hide now" }));
  expect(onAction).toHaveBeenLastCalledWith(child.threadId, "dismiss");
  await view.rerender(
    tree({ ...entry, status: "completed", sidebarHiddenAt: entry.updatedAt }, [settledHidden]),
  );
  await expect.element(row).not.toBeInTheDocument();
  await expect.element(view.getByRole("button", { name: /subagents/i })).not.toBeInTheDocument();
});
