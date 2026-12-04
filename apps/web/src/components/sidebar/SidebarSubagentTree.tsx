import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import type { ContextMenuItem, ScopedThreadRef, ThreadId } from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import { T, useGT, Var } from "gt-react";
import {
  ChevronDownIcon,
  ChevronRightIcon,
  EyeIcon,
  Minimize2Icon,
  PanelRightIcon,
  PinIcon,
  PinOffIcon,
} from "lucide-react";
import { useState } from "react";
import { contextMenuSourceOf, openContextMenuFromKeyboard } from "~/contextMenuSource";
import { useLocalStorage } from "~/hooks/useLocalStorage";
import type {
  SidebarSubagentEntry,
  SidebarSubagents,
  SubagentSidebarAction,
} from "~/lib/subagentSidebarClient";
import { ensureLocalApi } from "~/localApi";
import { useRightPanelStore } from "~/rightPanelStore";

const expandSchema = Schema.NullOr(Schema.Boolean);
const statusColor: Record<SidebarSubagentEntry["status"], string> = {
  running: "bg-info-foreground",
  waiting: "bg-warning-foreground",
  completed: "bg-success-foreground",
  failed: "bg-destructive",
  cancelled: "bg-muted-foreground",
  idle: "bg-border",
};
const quickActionClass =
  "grid size-6 shrink-0 place-items-center rounded text-muted-foreground hover:bg-muted hover:text-foreground [&_svg]:size-3.5";

type TreeProps = {
  readonly parent: ScopedThreadRef;
  readonly activeThreadKey: string | null;
  readonly groups: SidebarSubagents["byParent"];
  readonly canOperate: boolean;
  readonly navigate: (thread: ScopedThreadRef) => void | Promise<void>;
  readonly onAction: (id: ThreadId, action: SubagentSidebarAction) => void;
  readonly ancestors?: readonly ThreadId[];
};

export function SidebarSubagentTree({ ancestors = [], ...props }: TreeProps) {
  const gt = useGT();
  const parentKey = scopedThreadKey(props.parent);
  const [override, setOverride] = useLocalStorage(
    `t3code:sidebar-subagents:${parentKey}`,
    null,
    expandSchema,
  );
  const [showHidden, setShowHidden] = useState(false);
  const group = props.groups[props.parent.threadId];
  if (!group || ancestors.includes(props.parent.threadId)) return null;
  const active = group.visible.filter(
    (child) =>
      child.status === "running" || child.status === "waiting" || child.hasPendingAttention,
  ).length;
  const expanded = override ?? group.visible.length > 0;
  const count = group.visible.length + group.hidden.length;
  const children = [...(expanded ? group.visible : []), ...(showHidden ? group.hidden : [])];
  const openRight = async (id: ThreadId) => {
    if (props.activeThreadKey !== parentKey) await props.navigate(props.parent);
    useRightPanelStore.getState().openThread(props.parent, id);
  };
  const panelLabel = gt`Open in right panel`;
  const showLabel = gt`Restore subagent`;
  const hideLabel = gt`Hide now`;
  return (
    <div className="ms-4 min-w-0 border-l border-border/70 ps-2">
      <div className="flex flex-wrap items-center gap-x-2 text-xs text-muted-foreground">
        <button
          type="button"
          className="inline-flex items-center gap-1 py-1 hover:text-foreground"
          aria-expanded={expanded}
          onClick={() => setOverride(!expanded)}
        >
          {expanded ? (
            <ChevronDownIcon aria-hidden className="size-3" />
          ) : (
            <ChevronRightIcon aria-hidden className="size-3" />
          )}
          <T>
            <Var>{count}</Var> subagents
          </T>
          {active > 0 ? (
            <span className="text-info-foreground">
              <T>
                <Var>{active}</Var> active
              </T>
            </span>
          ) : null}
        </button>
        {group.hidden.length > 0 ? (
          <button
            type="button"
            className="py-1 hover:text-foreground"
            aria-expanded={showHidden}
            onClick={() => setShowHidden(!showHidden)}
          >
            {showHidden ? (
              <T>Hide collapsed subagents</T>
            ) : (
              <T>
                Show <Var>{group.hidden.length}</Var> collapsed subagents
              </T>
            )}
          </button>
        ) : null}
      </div>
      {children.length > 0 ? (
        <ul className="min-w-0">
          {children.map((child) => {
            const childRef = scopeThreadRef(props.parent.environmentId, child.threadId);
            const selected = props.activeThreadKey === scopedThreadKey(childRef);
            const hidden = child.sidebarHiddenAt !== null;
            const canDismiss =
              !hidden &&
              !child.keepOpen &&
              !child.isPinned &&
              !child.hasPendingAttention &&
              child.status !== "running" &&
              child.status !== "waiting" &&
              props.groups[child.threadId] === undefined &&
              (child.dagTaskStatus === undefined ||
                child.dagTaskStatus === "succeeded" ||
                child.dagTaskStatus === "failed" ||
                child.dagTaskStatus === "cancelled");
            const keepLabel = child.keepOpen ? gt`Allow auto-close` : gt`Keep open`;
            return (
              <li key={child.threadId} className="min-w-0">
                <div
                  className="group/subagent relative flex min-w-0 items-center rounded-md before:absolute before:top-1/2 before:-start-2 before:w-2 before:border-t before:border-border/70 data-[selected=true]:bg-accent hover:bg-accent/60"
                  data-selected={selected}
                  onContextMenu={(event) => {
                    event.preventDefault();
                    event.stopPropagation();
                    const entries: ContextMenuItem<"panel" | "keep" | "dismiss" | "reveal">[] = [
                      { id: "panel", label: panelLabel },
                    ];
                    if (props.canOperate) {
                      if (hidden) entries.push({ id: "reveal", label: showLabel });
                      else entries.push({ id: "keep", label: keepLabel });
                      if (canDismiss) entries.push({ id: "dismiss", label: hideLabel });
                    }
                    void ensureLocalApi()
                      .contextMenu.show(
                        entries,
                        { x: event.clientX, y: event.clientY },
                        contextMenuSourceOf(event),
                      )
                      .then((action) => {
                        if (action === "panel") return openRight(child.threadId);
                        if (action === "keep")
                          props.onAction(child.threadId, { keepOpen: !child.keepOpen });
                        if (action === "dismiss" || action === "reveal")
                          props.onAction(child.threadId, action);
                      });
                  }}
                >
                  <button
                    type="button"
                    aria-current={selected ? "page" : undefined}
                    className="flex min-w-0 flex-1 items-center gap-2 px-1.5 py-1 text-start text-xs"
                    onKeyDown={openContextMenuFromKeyboard}
                    onClick={(event) => {
                      if (event.metaKey || event.ctrlKey) void openRight(child.threadId);
                      else void props.navigate(childRef);
                    }}
                  >
                    <span
                      aria-hidden
                      className={`size-1.5 shrink-0 rounded-full ${statusColor[child.status]}`}
                    />
                    <span className="truncate">{child.title}</span>
                    {child.keepOpen || child.isPinned ? (
                      <PinIcon aria-hidden className="size-3 shrink-0 text-muted-foreground" />
                    ) : null}
                  </button>
                  <div className="flex shrink-0 items-center pointer-fine:opacity-0 group-hover/subagent:opacity-100 group-focus-within/subagent:opacity-100">
                    <SubagentActionButton
                      label={panelLabel}
                      onClick={() => void openRight(child.threadId)}
                    >
                      <PanelRightIcon aria-hidden />
                    </SubagentActionButton>
                    {props.canOperate && hidden ? (
                      <SubagentActionButton
                        label={showLabel}
                        onClick={() => props.onAction(child.threadId, "reveal")}
                      >
                        <EyeIcon aria-hidden />
                      </SubagentActionButton>
                    ) : props.canOperate ? (
                      <SubagentActionButton
                        label={keepLabel}
                        onClick={() =>
                          props.onAction(child.threadId, { keepOpen: !child.keepOpen })
                        }
                      >
                        {child.keepOpen ? <PinOffIcon aria-hidden /> : <PinIcon aria-hidden />}
                      </SubagentActionButton>
                    ) : null}
                    {props.canOperate && canDismiss ? (
                      <SubagentActionButton
                        label={hideLabel}
                        onClick={() => props.onAction(child.threadId, "dismiss")}
                      >
                        <Minimize2Icon aria-hidden />
                      </SubagentActionButton>
                    ) : null}
                  </div>
                </div>
                <SidebarSubagentTree
                  {...props}
                  parent={childRef}
                  ancestors={[...ancestors, props.parent.threadId]}
                />
              </li>
            );
          })}
        </ul>
      ) : null}
    </div>
  );
}

function SubagentActionButton({
  label,
  onClick,
  children,
}: {
  label: string;
  onClick: () => void;
  children: React.ReactNode;
}) {
  return (
    <SharedTooltipTrigger
      label={label}
      render={
        <button type="button" aria-label={label} className={quickActionClass} onClick={onClick} />
      }
    >
      {children}
    </SharedTooltipTrigger>
  );
}
