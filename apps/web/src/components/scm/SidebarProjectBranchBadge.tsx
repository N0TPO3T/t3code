import { useAtomMount } from "@effect/atom-react";
import { GitBranchIcon } from "lucide-react";

import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import type { SidebarProjectSnapshot } from "~/sidebarProjectGrouping";
import { useEnvironmentQuery } from "~/state/query";
import { vcsBranchRevalidation, vcsEnvironment } from "~/state/vcs";

export function SidebarProjectBranchBadge({ group }: { group: SidebarProjectSnapshot }) {
  const project = group.memberProjects[0];
  const target =
    project === undefined
      ? null
      : { environmentId: project.environmentId, cwd: project.workspaceRoot };
  const { data } = useEnvironmentQuery(
    target === null
      ? null
      : vcsEnvironment.branch({
          environmentId: target.environmentId,
          input: { cwd: target.cwd },
        }),
  );
  useAtomMount(vcsBranchRevalidation(target));
  if (!data || data.isRepo === false || !data.refName) return null;
  return (
    <SharedTooltipTrigger
      render={
        <span className="flex min-w-0 max-w-28 shrink items-center gap-0.5 rounded bg-sidebar-foreground/5 px-1 font-mono text-3xs text-sidebar-muted-foreground" />
      }
      label={data.refName}
      side="right"
    >
      <GitBranchIcon aria-hidden className="size-3 shrink-0" />
      <span className="truncate">{data.refName}</span>
    </SharedTooltipTrigger>
  );
}
