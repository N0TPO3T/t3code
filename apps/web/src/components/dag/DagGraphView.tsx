import type { DagRunSnapshot, DagTaskDep, DagTaskId } from "@t3tools/dag-orchestration/contracts";
import { computeTopologicalLayers } from "@t3tools/dag-orchestration/graph";
import { T, Var, useGT } from "gt-react";
import { BotIcon, ShieldCheckIcon } from "lucide-react";
import { useEffect, useRef, useState } from "react";

import { observeResize } from "~/lib/observeResize";
import { cn } from "~/lib/utils";
import { Badge } from "../ui/badge";
import { DagStatusBadge, DagTaskActions, DagWorkspaceBadge } from "./DagPresentation";
import type { DagMutation } from "./useDagData";

interface EdgePath extends DagTaskDep {
  readonly path: string;
}

function connectedEdges(deps: readonly DagTaskDep[], focus: DagTaskId | null) {
  const connected = new Set<DagTaskDep>();
  if (focus === null) return connected;
  for (const upstream of [true, false]) {
    const bySource = new Map<DagTaskId, DagTaskDep[]>();
    for (const edge of deps) {
      const source = upstream ? edge.taskId : edge.dependsOnTaskId;
      const edges = bySource.get(source);
      if (edges) edges.push(edge);
      else bySource.set(source, [edge]);
    }
    const queue = [focus];
    for (const source of queue) {
      for (const edge of bySource.get(source) ?? []) {
        if (connected.has(edge)) continue;
        connected.add(edge);
        queue.push(upstream ? edge.dependsOnTaskId : edge.taskId);
      }
    }
  }
  return connected;
}

export function DagGraphView({
  snapshot,
  selected,
  onSelect,
  disabled,
  mutate,
}: {
  readonly snapshot: DagRunSnapshot;
  readonly selected: DagTaskId | null;
  readonly onSelect: (id: DagTaskId) => void;
  readonly disabled: boolean;
  readonly mutate: DagMutation;
}) {
  const gt = useGT();
  const { tasks, deps, run } = snapshot;
  const layers = computeTopologicalLayers(tasks, deps);
  const canvasRef = useRef<HTMLDivElement>(null);
  const nodeRefs = useRef(new Map<DagTaskId, HTMLElement>());
  const [paths, setPaths] = useState<readonly EdgePath[]>([]);
  const [hovered, setHovered] = useState<DagTaskId | null>(null);
  const highlighted = connectedEdges(paths, hovered ?? selected);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- measure the mounted card positions and observe future layout changes for the SVG edges
  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const measure = () => {
      const canvasRect = canvas.getBoundingClientRect();
      const boxes = new Map(
        tasks.map(({ id }) => [id, nodeRefs.current.get(id)?.getBoundingClientRect()]),
      );
      const next = deps.flatMap((edge) => {
        const from = boxes.get(edge.dependsOnTaskId);
        const to = boxes.get(edge.taskId);
        if (!from || !to) return [];
        const x1 = from.right - canvasRect.left;
        const y1 = from.top + from.height / 2 - canvasRect.top;
        const x2 = to.left - canvasRect.left;
        const y2 = to.top + to.height / 2 - canvasRect.top;
        const curve = (x2 - x1) / 2;
        return [
          {
            ...edge,
            path: `M ${x1} ${y1} C ${x1 + curve} ${y1} ${x2 - curve} ${y2} ${x2} ${y2}`,
          },
        ];
      });
      setPaths(next);
    };
    // Cards and edges share the same canvas; scrolling moves both without remeasurement.
    return observeResize([canvas, ...nodeRefs.current.values()], measure);
  }, [tasks, deps]);

  if (!layers.length)
    return (
      <p className="text-sm text-muted-foreground">
        <T>No tasks in this run yet.</T>
      </p>
    );
  return (
    <div
      className="overflow-x-auto rounded-xl border border-border bg-muted/20"
      role="region"
      aria-label={gt`DAG topology`}
      tabIndex={0}
    >
      <div ref={canvasRef} className="relative flex w-max min-w-full items-center gap-12 p-4">
        <svg
          aria-hidden="true"
          className="pointer-events-none absolute inset-0 size-full"
          fill="none"
        >
          {paths.map((edge) => (
            <path
              key={`${edge.dependsOnTaskId}:${edge.taskId}`}
              d={edge.path}
              className={
                highlighted.has(edge) ? "stroke-primary stroke-2" : "stroke-muted-foreground/40"
              }
            />
          ))}
        </svg>
        {layers.map((layer, index) => (
          <div
            key={layer[0]?.id}
            className="relative flex w-52 flex-col gap-3"
            data-dag-layer={index}
          >
            {layer.map((task) => {
              const KindIcon = task.kind === "agent" ? BotIcon : ShieldCheckIcon;
              return (
                <article
                  key={task.id}
                  ref={(node) => {
                    if (node) nodeRefs.current.set(task.id, node);
                    else nodeRefs.current.delete(task.id);
                  }}
                  onMouseEnter={() => setHovered(task.id)}
                  onMouseLeave={() => setHovered(null)}
                  className={cn(
                    "relative space-y-2 rounded-lg border border-border bg-background p-2.5 shadow-xs",
                    selected === task.id && "border-primary ring-1 ring-primary",
                  )}
                >
                  <button
                    type="button"
                    onClick={() => onSelect(task.id)}
                    aria-pressed={selected === task.id}
                    className="flex w-full items-start gap-2 rounded text-start after:absolute after:inset-0 focus-visible:outline-2 focus-visible:outline-ring"
                  >
                    <KindIcon
                      aria-hidden="true"
                      className={cn(
                        "mt-0.5 size-4 shrink-0",
                        task.kind === "gate" ? "text-warning-foreground" : "text-muted-foreground",
                      )}
                    />
                    <span className="min-w-0 flex-1">
                      <span className="block truncate text-sm font-medium">{task.title}</span>
                      <code className="block truncate text-xs text-muted-foreground">
                        {task.key}
                      </code>
                    </span>
                  </button>
                  <div className="flex flex-wrap gap-1">
                    <DagStatusBadge status={task.status} />
                    <DagWorkspaceBadge task={task} />
                    {task.attempt > 0 && (
                      <Badge size="sm" variant="secondary">
                        <T>
                          Attempt <Var>{task.attempt}</Var>
                        </T>
                      </Badge>
                    )}
                  </div>
                  {task.model && (
                    <p className="truncate rounded-sm bg-muted px-1.5 py-0.5 font-mono text-xs text-muted-foreground">
                      {task.model.instanceId} / {task.model.model}
                    </p>
                  )}
                  {(task.errorDetail ?? task.resultSummary) && (
                    <p className="line-clamp-2 text-xs text-muted-foreground">
                      {task.errorDetail ?? task.resultSummary}
                    </p>
                  )}
                  <div className="relative z-10 w-fit">
                    <DagTaskActions task={task} run={run} disabled={disabled} mutate={mutate} />
                  </div>
                </article>
              );
            })}
          </div>
        ))}
      </div>
    </div>
  );
}
