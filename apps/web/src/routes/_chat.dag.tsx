import { splitsSurrogatePair } from "@t3tools/shared/assistantCitations";
import { createFileRoute } from "@tanstack/react-router";

import { DagPage, type DagSearch } from "../components/dag/DagPage";

function readId(value: unknown) {
  if (typeof value !== "string") return undefined;
  return value.slice(0, splitsSurrogatePair(value, 200) ? 199 : 200).trim() || undefined;
}

export const Route = createFileRoute("/_chat/dag")({
  validateSearch: (raw: Record<string, unknown>): DagSearch => ({
    env: readId(raw.env),
    run: readId(raw.run),
    task: readId(raw.task),
    filter:
      raw.filter === "all" || raw.filter === "running" || raw.filter === "needs_you"
        ? raw.filter
        : undefined,
  }),
  component: DagPage,
});
