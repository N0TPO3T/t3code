import { useAtomValue } from "@effect/atom-react";
import type { PreparedConnection } from "@t3tools/client-runtime/connection";
import { Atom } from "effect/reactivity";
import { T, useGT } from "gt-react";
import { MinusIcon, PlusIcon, XIcon } from "lucide-react";

import { Button } from "~/components/ui/button";
import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import { getDiff, type ScmDiffResult } from "~/lib/scmClient";
import { scmErrorMessage, type ScmSelection } from "./useGitScm";

const maxLines = 6_000;

type Snapshot = { result: ScmDiffResult; error?: never } | { result?: never; error: string };

function diffAtom(
  prepared: PreparedConnection,
  cwd: string,
  path: string,
  scope: ScmSelection["scope"],
) {
  return Atom.make<Snapshot | null>((get) => {
    const controller = new AbortController();
    const { signal } = controller;
    void getDiff(prepared, { cwd, path, scope }, signal).then(
      (result) => {
        if (!signal.aborted) get.setSelf({ result });
      },
      (error: unknown) => {
        if (!signal.aborted) get.setSelf({ error: scmErrorMessage(error) });
      },
    );
    get.addFinalizer(() => controller.abort());
    return null;
  });
}

function previewLines(diff: string) {
  const chunks = diff.split("\n", maxLines + 1);
  const isTruncated = chunks.length > maxLines;
  if (isTruncated) chunks.pop();
  let offset = 0;
  return {
    isTruncated,
    lines: chunks.map((line) => {
      const key = offset;
      offset += line.length + 1;
      return { key, line };
    }),
  };
}

export function GitScmDiffPreview({
  prepared,
  cwd,
  selection,
  disabled,
  onChange,
  onClose,
}: {
  prepared: PreparedConnection;
  cwd: string;
  selection: ScmSelection;
  disabled: boolean;
  onChange: () => void;
  onClose: () => void;
}) {
  const gt = useGT();
  const { path, scope } = selection;
  const snapshot = useAtomValue(diffAtom(prepared, cwd, path, scope));
  const staged = scope === "staged";
  const result = snapshot?.result;
  const preview =
    result?.isBinary === false && result.diff !== "" ? previewLines(result.diff) : null;
  return (
    <section
      aria-label={staged ? gt`Staged diff` : gt`Unstaged diff`}
      className="flex max-h-[50%] min-h-20 min-w-0 shrink-0 flex-col border-t border-border bg-background"
    >
      <header className="flex items-center gap-1 border-b border-border bg-muted/35 px-2 py-1">
        <SharedTooltipTrigger
          render={<span className="min-w-0 flex-1 truncate font-mono text-xs" />}
          label={path}
        >
          {path}
        </SharedTooltipTrigger>
        <Button size="compact" variant="ghost" disabled={disabled} onClick={onChange}>
          {staged ? (
            <>
              <MinusIcon aria-hidden />
              <T>Unstage</T>
            </>
          ) : (
            <>
              <PlusIcon aria-hidden />
              <T>Stage</T>
            </>
          )}
        </Button>
        <Button size="icon-xs" variant="ghost-muted" aria-label={gt`Close diff`} onClick={onClose}>
          <XIcon aria-hidden />
        </Button>
      </header>
      <div className="min-h-0 min-w-0 overflow-auto break-words text-xs">
        {snapshot === null ? (
          <p className="p-2 text-muted-foreground">
            <T>Loading diff…</T>
          </p>
        ) : null}
        {snapshot?.error !== undefined ? (
          <p role="alert" className="p-2 text-destructive">
            {snapshot.error}
          </p>
        ) : null}
        {result?.isBinary ? (
          <p className="p-2 text-muted-foreground">
            <T>Binary file. No text diff available.</T>
          </p>
        ) : null}
        {result?.diff === "" ? (
          <p className="p-2 text-muted-foreground">
            <T>No diff available.</T>
          </p>
        ) : null}
        {result?.isTruncated || preview?.isTruncated ? (
          <p className="p-2 text-warning-foreground">
            <T>Diff preview truncated.</T>
          </p>
        ) : null}
        {preview !== null ? (
          <pre className="min-w-max font-mono leading-5">
            {preview.lines.map(({ key, line }) => (
              <span
                key={key}
                className={`block min-h-5 px-2 ${
                  line.startsWith("+")
                    ? "bg-success/10 text-success-foreground"
                    : line.startsWith("-")
                      ? "bg-destructive/10 text-destructive"
                      : line.startsWith("@@")
                        ? "bg-info/10 text-info-foreground"
                        : ""
                }`}
              >
                {line}
              </span>
            ))}
          </pre>
        ) : null}
      </div>
    </section>
  );
}
