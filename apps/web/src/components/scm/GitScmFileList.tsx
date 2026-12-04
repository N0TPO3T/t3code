import { T, useGT, Var } from "gt-react";
import { MinusIcon, PlusIcon, Undo2Icon } from "lucide-react";

import { Button } from "~/components/ui/button";
import type { ScmDiffScope, ScmFileEntry } from "~/lib/scmClient";
import { cn } from "~/lib/utils";
import type { ScmSelection } from "./useGitScm";

const codeClass = {
  A: "text-success-foreground",
  C: "text-success-foreground",
  D: "text-destructive",
  M: "text-warning-foreground",
  R: "text-info-foreground",
  T: "text-warning-foreground",
  U: "text-destructive",
  "?": "text-success-foreground",
};

export function GitScmFileList({
  scope,
  entries,
  disabled,
  disableAll = false,
  selected,
  onSelect,
  onChange,
  onAll,
  onDiscard,
}: {
  scope: ScmDiffScope;
  entries: readonly ScmFileEntry[];
  disabled: boolean;
  disableAll?: boolean;
  selected: ScmSelection | null;
  onSelect: (selection: ScmSelection) => void;
  onChange: (selection: ScmSelection) => void;
  onAll: () => void;
  onDiscard: (entry: ScmFileEntry) => void;
}) {
  const gt = useGT();
  const staged = scope === "staged";
  const Action = staged ? MinusIcon : PlusIcon;
  const title = staged ? gt`Staged Changes` : gt`Changes`;
  return (
    <section aria-label={title} className="min-w-0 border-b border-border/60">
      <header className="flex min-h-8 flex-wrap items-center justify-between gap-x-2 gap-y-0.5 bg-muted/30 px-2">
        <h3 className="min-w-0 text-xs font-medium">
          {staged ? (
            <T>
              Staged Changes (<Var>{entries.length}</Var>)
            </T>
          ) : (
            <T>
              Changes (<Var>{entries.length}</Var>)
            </T>
          )}
        </h3>
        <Button
          size="micro"
          variant="ghost"
          disabled={disabled || disableAll || entries.length === 0}
          onClick={onAll}
        >
          {staged ? <T>Unstage all</T> : <T>Stage all</T>}
        </Button>
      </header>
      {entries.length === 0 ? (
        <p className="px-3 py-2 text-xs text-muted-foreground">
          {staged ? <T>No staged changes.</T> : <T>No unstaged changes.</T>}
        </p>
      ) : (
        <ul className="py-0.5">
          {entries.map((entry) => {
            const file = entry.path;
            const selection = { scope, path: file };
            const description = entry.origPath === undefined ? file : `${entry.origPath} → ${file}`;
            const actionLabel = staged ? gt`Unstage ${{ file }}` : gt`Stage ${{ file }}`;
            const discardLabel = gt`Discard changes to ${{ file }}`;
            const isSelected = selected?.scope === scope && selected.path === file;
            return (
              <li
                key={file}
                className={cn(
                  "group flex items-center gap-1 px-2 hover:bg-accent/50",
                  isSelected && "bg-accent",
                )}
              >
                <Button
                  size="compact"
                  variant="ghost"
                  className="min-w-0 flex-1 justify-start"
                  title={description}
                  aria-pressed={isSelected}
                  onClick={() => onSelect(selection)}
                >
                  <span
                    className={cn("w-3 shrink-0 text-center font-semibold", codeClass[entry.code])}
                  >
                    {entry.code}
                  </span>
                  <span className="min-w-0 truncate font-mono font-normal">{description}</span>
                </Button>
                <Button
                  variant="ghost-muted"
                  size="icon-xs"
                  disabled={disabled}
                  title={actionLabel}
                  aria-label={actionLabel}
                  onClick={() => onChange(selection)}
                >
                  <Action aria-hidden />
                </Button>
                {!staged ? (
                  <Button
                    variant="ghost-destructive"
                    size="icon-xs"
                    disabled={disabled || entry.code === "U"}
                    title={discardLabel}
                    aria-label={discardLabel}
                    onClick={() => onDiscard(entry)}
                  >
                    <Undo2Icon aria-hidden />
                  </Button>
                ) : null}
              </li>
            );
          })}
        </ul>
      )}
    </section>
  );
}
