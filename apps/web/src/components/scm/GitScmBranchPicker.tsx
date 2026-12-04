import { T, useGT } from "gt-react";
import { CheckIcon, ChevronsUpDownIcon, GitBranchIcon, GlobeIcon } from "lucide-react";
import { useState } from "react";

import { Button } from "~/components/ui/button";
import { Input } from "~/components/ui/input";
import { Popover, PopoverPopup, PopoverTrigger } from "~/components/ui/popover";
import type { ScmBranchesResult, ScmStatus } from "~/lib/scmClient";

export function GitScmBranchPicker({
  status,
  branches,
  error,
  disabled,
  onSwitch,
  onCreate,
}: {
  status: ScmStatus;
  branches: ScmBranchesResult | null;
  error: string | null;
  disabled: boolean;
  onSwitch: (branch: string) => void;
  onCreate: (branch: string) => void;
}) {
  const gt = useGT();
  const [open, setOpen] = useState(false);
  const [search, setSearch] = useState("");
  const [branch, setBranch] = useState("");
  const label = status.isDetached ? gt`(detached HEAD)` : (status.branch ?? gt`No branch`);
  const query = search.trim().toLowerCase();
  const refs = branches?.refs.filter((ref) => ref.name.toLowerCase().includes(query)) ?? [];
  return (
    <Popover
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        if (!next) setSearch("");
      }}
    >
      <PopoverTrigger
        render={<Button size="compact" variant="outline" className="min-w-0 max-w-full" />}
        aria-label={gt`Git branch: ${{ branch: label }}`}
        title={label}
      >
        <GitBranchIcon aria-hidden />
        <span className="min-w-0 truncate font-mono">{label}</span>
        {status.isUnborn ? (
          <span className="shrink-0 text-muted-foreground">
            <T>Initial branch</T>
          </span>
        ) : null}
        <ChevronsUpDownIcon className="shrink-0 text-muted-foreground" aria-hidden />
      </PopoverTrigger>
      <PopoverPopup width="md" align="start" padding="compact" aria-label={gt`Git branches`}>
        <Input
          size="sm"
          value={search}
          onChange={(event) => setSearch(event.currentTarget.value)}
          placeholder={gt`Search local and remote branches`}
          aria-label={gt`Search branches`}
        />
        {error ? <p className="mt-2 text-xs text-destructive">{error}</p> : null}
        <ul className="my-2 max-h-48 overflow-y-auto" aria-label={gt`Branches`}>
          {refs.map((ref) => (
            <li key={`${ref.isRemote ? "remote" : "local"}:${ref.name}`}>
              <Button
                size="compact"
                variant="ghost"
                className="w-full justify-start"
                title={ref.name}
                disabled={disabled || ref.current}
                onClick={() => {
                  setOpen(false);
                  setSearch("");
                  onSwitch(ref.name);
                }}
              >
                {ref.isRemote ? <GlobeIcon aria-hidden /> : <GitBranchIcon aria-hidden />}
                <span className="min-w-0 flex-1 truncate text-left font-mono">{ref.name}</span>
                {ref.current ? <CheckIcon aria-label={gt`Current branch`} /> : null}
              </Button>
            </li>
          ))}
          {refs.length === 0 && error === null ? (
            <li className="p-2 text-xs text-muted-foreground">
              {branches === null ? <T>Loading branches…</T> : <T>No matching branches.</T>}
            </li>
          ) : null}
        </ul>
        <form
          className="flex flex-wrap gap-1.5 border-t border-border pt-2"
          onSubmit={(event) => {
            event.preventDefault();
            if (disabled || branch.trim() === "") return;
            onCreate(branch.trim());
            setOpen(false);
            setSearch("");
          }}
        >
          <Input
            size="sm"
            className="min-w-24 flex-1"
            value={branch}
            onChange={(event) => setBranch(event.currentTarget.value)}
            placeholder={gt`New branch name`}
            aria-label={gt`New branch name`}
            disabled={disabled}
          />
          <Button size="compact" type="submit" disabled={disabled || branch.trim() === ""}>
            <T>Create &amp; switch branch</T>
          </Button>
        </form>
      </PopoverPopup>
    </Popover>
  );
}
