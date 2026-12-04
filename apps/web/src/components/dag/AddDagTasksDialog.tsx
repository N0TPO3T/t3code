import type { EnvironmentId } from "@t3tools/contracts";
import type { DagRunSnapshot } from "@t3tools/dag-orchestration/contracts";

import { addTasks } from "~/lib/dagClient";
import { DagRunForm } from "./DagRunForm";
import type { DagMutation } from "./useDagData";

export function AddDagTasksDialog({
  environmentId,
  snapshot,
  disabled,
  error,
  mutate,
  isCurrent,
  onClose,
}: {
  readonly environmentId: EnvironmentId;
  readonly snapshot: DagRunSnapshot;
  readonly disabled: boolean;
  readonly error: Error | null;
  readonly mutate: DagMutation;
  readonly isCurrent: () => boolean;
  readonly onClose: () => void;
}) {
  return (
    <DagRunForm
      environmentId={environmentId}
      disabled={disabled}
      error={error}
      onClose={onClose}
      form={{
        mode: "add",
        snapshot,
        onSubmit: async (tasks, isMounted) => {
          const result = await mutate((prepared) => addTasks(prepared, snapshot.run.id, { tasks }));
          if (result && isMounted() && isCurrent()) onClose();
        },
      }}
    />
  );
}
