import type { EnvironmentId } from "@t3tools/contracts";
import type { DagRunId } from "@t3tools/dag-orchestration/contracts";

import { createRun } from "~/lib/dagClient";
import { DagRunForm } from "./DagRunForm";
import type { DagMutation } from "./useDagData";

export function CreateDagRunDialog({
  environmentId,
  disabled,
  error,
  mutate,
  onCreated,
  onClose,
}: {
  readonly environmentId: EnvironmentId;
  readonly disabled: boolean;
  readonly error: Error | null;
  readonly mutate: DagMutation;
  readonly onCreated: (id: DagRunId) => void;
  readonly onClose: () => void;
}) {
  return (
    <DagRunForm
      environmentId={environmentId}
      disabled={disabled}
      error={error}
      onClose={onClose}
      form={{
        mode: "create",
        onSubmit: async (input) => {
          const result = await mutate((prepared) => createRun(prepared, input));
          if (result) onCreated(result.run.id);
        },
      }}
    />
  );
}
