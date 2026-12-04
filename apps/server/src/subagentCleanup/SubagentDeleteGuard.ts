import type { OrchestrationV2ServerCommand } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { OrchestratorV2, type OrchestratorV2Error } from "../orchestration-v2/Orchestrator.ts";
import { ThreadCommandExecutor } from "../orchestration-v2/ThreadCommandExecutor.ts";

type DeleteCommand = Extract<OrchestrationV2ServerCommand, { type: "thread.delete" }>;

export class SubagentDeleteGuard extends Context.Service<
  SubagentDeleteGuard,
  {
    readonly runGuardedDelete: <E, R>(
      command: DeleteCommand,
      verify: Effect.Effect<boolean, E, R>,
    ) => Effect.Effect<boolean, E | OrchestratorV2Error, R>;
  }
>()("t3/subagentCleanup/SubagentDeleteGuard") {}

export const layer = Layer.effect(
  SubagentDeleteGuard,
  Effect.gen(function* () {
    const orchestrator = yield* OrchestratorV2;
    const executor = yield* ThreadCommandExecutor;
    return SubagentDeleteGuard.of({
      runGuardedDelete: Effect.fn("SubagentDeleteGuard.runGuardedDelete")((command, verify) =>
        executor.withGuardedDelete(command.threadId, verify, orchestrator.dispatch(command)),
      ),
    });
  }),
);
