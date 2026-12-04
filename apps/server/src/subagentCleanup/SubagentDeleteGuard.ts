import type { OrchestrationV2ServerCommand, ThreadId } from "@t3tools/contracts";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { OrchestratorV2, type OrchestratorV2Error } from "../orchestration-v2/Orchestrator.ts";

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

function affectedThreads(
  command: OrchestrationV2ServerCommand & {
    readonly lineage?: { readonly parentThreadId: ThreadId | null };
  },
): ThreadId[] {
  const ids = new Set<ThreadId>();
  if ("threadId" in command) ids.add(command.threadId);
  if ("parentThreadId" in command) ids.add(command.parentThreadId);
  if (command.type === "thread.create" && command.lineage?.parentThreadId != null)
    ids.add(command.lineage.parentThreadId);
  if ("sourceThreadId" in command) ids.add(command.sourceThreadId);
  if ("targetThreadId" in command) ids.add(command.targetThreadId);
  return [...ids].sort();
}

// Install at the common orchestrator provider, before thread management and routes capture it.
export const layer = Layer.effectContext(
  Effect.gen(function* () {
    const underlying = yield* OrchestratorV2;
    const locks = yield* KeyedLock.make<ThreadId>();
    const guarded = OrchestratorV2.of({
      ...underlying,
      dispatch: Effect.fn("OrchestratorV2.dispatch")((command: OrchestrationV2ServerCommand) =>
        affectedThreads(command).reduceRight(
          (effect, id) => locks.withLock(id, effect),
          underlying.dispatch(command),
        ),
      ),
    });
    return Context.make(OrchestratorV2, guarded).pipe(
      Context.add(SubagentDeleteGuard, {
        runGuardedDelete: (command, verify) =>
          locks.withLock(
            command.threadId,
            verify.pipe(
              Effect.flatMap((safe) =>
                safe
                  ? // Call the unwrapped orchestrator; taking the outer lock twice would deadlock.
                    underlying.dispatch(command).pipe(Effect.as(true))
                  : Effect.succeed(false),
              ),
            ),
          ),
      }),
    );
  }),
);
