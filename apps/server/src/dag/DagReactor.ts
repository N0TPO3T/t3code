import type { ThreadId } from "@t3tools/contracts";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import { forkParked } from "../serverActivation.ts";
import * as DagService from "./DagService.ts";

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const dag = yield* DagService.DagService;
    const runner = yield* KeyedLock.makeRunner<ThreadId>();
    yield* forkParked(
      Effect.gen(function* () {
        const reactions = Stream.runForEach(orchestrator.streamDomainEvents, (event) =>
          event.type === "run.updated"
            ? runner.run(
                event.payload.threadId,
                dag.handleRun(event.payload).pipe(
                  Effect.catchCause((cause) =>
                    Effect.logWarning("DAG worker reconciliation failed", {
                      threadId: event.payload.threadId,
                      cause,
                    }),
                  ),
                ),
              )
            : Effect.void,
        );
        // Subscribe before reconciling; launches during startup can settle immediately.
        yield* Effect.forkScoped(reactions, { startImmediately: true });
        yield* dag
          .recover()
          .pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning("DAG startup reconciliation failed", { cause }),
            ),
          );
        return yield* Effect.never;
      }),
    );
  }),
);
