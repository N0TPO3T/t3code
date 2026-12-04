import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import { DagService } from "../dag/DagService.ts";
import { OrchestratorV2 } from "../orchestration-v2/Orchestrator.ts";
import * as Http from "./SubagentCleanupHttp.ts";
import * as Service from "./SubagentCleanupService.ts";
import * as Store from "./SubagentCleanupStore.ts";

import * as DeleteGuard from "./SubagentDeleteGuard.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";

const sweeper = Layer.effectDiscard(
  Effect.gen(function* () {
    const { sweep, isTracked, settingsChanges, onSettingsChanged } =
      yield* Service.SubagentCleanupService;
    const dag = yield* DagService;
    const orchestrator = yield* OrchestratorV2;
    // Drain every settings transition independently of sweeps. Only wakeups may be coalesced.
    const wake = yield* PubSub.sliding<void>(1);
    const wakes = yield* PubSub.subscribe(wake);
    yield* settingsChanges.pipe(
      Stream.runForEach((value) =>
        onSettingsChanged(value).pipe(
          Effect.flatMap((changed) => (changed ? PubSub.publish(wake, undefined) : Effect.void)),
        ),
      ),
      Effect.forkScoped,
    );
    const run = sweep.pipe(
      Effect.catch((cause) => Effect.logWarning("Subagent sweep failed", { cause })),
    );
    const threadChanges = orchestrator.streamDomainEvents.pipe(
      Stream.filter(
        (event) =>
          (event.type === "thread.created" &&
            event.payload.lineage.relationshipToParent === "subagent") ||
          event.type === "thread.archived" ||
          event.type === "thread.unarchived" ||
          event.type === "thread.deleted" ||
          (isTracked(event.threadId) &&
            (event.type === "run.created" ||
              event.type === "run.updated" ||
              event.type === "thread.pinned" ||
              event.type === "thread.unpinned" ||
              event.type === "provider-thread.updated")),
      ),
      Stream.debounce("150 millis"),
      Stream.catch((cause) =>
        Stream.fromEffect(Effect.logWarning("Subagent projection event stream stopped", { cause })),
      ),
      Stream.as(undefined),
    );
    yield* Stream.mergeAll(
      [
        Stream.tick("12 seconds").pipe(Stream.as(undefined)),
        Stream.fromSubscription(wakes),
        dag.streamEvents.pipe(Stream.as(undefined)),
        threadChanges,
      ],
      { concurrency: "unbounded" },
    ).pipe(
      Stream.runForEach(() => run),
      Effect.forkScoped,
    );
  }),
);

export const layer = Layer.merge(Http.layer, sweeper).pipe(
  Layer.provide(Service.layer),
  Layer.provide(DeleteGuard.layer),
  Layer.provide(ThreadCommandExecutor.layer),
  Layer.provide(Store.layer),
);
