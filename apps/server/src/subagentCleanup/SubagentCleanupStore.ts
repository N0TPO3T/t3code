import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { ServerConfig } from "../config.ts";

const ThreadState = Schema.Struct({
  keepOpen: Schema.Boolean,
  sidebarHiddenAt: Schema.NullOr(Schema.String),
  cleanupDueAt: Schema.NullOr(Schema.Number),
  armedForDelete: Schema.Boolean,
  delayMs: Schema.NullOr(Schema.Number),
  activity: Schema.String,
});
export type ThreadState = typeof ThreadState.Type;
const State = Schema.Record(Schema.String, ThreadState);

const make = Effect.gen(function* () {
  const { stateDir } = yield* ServerConfig;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const destination = path.join(stateDir, "subagent-sidebar-state.json");
  const temporary = destination + ".tmp";
  const initial: typeof State.Type = (yield* fs.exists(destination))
    ? yield* fs.readFileString(destination).pipe(
        Effect.flatMap(Schema.decodeUnknownEffect(Schema.fromJsonString(State))),
        Effect.catchTags({
          SchemaError: Effect.fn("SubagentCleanupStore.recoverCorruptState")(function* (cause) {
            const backup = `${destination}.corrupt.${yield* Clock.currentTimeMillis}`;
            const preserved = yield* fs.rename(destination, backup).pipe(Effect.result);
            yield* Effect.logWarning("Ignoring corrupt subagent sidebar state", {
              destination,
              backup,
              cause,
              preserved,
            });
            return {} as typeof State.Type;
          }),
        }),
      )
    : {};
  const save = (state: typeof State.Type) =>
    fs
      .makeDirectory(stateDir, { recursive: true })
      .pipe(
        Effect.andThen(fs.writeFileString(temporary, JSON.stringify(state), { mode: 0o600 })),
        Effect.andThen(fs.rename(temporary, destination)),
      );
  return { initial, save };
});

export class SubagentCleanupStore extends Context.Service<
  SubagentCleanupStore,
  Effect.Success<typeof make>
>()("t3/subagentCleanup/SubagentCleanupStore") {}
export const layer = Layer.effect(SubagentCleanupStore, make);
