import * as DagStore from "@t3tools/dag-orchestration/store";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as ServerConfig from "../config.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as DagHttp from "./DagHttp.ts";
import * as DagReactor from "./DagReactor.ts";
import * as DagService from "./DagService.ts";

const layerStore = Layer.unwrap(
  Effect.gen(function* () {
    const { stateDir } = yield* ServerConfig.ServerConfig;
    const path = yield* Path.Path;
    return DagStore.layer(path.join(stateDir, "dag-orchestration.sqlite"));
  }),
);

export const layer = Layer.merge(DagHttp.layer, DagReactor.layer).pipe(
  Layer.provideMerge(DagService.layer),
  Layer.provide(layerStore),
  Layer.provide(ThreadCommandExecutor.layer),
);
