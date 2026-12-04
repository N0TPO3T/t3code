import * as Layer from "effect/Layer";
import * as ScmHttp from "./ScmHttp.ts";
import * as ScmService from "./ScmService.ts";

export const layer = ScmHttp.layer.pipe(Layer.provide(ScmService.layer));
