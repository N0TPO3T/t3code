# Syncing the native OMP fork

OMP is an opt-in built-in provider. Enable it in Providers, and use the binary from your `PATH`, an Orca-managed runtime on macOS, or an explicit path. Authentication remains in the OMP CLI (`omp login`). T3's background health check does not start an ACP session. The passive catalog uses the host OMP configuration and forwards `--config` overlays; session-only flags such as `--profile` and `--preset` can change what the running agent offers.

## Fork boundary

- `packages/provider-omp` owns the settings, binary resolver, passive probes, OMP ACP flavor, and protocol tests. Shared ACP, Pi, ACP Registry, and orchestration production code remain upstream.
- `packages/contracts`, `packages/client-runtime`, and `apps/server` register the driver, default model, disabled default, settings, and version policy. Bump `model-manifest.json`'s `updatedAt` whenever changing compatibility metadata.
- `apps/web` registers settings search, the runtime catalog, and custom-model editing. `apps/mobile` generates the OMP chip icon from the same client definition. `scripts/knip-check.ts`, `scripts/release-smoke.ts`, and `pnpm-lock.yaml` register the workspace for checks and packaging.

## Upstream sync

1. Fetch upstream, then rebase the fork branch onto the upstream branch used for the fork. Resolve registration conflicts in favor of upstream's shape; reapply the OMP entry rather than replacing a registry. Do not transplant OMP logic into a shared provider.
2. Resolve package manifests first, then run `vp i --no-frozen-lockfile` to regenerate the lockfile. Run `node apps/mobile/scripts/sync-context-chip-icons.mjs` if the icon, generator, or mobile registry changed.
3. Run `vp test run packages/provider-omp`, affected workspace typechecks, `vp run knip:check`, `vp run i18n:check`, and `vp run check:changed`. Source `$HOME/.config/vite-plus/env` before `vp`. Diff the fork against the new base and confirm it has no production changes in `packages/{provider-acp,provider-pi,provider-acp-registry}` or `apps/server/src/orchestration-v2`.
4. Smoke test with an isolated T3 state directory and OMP workspace: compare explicit and auto-discovered status; switch model and thinking level; accept and decline tool requests; interrupt a streaming turn and then resume; confirm the thread lists and calls T3's `delegate_task`. Test OMP as both parent and destination when replaying orchestration and handoff scenarios. Never point a test server at `~/.t3/userdata`.

OMP 19.3.0 advertised HTTP MCP and called `delegate_task` through T3's authenticated streamable HTTP endpoint in an isolated adapter smoke. Keep HTTP enabled; the shared ACP runtime negotiates the transport. The smoke verified the tool transport and handler, not child orchestration.

OMP settled an interrupted streaming prompt without losing the native session; keep ACP cancellation in `wait-for-prompt` mode. Approval mode is a startup flag. On 19.3.0, Supervised presented a file write as a structured question and bash as an approval card; Accept edits let the write through and asked about bash; Full access asked about neither. The same native session ID resumed across modes.

T3 restores the session-setup model when the user selects Default, then applies thinking against the live model's choices. Do not send `default` as a model ID.
