# Syncing the native OMP fork

OMP is an opt-in built-in provider. Enable it in Providers, and use the binary from your `PATH`, an Orca-managed runtime on macOS, or an explicit path. Authentication remains in the OMP CLI (`omp login`); configure provider and tool API keys on the OMP instance to use them instead of the CLI credential store. T3's background health check does not start an ACP session. The passive catalog uses the host OMP configuration and forwards `--config` overlays; session-only flags such as `--profile` and `--preset` can change what the running agent offers.

OMP instances inherit operational host variables such as `PATH`, `HOME`, and `PI_CODING_AGENT_DIR`, not ambient provider keys or profiles. Set account-specific variables in the instance's environment settings.

## Fork boundary

`packages/provider-omp/` owns OMP settings, binary discovery, passive probes, ACP adaptation, and protocol tests. Shared ACP, Pi, ACP Registry, and orchestration code stay upstream.

`packages/dag-orchestration/`, `apps/server/src/dag/`, and `skills/t3-dag/` contain the DAG extension. Its SQLite schema is independent of the upstream migrations; native thread execution remains upstream.

The Web DAG workspace lives in `apps/web/src/components/dag/`, `apps/web/src/lib/dagClient.ts`, `apps/web/src/lib/dagClient.test.ts`, and `apps/web/src/routes/_chat.dag.tsx`. It uses the environment's authenticated HTTP session for both reads and live events; the sidebar and the DAG page share the same event stream.

Native Git source control lives in `apps/server/src/scm/`, `apps/web/src/components/scm/`, `apps/web/src/lib/scmClient.ts`, and `apps/web/src/lib/scmClient.test.ts`. It exposes an authenticated Git panel for registered projects and thread worktrees, with a separate write scope for staging, discarding, committing, network operations, and branch changes. It shares T3's Git status and branch refreshes without changing upstream RPCs or persistence.

Outside the isolated directories, the fork modifies:

- `apps/mobile/assets/context-chip-icons/provider-omp.png`
- `apps/mobile/scripts/sync-context-chip-icons.mjs`
- `apps/mobile/src/lib/contextChipIcons.generated.ts`
- `apps/server/package.json`
- `apps/server/src/mcp/McpHttpServer.ts`
- `apps/server/src/policy/managedProviders.ts`
- `apps/server/src/provider/AgentContextBudget.test.ts`
- `apps/server/src/provider/agentContextBudget.json`
- `apps/server/src/provider/builtInDrivers.ts`
- `apps/server/src/provider/model-manifest.json`
- `apps/server/src/provider/providerStatusCache.ts`
- `apps/server/src/server.ts`
- `apps/server/src/settingsSecrets.ts`
- `apps/web/package.json`
- `apps/web/src/closedViewStore.ts`
- `apps/web/src/components/ChatView.tsx`
- `apps/web/src/components/CommandPalette.tsx`
- `apps/web/src/components/RightPanelTabs.tsx`
- `apps/web/src/components/chat/PanelLayoutControls.tsx`
- `apps/web/src/components/chat/RightPanelSurfaceContent.tsx`
- `apps/web/src/components/chat/useRightPanelActions.ts`
- `apps/web/src/components/settings/CustomModelEditor.tsx`
- `apps/web/src/components/settings/ProviderModelsSection.browser.test.tsx`
- `apps/web/src/components/settings/ProviderModelsSection.tsx`
- `apps/web/src/components/settings/customModelEditor.logic.test.ts`
- `apps/web/src/components/settings/customModelEditor.logic.ts`
- `apps/web/src/components/settings/settingsSearch.ts`
- `apps/web/src/components/sidebar/SidebarChrome.tsx`
- `apps/web/src/components/sidebar/SidebarProjectFolderHeader.tsx`
- `apps/web/src/components/sidebar/mainAppLocation.ts`
- `apps/web/src/i18n/translations/de.json`
- `apps/web/src/i18n/translations/en.json`
- `apps/web/src/i18n/translations/es.json`
- `apps/web/src/i18n/translations/fr.json`
- `apps/web/src/i18n/translations/ja.json`
- `apps/web/src/i18n/translations/ko.json`
- `apps/web/src/i18n/translations/pl.json`
- `apps/web/src/i18n/translations/pt-BR.json`
- `apps/web/src/i18n/translations/ru.json`
- `apps/web/src/i18n/translations/sv.json`
- `apps/web/src/i18n/translations/zh.json`
- `apps/web/src/providerModels.ts`
- `apps/web/src/rightPanelStore.ts`
- `apps/web/src/routeTree.gen.ts`
- `apps/web/tsconfig.json`
- `docs/fork-omp-sync.md`
- `packages/client-runtime/package.json`
- `packages/client-runtime/src/authorization/index.ts`
- `packages/client-runtime/src/providerClients.ts`
- `packages/contracts/src/model.ts`
- `packages/contracts/src/settings.ts`
- `pnpm-lock.yaml`
- `scripts/knip-check.ts`
- `scripts/release-smoke.ts`

## Upstream sync

From the repository root with a clean worktree and the `upstream` remote configured:

```sh
git fetch upstream
old_omp=$(git rev-parse feat/omp-provider)
old_dag=$(git rev-parse feat/dag-orchestration)
git checkout feat/omp-provider
git rebase upstream/main
```

Resolve registration conflicts by keeping upstream's registry shape and reapplying the OMP entry. On manifest conflicts, retain the OMP compatibility entry and bump `updatedAt` in `apps/server/src/provider/model-manifest.json` so the bundled manifest is newer than upstream's cached copy.

Keep the DAG HTTP, reactor, and MCP hooks in the server composition layer. Rebase the DAG commits, not the old OMP commits:

```sh
git rebase --onto feat/omp-provider "$old_omp" feat/dag-orchestration
```

Rebase the Git panel after rebasing the DAG branch. Keep the SCM HTTP hook and the Web tab, title-bar, launcher, and project branch badge hooks; do not modify the upstream Git workflow, RPC contracts, DAG extension, or persistence:

```sh
git rebase --onto feat/dag-orchestration "$old_dag" feat/git-scm-panel
```

After resolving manifests, regenerate the lockfile and mobile icon:

```sh
. "$HOME/.config/vite-plus/env"
vp i --no-frozen-lockfile
node apps/mobile/scripts/sync-context-chip-icons.mjs
```

Run the quality gates and check the fork boundary:

```sh
. "$HOME/.config/vite-plus/env"
vp test run packages/provider-omp apps/web/src/components/settings/customModelEditor.logic.test.ts
vp run --filter @t3tools/provider-omp --filter @t3tools/contracts --filter @t3tools/client-runtime --filter t3 --filter @t3tools/web typecheck
vp run knip:check
vp run i18n:check
vp run check:changed
git diff --name-status upstream/main...HEAD
git diff --exit-code upstream/main -- packages/provider-acp packages/provider-pi packages/provider-acp-registry apps/server/src/orchestration-v2
```

Use an isolated T3 state directory and OMP workspace for smoke tests. Compare explicit and auto-discovered status; switch model and thinking level; accept and decline tool requests; interrupt a streaming turn and resume it. Test OMP as both the caller and the destination of `delegate_task` and in cross-provider handoff. Never point a test server at `~/.t3/userdata`.

When rebasing `feat/dag-orchestration`, retain the `/dag` sidebar and command palette entries. Regenerate the Web catalogs and TanStack route tree from source:

```sh
. "$HOME/.config/vite-plus/env"
vp run --filter @t3tools/web i18n:generate
vp run --filter @t3tools/web build
```

On `feat/dag-orchestration`, run the DAG checks and verify the isolation boundary:

```sh
. "$HOME/.config/vite-plus/env"
vp test run packages/dag-orchestration apps/server/src/dag apps/server/src/provider/AgentContextBudget.test.ts
vp test run apps/web/src/lib/dagClient.test.ts
vp test run --project '*browser*' apps/web/src/components/dag/DagPage.browser.test.tsx
vp run --no-cache --filter @t3tools/dag-orchestration --filter t3 --filter @t3tools/web typecheck
git diff --exit-code feat/omp-provider -- apps/server/src/persistence/Migrations.ts apps/server/src/persistence/Migrations apps/server/src/orchestration-v2/Orchestrator.ts apps/server/src/orchestration-v2/ProjectionStore.ts packages/contracts/src/orchestrationV2.ts packages/contracts/src/rpc.ts apps/server/src/ws.ts packages/provider-acp packages/provider-pi packages/provider-acp-registry packages/provider-omp
```

In isolated T3 state, check that an OMP worker can ask and resume after a reply, and that a gate blocks its dependent until approved. The default shared workspace creates no worktree.

On `feat/git-scm-panel`, run the SCM and existing panel regressions:

```sh
. "$HOME/.config/vite-plus/env"
vp test run apps/server/src/scm/ScmService.test.ts
vp test run apps/web/src/lib/scmClient.test.ts
vp test run --project '*browser*' apps/web/src/components/scm/GitScmPanel.browser.test.tsx apps/web/src/components/RightPanelTabs.browser.test.tsx
vp run --no-cache --filter t3 --filter @t3tools/web typecheck
vp run --filter @t3tools/web build
```

Run the DAG and repository quality gates above too. Compare the outside-path inventory with `git diff --name-only main`, excluding the isolated OMP, DAG and SCM paths listed under Fork boundary. The SCM tests use temporary repositories and bare remotes, not existing workspaces.

OMP 19.3.0 advertised HTTP MCP and called `delegate_task` through T3's authenticated streamable HTTP endpoint in an isolated adapter smoke. Keep HTTP enabled; the shared ACP runtime negotiates the transport. The smoke verified the tool transport and handler, not child orchestration.

OMP settled an interrupted streaming prompt without losing the native session; keep ACP cancellation in `wait-for-prompt` mode. Approval mode is a startup flag. On 19.3.0, Supervised presented a file write as a structured question and bash as an approval card; Accept edits let the write through and asked about bash; Full access asked about neither. The same native session ID resumed across modes.

T3 restores the session-setup model when the user selects Default. The Default picker lists all eight thinking levels because the actual model can vary; a session skips levels the live model does not advertise. Do not send `default` as a model ID.
