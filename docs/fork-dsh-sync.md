# Syncing the native DSH provider

DSH runs `dsh --profile acp` by default. T3 looks for `dsh` on `PATH` and in common user bin directories, including `~/.local/bin`. Sign in using `dsh` or set `DEEPSEEK_API_KEY` in the provider instance environment. Instances inherit operational host variables and `DSH_HOME`, not ambient provider API keys. An explicit instance `DSH_HOME` overrides the setting; a blank value uses `.dsh` under the instance's `HOME`. Relative DSH paths are anchored to the server's working directory for both discovery and sessions.

Model IDs are `provider/model` in T3 and JSON tuples in ACP. Startup prefers the DeepSeek Account catalog when it is available and the instance does not set `DEEPSEEK_API_KEY`; the `default` alias keeps the active ACP model. A concrete model that is no longer available or does not identify a unique route is rejected instead of falling back to the active model. Reasoning choices come from ACP and are rechecked after a model change. Native sessions resume with `session/resume`, not `session/load`.

## Fork boundary

`packages/provider-dsh/` owns settings, discovery, model selection, and ACP adaptation. Keep `provider-acp`, `provider-acp-registry`, `provider-pi`, `provider-omp`, the orchestrator, persistence migrations, and RPC contracts upstream. When rebasing, reapply only the DSH entries in the driver and client registries, model contracts and manifest, managed policy and secret registries, provider status ordering, settings UI and locale catalogs, mobile chip icon generator, and release and Knip inventories.

Run the following after resolving registrations:

```sh
. "$HOME/.config/vite-plus/env"
vp install --no-frozen-lockfile
node apps/mobile/scripts/sync-context-chip-icons.mjs
vp run --filter @t3tools/contracts --filter @t3tools/provider-dsh --filter @t3tools/client-runtime --filter t3 --filter @t3tools/web typecheck
vp run --filter @t3tools/provider-dsh test
vp run knip:check
```

A live discovery probe creates and closes a session in a disposable `DSH_HOME`. Link only `.credentials.yaml`, `storages`, and `cordis.patch.yml` into the disposable home. Never link `sessions` or `profiles`, prompt the probe session, or test against `~/.t3/userdata`. A custom profile that depends on files in `profiles` may not be discoverable by the background probe.
