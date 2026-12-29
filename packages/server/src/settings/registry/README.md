# settings/registry

## Purpose

The declaration of every server setting: one `setting({...})` entry per key,
grouped into files that follow the sections of the configuration design. The
generated reference in
[configuration.md](../../../../../docs/configuration.md#environment-variables--cli-flags)
keeps the same sections.

Follow the repo-root
[CLAUDE.md, "Adding or changing a setting"](../../../../../CLAUDE.md) when you
add or change an entry: the key gives every name, `aliases` is only for a name
that already shipped, and afterwards run `bun run generate-settings-reference`
in `packages/server`. The design and the old-name mapping are
[Appendix C of publisher-v1.md](../../../../../docs/publisher-v1.md#appendix-c-the-configuration-registry-and-mapping).

It does not read or parse values; [`settings/`](../README.md) does that. It
does not act on a value; the subsystem that owns the setting does.

## Interface

- [`index.ts`](index.ts): `REGISTRY` (every entry, in section order),
  `RegisteredSetting`, `SettingKey` and `SettingValue<K>`, the type
  `settings.get(key)` returns. Re-exported by `settings/index.ts`, and read by
  `settings/settings.ts` and `settings/reference.ts`.
- The section files, each exporting one array of entries:
  [`server.ts`](server.ts) (`port`, `host`, `role`, `frozenConfig`,
  `environments`, …), [`launch.ts`](launch.ts) (`root`, `config`,
  `useBundledDefault`, `initializeStorage`, `check`, `checkFailOnWarnings`,
  `watchEnvironments`),
  [`mcp.ts`](mcp.ts), [`admin.ts`](admin.ts), [`query.ts`](query.ts) (query
  limits, `memory.*`, `packageLoad.*`, `snowflake.applicationName`),
  [`sessions.ts`](sessions.ts), [`storage.ts`](storage.ts) (`duckdb.*`,
  `ducklake.*`, `store.*`, `materialize.simulate`, `materialization.*`),
  [`dlt.ts`](dlt.ts) (`dlt.*`),
  [`access.ts`](access.ts) (`allow.*`, `auth.*`, `authorize.*`, `logging.*`,
  `tracing.*`, `shutdown.*`), [`retrieval.ts`](retrieval.ts) (the structured `retrieval`
  block and its leaves), [`logs.ts`](logs.ts).
- [`retired.ts`](retired.ts): `RETIRED_SETTINGS`, settings that were removed,
  with `retiredSettingWarning` / `retiredSettingRefusal`. Read by
  `settings/settings.ts`; `deprecations/registry.spec.ts` checks it.
- Modules that import nothing, so other directories can use them without
  pulling in the registry:
   - [`timeouts.ts`](timeouts.ts): `statementTimeoutFor` (`usecases/`) and
     `MAX_STATEMENT_TIMEOUT_MS` (`service/connections/`, `service/sessions/`).
   - [`retrieval_defaults.ts`](retrieval_defaults.ts): the `retrieval` block's
     defaults, used by `settings/retrieval_config.ts`, `retrieval/llm/`
     and `retrieval/search/`.
   - [`provider_names.ts`](provider_names.ts): `PROVIDER_NAMES`,
     `EMBEDDING_PROVIDER_NAMES`, `defaultOpenAiBaseUrl`, read by
     `config.ts`, `settings/retrieval_config.ts` and `retrieval/llm/`.
- [`storage.ts`](storage.ts) also exports `availableCpus`, which the
  `duckdb.threads` default uses, and `cpuLimit` (the CPU this process may use,
  unrounded), read by `service/server_root/resource_sampler.ts`.

## Domain model

It owns the entries, each a `Setting` built by `setting()` in
[`../setting.ts`](../setting.ts) (key, type, default, description, `kind`,
`secret`, `aliases`, and the flags described in [settings/](../README.md)).
`SettingKey` is the union of every entry's key, so a misspelt key in
`settings.get(...)` fails type-checking.

A **retired setting** (`RetiredSetting` in [`retired.ts`](retired.ts)) keeps
the variables, flags and file path it shipped under, and `now`, what happens
instead. A name still set is warned about at startup and ignored. The exception
is a switch whose entry says it `becomes` a value of another setting: `false` is
read as that value, and startup fails when the switch is neither true nor false,
or is `true` while the other setting holds that value.

## Architecture

- Plain data. Each section file imports `setting` from `../setting` and the
  value types from `../types`; some read default values from `../../constants`.
- A default can be a function of other settings through `Resolving`: for
  example `query.maxTimeoutMs` defaults to `query.timeoutMs`.
- `index.ts` spreads the section arrays into `REGISTRY`. The order there is the
  order of the generated reference.
- Spec: `timeouts.spec.ts`. Each key's behaviour is pinned by
  `settings/contract.spec.ts`.

## Where to start reading

1. [`index.ts`](index.ts): how the sections join, and the key types.
2. [`server.ts`](server.ts): typical entries, aliases included.
3. [`retrieval.ts`](retrieval.ts): a structured setting and its leaves.
4. [`retired.ts`](retired.ts): how a removed setting is still recognised.
