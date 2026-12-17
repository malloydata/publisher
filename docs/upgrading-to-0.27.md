<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27

0.27.0 is a breaking minor. This guide lists every change by who has to act. Its sections follow
the session-pool guide (#2595), which adds a first section, "Session totals change first", when it
lands:

3. [API clients and hosts](#3-api-clients-and-hosts): routes, response fields, Console addresses and
   refusal messages.
4. [Check before you upgrade](#4-check-before-you-upgrade).

Every removal below was listed in [deprecations.md](deprecations.md), with the release that
removes it, before it shipped.

## 3. API clients and hosts

### Removed in 0.27.0

| Removed                                                                                                                                                                    | 0.26.x                                                                                                                                                 | 0.27.0                                                                                                                                                                                                       | What to do                                                                                                                                                                        |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /api/v0/environments/{environmentName}?reload=true` (deprecated since 0.12.6)                                                                                         | Re-read the environment's block of `publisher.config.json`, with `Deprecation: true`, counted as `environment_reload`                                  | 400, before the environment is looked up, for any `reload` value but `false`; `reload=false` is accepted and does nothing. The `/api/v0/projects/{name}` alias is unchanged until the v0 aliases are retired | Reload the package instead: `GET …/environments/{env}/packages/{pkg}?reload=true`, or `reload_package` over MCP. A changed `publisher.config.json` is read when the server starts |
| `GET …/environments/{env}/storageDestinations/{destination}/schemas/{schema}/tables` and `POST …/storageDestinations/{destination}/fileCleanups` (deprecated since 0.10.1) | Listed a destination's tables, and reclaimed a DuckLake destination's dropped files, with `Deprecation: true`, counted as `storage_destination_routes` | 404, and gone from the API spec with their schemas                                                                                                                                                           | The admin API's `GET /catalogs/{catalog}/schemas/{schema}/tables` and `DELETE /catalogs/{catalog}/snapshots?olderThan=…` (`admin-api-doc.yaml`)                                   |
| Console `/<env>/<pkg>/dashboards/<name>` and `/<env>/<pkg>/notebooks/<name>` (deprecated since 0.9.8)                                                                      | Redirected by basename to the report of that name wherever it lived, counted as `console_alias`                                                        | A path like any other: a report at `dashboards/<name>.malloy` opens, and otherwise the page says nothing is there                                                                                            | Link to the report's own path, `/<env>/<pkg>/<path without .malloy>`; `GET …/packages/{pkg}/reports` lists each report's `path`                                                   |
| The `preaggregate-retired` rewrite (on `#@ preaggregate` and `#(preaggregate)`, retired since 0.15.0)                                                                      | The exact `#(rollup)` line to write, its keys translated from the note                                                                                 | Still fails the load as `preaggregate-retired`, permanently; the rewrite is generic: write `#(rollup)` with the same keys, its grain a list, or remove a `#@ -preaggregate` line                             | Nothing, unless a tool parses the rewrite; [preaggregation.md](preaggregation.md#the-retired-spellings) says how each key moves                                                   |
| `modelPath` on the model response, `GET …/packages/{pkg}/models/{path}` (deprecated since 0.9.15, never in the API spec)                                                   | The model's path, beside `path`                                                                                                                        | Absent                                                                                                                                                                                                       | Read `path`, which every release since 0.9.15 returns                                                                                                                             |

## 4. Check before you upgrade

- Read the `publisher_deprecated_usage_total` series for each label 0.27.0 removes: `environment_reload`, `storage_destination_routes`, `console_alias`. A label that is not zero names a caller that 0.27.0 breaks.
