<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# retired-settings: settings that were removed

| | |
| --- | --- |
| id | `retired-settings` |
| since | 0.18.0 (`materialize.admissionMode`), 0.18.7 (four settings), 0.18.8 (the rest) |
| kind | breaking: a removed setting is ignored, with a startup warning, and what it switched off is on |
| applies to | environment files, compose and Kubernetes files, scripts, CLI flags, `publisher.config.json` |

## Detect

1. Search the files in scope for every variable, flag and file key in the table below, by name (SKILL.md, *Read setting names, not files*); never open these files whole. For a file key that names a block (`retrieval.egress`, `retrieval.indexing`), the whole block is retired. Report file, line and name.
2. Read the value of each one found, that setting's line alone, to choose its row in **Fix**. Report the decision, never the value: "`PUBLISHER_MATERIALIZE_ENABLED` turns materialization off in `.env:4`, so v2 starts building".
3. **`persist.storageMode` set nowhere.** Its default was `off`, so a deployment that never set it starts building and serving its `storage=` sources. If no file in scope sets `persist.storageMode`, `PUBLISHER_PERSIST_STORAGE_MODE`, `PERSIST_STORAGE_MODE` or `--persist-storage-mode`, and a `.malloy` file in scope has `storage=` on a `#(materialize)`, `#(rollup)` or `#@ persist` line, report each such file and line under the `persist.storageMode` row.

<!-- settings-migration:retired:start (generated from packages/server/src/settings/registry; run `bun run generate-settings-reference` in packages/server) -->

| Removed setting | Variables | Flags | File key | What happens now |
| --- | --- | --- | --- | --- |
| `materialize.enabled` | `PUBLISHER_MATERIALIZE_ENABLED`, `PUBLISHER_MATERIALIZE` | `--materialize-enabled`, `--no-materialize-enabled` | `materialize.enabled` | materialization v2 is always on |
| `persist.storageMode` | `PUBLISHER_PERSIST_STORAGE_MODE`, `PERSIST_STORAGE_MODE` | `--persist-storage-mode` | `persist.storageMode` | a storage= source is always built into its destination and served from it |
| `persist.collisionEnforcementEnabled` | `PUBLISHER_PERSIST_COLLISION_ENFORCEMENT_ENABLED`, `PERSIST_COLLISION_ENFORCE` | `--persist-collision-enforcement-enabled`, `--no-persist-collision-enforcement-enabled` | `persist.collisionEnforcementEnabled` | two persist sources resolving to the same table always fail the publish and the load |
| `materialize.admissionMode` | `PUBLISHER_MATERIALIZE_ADMISSION_MODE`, `PUBLISHER_ADMISSION_MODE` | `--materialize-admission-mode` | `materialize.admissionMode` | read admission always looks up the facts the load, the bind and the build recorded; the probe and shadow modes are gone |
| `materialize.gatedSources` | `PUBLISHER_MATERIALIZE_GATED_SOURCES` | `--materialize-gated-sources`, `--no-materialize-gated-sources` | `materialize.gatedSources` | it stays off until a security review: a stored table answers past a row-level gate only under its source's own gate |
| `packageVersioning` | `PUBLISHER_PACKAGE_VERSIONING` |  | `packageVersioning` | a publish from a location always publishes the immutable version its publisher.json declares, and a missing or non-semver version is refused (400) |
| `materialization.schedulerMaxFiresPerTick` | `PUBLISHER_MATERIALIZATION_SCHEDULER_MAX_FIRES_PER_TICK` | `--materialization-scheduler-max-fires-per-tick` | `materialization.schedulerMaxFiresPerTick` | the scheduler fires at most 10 packages per sweep, and a capped package fires on a later one |
| `workloadLog.store` | `PUBLISHER_WORKLOAD_LOG_STORE` | `--workload-log-store` | `workloadLog.store` | Publisher keeps no local copy of the access records; they go to the log only |
| `workloadLog.retentionDays` | `PUBLISHER_WORKLOAD_LOG_RETENTION_DAYS` | `--workload-log-retention-days` | `workloadLog.retentionDays` | Publisher keeps no local copy of the access records; they go to the log only |
| `workloadLog.maxRows` | `PUBLISHER_WORKLOAD_LOG_MAX_ROWS` | `--workload-log-max-rows` | `workloadLog.maxRows` | Publisher keeps no local copy of the access records; they go to the log only |
| `retrieval.egress.preset` | `PUBLISHER_RETRIEVAL_EGRESS_PRESET` | `--retrieval-egress-preset` | `retrieval.egress` | the #(index) tag alone decides whether a dimension's values reach the configured embedding provider and LLM; to keep them on this machine, set retrieval.dimensionValues.enabled to false |
| `retrieval.indexing.maxEntities` |  |  | `retrieval.indexing` | the search index has no entity cap |

<!-- settings-migration:retired:end -->

## Fix

Remove each line, flag and file key found. In `publisher.config.json`, remove the `workloadLog` block, and the `retrieval.egress` and `retrieval.indexing` blocks whole.

Before removing it, check the value. These values switched off something that is now always on; the deployment has to act first (**needs you**):

| Found | What changes | What to do |
| --- | --- | --- |
| `materialize.enabled` set to `false` | Materialization v2 runs: `#(materialize)`, `#(rollup)` (and `#(preaggregate)`), and `#@ persist` on a view or named query now build and serve. | List what each package declares, and remove the annotations the deployment must not build, before upgrading. |
| `persist.storageMode` unset, `off` or `write-only` | Every `storage=` source is built into its destination and served from it. | Configure every storage destination a `storage=` names, or remove that `storage=`. |
| `persist.collisionEnforcementEnabled` set to `false` | Two persist sources that resolve to one table fail the publish and the load (`materialization-table-collision`). | Give each such pair a distinct `name=`. |
| `materialize.gatedSources` set to `true` | Gated-source serving stays off: a stored table answers past a row-level gate only under its source's own gate. | Nothing to change in files. |
| `packageVersioning` set to `off` | Every publish from a location is an immutable version. | Run `package-versioning`. |
| `workloadLog.store` set | Access records go to the log only; the `workload_log` table in `publisher.db` is dropped at startup. | Read access records from the log. |
| `materialize.admissionMode` set to `probe` or `shadow` | Read admission looks up the facts the load, the bind and the build recorded, as the old default `lookup` did. Releases 0.18.0 to 0.18.10 ignore the name without a warning. | Nothing to change in files. |
| `retrieval.egress.preset` set | `#(index)` alone decides whether a dimension's values reach the embedding provider and the LLM. | To keep values on this machine, set `retrieval.dimensionValues.enabled` to `false`. |

## Verify

On a target of 0.18.7 or later, run its `--check` against the changed configuration (ask first: it loads every package). On an earlier target, verify by reading the files: no retired name is left in scope. Its startup output warns about no retired setting, and no package fails on a table collision or a missing storage destination.

## More

[Release notes](https://github.com/malloydata/publisher/blob/main/changelog/RELEASE_NOTES.md): the 0.18.7 and 0.18.8 checklists.
