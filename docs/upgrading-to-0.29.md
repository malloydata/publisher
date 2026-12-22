<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.29

> **Skeleton.** 0.29.0 is not released, and this guide is a placeholder. Each row below is marked
> **TODO** and is filled in, with its exact wording, when the PR that makes the change boards the
> train. The scope is in [the 0.29.0 plan](plans/0.29.0-plan.md).

0.29.0 is a cleanup release and a breaking minor. It stays on DuckDB 1.5.5: DuckDB 2.0.1 and the
sealing of connection secrets are 0.30.0. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change. Many rows below are deprecations that reached their `removeIn` in
the [deprecation register](deprecations.md), each counted by `publisher_deprecated_usage_total` on
0.28.x where the register says it is counted; the others are new contracts.

The distillation pass of the server package changes no behaviour, wire field, message text or
default, so it has no row.

## 1. Package authors (models)

| Situation                                                                                                                                                                                       | 0.28.x                                                     | 0.29.0                                                                                                                                 | What to do                                                                                                                                                                     |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `manifestLocation` in the `publisher.json` of a package with no versions (`content-manifest-location`). **TODO**: the plan slipped it to the next minor (D4); remove if so                      | read from the content and bound each load                  | **TODO** fill in when the PR boards                                                                                                    | **TODO** fill in when the PR boards                                                                                                                                            |
| A `#(classification)` that is not a quoted class or list (`#(classification) phi.clinical`, a list missing a comma, no class)                                                                   | warned `classification-unread`; the field declared nothing | fails the load: `classification-unparseable`, naming the line                                                                          | write `#(classification) "phi.clinical"` (the message gives the exact line)                                                                                                    |
| Two `#(classification)` notes on one field                                                                                                                                                      | the second was read                                        | fails the load: `classification-multi-declaration`                                                                                     | write one note listing every class: `#(classification) ["a", "b"]`                                                                                                             |
| `#(secure)` with a payload (`#(secure) false`)                                                                                                                                                  | ignored; the given was secure                              | fails the load: `secure-bad-value`                                                                                                     | write `#(secure)` alone, or remove it                                                                                                                                          |
| `#(dbmeta)` with no `description=`, a non-text description, or `@env.`                                                                                                                          | loaded, described nothing                                  | fails the load: `dbmeta-bad-value`                                                                                                     | write `#(dbmeta) description="…"`, or `#(doc) …` for your own text                                                                                                             |
| `#(column) compare=@env.X`                                                                                                                                                                      | dropped; exact compare off                                 | fails the load: `column-invalid`                                                                                                       | write `#(column) compare="exact"`                                                                                                                                              |
| Two `#(materialize)` notes on one object (a second note that only deletes or re-sets a key included), or a key written twice in one note                                                        | last one won                                               | fails the load: `materialize-multi-declaration`                                                                                        | write one note with each key once                                                                                                                                              |
| `#(materialize) name=` not quoted text, empty, or with more than three dot-separated segments                                                                                                   | loaded or failed at build                                  | fails the load: `materialize-invalid` (or the view's or query's code)                                                                  | write `name="schema.table"`                                                                                                                                                    |
| Two `#(rollup)` lines at the same grain and `name=` on one measure, or a dimension twice in one `grain=`                                                                                        | one table built                                            | fails the load: `rollup-multi-declaration`, `rollup-invalid`                                                                           | remove the repeat                                                                                                                                                              |
| `#(materialize)`, `#(rollup)`, `#(classification)` or `#(index)` in a view's stage or a `run:`, and those and `#(doc)` before `run:`                                                            | ignored                                                    | fails the load: `<route>-invalid`                                                                                                      | move it to the source, field or named query it describes. On the outputs of a query-shaped source or a named query, `#(index)` and `#(classification)` are read and still load |
| A second route on a tag route's line (`#(materialize) name="t" #(doc) "x"`)                                                                                                                     | read as a comment                                          | fails the load: `<route>-bad-value`                                                                                                    | move the second route to its own line                                                                                                                                          |
| A `#@` key nothing reads (`#@ -persist bogus=1`), or `#@ materialize` / `#@ rollup` / `#@ extract`                                                                                              | ignored                                                    | fails the load: `persist-unknown-key`, `materialization-near-miss`                                                                     | remove the key; write `#(materialize)`, `#(rollup)`, `#(extract)`                                                                                                              |
| On a given, `control=` other than `"select"` / `"multiselect"`, or a non-number `range_min=` / `range_max=`                                                                                     | ignored by the Console                                     | fails the load: `given-control-bad-value`                                                                                              | write a valid value                                                                                                                                                            |
| `# drill`, `## artifact`, `## givens` or a given's control tag where it does not attach                                                                                                         | ignored                                                    | fails the load: `drill-misplaced`, `artifact-misplaced`, `givens-misplaced`, `given-control-misplaced`                                 | move it to where it attaches, or remove it                                                                                                                                     |
| `#(filter)` with an unknown key, a bad value, or where nothing reads it (the JSON filter-bar form on a field, and a note on a source's name, aside: both still warn `filter-invalid` until 1.0) | warned                                                     | fails the load: `filter-unknown-key`, `filter-invalid`                                                                                 | fix the note, or move to `given:`                                                                                                                                              |
| `#(agent-hidden)`                                                                                                                                                                               | warned `deprecated-agent-hidden`                           | warns: `code` and `codes[0]` stay `deprecated-agent-hidden`, with `agent-hidden-deprecated` after it in `codes`; 0.30.0 fails the load | remove it; use `index.malloy` curation                                                                                                                                         |
| A near miss of a route (`#(clasification)`, `#(Secure)`, `#(carry)`)                                                                                                                            | warned `annotation-near-miss`                              | still warns; 0.30.0 fails the load                                                                                                     | write the route the message names                                                                                                                                              |

## 2. API clients and hosts

| Situation                                                                                                                              | 0.28.x                                               | 0.29.0                              | What to do                          |
| -------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------- | ----------------------------------- | ----------------------------------- |
| A stored table's manifest entry with no top-level `generation` (`stored-entry-without-generation`). **TODO**                           | bound, counted in `publisher_deprecated_usage_total` | refused. **TODO** exact status      | **TODO** fill in when the PR boards |
| The legacy `queryData` route. **TODO**                                                                                                 | answers                                              | removed. **TODO** exact status      | **TODO** fill in when the PR boards |
| The message text of a load refusal ([#2815](https://github.com/malloydata/publisher/issues/2815)). **TODO**                            | names its subject twice                              | names it once                       | **TODO** fill in when the PR boards |
| The stored-generation fence ([#2783](https://github.com/malloydata/publisher/issues/2783)), moved here from 0.28.2. Additive. **TODO** | not shipped                                          | opt-in. **TODO** how a host opts in | **TODO** fill in when the PR boards |
| Listener authentication ([#2814](https://github.com/malloydata/publisher/issues/2814)), moved here from 0.28.2. Additive. **TODO**     | not shipped                                          | opt-in. **TODO** the setting        | **TODO** fill in when the PR boards |
| The fence made unconditional (if the plan's D2 stands). **TODO**                                                                       | **TODO**                                             | **TODO**                            | **TODO** fill in when the PR boards |

## 3. Operators

| Situation                                                                                           | 0.28.x                                                   | 0.29.0                                                                                                                                                                                    | What to do                                                                                              |
| --------------------------------------------------------------------------------------------------- | -------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| `reseededTables` on a run record (`reseeded-tables-write`). **TODO**                                | written beside each `rebuilt` record in `writes`         | no longer written; 0.27.x is not a rollback target                                                                                                                                        | **TODO** fill in when the PR boards                                                                     |
| Connection secrets, read half. Additive. **TODO**                                                   | read as plaintext                                        | sealed values are read; plaintext is still written                                                                                                                                        | **TODO** fill in when the PR boards                                                                     |
| The host fence and listener authentication settings (opt-in, additive). **TODO**                    | not shipped                                              | **TODO** the settings and their defaults                                                                                                                                                  | **TODO** fill in when the PR boards                                                                     |
| A store on Postgres (`store.postgresUrl`) whose connection is aborted (`ECONNABORTED`)              | readiness stayed ready; the failure answered as an error | readiness answers 503 until the store answers again, as it already did for `ENOTFOUND` and the other connection failures                                                                  | alert on `/health/readiness` and `publisher_store_reachable` as for any store outage; nothing to change |
| Four unused `publisher.db` columns (#2851), listed under Rolling back                               | written, never read                                      | neither read nor written; kept; 0.30.0 drops them                                                                                                                                         | Nothing                                                                                                 |
| The `publisher_packages` description ([#2752](https://github.com/malloydata/publisher/issues/2752)) | "Packages by state"                                      | says what each `state` counts: `serving` counts each unversioned copy plus each loaded published version; `failed` and `stale` count packages, and a stale package also counts as serving | nothing; the name, labels and values are unchanged                                                      |
| SQL statement text on database client spans (`db.query.text`)                                       | exported on `pg`, `mysql2`, `tedious` spans              | not exported unless `tracing.sqlStatementsEnabled` is on; off, a database span's error text is its code and its name the SQL operation                                                    | set `tracing.sqlStatementsEnabled`                                                                      |

### Rolling back

**TODO** fill in before release. The plan's rollback floor is 0.28.x for Publisher's own files;
0.29.0 stays on DuckDB 1.5.5. 0.27.x is not a rollback target once `reseededTables` stops.

0.29.0 retires `packages.metadata`, `packages.manifest_path`, `version_contracts.contracts_malloy`
and `version_contracts.captured_at` ([#2851](https://github.com/malloydata/publisher/issues/2851)):
it neither reads nor writes them, except that it writes `packages.manifest_path`, which is NOT NULL,
as `''` while the column exists. They stay in the store, so 0.28.x opens it and reads what it read
before; and 0.29.0's shape check accepts a store without them, so 0.29.x is a rollback target once
0.30.0 drops them.

## 4. Check before you upgrade

**TODO** fill in as each row above is filled in. Known so far:

- On 0.28.x, read `publisher_deprecated_usage_total{feature="stored_entry_without_generation"}`:
  a label that is not zero names a host still binding a stored entry with no generation, which
  0.29.0 refuses.
- Hosts: confirm no deployment still runs 0.27.x before relying on `reseededTables` being gone.
- Hosts that call the legacy `queryData` route: move to the current query routes.
- Clients that match a load refusal's message text: match the new wording.
- Package authors: most of the annotation shapes above load silently on 0.28.x, so its `warnings`
  do not find them. Run 0.29.0 in [check mode](configuration.md#check-mode-for-ci) over your
  config before you upgrade (`npx @malloy-publisher/server@0.29.0 --check --config
  publisher.config.json`): it binds no port and touches no server root, and prints each refused
  note as `file:line:col: error: … [env/package]` with the line to write. Fix those, then upgrade.
  `agent-hidden-deprecated` (answered as `deprecated-agent-hidden` through 0.29.x) and
  `annotation-near-miss` still warn in 0.29.x and fail in 0.30.0.
- Operators whose trace dashboards read `db.query.text` or `db.statement`: set
  `tracing.sqlStatementsEnabled` (`PUBLISHER_TRACING_SQL_STATEMENTS_ENABLED=true`) to keep them.
  Off, a database span's error text is only the error's code.
