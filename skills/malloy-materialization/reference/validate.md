<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Validating locally: simulation in detail

The main skill's **Validate before publish** has the steps. This file has what simulation does, what each summary field means, what it cannot settle, how to run a real local build, and what changes over a proxy connection.

## What simulation does

Simulation is the server setting `materialize.simulate` (`PUBLISHER_MATERIALIZE_SIMULATE=true`, or `--materialize-simulate`; a variable or flag only, never a config-file key). **A scaffolded workspace's `npm start` simulates**: its generated start script carries `--materialize-simulate` beside `--watch-env`, which it requires, and `npm start -- --no-materialize-simulate` turns it off (the last flag wins). **A server started any other way does not**: add the flag beside `--watch-env`. It simulates **direct connections** only in this release (DuckDB, Postgres, BigQuery and the rest, read with your own credentials).

With it on, every save that compiles plans each materialization, simulates its build (the build SQL, the table's address and name, its column types and contract, the manifest entry with `mode: "simulated"`), binds placeholder tables, and routes every query through the real router. It writes nothing on any path: no table, no manifest, no drop.

A query the router sends to a simulated table gets its rows from live, and its path report says so: `servedBy` names the table that would have answered, `servedBy.mode` is `simulated`, `servedBy.tableSql` (in the full REST response only, never with `compactJson`) is the SQL that would have read it, and `measuredOn` is `live`. `servedFrom` still names the tier that *would* have answered, so never read it alone: read `mode` (over MCP, `execute_query`'s compact `path.servedBy.mode`). Never quote a simulated answer's latency or cost as the table's. An index query on a simulated table's source is refused (`INDEX_SOURCE_UNBUILT`), as with no table.

## Reading the summary

Each item's row is in the `materializationSummary` on the reload response. The package's own status, `GET …/packages/{pkg}/status`, carries the same full summary; `GET /api/v0/status`, and `get_status`, carry each package's `materializationDigest`: counts by state and the items not served.

- `state`: `bound`, `awaiting_build`, `not_buildable`, `refused`, `failed`. A simulated build reports `bound` with `mode: "simulated"`, so `bound` alone never means a table exists.
- `serves`: `serves`, `after_build`, `live`, or `not_judged` for a refused item (and everywhere at compile, which binds nothing).
- `reason`, `message`, `fixes`, and `facts`.

Each fact (`storedTypes`, `collation`, `rowCount`, `bytes`, `keyUniqueness`, `buildCost`, `reuse`, `freshness`, `limits`, `sameCatalog`, `managed`, and `table` / `builtAt`) carries a `basis`: `exact`, `predicted`, or `not_knowable_locally`, a `method`, and a `band` where approximate (`rowCount`, `bytes` and `buildCost` are upper bounds). A `not_knowable_locally` fact is unknown, not fine; carry it into the tradeoff table as not measured. A save that fails to compile keeps the previous simulation and marks the package `stale: true`.

## What simulation cannot settle

The build SQL is compiled and planned, never run, so it is `unvalidated` until a real build: a warehouse permission, a dialect gap or a statement limit first shows there. How fast a table answers is not measured either: every simulated query reads live rows, so a table's read time is known only after a real build. Freshness on the host and build limits are `not_knowable_locally`. Key uniqueness (behind an inlined `join_many` and key-dependent rollups) is `predicted`, from one aggregate per key check (only a count comes back); a real build confirms it. Stored types are predicted (a Postgres `numeric` with no modifier is predicted `DECIMAL(38,0)`). Simulation answers live under live's ceiling, so it can deny a query a served copy would answer. Each metadata read is bounded (15 s, 2 minutes per package); one that fails or runs out of time makes its fact `not_knowable_locally`. Metadata is cached per table, so only `reload_package` sees a warehouse schema or permission change.

## A real local build

Restart the server with `--no-materialize-simulate` (or `PUBLISHER_MATERIALIZE_SIMULATE=false`): its builds then run for real and report `mode: "local"`. Under simulation, a build request (`malloy-pub materialize`, `POST …/materializations`), a run delete, a table drop and a manifest binding all answer **409 `SIMULATION_ACTIVE`**, and the scheduler does not start. A server cannot start with simulation on under a frozen config or with no watched environment, and a watched package whose `publisher.json` declares a `manifestLocation` still loads but serves live, with a `simulation-manifest-bound` warning.

## Over a proxy connection

Over a proxy connection (`type: "publisher"`, forwarding to another Publisher), an unpublished package plans a stored source as the type of the host connection the proxy stands for, and its stats are the host's. What depends on the host's configuration (its build times, limits, managed verdicts) is still `not_knowable_locally`.
