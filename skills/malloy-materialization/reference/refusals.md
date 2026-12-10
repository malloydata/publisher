<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# When a publish, a load or a build is refused

Every refusal in this area names its code and, almost always, the edit that fixes it. The loop that works: apply exactly the edit the message names, publish again, and read the next message. Most refusals clear in one step. A finding's structured `fix` marked `requiresConfirmation` (a cast, `compare="exact"`) changes answers: ask the user before applying it. The cases below take two, or have no fix.

## How much a refusal breaks

| What you see | What it means | What to do |
|---|---|---|
| The publish or load fails, `[<code>]` on a line | An annotation mistake or an extract declaration finding: nothing of the package publishes | Fix the line it names |
| A `*-not-built` warning, or an entry in the plan's `refusedSources` | That source, rollup or view alone is not built; it answers live and the rest serves | Fix what it names, or accept live |
| 409 `EXTRACT_REFUSED` on an extract's readers | That extract alone was refused at load (types, collations, origin); the rest serves | Fix the column or origin, then reload or republish: a rerun keeps it refused |
| A run with `failures`, or a source that reads ready and answers live | Only a build could find it (a grant, a dataset, data that breaks a key) | Read the failure's `reason`; `why-live.md` |

## Fixes that take two steps

- **A bare `#@ persist` on BigQuery, `needs_qualified_name`.** The message says to give it a dataset-qualified `name=`. Writing that on `#@ persist` makes a keyed `#@ persist`, a retired form. Write `#(materialize) name="dataset.table"` instead.
- **`persist-unknown-key` suggests a key** (`name=` for `nmae=`). Same trap: move the line to `#(materialize)` with that key.
- **An extract written with `select: *`**, as the `storage=` rewrite's message writes it, copies every column, and any column the copy cannot hold (GEOGRAPHY, BYTES, JSON, ...) then refuses the extract. List the columns.
- **`scope: "version"` for a `schedule`** then refuses a `name=` with a double underscore (`__`): use single underscores in every `name=`, including a rollup's.
- **A query that reads a rollup through a join answers live with `COUNT_SEMANTICS`.** Each fix (cast the join key to one type, declare the querying source's `primary_key`) can reveal the next reason, and a rollup the publish reused carries no key check until it is rebuilt. After the model is right, rebuild the rollup once.
- **An `#(access_filter)` the source inherits** keeps the same refusal after a regrouping edit. Put `#(materialize)` on a query-shaped source that declares the gate itself (`access-filter.md`).

## Goals no fix reaches (say so, and offer the nearest thing)

- **Anything stored over an extract**: a rollup or `#(materialize)` over a source that reads an extract is refused alone (`extract_reader_stored`); the extract's copy answers instead.
- **Another package's extract**: readable only by its physical table name, which warns `physical-table-read-by-name` and breaks when a rebuild renames it. Declare the extract in the package that reads it.
- **A copy of a managed database's own table into another database**: refused (`extract-origin-unsupported`). `#(materialize)` on the table, built in its own database, is the nearest.
- **A persisted view or named query over a gated source**: refused. Store a query-shaped source that declares the gate itself.
- **A rollup over a source that sets its own `timezone:`**: refused alone (`time_zone`). Offer days in UTC (a source without the `timezone:`), or a `#(materialize)` source in that zone.
- **A count through an inlined `join_many`**, and **a caller's time zone over a stored truncation**: answered live by design.
- **A 128-bit integer column in a DuckLake table** (a DuckDB sum of BIGINTs) is stored as a double, and queries on that column always answer live, exactly.
