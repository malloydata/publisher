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
| A `*-not-built` warning, or an entry in the plan's `refusedSources` | That source, rollup or view alone is not built; it answers live (from the extract's copy when the reason is `extract_reader_stored`; 409 `SOURCE_REFUSED` when it is declared `freshness.fallback="refuse"`, from 0.33.0, but for a source that refines a stored one, which that one's table answers) and the rest serves | Fix what it names, or accept live |
| 409 `SOURCE_REFUSED` with an `extract-*` finding on an extract's readers | That extract alone was refused at load (types, collations, origin); the rest serves | Fixed at the origin: reload the package, which checks a published version's origins too. Fixed in the extract's query: reload, or on a published version bump `version` and publish, since a reload never takes an edit. An origin that could not be reached, with a query that still compiles, builds once it answers |
| A run with `failures`, or a source that reads ready and answers live | Only a build could find it (a grant, a dataset, data that breaks a key) | Read the failure's `reason`; `why-live.md` |

## Fixes that take two steps

- **A `#@ persist` line fails the load** (`persist-retired`): apply the `#(materialize)` line the message gives, in place of the `#@ persist` line, not the key on `#@ persist`. A `#(materialize)` line refused for a key (`needs_qualified_name` on BigQuery) is fixed on that line.
- **An extract that copies every column**, as a hand-written `#(extract)` of `source: b is a extend {…}` does (`select: *`), and any column the copy cannot hold (GEOGRAPHY, BYTES, JSON, ...) then refuses the extract. List the columns.
- **A query that reads a rollup through a join, or on an extension of the rollup's source, answers live** (since 0.31.0). No change to the join makes it read the rollup. Store the querying source with `inline=`, or declare the measure or the rollup on the source that the query names.
- **An `#(access_filter)` the source inherits** keeps the same refusal after a regrouping edit. Put `#(materialize)` on a query-shaped source that declares the gate itself (`access-filter.md`).

## Goals no fix reaches (say so, and offer the nearest thing)

- **Anything stored over an extract**: a rollup or `#(materialize)` over a source that reads an extract is refused alone (`extract_reader_stored`); the extract's copy answers instead.
- **Another package's extract**: no model can read it (`extract-read-out-of-scope`). Read its data through the owning package's sources, or declare the extract in the package that reads it.
- **A copy of a managed database's own table into another database**: refused (`extract-origin-unsupported`). `#(materialize)` on the table, built in its own database, is the nearest.
- **A persisted view or named query over a gated source**: refused. Store a query-shaped source that declares the gate itself.
- **A rollup over a source that sets its own `timezone:`**: refused alone (`time_zone`). Offer days in UTC (a source without the `timezone:`), or a `#(materialize)` source in that zone.
- **A caller's time zone over a stored truncation**: a materialized table or rollup answers live by design; an extract refuses it (400 `EXTRACT_TIMEZONE_REFUSED`, `extract.md`).
- **A 128-bit integer in a DuckLake table that needs more than 38 digits, or that was built before 0.27.0**, is stored as a double, and a query on it answers live. A later sum of `BIGINT`s is stored exactly and answers from its table.
