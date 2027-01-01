<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Query result caching

> **Status: parked until there is a stronger use case.** It is in no release, and nothing on this page is
> built. Tracked in [#3245](https://github.com/malloydata/publisher/issues/3245). This page keeps the design
> for when the work is taken up again.

**DECIDED** marks a choice the maintainer made. **PROPOSED** marks one that was worked out but not approved.
New names, apart from `cached`, are PROPOSED. Facts about today's server are as of `release/0.33`.

## What it is for

A cache gives the same answer again when the same query comes back. [Materialization](../materialization.md)
stores a table that answers many different queries: use it when you know what is slow.

## What is decided

- **DECIDED. On by default where a host turns it on.** The host sets the policy for its environments.
  Annotations override it.
- **DECIDED. Answers from outside warehouses may be reused for a short time by default.** The host sets that
  time. Publisher alone ships none, so an upgrade by itself never shows an older answer.
- **DECIDED. The author has the last word on reuse.** A freshness annotation turns reuse off, or makes the
  time shorter or longer.
- **DECIDED. Some sources stay out of the first version** unless their author turns caching on: sources with
  access rules, and sources with [sensitive fields](../classification.md). The results of other served queries
  are kept.
- **DECIDED. Results are kept in a managed database**, in a special schema named `cached`, which all servers
  of the environment share. It holds nothing else, and has its own policy and size. Another database may be
  named.
- **DECIDED. Freshness stands outside both materialization and the cache.**
- **DECIDED. A promise that a stored table cannot keep fails the publish.** A view that promises "no older
  than 10 minutes" over a table rebuilt once a day is refused.
- **DECIDED. A query id and paging are wanted, but not in the first version.** The id fetches a kept result
  again, and reads a large one in pages.
- **DECIDED. Data in DuckLake may get a richer feature** than outside data.

## Freshness as its own annotation (PROPOSED)

```malloy
#(freshness) max="2d"
#(materialize) every="6h"
source: orders is warehouse.table('orders')
```

- `#(freshness) max=` goes on a source, a view or a named query. A top-level `freshness` in `publisher.json`
  is the package's default. Alone, it builds and keeps nothing.
- How often a table is rebuilt stays with the table: `every` takes the place of `freshness.window`. It is
  never worked out from `max`, since a promise should not start builds.
- `fallback` stays with the table too, since a live answer always keeps the promise.
- The check at publish extends [`freshness-reader-fresher-than-input`](../freshness.md#34-chains). It compares
  the promise with the oldest data that the table may answer with, not with how often it is rebuilt.
- A package in today's form keeps today's checks. Both forms are read for a time, but not on one object.
- Packages may use the new form only once every server they can run on reads or refuses it: a release from
  before `#(freshness)` would not hold its promise.

## Three separate questions (PROPOSED)

**What is stored?** The rows as the response encodes them, in numbered chunks, and whether a row limit cut
them. Never the statement, a given's value or a caller's name. The answer goes out first. One background
writer with a small fixed queue then commits in batches. When it is full, the result is not stored. Raw SQL,
builds, and watched or unversioned packages are left out.

**Who may see it?** A new query passes every access rule before the lookup, and the access context is part of
the key. An id is not a permission: a fetch needs the same caller and the same givens, and the access rules
are asked again. Every refusal is the same `404`.

**When may it answer a new query?** Only when the key is equal, and the data is unchanged or the answer is
young enough.

## The key (PROPOSED)

The key holds:

| Part | Stands for |
|---|---|
| the final statement with its row limit | the query, the given values and the access filter |
| the access context, where a source has access rules | the rules in force and the caller's attributes |
| the version's compiled model | the model and the schemas it was compiled on |
| the builds and marks of the tables read | the data |
| the environment, and the connection's name and place | the database |
| a keyed fingerprint of all the connection's settings, secrets and `setupSQL` included | the login |

- If any part is not known, the query runs and nothing is reused. One case is a login from the server's own
  environment.
- The fingerprint is read before and after the statement, so an edit of the connection in between is seen.
- The servers of an environment share the secret that makes the fingerprint. The design of that secret
  comes first (step 3 below).

**Why the same query only.** To answer another query, Publisher must prove that the kept rows contain the
asked ones and can be added up. A [rollup](../preaggregation.md) declares that, and is planned at load. A kept
result has no plan, and would need a compile for each candidate while serving.

## When the data has not changed (PROPOSED)

| Data | How Publisher knows |
|---|---|
| a materialized table, an extract | the query is already bound to one build, or to one generation and snapshot |
| another DuckLake table, whoever writes it | a mark, read from the catalog and not from data files |
| an outside warehouse | it does not: only a time limit applies |

While every mark is the same, no time limit is needed. A query over both kinds of data must pass both tests,
and its age counts from its oldest data.

**The mark must be built.** The [stats read](../connections.md#stats) already finds when a DuckLake table last
changed, and each change of rows moves it. But after snapshots expire, the time it gives can be too early. The
mark would hold the table's id, schema version, live data and delete files, and inlined rows, read before and
after the statement.

**Its limits.** Compaction changes the mark, which costs one run. Not checked: schema changes, inlined rows
after expiry, and tables with very many files. SQL text and database views hide which tables are read, so no
mark covers them. The catalog's snapshot number will not do: a commit to any table moves it.

**Queries that read the current time are not reused.** "Sales today" is the same statement before and after
midnight, so a kept answer would be wrong, not just old. Publisher recognises `now` and relative time filters
in Malloy, but not a time read in SQL text, a view, or a direct call of a database function. Those are reused
only if the author turns caching on.

**Outside warehouses.** Publisher reads a "last modified" time for BigQuery and Snowflake tables only, not for
their views, and each read is a query. Not checked: how soon that time moves after a write, and the effect of
the warehouses' own result caches.

## The `cached` schema (PROPOSED)

Only the cache writes it, and no model or SQL reads it. Loads, `into=`, `name=`, `readableSchemas` and
`destinationSchema` may not name it.

**Shown as a schema, kept in a catalog of its own.** In DuckLake a commit to any schema is a snapshot of the
whole catalog. Results in the catalog of people's tables would add a snapshot for each batch, and keyed loads
[scan those snapshots](../ducklake.md). Results also want a shorter snapshot life than tables. The price:
size, listing, backup and removal must join two catalogs. If measuring shows no harm, one is simpler.

**Ending.** A result ends after a set time, or with its version or package. At the size limit, the oldest go
first. Results that end together share files, so that whole files can go.

**What the reader sees.** The age of the oldest data behind the answer, and which rule allowed a kept one.

## Order of building (PROPOSED)

1. Measure: a keyed fingerprint of the exact query in the [access record](../access-record.md), the answer's
   size, whether it reads the current time, and which surface asked.
2. Freshness as its own annotation.
3. The security design of the shared key.
4. The mark, the `cached` schema, and a check of an extract's age before the cache is looked up.
5. Storing and reuse, with the switch off at first.
6. Fetching by id, then whole large results and paging, with [v1's cursors](../publisher-v1.md).

Before step 5, time a hit, a miss and a commit, in DuckLake and in a plain Postgres table.

## Tried and dropped (PROPOSED)

| Idea | Why not |
|---|---|
| A cache in each server's memory | An answer would depend on which server was asked |
| A separate `max_age` for the cache | A second word for what freshness already says |
| The connection's `configEtag` as the sign of a changed login | The host sets it, and it need not be unique |
| A new id written for each reused answer | A write for each read. A sealed id can name the result and the caller instead |
