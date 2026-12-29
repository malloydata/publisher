<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.30

0.30.0 is a breaking minor. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now builds, refuses or warns.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, request shapes and response fields.
3. [Operators](#3-operators): settings, startup, logs and metrics.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

If you skip 0.28 and 0.29, start with [Coming from 0.27.x](#coming-from-027x).

The release notes on the [GitHub Release](https://github.com/malloydata/publisher/releases) carry
the full note for each change. A row marked "(additive)" is not a breaking change.

## Breaking changes at a glance

Each has a row below that says what to do.

**Search for these five before you upgrade.** They come with no refusal and no warning. All are on DuckDB
sources, and each can let more rows through a filter or an access rule, so search your models, saved
queries and reports for them first. `--check` does not find them:

- **`round(x, n)` of a floating-point number** rounds the number as it is stored, so 4.55 to one place is
  4.5, not 4.6. Search for `round(` with a second argument. `round_even(x, n)` changes too. Write
  `round(x::"DECIMAL(18,6)", 1)` in Malloy or `round(x::DECIMAL(18,6), 1)` in SQL
  ([below](#1-package-authors-models)).
- **`substr(s, start, length)` with a negative start,** on a text shorter than `start` goes back, gives a
  shorter text or an empty one. Search for `substr(` with a negative second argument. Write
  `substr(s, greatest(-5, -length(s)), 3)` ([below](#1-package-authors-models)).
- **A time with a zone, cast to text and compared with a text that is not a full time,** such as
  `tz::string > '2024-03'`, now matches rows, where it matched none. In hand-written SQL,
  `NOT (tz::varchar = 'x')`, `<>`, `NOT LIKE 'x'` and `IS DISTINCT FROM 'x'` can keep more rows too. Search
  for `::string` and `::varchar` on such a time. Compare the time itself: `tz >= @2024-03-01 00:00:00[UTC]`
  ([below](#1-package-authors-models)).
- **SQL that filters on a file's time with a zone, or makes a text of it, and does not return the time,** in a
  `.sql()` source, or in a view or a macro that `setupSQL` makes. This is so for a JSON file, and for a CSV
  file whose times have a zone and no seconds, such as `2024-01-02 03:04+00`. The server cannot see that the
  time changed, so a version published before the upgrade is not refused and can answer with other text or
  other rows. Search your DuckDB SQL and each `setupSQL` for such a file and a `WHERE` on its time, or a
  `::VARCHAR` of it. For JSON, read the time as in [this `.sql()`](#filters-over-a-json-files-times-with-a-zone).
  For CSV, write `read_csv('x.csv', types = {'seen': 'VARCHAR'})` ([examples](#sql-that-filters-inside-itself)).
- **`a NOT IN l` or `NOT list_contains(l, a)` on a list column,** in hand-written SQL, now keeps a row where
  `a` is null and the list is empty. So does `list_contains!boolean(l, a) = false` in a model. Search for
  `NOT IN` followed by a column name, and for `list_contains`, `list_has`, `array_contains`, `array_has` and
  `contains`. In SQL, write `a IS NOT NULL AND a NOT IN l` ([below](#1-package-authors-models)).

**Look for one more with `--check` of 0.30.0: hand-written SQL that DuckDB 2.0.1 reads in another order,** such as
`s = js ->> 'k'` with no brackets. A filter with it can let more rows through, with no error, but the package gets
a `duckdb-operator-order` warning. For a version published before the upgrade, only
`GET …/packages/{packageName}` shows it. Write `s = (js ->> 'k')` ([below](#1-package-authors-models)).

A Parquet file's times in nanoseconds, and some functions in hand-written SQL, change with no warning too:
see the list below.

Package authors:

- DuckDB 2.0.1 runs hand-written DuckDB SQL differently: untyped `NULL`, unnamed row values, and a Catalog Error
  inside a transaction.
- Hand-written DuckDB SQL such as `s = js ->> 'k'` or `a == b IN (c)`, with no brackets, is read in another
  order and can give another answer, with a warning and no error. Write the brackets.
- `SELECT * ~ 'x'` and `* SIMILAR TO 'x'` in hand-written DuckDB SQL pick only the columns whose whole name
  matches. A model that uses a missing column does not load. Write `COLUMNS('x')`.
- On a MotherDuck connection, `~` and `!~` in hand-written SQL can be refused, and a division by zero or a
  lambda `x -> x + 1` can fail, if MotherDuck refuses the settings that keep them as they were.
- DuckDB 2.0.1 gives another name to some expressions with no alias, such as `trim(name)` or
  `cast(d as date)`. A version published before the upgrade can refuse that source, a model that uses the old
  name does not load, and a client can find a column renamed. Add an alias before the upgrade.
- A DuckDB source with a column that DuckDB 2.0.1 reads as another type, such as `x'00'`, `row(1, 2)`, a
  42-digit integer literal or a JSON file's time with a zone, is refused in a version published before the
  upgrade. Check filters and access rules over such a time before you publish again, or before you upgrade if
  `refuseOnDrift` is off or you use watch mode.
- A nanosecond UTC timestamp or time in a Parquet file keeps its digits past the microsecond. Its source
  still answers, but a filter or an access rule over such a column can let more rows through.
- In hand-written DuckDB SQL, `levenshtein()`, `damerau_levenshtein()`, `editdist3()`, `jaccard()`,
  `epoch_ms()`, `string_split()`, `list_zip()` and some others can give another answer.
- Raw SQL on a DuckDB, DuckLake or MotherDuck connection can no longer call an attached database's own
  functions, such as `bigquery_query`. 0.29.6 refuses them too.
- `enable_peg_parser` and `disable_peg_parser` do not exist in DuckDB 2.0.1. 0.29.6 refuses them too.
- Raw SQL on a DuckDB, DuckLake or MotherDuck connection can no longer call a function whose name starts
  with `s3_`, `s3tables_`, `aws_`, `__aws__` or `cloudformation_`, your own macros included, or hold
  [some new DuckDB function names](#duckdb-function-names-raw-sql-may-not-use).
- From 0.30.1, an `#(extract)` whose build does not match its live query is refused alone, and queries on it
  answer 409.
- A `#(materialize)` source whose target schema does not exist, or whose BigQuery datasets are in two
  locations, is no longer refused at each load: the publish warns, and the build fails.
- A stored source with a parameter that has a default answers from its table only at that default. A query with
  another argument is answered live, or 409 with `freshness.fallback="refuse"` where it reads a table that has
  to be built again. An `#(extract)` that reads such a source with another argument is refused alone, and
  queries on it answer 409.

API clients and hosts:

- Environment and package lists, and MCP `list_packages`, return one short entry for each package, and
  list a package that does not compile.
- MCP `get_context`'s package listing no longer says which package is stale or loading.
- `GET …/connections/{connectionName}/queryData` under `/api/v0/projects/…` is removed.
- `Given.description` is the given's `#(doc)` text.
- A connection's `resource` is read-only, and one you send is not stored.
- A missing target schema or a second BigQuery location is reported by the publish's warnings and the
  run, not under `buildPlan.refusedSources`, and an extract that reads the source answers 409 with a
  different finding.
- A published version answers before its tables are checked for drift.
- In a run's `targets`, `updatedAt` also moves every 30 seconds while a table is being built.
- A build over a DuckDB input that 2.0.1 reads as another type, in a version published before the upgrade,
  fails with the code `source_refused`.
- From 0.30.2, a build with `buildInstructions` fails when it reads one of two stored sources with the same
  SQL and the `referenceManifest` names only the other one's table.
- The package warning for a build plan that could not be derived has the severity `error`, not `warn`.
- A published version's DuckDB `.sql()` that DuckDB refuses answers 409 `SOURCE_REFUSED` with
  `load-sql-refused`, not 400.
- SQL that the server has no memory left to check answers 503 `UNAVAILABLE`, not 400 or 500.

Operators:

- A CI step that runs `--check` now fails on a package whose build plan cannot be made.
- A model file that a published version refused stays refused until the version loads again, even when
  it compiles.
- `publisher_heap_used_bytes` and `publisher_memory_native_bytes` count the package-load workers' heaps
  as JS heap.
- Under Bun, four `v8js_memory_heap_*` series are gone from `/metrics`.
- From 0.30.1, some stored tables that read imported names, or names that two files declare, get a new address
  and are built once more. Until then their sources answer live, or 409 with `freshness.fallback="refuse"`.
- With `refuseOnDrift` off, a published version no longer adopts a changed upstream table.
- Connections and storage destinations are read from `settings` and `secrets`, and a row whose secret is
  missing is refused.
- `SSL_CERT_FILE` also decides which certificates cloud storage is verified against, in place of the
  system bundle.

New warnings are not breaking changes, but a CI step that runs `--check` with `--check-fail-on-warnings`
now fails on the ones this release adds: `description-deprecated`, `markdown-misplaced`,
`annotation-rule-in-text`, `upstream-types-unread`, `duckdb-regex-partial-match`,
`duckdb-star-regex-match`, `duckdb-operator-order`, `duckdb-arrow-lambda`, `duckdb-division-by-zero`, and
`annotation-near-miss` for more words and places. The `duckdb-` ones read a package's own SQL. They do not
cover a `setupSQL`, SQL inside a string such as `query('…')`, or the views and macros stored in a database.

## Coming from 0.27.x

You can upgrade from 0.27.x to 0.30.0 directly. Read this section first, then the
[0.28 guide](../../upgrading-to-0.28.md), the [0.29 guide](../../upgrading-to-0.29.md) and the rest of
this page.

Before you upgrade, let 0.30.0 check your packages. This starts no server and does not touch the data
of a server that runs:

```bash
npx @malloy-publisher/server@0.30.0 --check --config publisher.config.json
```

It finds what is wrong in your models and in each `publisher.json`. It does not try a publish over an
existing version, and it does not read the server's own database.

### What is now refused

0.27.4 accepts each of these. 0.30.0 refuses it: the package does not load, the publish is refused, or
the server does not start. One refused line stops its whole package, also in a version that is already
published. Because a published version cannot change, publish a corrected version. You can correct your
models on 0.27.4, before you upgrade.

"Since" is the first release that refuses it.

| Situation | 0.27.4 | Code | Since | What to do | Details |
| --------- | ------ | ---- | ----- | ---------- | ------- |
| `#@ persist` on a source, or with no keys on a view or a named query | loads, warns | `persist-retired` | 0.28.0 | write the `#(materialize)` line that the message gives | [0.28](../../upgrading-to-0.28.md#1-package-authors-models) |
| `storage=` on `#(materialize)`, `#@ persist` or `#(rollup)` | loads, warns | `storage-retired` | 0.28.0 | on a source, write the `#(extract)` line that the message gives; on a `#(rollup)`, remove `storage=` | [0.28](../../upgrading-to-0.28.md#1-package-authors-models) |
| `freshness.fallback="stale_ok"` in a model | loads as `refuse`, warns | `materialize-invalid` or `rollup-invalid` | 0.28.0 | write `freshness.fallback="refuse"`, or remove the key to answer live | [0.28](../../upgrading-to-0.28.md#1-package-authors-models) |
| `"fallback": "stale_ok"` under `materialization.freshness` in `publisher.json` | loads as `refuse`, warns | no code; the message names `stale_ok` | 0.28.0 | write `"refuse"`, or remove the key | [0.28](../../upgrading-to-0.28.md#1-package-authors-models) |
| `freshness.` keys on a source or a rollup that is served from another source's table | loads, warns | `freshness-key-on-follower` | 0.28.0 | move the keys to the source that is stored | [0.28](../../upgrading-to-0.28.md#1-package-authors-models) |
| Two stored sources that share one table and set different `freshness.` keys | loads, warns | `freshness-shared-table-mismatch` | 0.28.0 | set the same keys on both | [0.28](../../upgrading-to-0.28.md#1-package-authors-models) |
| A stored source with a `freshness.window` that extends another stored source, when that base has a longer window or none | loads, warns | `freshness-reader-fresher-than-input` | 0.28.0 | give the base (the source it extends) a window that is not longer, or remove the window of the other source | [0.28](../../upgrading-to-0.28.md#1-package-authors-models) |
| `freshness.max` shorter than the `freshness.window` that `publisher.json` sets | loads, warns | `freshness-max-below-window` | 0.28.0 | make `freshness.max` at least as long as the window | [0.28](../../upgrading-to-0.28.md#1-package-authors-models) |
| `freshness.max` shorter than the time between two runs of `materialization.schedule` | loads, warns | `freshness-max-below-schedule-gap` | 0.28.0 | raise `freshness.max`, or run the schedule more often | [0.28](../../upgrading-to-0.28.md#1-package-authors-models) |
| `freshness.window` on an `#(index)` in a package that has a `materialization.schedule` | loads, warns | `freshness-schedule-with-window` | 0.28.0 | keep the schedule or the window, not both | [0.28](../../upgrading-to-0.28.md#1-package-authors-models) |
| A version that is already published, whose `publisher.json` has a `materialization.schedule` and where `publisher.json` or a stored table has a `freshness.window` | loads, warns; a new publish is refused | `freshness-schedule-with-window` | 0.28.0 | publish a new version with the schedule or the window, not both | [0.28](../../upgrading-to-0.28.md#1-package-authors-models) |
| `freshness.fallback` on an `#(index)` | loads, warns | `freshness-fallback-not-allowed` | 0.28.0 | remove the key | [0.28](../../upgrading-to-0.28.md#1-package-authors-models) |
| `refresh=` on an `#(index)`, or a key other than `window` and `fallback` under `materialization.freshness` in `publisher.json` | loads, warns | `freshness-key-unknown` (`materialization-key-unknown` for `max`) | 0.28.0 | remove the key; set `freshness.max` on each table that needs it | [0.28](../../upgrading-to-0.28.md#1-package-authors-models) |
| An unknown key under `materialization` in `publisher.json` | loads, warns | `materialization-key-unknown` | 0.28.0 | remove the key | [0.28](../../upgrading-to-0.28.md#1-package-authors-models) |
| Two stored objects with the same SQL, written in different text, under one `name=` | loads; both use one table | `materialization-table-collision` | 0.28.0 | give each its own `name=` | [0.28](../../upgrading-to-0.28.md#1-package-authors-models) |
| A publish of a version that is already published, when a file differs but the content hash matches | accepted | `VERSION_CONFLICT` (409) | 0.28.0 | raise the `version` in `publisher.json` | [0.28](../../upgrading-to-0.28.md#2-api-clients-and-hosts) |
| A version whose files are fetched again, when a file differs but the content hash matches | loads | `hash_mismatch`, stored with the version | 0.28.0 | publish the version again from its original files | [0.28](../../upgrading-to-0.28.md#2-api-clients-and-hosts) |
| A publish whose files change while its links are copied | accepted | `PACKAGE_TREE_CHANGED` (409) | 0.28.0 | publish again when the files no longer change | [0.28](../../upgrading-to-0.28.md#2-api-clients-and-hosts) |
| A publish whose symbolic links copy more than 100,000 entries or 8 GiB | accepted | no code (413) | 0.28.0 | put the files in the package in place of links to directories | [0.28](../../upgrading-to-0.28.md#2-api-clients-and-hosts) |
| An install from a location over a package that watch mode serves | replaces the link to the source | no code (400) | 0.28.0 | edit the source, or start without `--watch-env` | [0.28](../../upgrading-to-0.28.md#3-operators) |
| A package that only watch mode ever served, with no `version` in `publisher.json`, on a start without `--watch-env` | loads through its link | no code; the message says there is no `"version"` | 0.28.0 | add a `version` | [0.28](../../upgrading-to-0.28.md#3-operators) |
| `#(authorize)` or `#(access_filter)` inside a query, or before a `run:` | loads, and the gate does nothing | `authorize-invalid` or `access-filter-invalid` | 0.28.3 | put the gate on the source | [annotations](../../annotation-reference.md) |
| A duration longer than 24855 days in a model | loads | `materialize-invalid`, `rollup-invalid`, `index-invalid` or `extract-invalid` | 0.28.3 | write `24855d` or less | [freshness](../../freshness.md#21-the-keys-and-a-tables-states) |
| A duration longer than 24855 days in `publisher.json` | loads | no code; the message gives the limit | 0.28.3 | write `24855d` or less | [freshness](../../freshness.md#21-the-keys-and-a-tables-states) |
| `#(classification)` with no class, or a class without quotes | loads, warns; the field has no class | `classification-unparseable` | 0.29.0 | write `#(classification) "class"` | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| Two `#(classification)` notes on one field | loads, warns | `classification-multi-declaration` | 0.29.0 | keep one note; it can hold a list | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| Text after `#(secure)`, such as `#(secure) false` | loads; the given is secure | `secure-bad-value` | 0.29.0 | write `#(secure)` alone, or remove the line | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| `#(dbmeta)` with no `description=`, or with one that is not text | loads | `dbmeta-bad-value` | 0.29.0 | write `description="…"` | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| `#(column) compare=@env.X` | loads; exact compare is off | `column-invalid` | 0.29.0 | write the value itself | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| Two `#(materialize)` notes on one object, or one key twice in a note | loads; the last one is used | `materialize-multi-declaration` | 0.29.0 | write one note with each key once | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| `#(materialize) name=` that is a number, is empty, or has more than three parts | loads | `materialize-invalid` (`materialize-view-invalid` on a view, `materialize-query-invalid` on a named query) | 0.29.0 | write a quoted name of one to three parts | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| Two `#(rollup)` lines with the same grain and name on one measure | loads | `rollup-multi-declaration` | 0.29.0 | keep one line | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| A dimension twice in one `grain=` | loads | `rollup-invalid` | 0.29.0 | write each dimension once | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| `#(materialize)`, `#(rollup)`, `#(classification)` or `#(index)` inside a query, or before a `run:` | loads, and the note does nothing | `materialize-invalid`, `rollup-invalid`, `classification-invalid` or `index-invalid` | 0.29.0 | put the note on the object it describes, or remove it | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| `#(doc)` before a `run:` | loads | `doc-invalid` | 0.29.0 | remove it, or name the query and document that | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| A second note on the same line, such as `#(materialize) name="t" #(doc) "x"` | loads; the second note is ignored | `materialize-bad-value`, `rollup-bad-value`, `column-bad-value`, `dbmeta-bad-value` or `extract-bad-value` | 0.29.0 | write each note on its own line | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| An unknown key on a `#@` line | loads | `persist-unknown-key` | 0.29.0 | remove the key | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| `#@ materialize`, `#@ rollup` or `#@ extract` | loads, and the line does nothing | `materialization-near-miss` | 0.29.0 | write `#(materialize)`, `#(rollup)` or `#(extract)` | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| On a given, a `control=` other than `"select"` and `"multiselect"`, or a `range_min=` or `range_max=` that is not a number | loads; the value is ignored | `given-control-bad-value` | 0.29.0 | correct the value | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| `# drill`, `## artifact`, `## givens` or a given's control tag in a place where nothing reads it | loads, and the tag does nothing | `drill-misplaced`, `artifact-misplaced`, `givens-misplaced` or `given-control-misplaced` | 0.29.0 | move the tag, or remove it | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| An unknown key on `#(filter)` | loads, warns | `filter-unknown-key` | 0.29.0 | remove the key | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| `#(filter)` with a bad value, or in a place where nothing reads it | loads, warns | `filter-invalid` | 0.29.0 | correct the value, or put the note on the source | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| Two environments in `publisher.config.json` whose names differ only in letter case | starts, warns | `PUBLISHER_INIT_FAILED`: the server does not start | 0.29.0 | rename or remove one | [0.29](../../upgrading-to-0.29.md#3-operators) |
| A published version with a `.sql()` source that cannot be read, or whose SQL is wrong, and no complete input contract | only that file is refused | no single code; the load fails (424 for a publish with `strict=false`) | 0.29.2 | fix the connection, or publish a corrected version | [inputs](../../inputs.md#5-serving-and-refusal) |
| Raw SQL (`sql_number("…")` and the like) in a query, a given's default or a notebook cell, on a DuckDB or DuckLake connection, that would be refused in a dimension | loads | no code; the message names the file and the expression | 0.29.4 | change the expression that the message names | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| Raw SQL that ends in a `--` comment with no line break after it, or that is not an expression on its own, such as `"distinct n"`, on a DuckDB or DuckLake connection | loads | no code; the message quotes the expression | 0.29.4 | remove the comment or add a line break; write a whole expression | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| A given whose default is another database's SQL, in a file that reads a DuckDB source, itself or through an import | loads | no code; the message names the given | 0.29.4 | move the given to a file that reads no DuckDB source | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| A cast to a native type that is not one type name, such as `x::'integer, 1'`; on BigQuery, also a cast to a record type whose field names need quotes | loads | `invalid-sql-native-type` | 0.29.4 | write one type name; rename the field in the cast | [0.29](../../upgrading-to-0.29.md#1-package-authors-models) |
| Raw SQL on a DuckDB, DuckLake or MotherDuck connection that calls an attached database's own functions, such as `bigquery_query`, or `json_serialize_plan` or `try_bind` | loads | `invalid-sql-source` in `.sql()`, no code in a raw SQL expression; the message names the file and the function | 0.29.6 | query the attached database's tables | [row below](#1-package-authors-models) |
| `enable_peg_parser` or `disable_peg_parser` in SQL on a DuckDB connection | loads | `invalid-sql-source` | 0.29.6 | remove the call | [row below](#1-package-authors-models) |
| Raw SQL on a DuckDB, DuckLake or MotherDuck connection that calls a function whose name starts with `s3_`, `s3tables_`, `aws_`, `__aws__` or `cloudformation_`, a macro of your own included, or that holds a new DuckDB function name | loads | `invalid-sql-source` in `.sql()`, no code in a raw SQL expression; the message names the file and the function | 0.30.0 | give your macro or column another name | [which names](#duckdb-function-names-raw-sql-may-not-use) |
| An expression with no alias in DuckDB `.sql()`, such as `trim(name)`, whose name DuckDB 2.0.1 changes | loads | `field-not-found` in a model that uses the old name. A version that is already published answers 409 `SOURCE_REFUSED` with `load-type-field-missing`, for that source | 0.30.0 | add an alias, and publish a new version | [which ones](#unaliased-duckdb-expressions-that-change-name) |
| DuckDB SQL that picks columns by a pattern, such as `* ~ 'x'` or `* SIMILAR TO 'x'`, in a model that uses a column whose name matches only in part | loads | `field-not-found`; the message says to write `COLUMNS('x')`. A version that is already published answers 409 `SOURCE_REFUSED` with `load-type-field-missing`, for that source | 0.30.0 | write `COLUMNS('x')` and publish a new version | [row below](#1-package-authors-models) |
| A version that is already published, with a DuckDB column that DuckDB 2.0.1 reads as another type, such as `x'00'`, `row(1, 2)` or a 42-digit integer literal in `duckdb.sql()`, or a JSON file's time with a zone | answers | 409 `SOURCE_REFUSED` with `load-type-field-mismatch`, for that source only | 0.30.0 | write the type you want, check the filters over a JSON file's times, and publish a new version | [which ones](#duckdb-columns-that-change-type) |
| An `#(extract)` whose build does not match its live query | answers | the package loads with an `extract-refused` warning; queries on that extract answer 409 `SOURCE_REFUSED` with `extract-invalid` or `extract-caller-dependent` | 0.30.1 | make the change its warning names, publish a new version and build it | [what to do](#an-extract-that-does-not-match-its-live-query) |
| An environment with a stored connection or storage destination whose secret is missing | loads | no code; `loadErrors` names the row | 0.30.0 | send the environment again with the secret | [row below](#3-operators) |
| An `#(extract)` that reads a stored source with an argument other than its default, such as `sales(region is 'EU')` | answers, with the default's rows or none | the package loads with an `extract-refused` warning; queries on that extract answer 409 `SOURCE_REFUSED` with `extract-upstream-refused` | 0.30.0 | write the extract over what the stored source is built from, with a `where:` | [what to know](#a-stored-source-read-with-another-argument) |

### What loads but answers differently

Stored tables:

- Every stored table gets a new address and is built once more. Until then its source answers live, or
  409 `load-table-unbuilt` with `freshness.fallback="refuse"`. Build those sources first
  ([0.28](../../upgrading-to-0.28.md#3-operators)).
- A stored source that reads another stored source is now built from that source's table, so its rows
  are as old as that table ([0.28](../../upgrading-to-0.28.md#1-package-authors-models)).
- A stored source whose address cannot be computed is not stored: `address_unresolved`. It answers
  live, or 409 ([0.28](../../upgrading-to-0.28.md#1-package-authors-models)).
- A day, week or month that a stored table cut in one time zone is no longer cut again in another: such
  a query is answered live. A stored table built on another one no longer holds days cut in the wrong
  time zone; it is built once more ([0.29](../../upgrading-to-0.29.md#1-package-authors-models), 0.29.3).
- A stored source with a parameter default is read from its table only at that default. A query with
  another argument is answered live, and a stored table built on such a read is built once more. An
  `#(extract)` that reads one with another argument is refused
  ([what to know](#a-stored-source-read-with-another-argument)).
- A published version answers before its tables are checked for drift ([below](#2-api-clients-and-hosts)).
- A `#(materialize)` source whose target schema does not exist is reported by the publish and by the
  build, not at each load ([below](#1-package-authors-models)).

Models and packages:

- DuckDB is now 2.0.1. Three things in it stay as they were, and a later release changes them: division
  by zero gives null, a lambda written `x -> x + 1` works, and `~` in hand-written SQL matches the whole
  text. Write `nullif(d, 0)`, `lambda x: x + 1` and `regexp_full_match(text, pattern)` now
  ([below](#1-package-authors-models)).
- With no brackets, `s = js ->> 'k'` and `a == b IN (c)` in hand-written DuckDB SQL are read in another
  order, so a filter can keep other rows. Write the brackets ([below](#1-package-authors-models)).
- `SELECT * ~ 'x'` and `* SIMILAR TO 'x'` in hand-written DuckDB SQL can return fewer columns: only those
  whose whole name matches. Write `COLUMNS('x')` ([below](#1-package-authors-models)).
- `round(x, n)` of a floating-point number on DuckDB rounds the number as it is stored: 4.55 to one place is
  4.5, not 4.6. `substr(s, -5, 3)` of a text shorter than five characters can be shorter than before, or
  empty. Check filters and access rules over such values ([below](#1-package-authors-models)).
- A time with a zone on DuckDB, cast to text and compared with a text that is not a full time, such as
  `tz::string > '2024-03'`, now matches rows, where it matched none. Check filters and access rules that
  do this ([below](#1-package-authors-models)).
- A null looked up in an empty list on DuckDB gives false, not null, so a filter with `a NOT IN l` in SQL can keep
  more rows. Malloy's own `not in` does not change ([below](#1-package-authors-models)).
- Some functions in hand-written DuckDB SQL, such as `levenshtein()` and `epoch_ms()`, can give another
  answer ([below](#1-package-authors-models)).
- `sqrt()` of a negative number and `ln(0)` on DuckDB no longer fail: they are null in the JSON result,
  but `is null` is false for them ([below](#1-package-authors-models)).
- DuckDB 2.0.1 names some expressions with no alias, such as `trim(name)`, another way. A version already
  published that has one in `duckdb.sql()` can load with that source refused: 409 `SOURCE_REFUSED`. Add an
  alias and publish a new version. A client that reads such a column by name finds it renamed
  ([below](#1-package-authors-models)).
- A column that is an untyped `NULL` has its own `NULL` type in a raw query's result, not `INTEGER`. A
  model and a stored table keep `INTEGER` ([below](#1-package-authors-models)).
- DuckDB 2.0.1 reads a few columns as another type, such as `x'00'`, `row(1, 2)`, a 42-digit integer
  literal and a JSON file's time with a zone. A version already published that has one loads with that
  source refused: 409 `SOURCE_REFUSED`. Write the type you want and publish a new version
  ([which ones](#duckdb-columns-that-change-type)), after you check the filters and access rules over such
  a time ([how](#filters-over-a-json-files-times-with-a-zone)).
- The first query after the upgrade of a source over a JSON or a CSV file, or over any DuckDB, MotherDuck or
  DuckLake table or view, in a version already published, can wait up to 5 seconds, until the server has
  checked the version's inputs. If the check is not done by then, it
  answers 409 `SOURCE_REFUSED` with `load-check-incomplete` and `retry: same_target`: send it again
  ([below](#1-package-authors-models)).
- A nanosecond UTC timestamp or time in a Parquet file keeps its digits past the microsecond. Where a file
  has them, `t > …`, `t != …` and a comparison as text can let more rows through a filter or an access
  rule, and `count(t)` and `t = …` can answer something else ([below](#1-package-authors-models)).
- A minus directly before an argument in raw SQL in a query, such as `sql_number("${a}-${b}")`, gives the
  warning `raw-sql-minus-before-argument`. On a `managed` DuckLake connection the package does not load.
  Put a space after the minus ([0.29](../../upgrading-to-0.29.md#1-package-authors-models), 0.29.4).
- A symbolic link in a published package becomes a copy of its file. A link that leaves the package is
  removed, with a `package-link-dropped` warning ([0.28](../../upgrading-to-0.28.md#1-package-authors-models)).

API and hosts:

- A build instruction for a stored table must have `generation`, or it answers 400
  `BUILD_INSTRUCTIONS_INVALID`. An extract's instruction with only `extract.generation`, and a
  `destination` on a stored table's instruction, answer the same ([0.28](../../upgrading-to-0.28.md#2-api-clients-and-hosts)).
- `sourceEntityId` and the access record's `tableId` change once for every stored table
  ([0.28](../../upgrading-to-0.28.md#2-api-clients-and-hosts)).
- `origin` and `kind` say `materialize` where they said `persist` ([0.28](../../upgrading-to-0.28.md#2-api-clients-and-hosts)).
- A `PATCH` of a package that brings in one of the `freshness-` errors above answers 400
  ([0.28](../../upgrading-to-0.28.md#2-api-clients-and-hosts)).
- Creating an environment whose name differs from another only in letter case answers 409
  `ENVIRONMENT_NAME_CASE_CONFLICT`, not 400 ([0.29](../../upgrading-to-0.29.md#2-api-clients-and-hosts)).
- Snowflake SQL that does not compile answers 400, not 502, on the connection routes
  ([0.29](../../upgrading-to-0.29.md#2-api-clients-and-hosts)).
- Lists of environments and packages have one short entry for each package, and
  `GET …/connections/{connectionName}/queryData` is removed ([below](#2-api-clients-and-hosts)).
- Every MCP `execute_query` answer also has `_columns`, which says what each column is. It counts toward
  the size limit of a result, so a large answer can have fewer rows ([below](#2-api-clients-and-hosts)).
- `Given.description` is the given's `#(doc)` text, and a connection's `resource` is read-only
  ([below](#2-api-clients-and-hosts)).

Operators:

- Database spans no longer carry the SQL text, unless you turn on `tracing.sqlStatementsEnabled`
  ([0.29](../../upgrading-to-0.29.md#3-operators)).
- A standalone build that a restart interrupted starts again by itself ([0.28](../../upgrading-to-0.28.md#3-operators)).
- Some metrics and log codes are gone or count differently ([0.28](../../upgrading-to-0.28.md#3-operators), [below](#3-operators)).

### Rolling back to 0.27.x

The supported rollback from 0.30.0 is to 0.29.x ([Rolling back](#rolling-back)). A rollback to 0.27.4
was tested on a standalone server. **If your host names tables and sends manifests, keep the tables and
the manifests that 0.27.x built until you are sure that you will not roll back.** A standalone server
builds the new table under the same name, in place of the old one.

- **The server starts.** 0.27.4 opens the `publisher.db` that 0.30.0 wrote, loads the packages and
  answers queries.
- **0.27.4 does not use the tables and rollups that 0.30.0 built.** 0.28.0 changed the address of every
  stored table, and 0.27.4 looks for the old address. Until you build them again on 0.27.4, their
  sources answer live, which can be slower and cost more.
- **A source with `freshness.fallback="refuse"` does not answer live.** It answers 409
  `SOURCE_REFUSED` until its table is built again. Build these sources first.
- **A host that sends manifests** can send the ones it held for 0.27.4 again. Their stored tables answer
  at once, if the old tables still exist. A manifest that 0.30.0 built does not help: its sources
  answer live, or 409 as above.
- **Incremental tables are built in full again** at their first build ([0.28](../../upgrading-to-0.28.md#3-operators)).
- **Extracts in a DuckLake catalog that 0.27.4 created are still served,** also after 0.30.0 built them
  again.
- **A DuckLake catalog that 0.30.0 creates has format 1.0 by default,** which 0.27.x reads. 0.27.x cannot
  attach a catalog of format 1.1, and every package that reads it fails to load. 0.30.0 creates one only
  if you set `ducklake.newCatalogFormat` to `1.1`, or with an `ATTACH` in SQL of your own that does not
  pass `DUCKLAKE_VERSION '1.0'`. Do neither until you are sure that you will not roll back.
- **A DuckLake catalog that SQL of your own keeps in a DuckDB file** cannot be opened by 0.27.x once 0.30.0 has rewritten the file.
  Restore it from a copy made before the upgrade ([Check before you upgrade](#4-check-before-you-upgrade)).
- **Remove new settings first.** 0.27.4 does not start when `publisher.config.json` has a key, or the
  command line has a flag, that it does not know. It ignores a new environment variable. The new
  settings are `auth`, `ducklake.newCatalogFormat`, `tracing.sqlStatementsEnabled`, `store.secretsKey`,
  `store.secretsKeyPrevious`, `materialization.resumeOnBoot`, `materialization.runTimeoutSeconds` and
  `materialization.schedulerMaxRuns`.
- **0.27.4 does not check bearer tokens.** If you set `auth.bearerTokens`, make sure that your gateway
  is the only way to reach the ports before you roll back.
- **0.27.4 sends SQL text to your trace collector again,** if you export traces: it is on the spans of the `pg`, `mysql2` and
  `tedious` database clients. No setting stops that. To keep the text out, set
  `OTEL_NODE_DISABLED_INSTRUMENTATIONS=pg,mysql2,tedious` before you roll back, which removes those
  spans ([0.29](../../upgrading-to-0.29.md#rolling-back)).

## 1. Package authors (models)

| Situation | 0.29.x | 0.30.0 | What to do |
| --------- | ------ | ------ | ---------- |
<!-- entries: authors -->

## 2. API clients and hosts

| Situation | 0.29.x | 0.30.0 | What to do |
| --------- | ------ | ------ | ---------- |
<!-- entries: clients -->

## 3. Operators

| Situation | 0.29.x | 0.30.0 | What to do |
| --------- | ------ | ------ | ---------- |
<!-- entries: operators -->

### Rolling back

Roll back to the newest 0.29.x, with the exceptions below.
[The 0.30.0 plan](../../plans/0.30.0-plan.md#9-risks-and-rollback) says why for each change.

<!-- rollback -->

## 4. Check before you upgrade

Search first for [the five changes at the top of this page](#breaking-changes-at-a-glance). Then, if a DuckDB source
reads a JSON or a Parquet file with times in it, check these two. `--check` finds neither.

- **JSON times with a zone, such as `2024-01-02T03:04:05Z`, stop answering until you publish again.** In a
  version that is already published, each source over such a file, and each source that joins or extends
  it, answers 409 `SOURCE_REFUSED`. Check the filters and access rules over such a time before you publish
  the new version: one written for 0.29.x can let more rows through
  ([how](#filters-over-a-json-files-times-with-a-zone)). To have no refusal, publish a version that reads
  the file with [this `.sql()`](#filters-over-a-json-files-times-with-a-zone) before you upgrade.

  Check them before you upgrade if one of these is true, because the source then keeps answering, or
  answers for a moment before it is refused:
  - `refuseOnDrift` is off, or the package is served in watch mode. Nothing is refused there.
  - SQL of your own compares the time inside itself and does not return it
    ([an example](#sql-that-filters-inside-itself)), or a macro reads the file
    ([which macros](#duckdb-tables-and-views-read-by-name)).
  - The version has no stored input contract, such as one published before 0.25.0 and not loaded on 0.25 to
    0.29. Nothing is refused there either.
- **Parquet times in nanoseconds keep answering, and can answer something else.** A UTC timestamp or a time
  now keeps its digits past the microsecond. Where a file has such digits, a filter or an access rule over
  that column can let more rows through, with no error and no warning. Check each one that compares such a
  column before you upgrade ([row above](#1-package-authors-models)). One exception: a time without a date,
  read through a view or a table of a connection, answers 409 until you publish again.

Then read the rows above that apply to you, and check:

<!-- checks -->

## 5. Known problems

These problems are in earlier releases too. We have not checked earlier releases for the fourth, the ninth, the
tenth and the eleventh, and checked the seventh, the eighth and the twelfth only by reading the code.

- **A power loss can cut short the files of packages created with an environment.** If the machine loses power
  within seconds of `POST /environments`, or of a reload of such a package from its location, a CSV can come
  back with fewer rows, with no error. Published versions are safe. After a power loss, reload the package
  from its location. ([#3203](https://github.com/malloydata/publisher/issues/3203))
- **An incremental table can hold values from before and after a column's type change.** This happens when a
  `.sql()` source on BigQuery or Snowflake changes a column to a type that Malloy reads the same way, such as
  `FLOAT64` to `NUMERIC`. Rebuild the table once with `--reseed` after such a change.
  ([#3204](https://github.com/malloydata/publisher/issues/3204))
- **Deleting a package can drop a table it never built,** if one of its sources has a `name=` that a table of
  your own already had. Check each `name=` before you delete a package.
  ([#3205](https://github.com/malloydata/publisher/issues/3205))
- **A stored table whose column is altered outside Publisher keeps answering** until the version loads again,
  also after a new manifest is bound. Reload the version, then build the table again.
  ([#3208](https://github.com/malloydata/publisher/issues/3208))
- **In 0.30.0, a build can read a table that changed since the version was published.** Live queries on that source
  are refused, but a build still reads the changed table, and the new stored table then answers. Results can be
  wrong when a column's meaning changed, such as a date that became a timestamp. From 0.30.1 such a build fails and
  the table built before stays. On 0.30.0, publish a new version before the next build. For a table
  that no catalog lists, such as a BigQuery wildcard, that is not enough: see #3267 below.
  ([#3217](https://github.com/malloydata/publisher/issues/3217))
- **An `#(extract)` can keep a copy with the wrong rows until it is built again.** This can happen when an earlier
  release built the copy, and the extract reads two stored tables together, as in a join: a stored source, and a stored
  query or source that reads that one, directly or through others, with an argument other than its default, such as
  `eu is sales(region is 'EU') -> { … }` joined with `sales`. An extract that copies such an extract, directly or
  through others, is affected too. The copy can hold the rows for the default argument. One run of the whole package on
  0.30.0 or later, in which no source and no extract failed, ends it. A run of selected sources corrects only the
  extracts it builds, so an extract that copies another has to be built too, after that one. A build on an earlier
  release can make the wrong rows again. We found this by reading the code and have not seen it on a running server.
  ([#3240](https://github.com/malloydata/publisher/issues/3240)) 0.30.0 fixed the same fault for stored tables
  ([what to know](#a-stored-source-read-with-another-argument),
  [#3195](https://github.com/malloydata/publisher/issues/3195)).
- **In 0.30.0, an `#(extract)` can store wrong rows after a column its query reads changes type.** The next build can
  succeed with nothing reported. For example, an extract keeps rows `where: qty > min_qty`, and both columns change
  from number to text: the filter then compares text, so 10 > 9 is false. From 0.30.1 such a build stops, and readers
  keep the last good copy. A version published before 0.30.1 is not checked until you publish it again.
  If a column has changed type, publish a version whose extract casts it in the SQL text of a `.sql()` source, such as
  `CAST(qty AS integer) AS qty`, and build it. This works before the change and after it, also where a build has
  already stored wrong rows. From 0.30.1 a Malloy cast (`qty::number`) works too; on 0.30.0 it does not help, and
  neither does publishing the same text again or exposing the origin table as a source. If you cannot publish at once
  on 0.30.0, stop that extract's builds before the change: its copy keeps answering the right rows.
  ([#3241](https://github.com/malloydata/publisher/issues/3241))
- **A `.sql()` source can answer other rows after a column that only its SQL text reads changes type.** Publisher
  watches only the columns that the SQL returns, so nothing is reported. For example, in
  `SELECT id FROM t WHERE qty > min_qty`, both columns change from integer to text: the comparison is then made on
  text, so 10 > 9 is false. Publish a version that casts the columns the text compares or joins on, in the text itself
  (`WHERE CAST(qty AS integer) > CAST(min_qty AS integer)`). If the SQL returns those columns instead, the next check
  of the inputs (a reload, a publish, or the regular check where it is on) refuses the source with 409
  `SOURCE_REFUSED`. That stops the wrong rows; only a new version with the cast repairs the source.
  This stays a limit: Publisher cannot tell how a SQL text uses its tables, so it will not watch them.
  ([#3243](https://github.com/malloydata/publisher/issues/3243))
- **A `.sql()` source can answer other numbers after a returned column changes from decimal to double.** The check
  compares the column's Malloy type, not its database type, so nothing is reported. For example, a `numeric(18,2)`
  column holds 0.10 and 0.20: as `double precision` its sum goes from 0.3 to 0.30000000000000004, and
  `total = 0.3` turns false. Read the table with `conn.table()` where you can: it is then refused with a 409. Casting
  the column to its decimal type in the SQL text should work too, but we have not run that.
  ([#3244](https://github.com/malloydata/publisher/issues/3244))
- **A stored table over a table that no catalog lists is kept after a column's type changes.** A BigQuery wildcard
  such as `events_*` is one. Nothing is reported. A new version can answer a computed column or a total from the old
  table, and an incremental table can mix rows made from the old type and the new one. For example, `qty > min_qty`
  changes from number to text: a new row with 10 and 9 says false, and the old one still says true. After such a
  change, publish the package again, then rebuild once in full: `--force-refresh` for an ordinary table, `--reseed`
  for an incremental one. To keep comparing numbers, cast the columns in the SQL text of a `.sql()` source, such as
  `CAST(qty AS integer) AS qty`. We ran this on Postgres with its catalog lookup made to find nothing, not on
  BigQuery. ([#3267](https://github.com/malloydata/publisher/issues/3267))
- **A stored source that also uses SQL text can keep its old table after a column's type changes.** This happens
  when it joins a table to a `.sql()` source, or holds a SQL expression such as `sql_number()`, and no other stored
  source in the package reads that table without either. Nothing is reported, and a new version with the same text
  answers from the old table. Publish the package again, then run `malloy-pub materialize --force-refresh` once.
  ([#3275](https://github.com/malloydata/publisher/issues/3275))
- **An `#(extract)` can look newer than its data.** This happens when a standalone run of named sources builds an
  extract over a stored table and does not build that table again. The extract's `dataAsOf` is then the time of the
  run, not the age of the table, and its freshness limit is measured from that time. The rows are those of the stored
  table. Run the whole package instead of naming the extract alone.
  ([#3276](https://github.com/malloydata/publisher/issues/3276))
- **In watch mode, a data file saved alone keeps its old column types.** When a number column becomes text, a query
  answers null for each text that is not a number, with no error. After you change a data file's columns, save a model
  file of the package too, or reload the package with `?reload=true`. Published versions are not affected: their files
  do not change. ([#3293](https://github.com/malloydata/publisher/issues/3293))
- **The check of a `.sql()` source can never finish** in a package with an `#(extract)`, when the storage destination and
  the managed database's connection have different names. `POST …/checks` answers `load-check-incomplete` each time. The
  source answers correctly, but by the code a column that is dropped or changes type is not noticed. Give both the same
  name, or read the table with `conn.table()`. ([#3295](https://github.com/malloydata/publisher/issues/3295))
