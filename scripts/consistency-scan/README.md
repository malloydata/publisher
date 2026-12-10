<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Consistency scan

Publisher 0.19.1 checks annotations more strictly. Some annotations that loaded on 0.19.0 now fail the load. A few others still load but warn, and will fail in a future release. This scan reads a directory of deployed packages and tells you, before you upgrade, which packages will stop loading, which will warn, and which are clean, with the code and the file and line of each finding.

It reads `.malloy` and `.malloynb` text, `publisher.json`, and other `.json` files (as build manifests), and parses models with Malloy's parser. It never compiles a model, connects to a database, reads data, reads credentials or uses the network. A real package load on 0.19.1 is the authority. The scan tells you which packages to look at.

## Running it

You need [Bun](https://bun.sh/) and a checkout of Publisher at 0.19.1 or later, with `bun install` run. Every scanner imports the server's own rules from that checkout, so the scan and the server agree.

```bash
scripts/consistency-scan/run.sh <publisher-checkout> <packages-dir> [--json] [--depth N]
```

- `<packages-dir>` holds the packages, laid out as `org/env/package`: the first three directory levels under it name a package. Pass `--depth N` for another layout, such as `--depth 1` for a directory whose subdirectories are packages.
- `--json` prints one JSON document: every package with its verdict and findings, then a summary.
- The exit code is 1 when any package FAILS, 0 when none does, and 2 on a usage error or a scanner that could not run.

For example, from a checkout:

```bash
scripts/consistency-scan/run.sh . examples --depth 1
```

## Verdicts

| Verdict | Meaning                                                                                                                                                                                                                     |
| ------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `FAILS` | At least one finding fails the load on 0.19.1. The package will not be served until it is fixed.                                                                                                                            |
| `WARNS` | Only warnings. The package loads on 0.19.1. `deprecated-persist-keys` and `storage-rewritten` will fail the load in a future release; `reserved` marks a note on a reserved route, which loads and which nothing reads yet. |
| `CLEAN` | Nothing found.                                                                                                                                                                                                              |

Each finding gives its code, `file:line` relative to `<packages-dir>`, and the rewrite where there is one. The report ends with a count of packages per verdict and of findings per code. When two scanners report the same code on the same line, it is listed once.

## The rules

| Scanner                   | Rule                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | Codes                                                                                                                                                                                                                              | PR                                                                                                                     |
| ------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `annotation-placement.ts` | Each note is placed from Malloy's tokens and run through the server's own per-note check (`annotationNearMisses` in `annotation_near_miss.ts`). A note must sit where its route attaches (`#(carries)` on a source or a join, not a dimension) and its tag must parse. A misspelled materialization route or directive fails (`# persist`, `## persist`, `#@persist`, `#(persist)`, `#@ persits`, `#(materialise)`), as does a misspelled gate (`#(authorise)`). Notes on the reserved routes (`#(test)`, `#(dbt)`, `#(ingest)`, `#(contract)`) are listed as warnings. The server's other near-miss warnings (`annotation-near-miss`, `annotation-malformed-route`) leave a package loading and are not listed. | `<route>-invalid`, `<route>-unparseable`, `extract-unparseable`, `column-*`, `materialization-near-miss`, `annotation-gate-near-miss`, `annotation-old-key-form`; warning `reserved`                                               | [#2302](https://github.com/malloydata/publisher/pull/2302)                                                             |
| `index-rule.ts`           | Only `#(index)` is read, on a line of its own, on a dimension, with `refresh=`, `freshness.window=` and `freshness.fallback=`, each with a valid value. `#(index_values)`, other spellings, bare words and retired keys fail.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `index-invalid`, `index-unparseable`, `index-unknown-key`, `index-retired-key`                                                                                                                                                     | [#2312](https://github.com/malloydata/publisher/pull/2312), [#2322](https://github.com/malloydata/publisher/pull/2322) |
| `freshness.ts`            | `freshness.fallback="fail"` is retired, and a fallback other than `live` or `stale_ok`, or a `freshness.window` that is not a whole number and one unit, fails. Checked in annotations, `publisher.json` and build manifests.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `materialize-invalid`, `persist-invalid`, `rollup-invalid` or `index-invalid` by where it is written; `freshness-invalid` (the scan's own label) for `publisher.json` and build manifests, which the server refuses without a code | [#2314](https://github.com/malloydata/publisher/pull/2314)                                                             |
| `old-key-forms.ts`        | Old spellings of keys and values fail with their rewrite: a comma string where a list goes (`merge_key="a,b"`), `queryMetadata`, keys inside `#@ persist { }`, a number written as a string, a duration in word units. A Publisher key on `#@ persist` on a view or a named query is listed as `persist-retired-key`, the code the server fails it with.                                                                                                                                                                                                                                                                                                                                                         | `annotation-old-key-form`, `persist-retired-key`                                                                                                                                                                                   | [#2315](https://github.com/malloydata/publisher/pull/2315)                                                             |
| `persist-keys.ts`         | `#@ persist` with a Publisher key fails on a view or a named query and warns on a source; `storage=` warns (it is rewritten to an extract) except where it fails: on a view or a named query, and wherever it names nothing (`storage=""`). Each `#(rollup)` line is its own declaration, a line that only deletes keys read with the line above it. A `#(materialize)` key the route neither reads nor has retired, written or deleted, fails. A `key=` after a `-key` deleted it, on any route, warns. A bare `#` or `##` tag named for a route Publisher owns (`# doc …`) is `annotation-placement.ts`'s.                                                                                                     | `persist-retired-key`, `materialize-retired-key`, `materialize-unknown-key`, `persist-invalid`, `materialize-invalid`, `rollup-invalid`; warnings `deprecated-persist-keys`, `storage-rewritten`, `annotation-deleted-key-reset`   | [#2318](https://github.com/malloydata/publisher/pull/2318), [#2319](https://github.com/malloydata/publisher/pull/2319) |
| `statement-notes.ts`      | A note before a statement that declares or names two or more fields (`dimension: a is x, b is y`, `public: *`) applies to all of them, and fails. Before a one-field statement it still loads.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | `<route>-invalid`                                                                                                                                                                                                                  | [#2321](https://github.com/malloydata/publisher/pull/2321)                                                             |

**`storage=` warns only where its destination is configured.** `storage-rewritten` assumes the environment has a managed DuckLake connection over the destination `storage=` names. Without one, main fails the load with `extract-destination-unconfigured`. The scan does not read the environment's connections, so check them for every package it lists with `storage-rewritten`.

Every scanner imports the server's rules from the checkout, and every one but `statement-notes.ts` reads notes through `notes.ts`: each note placed from Malloy's parse-step tokens, its route as Malloy's `routeOf` reads it (so `#[x]`, `#<x>` and a block note `#|(x) … |#` are route `x`, and a glued `#(x)y` is on none), and a declaration's notes on one route merged as Malloy merges them, a note before the statement keyword (`#@ persist` above `source:`) with the notes before the name (so `-key` deletes a key written on an earlier line). A finding names the line whose value the merge keeps. A `.malloynb` notebook builds no table, so the load checks only each note there: placement, parse, `#(index)`, each `#(rollup)` note's keys (an unknown key, the retired `namespace=`) and the retired preaggregate spellings. `persist-keys.ts` and `freshness.ts` skip notebooks, `#(index)` freshness aside, and `annotation-placement.ts` runs the per-note check with the notebook's `#(rollup)` key check. A scanner that cannot run exits 2, as the runner does. `run.spec.ts` checks all six against the fixtures, whose findings were each confirmed by loading the package on main.

The scan does not cover compile errors or any other check a load makes. A file that Malloy cannot parse is skipped by the parse-tree scanners and counted at the end of the report; it would fail the load as a compile error anyway.

## Each scanner alone

Every scanner runs on its own, which helps when a finding needs a closer look:

```bash
bun scripts/consistency-scan/annotation-placement.ts <checkout> <dir> [--json]
bun scripts/consistency-scan/statement-notes.ts <checkout> <dir> [--json] [--all]
bun scripts/consistency-scan/old-key-forms.ts <checkout> <dir-or-file>... [--json] [--md]
bun scripts/consistency-scan/index-rule.ts <checkout> <dir-or-file>... [--json]
bun scripts/consistency-scan/freshness.ts <checkout> <dir-or-file>... [--json] [--fail-only]
bun scripts/consistency-scan/persist-keys.ts <checkout> <dir>...
```

`statement-notes.ts --all` also lists the notes before one-field statements, which load. `old-key-forms.ts --md` also scans the fenced code blocks of Markdown files. `freshness.ts --fail-only` reports only `fallback="fail"`.

## Tests

`fixtures/` is a packages directory in the `org/env/package` layout, and `fixtures/expected.txt` is the runner's report on it. `run.spec.ts` checks that report and that the bundled `examples/` are clean; it runs with `bun test ./scripts`. After a rule changes on the server, load the fixture packages on the new build, update the scanner that drifted, and then `expected.txt`.
