<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

0.26.0 is a breaking minor. A published version's input contract, which 0.25.0 captured and only
reported on, is now enforced: a source whose input fails its binding check is refused (409), and the
rest of the version serves. This guide lists every change by who has to act:

1. [Package authors](#1-package-authors-models): what a model now refuses.
2. [API clients and hosts](#2-api-clients-and-hosts): statuses, routes and response fields.
3. [Operators](#3-operators): settings, metrics and what to watch.
4. [Check before you upgrade](#4-check-before-you-upgrade): find what changes first.

Each row cites the pull request that made the change. The release notes on the
[GitHub Release](https://github.com/malloydata/publisher/releases) carry the full note for each.

## What 0.26.0 includes

This guide is filled in as changes merge, so a section with no rows is not yet a statement that
nothing changed there: until the release, the
[Next release](https://github.com/malloydata/publisher/issues/2227) issue's notes are the full list.
Each row cites the pull request that made it. The enforcing half of [inputs](inputs.md) is described
under "inputs PR 2a" until its number is known.

## 1. Package authors (models)

### A drifted input refuses its sources (inputs PR 2a)

A published version compiles against its stored contract, and every load and re-check holds each
table it reads to it ([inputs](inputs.md#5-serving-and-refusal)).

| Change after publish | 0.25.x | 0.26.0 | What to do |
| --- | --- | --- | --- |
| A column a model reads is dropped or retyped | The file that reads it failed to compile on the next load (424), or compiled the new type; reported on `/status` `inputFindings` | The version compiles from its contract; the sources that read the input, and everything that extends, joins or queries them, answer `409 SOURCE_REFUSED` with the finding, and the rest of the version serves | Restore the column (the source answers again on the next check, with no reload), or republish to adopt the change |
| A table a model reads is dropped | As above | `409 SOURCE_REFUSED` with `load-table-missing`, for every source on it | As above |
| A column widens (`INT` to `BIGINT`) | Reported | Still served, with the warning `load-type-field-widened` | Nothing; republish to adopt it |
| The origin of an `#(extract)` cannot be described (its table is dropped) | On 0.25.x the extract's file failed to compile on a restart, taking its other sources with it (F-58) | Only the extract's readers are refused; the file compiles from the version's contract, even a definition that names one of the extract's columns, and its other sources serve | Restore the origin, or republish |
| A query reads none of the changed columns of a refused source (`count()`) | Answered | Refused: refusal is whole-source, never per field | Nothing |

A version published before 0.25.0 has no contract until its first load on a release with contracts
captures one: until then it compiles live, as before.

## 2. API clients and hosts

### HTTP statuses and request shapes

| Request | 0.25.x | 0.26.0 | What to do | PR |
| --- | --- | --- | --- | --- |
| A query that reaches a refused source | Answered, or a compile error (424) | `409`, `reason: SOURCE_REFUSED`, with `finding` (the caller's form, no operator `detail`). Checked after the access boundary and the gates: a caller a gate denies still gets the gate's 403 | Treat it like `EXTRACT_REFUSED`: do not rewrite the query, do not retry on another replica | inputs PR 2a |
| `POST …/packages` with `strict` (default: the `strictPublish` setting, on) | No `strict` | A strict publish whose inputs fail their binding check answers `424`, `reason: INPUTS_REFUSED`, with every finding in `inputFindings`; a warning never refuses | Send `strict=false` to publish anyway with those sources refused | inputs PR 2a |
| `GET …/versions/{v}/inputs` | Not served | One row per input, with `verdict` (`bound` or `refused`) and the check's findings | New | inputs PR 2a |
| `POST …/versions/{v}/checks` with `{"mode": "refused"}` | Not served | Checks the version's inputs again, reading each fresh; a refused input that passes heals with no reload. `mode: gates` answers 400 in this release | A host's sweep, or a standalone cron job, calls it | inputs PR 2a |

### Response fields

| Field | 0.25.x | 0.26.0 | PR |
| --- | --- | --- | --- |
| `/status` `degraded` | Absent | Each loaded version serving with refused sources: the sources a caller may query by name, with their codes; hidden ones counted | inputs PR 2a |
| `/status` `inputFindings` | Reported only | Unchanged shape; an error finding now refuses its input | inputs PR 2a |
| `PackageInput.reason` | `runtime-default` | Also `refused` and `healed` | inputs PR 2a |
| `PackageInput.verdict` | Absent | `bound` or `refused` | inputs PR 2a |
| `LoadFinding.cause` | `model_text`, `origin`, `connection` | Also `contract` | inputs PR 2a |
| `LoadFinding.code` | The 0.25.0 codes | Also `load-contract-unreadable`, `load-check-incomplete`, `load-nothing-servable` | inputs PR 2a |

## 3. Operators

### Input contracts enforced (inputs PR 2a)

- **New setting `refuseOnDrift`** (`PUBLISHER_REFUSE_ON_DRIFT`, `--refuse-on-drift`, default on).
  Off is 0.25.0's observe mode: every load compiles live and the check only reports. It is the
  switch to turn refusal off if it misbehaves.
- **New setting `strictPublish`** (`PUBLISHER_STRICT_PUBLISH`, `--strict-publish`, default on): a
  publish refuses on an error finding (424 `INPUTS_REFUSED` for its inputs); a request's `strict`
  overrides it.
- **A contract that cannot be read is no longer captured again on its own.** It reports
  `load-contract-unreadable` and the version compiles live, unchecked; a reload with `strict=true`
  captures it again. On 0.25.0 a stored contract that did not decode was replaced by a new capture,
  which adopted any drift since as the baseline.
- **A check that cannot finish by the load's deadline** reports `load-check-incomplete` and keeps
  the handle's verdict: a refused source stays refused until a check completes.
- **A query the warehouse rejects** because a column or table it read is gone starts a re-check of
  the version in the background, at most once a minute.
- **New metrics:** `publisher_source_refused_total` (label `queryClass`),
  `publisher_input_refused_handles`, `publisher_input_check_duration_seconds` (label `trigger`) and
  `publisher_input_check_incomplete_total`. Alert on `publisher_input_refused_handles` above 0.
- **A capture load** (`GET …?reload=true&strict=true`) is now admitted like any load: under memory
  pressure it answers 503.
- **DuckDB 2.0.** An untyped `NULL` column, which DuckDB 2.0 reports as `"NULL"` and 1.x as
  `INTEGER`, compares as `INTEGER`, so a contract captured on 1.x holds on 2.0.

## 4. Check before you upgrade

1. **Read `/status` `inputFindings` on 0.25.x.** Every error finding listed there refuses its
   sources on 0.26.0. Restore the tables, or republish the versions, before upgrading; or start
   0.26.0 with `refuseOnDrift=false` and turn it on once the list is empty.
2. **Find clients that treat a 409 as retryable on another replica**, and make `SOURCE_REFUSED`
   not retried, as `EXTRACT_REFUSED` is not.
3. **Find publish pipelines that rely on a publish succeeding over drifted inputs**, and send
   `strict=false`, or fix the inputs.
