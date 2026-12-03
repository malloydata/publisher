<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Breaking changes by release

One section per release with breaking changes, newest first, from 0.15.0. A release with no section here had none. **Check** is the check under `migrations/` that migrates the change; where there is none, **Shows in** says where to look. Each release's details are in its sections of the [release notes](https://github.com/malloydata/publisher/blob/main/RELEASE_NOTES.md).

Every section the release notes head as breaking has at least one row here, and a section with several changes may have several. A change marked breaking only inside a section's text ("breaking for scripts") has a row when it was found, but nothing checks that every such change was; read each release's notes for those.

A section headed **Unreleased**, when there is one, holds breaking changes merged after the newest numbered section; they ship in the next release.

## Unreleased

| Change | Check | Shows in |
| --- | --- | --- |
| A new bundled skill, `publisher-migrate`: a package's `default` skill of that name is no longer served unless `overrides` lists it | `agents-to-workflows` | a package skill folder named `publisher-migrate` |

## 0.18.9

| Change | Check | Shows in |
| --- | --- | --- |
| Skill sets and workflows replace package agents: `agents` and a root `skills/` folder are no longer read | `agents-to-workflows` | each `publisher.json`; a `skills/` folder at a package's root |
| `get_agent` and the `…/agents` routes are removed; `get_skill` addresses a file by `path` | none | clients, SDK code and installed skills that call them |
| Node.js 24 is required; some stored tables rebuild once; a few answers can change | none | the Node.js version a source or `npx` install runs on; answers |

## 0.18.8

| Change | Check | Shows in |
| --- | --- | --- |
| Package versioning is always on: every package needs a semantic `version` | `package-versioning` | each `publisher.json` |
| `packageVersioning` and the workload log, scheduler and retrieval settings are removed | `retired-settings` | environment, flags, `publisher.config.json` |
| `GET /status` has no `packageVersioning` field | none | clients that read it |
| A package `PATCH` with a new `location` is refused | `patch-location-to-publish` | scripts and clients |
| Materialization wire values retired and metrics renamed; the admin table copy and the `name=` view cleanup changed | none | clients, dashboards and alerts |
| `malloy-pub materialize --wait` also exits 2 when a built item answers live, and waits 900 seconds by default, up from 120 | none | scripts that read its exit code or rely on its timeout |

## 0.18.7

| Change | Check | Shows in |
| --- | --- | --- |
| Four materialization settings are removed: v2 and `storage=` always on, collisions always fail, gated-source serving stays off | `retired-settings` | environment, flags, `publisher.config.json` |
| `#@ preaggregate` is read exactly as `#(rollup)` | `preaggregate-to-rollup` | `.malloy` files |
| `#@ persist` is planned natively; an incoherent incremental declaration on a refused source fails the load | none | `.malloy` files: run `--check` from the target release (0.18.7 or later) |
| A source that redefines a field its inherited row filter reads answers 403 | none | `.malloy` files; answers |
| An admin catalog's database needs PostgreSQL 14 or later | none | the deployment's catalog database |
| A table-stats route is added | none | gateway: add it to the operator-only routes where packages are gated |

## 0.18.1

| Change | Check | Shows in |
| --- | --- | --- |
| A manifest `PUT` or package `PATCH` with a manifest location the caller got wrong answers `400 MANIFEST_NOT_FOUND` or `422 MANIFEST_INVALID` | none | clients that bind manifests |

## 0.18.0

| Change | Check | Shows in |
| --- | --- | --- |
| A manifest `PUT` or package `PATCH` whose bind fails answers `500 MANIFEST_BIND_FAILED` | none | clients that bind manifests |
| The admin API runs one table load or copy at a time per server, and refuses the rest with `503 LOAD_BUSY` | none | admin API clients |
| A table load into a storage destination's schema is refused; a `readableSchemas` entry that a destination builds into fails the environment's load | none | `publisher.config.json`: `readableSchemas` entries |
| `passfile=` is refused at startup | none | the admin catalog database's connection string (a secret: check it yourself) |
| Several `500`s become `400` or `422`; the deprecated destination table `DELETE` changes | none | admin API clients |
| `buildInstructions.warehouseReach` is refused with a 400 (`BuildInstructionsInvalidError`); `strictUpstreams` is still accepted and ignored | none | clients that send it on a materialization run |
| `materialize.admissionMode` is removed | `retired-settings` | environment, flags, `publisher.config.json` |

## 0.17.3

| Change | Check | Shows in |
| --- | --- | --- |
| An extension table is built over its parent's table, or refused | none | `.malloy` files: run `--check` from the target release (0.18.7 or later) |
| No downstream is built from its definition over a persisted upstream | none | `.malloy` files: run `--check` from the target release (0.18.7 or later) |
| `buildInstructions.strictUpstreams` and `buildInstructions.warehouseReach` are ignored (`warehouseReach` values still validated) | none | clients that send them on a materialization run |
| Every build is strict; a run of named sources also builds the persisted upstreams it cannot carry | none | `.malloy` files: run `--check` from the target release (0.18.7 or later); scripts that run named sources |
| A table whose upstream's table it cannot read where it is built is refused at plan (`upstream_table_unusable`) and answers live | none | `.malloy` files: run `--check` from the target release (0.18.7 or later) |
| A chained `storage=` build is built over its stored upstreams or not at all | none | `.malloy` files: run `--check` from the target release (0.18.7 or later) |
| A bound table is held to its column contract; one that no longer matches answers live | none | answers |
| A database rollup over a `storage=` base is refused | none | `.malloy` files: run `--check` from the target release (0.18.7 or later) |

## 0.17.1

| Change | Check | Shows in |
| --- | --- | --- |
| The dashboards and notebooks API routes, the SDK `Dashboard` and `Notebook` components and the CLI notebook commands are removed | none | clients, SDK code, scripts |

## 0.17.0

| Change | Check | Shows in |
| --- | --- | --- |
| A row filter inherited through `->` filters the derivation's base, not its output: answers change, and no stored table answers such a source | none | `.malloy` files: derivations over a gated source; answers |
| A model query declares its `versionId` query parameter, and a version path parameter is named `versionId` | none | clients generated from `api-doc.yaml` |
| Every table re-addresses once: it is rebuilt on the next run, an incremental table re-seeds in full, and each source answers live until then | none | the first run after upgrading; hosts that key records by `sourceEntityId` |
| An empty materialization schedule is refused | none | `publisher.json` materialization blocks |
| The 0.14.0 warning codes are no longer repeated | none | clients that match warning codes |
| The Python client is removed | none | code that imports it |
| Snowflake answers keep every digit of an integer, and give dates and timestamps in UTC ISO form | none | clients that read Snowflake answers |
| SQL may not read an attached Postgres database's system schemas or DuckDB's settings views, or run SQL from text at load | none | `.malloy` files and raw SQL |

## 0.16.1

| Change | Check | Shows in |
| --- | --- | --- |
| Publisher needs each DuckLake destination's data path | none | `publisher.config.json`: `storage.bucketUrl` on each `ducklakeConnection` |
| Postgres and DuckLake catalogs attach through DuckDB secrets; SQL may not introspect DuckDB | none | raw SQL; after the upgrade, rotate the Postgres credentials of DuckLake catalogs and attached Postgres databases |
| Every session on a storage destination is confined to that destination | none | raw SQL |
| A stored source that reads the current time is built again, as of its build | none | `.malloy` files; answers |
| Materialization log lines carry `code`, not `error` | none | log queries and alerts |

## 0.16.0

| Change | Check | Shows in |
| --- | --- | --- |
| Every database table a build writes carries an ownership mark that replaces its comment | none | warehouse table comments |
| An incremental source with a `date` or `timestamp` watermark and no `merge_key=` replaces the range each refresh re-reads | none | `.malloy` files: those incremental sources |
| A route to drop a materialized table is added | none | gateway: restrict it to the materialization operator |

## 0.15.0

| Change | Check | Shows in |
| --- | --- | --- |
| Settings take names derived from their keys; the old names are deprecated, and a conflict fails startup | `setting-names` | environment, flags, `publisher.config.json` |
| `#(rollup)` replaces `#(preaggregate)`; `database` replaces `colocated` | `preaggregate-to-rollup` | `.malloy` files; clients |
| Every declaration not built is one refusal record; the eight per-cause rollup codes become `rollup-not-built` | none | clients that match warning codes |
| Some packages that loaded on 0.14.0 fail to load | none | `.malloy` files: run `--check` from the target release (0.18.7 or later) |
| Every answer from a stored table reports its tier (`servedFrom: "database"`) | none | clients generated from `api-doc.yaml`: regenerate before upgrading |
| DuckDB is locked down; raw SQL on DuckDB runs as one `SELECT` | none | `.malloy` files and raw SQL that read remote files or paths outside the package |
| `dropTables` is removed from the materialization delete | none | scripts and clients |
| A version a host has bound keeps its manifest | none | hosts that bind manifests |
| A storage refusal answers 403 | none | clients |

