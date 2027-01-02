// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The deprecation register: every deprecated name, route, field, setting,
 * annotation, manifest key and log code Publisher still carries, with what
 * replaces it, when it was deprecated, when it goes, who it waits on, and how
 * a use is counted (`publisher_deprecated_usage_total{feature}`).
 *
 * docs/deprecations.md is generated from it (`bun run
 * generate-deprecations-reference`), and expiry.spec.ts fails once the
 * version is at or past an entry's `removeIn` while the entry is still here:
 * the removal ships, or the entry takes a dated slip in `waitsOn.slips`.
 *
 * Importing nothing but types, it can be read without loading the server.
 * A counter label (`Use.feature`) is stable: dashboards read it.
 */

import type { Deprecation } from "./types";

const SERVICE = "service" as const;

export const DEPRECATIONS = [
   // ── The session broker's retired settings: kept until 1.0.0 ─────────────
   {
      id: "sessions-per-database",
      kind: "deprecation",
      surface: "setting",
      oldForm:
         "`sessions.perDatabase` (and its old names `PUBLISHER_POSTGRES_POOL_MAX`, `--postgres-pool-max` and the file's `postgres.poolMax`) and `sessions.statementsPerDatabase`, ignored",
      replacement:
         "`sessions.queryPoolSize` and `sessions.buildPoolSize`, or a connection's own `queryPoolSize` and `buildPoolSize`",
      stage: "ignored",
      deprecatedIn: "0.27.0",
      removeIn: "1.0.0",
      waitsOn: {
         party: SERVICE,
         note: "the control plane still sends `sessions.perDatabase`; kept, as the other retired settings are, until 1.0.0",
      },
      uses: [],
      uncountedBecause:
         "read by nothing: startup warns about each one set (settings/registry/retired.ts), before telemetry starts",
      docs: "docs/database-sessions.md",
   },
   {
      id: "connection-session-limit",
      kind: "deprecation",
      surface: "api-field",
      oldForm: "a connection's `sessionLimit`, ignored",
      replacement: "the connection's `queryPoolSize` and `buildPoolSize`",
      stage: "ignored",
      deprecatedIn: "0.27.0",
      removeIn: "1.0.0",
      waitsOn: {
         party: SERVICE,
         note: "the 0.27 guide announced its refusal for no release, and a connection the control plane stores may carry it; the `connection_session_limit` counter is the evidence",
      },
      uses: [
         {
            feature: "connection_session_limit",
            countedAt:
               "each load of a connection that sets it (connection_config.ts)",
            warning: {
               text: "Connection '{{connection}}' sets sessionLimit, which is ignored: pools are per connection now. Size this connection with queryPoolSize and buildPoolSize, or every connection with sessions.queryPoolSize and sessions.buildPoolSize. sessionLimit is refused in a later release.",
            },
         },
      ],
      docs: "docs/database-sessions.md",
   },
   // ── Slipped to 1.0.0: the generation refusal and the 0.27.x rollback copy ──
   {
      id: "stored-entry-without-generation",
      kind: "deprecation",
      surface: "api-field",
      oldForm:
         "a stored table's manifest entry with no top-level `generation` (written before 0.28.0)",
      replacement:
         "the entry's `generation`, the build that last wrote its table, as its build wrote it",
      stage: "accepted",
      deprecatedIn: "0.28.0",
      removeIn: "1.0.0",
      waitsOn: {
         party: SERVICE,
         note: "the host binds only entries a 0.28.0 build wrote, each with its generation, and echoes `generation` on every stored entry it stores and sends",
         slips: [
            {
               from: "0.29.0",
               to: "0.30.0",
               date: "2026-12-22",
               reason:
                  "the refusal is not in 0.29.0: it ships with the unconditional stale-generation check",
               approvedBy: "Kyle Nesbit",
            },
            {
               from: "0.30.0",
               to: "0.31.0",
               date: "2026-12-23",
               reason:
                  "the refusal is not in 0.30.0: it ships once no host binds such an entry",
               approvedBy: "Kyle Nesbit",
            },
            {
               from: "0.31.0",
               to: "1.0.0",
               date: "2026-12-27",
               reason:
                  "the refusal is not in 0.31.0: it ships once no host binds such an entry",
               approvedBy: "Kyle Nesbit",
            },
         ],
      },
      uses: [
         {
            feature: "stored_entry_without_generation",
            countedAt:
               "each bound stored entry a build wrote (it names `builtAt` or `builtAddress`) that names no generation, per bind, a host's manifest bind and a rebind included (service/materialization/binding_lifecycle.ts)",
            warning: {
               code: "deprecated-stored-entry-without-generation",
               text: "A bound stored table's manifest entry names no generation. Accepted until 1.0.0, which is planned to refuse it: bind the entry a 0.28.0 build wrote, which carries its generation",
            },
         },
      ],
      docs: "docs/materialization.md",
   },
   {
      id: "reseeded-tables-write",
      kind: "deprecation",
      surface: "manifest",
      oldForm:
         "`reseededTables` (`{ table, at }`) on a run record, still written beside each `rebuilt` record in `writes` so a 0.27.x server a cell rolls back to reseeds, rather than appends onto, a table a 0.28.0 run rebuilt",
      replacement:
         "the run's `writes` records marked `rebuilt`, which 0.28.0 reads; removed once 0.27.x is no longer a supported rollback target",
      stage: "accepted",
      deprecatedIn: "0.28.0",
      removeIn: "1.0.0",
      waitsOn: {
         party: "publisher",
         note: "its own removal, which is not built: the write stops once 0.27.x is out of the rollback window",
         slips: [
            {
               from: "0.29.0",
               to: "0.30.0",
               date: "2026-12-22",
               reason: "the removal is not in 0.29.0",
               approvedBy: "Kyle Nesbit",
            },
            {
               from: "0.30.0",
               to: "0.31.0",
               date: "2026-12-23",
               reason:
                  "the removal is not in 0.30.0: it ships once 0.27.x is out of the rollback window",
               approvedBy: "Kyle Nesbit",
            },
            {
               from: "0.31.0",
               to: "1.0.0",
               date: "2026-12-27",
               reason:
                  "the removal is not in 0.31.0: it ships once 0.27.x is out of the rollback window",
               approvedBy: "Kyle Nesbit",
            },
         ],
      },
      uses: [],
      uncountedBecause:
         "written by the server for the release it may roll back to: nothing sends it, and 0.28.0 never reads the copy",
      docs: "docs/upgrading-to-0.28.md",
   },

   // ── Gated, kept until 1.0.0 unless pulled forward ─────────────────────────
   {
      id: "projects-routes",
      kind: "deprecation",
      surface: "api-route",
      oldForm: "`/api/v0/projects/…` aliases (server-old.ts)",
      replacement: "`/api/v0/environments/…`",
      stage: "accepted",
      deprecatedIn: "0.0.196",
      removeIn: "v0-retirement",
      waitsOn: {
         party: "db-publisher",
         note: "@malloydata/db-publisher, and the service's IndexedDimensionDiscoveryService.java",
      },
      uses: [
         {
            feature: "projects_routes",
            countedAt: "each request under `/api/v0/projects` (server-old.ts)",
         },
      ],
      docs: "docs/publisher-v1.md",
   },
   {
      id: "filter-annotation",
      kind: "deprecation",
      surface: "annotation",
      oldForm: "`#(filter)`, and a query's `filterParams` and `bypassFilters`",
      replacement: "`given:`",
      stage: "warns",
      deprecatedIn: "0.0.201",
      removeIn: "1.0.0",
      waitsOn: {
         party: SERVICE,
         note: "MalloyReport and ChatQueryCode.tsx",
      },
      uses: [
         {
            feature: "filter_annotation",
            countedAt:
               "each source declaring `#(filter)`, per package load (service/deprecated/lints.ts)",
            warning: {
               text: 'Model "{{packageName}}/{{modelPath}}" uses deprecated #(filter) annotations. Migrate to given: — see {{docs}}',
            },
         },
         {
            feature: "filter_params",
            countedAt:
               "each query that sends a non-empty `filterParams`, REST and MCP",
            link: "https://github.com/malloydata/publisher/blob/main/docs/givens.md",
         },
         {
            feature: "bypass_filters",
            countedAt: "each query that sends `bypassFilters`, REST and MCP",
            link: "https://github.com/malloydata/publisher/blob/main/docs/givens.md",
         },
      ],
      docs: "docs/givens.md",
   },
   {
      id: "catalog-snapshots-delete",
      kind: "deprecation",
      surface: "api-route",
      oldForm: "`DELETE …/catalogs/{catalogName}/snapshots?olderThan=`",
      replacement:
         "`POST …/catalogs/{catalogName}/snapshot-expirations` with `olderThan`",
      stage: "accepted",
      deprecatedIn: "0.33.0",
      removeIn: "1.0.0",
      uses: [
         {
            feature: "catalog_snapshots_delete",
            countedAt: "each request, whatever it answers (routes/admin.ts)",
            link: "https://github.com/malloydata/publisher/blob/main/docs/ducklake.md",
         },
      ],
      docs: "docs/ducklake.md",
   },
   {
      id: "package-patch",
      kind: "deprecation",
      surface: "api-route",
      oldForm: "`PATCH …/packages/{pkg}`",
      replacement:
         "`PUT …/versions/{version}/manifest`, or publishing a new version",
      stage: "warns",
      deprecatedIn: "0.11.0",
      removeIn: "1.0.0",
      waitsOn: {
         party: SERVICE,
         note: "the control plane's rebind and the Console and CLI edit paths (#1330, #2142)",
      },
      uses: [
         {
            feature: "package_patch",
            countedAt:
               "each request, whatever it answers (controller/package.controller.ts)",
            link: "https://github.com/malloydata/publisher/blob/main/docs/package-versions.md",
            warning: {
               text: "PATCH .../packages/{{packageName}} is deprecated and will be removed. To rebind a published version to a build manifest, use PUT .../packages/{{packageName}}/versions/{version}/manifest; to change a package's content, publish it again, as a new version when versioning is on.",
            },
         },
      ],
      docs: "docs/package-versions.md",
   },
   {
      id: "combined-package-name",
      kind: "deprecation",
      surface: "api-value",
      oldForm: "a version named in the package name, `<pkg>___<version>`",
      replacement: "`versionId`",
      stage: "accepted",
      deprecatedIn: "0.11.2",
      removeIn: "1.0.0",
      waitsOn: {
         party: SERVICE,
         note: "orchestrators that predate versions (#2142 item 5)",
      },
      uses: [
         {
            feature: "legacy_package_name",
            countedAt:
               "each request whose package name is read as a package and version (legacy_package_name.ts)",
         },
      ],
      docs: "docs/package-versions.md",
   },

   // ── Kept until 1.0.0, or permanently ──────────────────────────────────────
   {
      id: "setting-aliases",
      kind: "deprecation",
      surface: "setting",
      oldForm:
         "a setting's old variable, flag or file key (the settings registry's `aliases`, `\"projects\"` among them), and the `today:` readings of 9 settings",
      replacement:
         "the derived `PUBLISHER_*` variable, `--kebab` flag and file key",
      stage: "warns",
      deprecatedIn: "0.15.0",
      removeIn: "1.0.0",
      uses: [
         {
            feature: "config:<old name>",
            countedAt:
               "once per startup for each old name in use, as spelled (server.ts); the settings registry logs its own warning naming the new name",
         },
         {
            feature: "config:projects",
            countedAt:
               "once per startup, as every old name is (server.ts); the config reader also warns that the file's `projects` key is read as `environments` (config.ts)",
            warning: {
               text: '{{file}} uses deprecated "projects" key; rename to "environments".',
            },
         },
      ],
      docs: "docs/configuration.md",
   },
   {
      id: "retired-settings",
      kind: "tombstone",
      surface: "setting",
      oldForm: "the `RETIRED_SETTINGS` variables and flags",
      replacement: "none: startup warns that each is no longer read",
      stage: "ignored",
      deprecatedIn: "0.18.7",
      removeIn: "1.0.0",
      uses: [],
      uncountedBecause:
         "read by nothing: startup warns about each one set, a flag with or without its value, and never fails on one, but for `servingApiEnabled` set to neither true nor false",
      docs: "docs/configuration.md",
   },
   {
      id: "explores-keys",
      kind: "deprecation",
      surface: "manifest",
      oldForm: "`explores` and `queryableSources` in publisher.json",
      replacement: "`index.malloy`",
      stage: "warns",
      deprecatedIn: "0.7.0",
      removeIn: "1.0.0",
      uses: [
         {
            feature: "explores",
            countedAt: "each package load that sets it",
         },
         {
            feature: "queryable_sources",
            countedAt: "each package load that sets it",
         },
      ],
      docs: "docs/discovery-and-access.md",
   },
   {
      id: "malloynb",
      kind: "deprecation",
      surface: "manifest",
      oldForm: "`.malloynb` notebooks",
      replacement: '`.malloy` with `## artifact { layout="linear" }`',
      stage: "warns",
      deprecatedIn: "0.9.7",
      removeIn: "1.0.0",
      uses: [
         {
            feature: "malloynb",
            countedAt: "each `.malloynb` file, per package load",
         },
      ],
      docs: "docs/reports.md",
   },
   {
      id: "agents-and-skills-dir",
      kind: "tombstone",
      surface: "manifest",
      oldForm:
         "the `agents` key, and a root `skills/` no declared skill set reads",
      replacement: "`workflows`, and `skillSets.default`",
      stage: "ignored",
      deprecatedIn: "0.18.9",
      removeIn: "1.0.0",
      uses: [
         {
            feature: "agents",
            countedAt: "each package load that declares it",
         },
         {
            feature: "skills_dir",
            countedAt: "each package load with such a directory",
         },
      ],
      docs: "docs/packages.md",
   },
   {
      id: "agent-hidden-annotation",
      kind: "tombstone",
      surface: "annotation",
      oldForm: "`#(agent-hidden)`",
      replacement: "`index.malloy` curation",
      stage: "ignored",
      deprecatedIn: "0.23.0",
      // Annotation decision D1: warns until 1.0.0 refuses a new publish.
      removeIn: "1.0.0",
      waitsOn: {
         party: "publisher",
         note: "the refusal, which is not built: packages that still use the mark are rewritten first",
         slips: [
            {
               from: "0.30.0",
               to: "0.31.0",
               date: "2026-12-23",
               reason: "the refusal is not in 0.30.0",
               approvedBy: "Kyle Nesbit",
            },
            {
               from: "0.31.0",
               to: "0.32.0",
               date: "2026-12-25",
               reason:
                  "the refusal is not in 0.31.0: it ships with the other annotation refusals",
               approvedBy: "Kyle Nesbit",
            },
            {
               from: "0.32.0",
               to: "1.0.0",
               date: "2026-12-29",
               reason:
                  "the refusal is not in 0.32.0, and a third slip goes to 1.0.0",
               approvedBy: "Kyle Nesbit",
            },
         ],
      },
      uses: [],
      uncountedBecause:
         "a package warning names each use on the package's `warnings`",
      docs: "docs/annotation-reference.md",
   },
   {
      id: "filters-annotation",
      kind: "tombstone",
      surface: "annotation",
      oldForm: "`##(filters)`",
      replacement: "`given:`",
      stage: "ignored",
      deprecatedIn: "0.23.0",
      removeIn: "1.0.0",
      uses: [],
      uncountedBecause:
         "a package warning names each use on the package's `warnings`",
      docs: "docs/annotation-reference.md",
   },
   {
      id: "old-report-forms",
      kind: "deprecation",
      surface: "annotation",
      oldForm:
         "`# artifact` on a query, `dashboard_columns`, a note below the tag",
      replacement: "a model-level `## artifact` report with `layout=`",
      stage: "warns",
      deprecatedIn: "0.23.0",
      removeIn: "1.0.0",
      uses: [],
      uncountedBecause:
         "a report lint finding names each use (`publisher_report_lint_findings_total`)",
      docs: "docs/reports.md",
   },
   {
      id: "fail-tombstones",
      kind: "tombstone",
      surface: "annotation",
      oldForm:
         "old key forms (service/core/annotations/old_key_forms.ts), `##(text)`, `#(index_values)`, `#(dbt)` and `#(ingest)`",
      replacement:
         "the key/value style rule, `##(markdown)`, `#(index)`, `#(pipeline)`",
      stage: "refused",
      deprecatedIn: "0.12.1",
      removeIn: "1.0.0",
      uses: [],
      uncountedBecause:
         "refused: the package fails to load, which is its own signal",
      docs: "docs/annotation-reference.md",
   },
   {
      id: "description-forms",
      kind: "deprecation",
      surface: "annotation",
      oldForm:
         'a given\'s helper text written `#(description="…")`, `#(description) …` or `# description="…"`',
      replacement:
         "`#(doc)`, the one description of what it sits on, a given's helper text included",
      stage: "warns",
      deprecatedIn: "0.30.0",
      removeIn: "0.33.0",
      waitsOn: {
         party: "publisher",
         note: "the refusal, which is not built: packages that still use the form are rewritten first",
         slips: [
            {
               from: "0.31.0",
               to: "0.32.0",
               date: "2026-12-25",
               reason:
                  "the refusal is not in 0.31.0: it ships with the other annotation refusals",
               approvedBy: "Kyle Nesbit",
            },
            {
               from: "0.32.0",
               to: "0.33.0",
               date: "2026-12-29",
               reason:
                  "the refusal is not in 0.32.0: it ships with the other annotation refusals",
               approvedBy: "Kyle Nesbit",
            },
         ],
      },
      uses: [],
      uncountedBecause:
         "a package warning names each use (`description-deprecated`, counted on `publisher_annotation_findings_total`)",
      docs: "docs/givens.md",
   },
   {
      id: "markdown-off-model",
      kind: "deprecation",
      surface: "annotation",
      oldForm: "`#(markdown)` on a source, a named query or a given",
      replacement:
         "`#(doc)`, the one description of what it sits on; report prose is a model-level `##|(markdown) name` block",
      stage: "warns",
      deprecatedIn: "0.30.0",
      removeIn: "0.33.0",
      waitsOn: {
         party: "publisher",
         note: "the refusal, which is not built: packages that still use the form are rewritten first",
         slips: [
            {
               from: "0.31.0",
               to: "0.32.0",
               date: "2026-12-25",
               reason:
                  "the refusal is not in 0.31.0: it ships with the other annotation refusals",
               approvedBy: "Kyle Nesbit",
            },
            {
               from: "0.32.0",
               to: "0.33.0",
               date: "2026-12-29",
               reason:
                  "the refusal is not in 0.32.0: it ships with the other annotation refusals",
               approvedBy: "Kyle Nesbit",
            },
         ],
      },
      uses: [],
      uncountedBecause:
         "a package warning names each use (`markdown-misplaced`, counted on `publisher_annotation_findings_total`)",
      docs: "docs/annotation-reference.md",
   },
   {
      id: "frozen-config-and-environments-block",
      kind: "deprecation",
      surface: "setting",
      oldForm: "`frozenConfig` and the config file's `environments` block",
      replacement: "the admin API's environment resources",
      stage: "accepted",
      deprecatedIn: "0.15.0",
      removeIn: "1.0.0",
      uses: [
         {
            feature: "config:environments",
            countedAt:
               "once per startup whose config file sets it (an old name of the `environments` setting, server.ts)",
         },
      ],
      docs: "docs/publisher-v1.md",
   },
   {
      id: "preaggregate-annotation",
      kind: "guard",
      surface: "annotation",
      oldForm: "`#@ preaggregate` and `#(preaggregate)`",
      replacement:
         '`#(rollup)` with the same keys, its grain a list (`grain=["a", "b"]`), or remove a `#@ -preaggregate` line',
      stage: "refused",
      deprecatedIn: "0.15.0",
      removeIn: "1.0.0",
      uses: [],
      uncountedBecause:
         "refused permanently: the package fails to load (`preaggregate-retired`), which is its own signal; 0.27.0 removed the exact `#(rollup)` rewrite",
      docs: "docs/preaggregation.md",
   },
   {
      id: "legacy-querydata-route",
      kind: "guard",
      surface: "api-route",
      oldForm:
         "`GET …/connections/{connectionName}/queryData` under `/api/v0/projects/…`, environment- and package-scoped",
      replacement:
         "`POST …/connections/{connectionName}/sqlQuery`, with `sqlStatement` and `options` in the body",
      stage: "refused",
      deprecatedIn: "0.0.193",
      removeIn: "1.0.0",
      uses: [],
      uncountedBecause:
         "the route was removed in 0.30.0: a call answers 404, which is its own signal, and `projects_routes` counts it with every other request under `/api/v0/projects`",
      docs: "docs/upgrading/0.30/2816-querydata-route.md",
   },
   {
      id: "permanent-guards",
      kind: "guard",
      surface: "annotation",
      oldForm: "file-level `##(authorize)`, string-form gates, `#(partition)`",
      replacement: "a source-level `#(authorize)`; MOTLY gates; none",
      stage: "refused",
      deprecatedIn: "0.12.1",
      removeIn: "1.0.0",
      uses: [],
      uncountedBecause: "refused permanently: a guard never expires",
      docs: "docs/publisher-v1.md",
   },

   // ── Slipped to 1.0.0, with the unversioned PATCH that writes it ────────────
   {
      id: "content-manifest-location",
      kind: "deprecation",
      surface: "manifest",
      oldForm:
         "`manifestLocation` in the `publisher.json` of a package with no versions, read from the content and bound at every load",
      replacement:
         "`PUT …/versions/{version}/manifest`, on a published version: a request to this server names the manifest",
      stage: "accepted",
      deprecatedIn: "0.27.0",
      removeIn: "1.0.0",
      waitsOn: {
         party: "publisher",
         note: "the install record, which keeps a location a request named apart from content: an unversioned `PATCH` writes `manifestLocation` into `publisher.json` and is kept until 1.0.0, so removing the content read first would stop binding what a request named. The record holds only `location` today",
         slips: [
            {
               from: "0.28.0",
               to: "0.29.0",
               date: "2026-12-18",
               reason:
                  "the install record does not yet hold a request-named `manifestLocation`",
               approvedBy: "Kyle Nesbit",
            },
            {
               from: "0.29.0",
               to: "1.0.0",
               date: "2026-12-22",
               reason:
                  "the install record is still not built, and the unversioned `PATCH` that writes the key goes in 1.0.0",
               approvedBy: "Kyle Nesbit",
            },
         ],
      },
      uses: [],
      uncountedBecause:
         "read as a stored value (a PATCH writes it there too), so a load cannot tell content from a request",
      docs: "docs/security-posture.md",
   },

   // ── DuckDB 1.5's reading of SQL, kept by options DuckDB deprecates ───────
   // (config.ts, DUCKDB_1_5_SQL_OPTIONS). They go in a later release that has no
   // number yet: at the latest with the DuckDB that drops the options.
   {
      id: "duckdb-regex-match-operator",
      kind: "deprecation",
      surface: "sql",
      oldForm:
         "`~` and `!~` matching the whole text in hand-written DuckDB SQL (DuckDB's `regex_match_operator_semantics`)",
      replacement:
         "`regexp_full_match(text, pattern)`, or `regexp_matches(text, pattern)` for a match of any part",
      stage: "warns",
      deprecatedIn: "0.30.0",
      removeIn: "1.0.0",
      uses: [
         {
            feature: "duckdb_regex_partial_match",
            countedAt: "each use a package's warnings list, per package load",
            findingCodes: [
               "duckdb-regex-partial-match",
               "duckdb-star-regex-match",
            ],
         },
      ],
      docs: "docs/packages.md",
   },
   {
      id: "duckdb-arrow-lambda",
      kind: "deprecation",
      surface: "sql",
      oldForm:
         "a lambda written `x -> x + 1` in hand-written DuckDB SQL (DuckDB's `lambda_syntax`)",
      replacement: "`lambda x: x + 1`",
      stage: "warns",
      deprecatedIn: "0.30.0",
      removeIn: "1.0.0",
      uses: [
         {
            feature: "duckdb_arrow_lambda",
            countedAt: "each use a package's warnings list, per package load",
            findingCodes: ["duckdb-arrow-lambda"],
         },
      ],
      docs: "docs/packages.md",
   },
   {
      id: "duckdb-division-by-zero",
      kind: "deprecation",
      surface: "sql",
      oldForm:
         "`//`, `%`, `mod()` and `divide()` by zero answering null on DuckDB, Malloy's own `%` included (DuckDB's `error_on_division_by_zero`)",
      replacement: "`nullif(d, 0)` for the divisor",
      stage: "warns",
      deprecatedIn: "0.30.0",
      removeIn: "1.0.0",
      uses: [
         {
            feature: "duckdb_division_by_zero",
            countedAt: "each use a package's warnings list, per package load",
            findingCodes: ["duckdb-division-by-zero"],
         },
      ],
      docs: "docs/packages.md",
   },

   // ── Time-boxed: transitional at the address flip, slipped to 1.0.0 ───────
   {
      id: "address-leftover-sweep",
      kind: "deprecation",
      surface: "manifest",
      oldForm:
         "a staging or backup copy a 0.27 build left under a stored table's old address, which the 0.28 leftover sweep drops",
      replacement:
         "none: every stored table has its text address from 0.28.0, and a build drops its own copies",
      stage: "accepted",
      deprecatedIn: "0.28.0",
      removeIn: "1.0.0",
      waitsOn: {
         party: "publisher",
         note: "its own removal, which is not built",
         slips: [
            {
               from: "0.29.0",
               to: "0.30.0",
               date: "2026-12-22",
               reason: "the removal is not in 0.29.0",
               approvedBy: "Kyle Nesbit",
            },
            {
               from: "0.30.0",
               to: "0.31.0",
               date: "2026-12-23",
               reason:
                  "the removal is not in 0.30.0: it ships with the end of the reseededTables write",
               approvedBy: "Kyle Nesbit",
            },
            {
               from: "0.31.0",
               to: "1.0.0",
               date: "2026-12-27",
               reason:
                  "the removal is not in 0.31.0: it ships with the end of the reseededTables write",
               approvedBy: "Kyle Nesbit",
            },
         ],
      },
      uses: [],
      uncountedBecause:
         "nothing sends it: a crashed 0.27 build left it, and each drop is counted as a reclaim",
      docs: "docs/upgrading-to-0.28.md",
   },
] as const satisfies readonly Deprecation[];

/** A register entry's id. */
export type DeprecationId = (typeof DEPRECATIONS)[number]["id"];

/**
 * A `publisher_deprecated_usage_total` feature label: a `Use.feature` of the
 * register, with `config:<old name>` filled in.
 */
export type DeprecatedFeature =
   | Exclude<
        (typeof DEPRECATIONS)[number]["uses"][number]["feature"],
        "config:<old name>"
     >
   | `config:${string}`;
