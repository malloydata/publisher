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

/** Kyle's 2026-12-17 slips: removal waits on Credible's service. */
const SLIP_TO_0_28 = {
   from: "0.27.0",
   to: "0.28.0",
   date: "2026-12-17",
   reason: "waits on service",
   approvedBy: "Kyle Nesbit",
} as const;

export const DEPRECATIONS = [
   // ── Removed in 0.27.0: nothing in Credible reads them ─────────────────────

   // ── Gated on Credible's service, slipped to 0.28.0 ─────────────────────────
   {
      id: "storage-rewrite",
      kind: "deprecation",
      surface: "annotation",
      oldForm: "`storage=` on `#(materialize)` or `#@ persist`",
      replacement: "`#(extract) into=…`",
      stage: "warns",
      deprecatedIn: "0.19.0",
      removeIn: "0.28.0",
      waitsOn: {
         party: SERVICE,
         note: "the control plane models `storage=` placement (MaterializedSourceDao.java); customer packages that declare it are republished",
         slips: [SLIP_TO_0_28],
      },
      uses: [
         {
            feature: "storage_rewrite",
            countedAt:
               "each `storage-rewritten` package warning, per package load accepted for serving",
            findingCodes: ["storage-rewritten"],
         },
      ],
      docs: "docs/extracts.md",
   },
   {
      id: "persist-origin",
      kind: "deprecation",
      surface: "api-value",
      oldForm: "`origin`/`kind` `persist` on plans, entries and bindings",
      replacement: "`materialize`",
      stage: "accepted",
      deprecatedIn: "0.27.0",
      removeIn: "0.28.0",
      waitsOn: {
         party: SERVICE,
         note: 'the app\'s `"persist"` kind checks (17 files, RerunScopeDialog.tsx among them)',
         slips: [
            {
               from: "0.27.0",
               to: "0.28.0",
               date: "2026-12-17",
               reason:
                  "deprecated with the register in 0.27.0; removal follows the #@ persist refusal in 0.28.0 (Kyle approved option A on 2026-12-17; the plan had targeted removal in 0.27.0)",
               approvedBy: "Kyle Nesbit",
            },
         ],
      },
      uses: [],
      uncountedBecause:
         "a value the server writes: it cannot see whether a client reads it",
      docs: "docs/materialization.md",
   },
   {
      id: "preaggregate-origin",
      kind: "deprecation",
      surface: "api-value",
      oldForm: "`origin: preaggregate` on a manifest entry",
      replacement: "`rollup`",
      stage: "accepted",
      deprecatedIn: "0.15.0",
      removeIn: "0.28.0",
      waitsOn: {
         party: SERVICE,
         note: "Credible redistributes the manifests stored before 2026-12-14, the last to carry it (the service has sent `rollup` since); removed once `entry_origin_preaggregate` reads zero",
         slips: [
            {
               ...SLIP_TO_0_28,
               reason:
                  "manifests stored before 2026-12-14 still carry `preaggregate`, and Credible asked that 0.27.0 keep reading it until their redistribution",
            },
         ],
      },
      uses: [
         {
            feature: "entry_origin_preaggregate",
            countedAt:
               "each bound database entry with that origin, per bind, a host's manifest bind and a rebind included (service/materialization/binding_lifecycle.ts)",
         },
      ],
      docs: "docs/preaggregation.md",
   },
   {
      id: "stale-ok",
      kind: "deprecation",
      surface: "annotation",
      oldForm: '`freshness.fallback="stale_ok"`',
      replacement: "`refuse`, which it is read as today",
      stage: "warns",
      deprecatedIn: "0.25.0",
      removeIn: "0.28.0",
      waitsOn: {
         party: SERVICE,
         note: "a per-cell scan of authors' models for it, and a republish of each package that declares it",
         slips: [
            {
               ...SLIP_TO_0_28,
               reason:
                  "it comes from authors' model annotations, so Credible needs a per-cell scan and republishes first",
            },
         ],
      },
      uses: [
         {
            feature: "stale_ok",
            countedAt:
               "each `freshness-stale-ok-retired` package warning, per package load accepted for serving",
            findingCodes: ["freshness-stale-ok-retired"],
         },
      ],
      docs: "docs/freshness.md",
   },
   {
      id: "extract-generation",
      kind: "deprecation",
      surface: "api-field",
      oldForm:
         "`extract.generation` on a build instruction and on a manifest entry (the read alias and the write mirror)",
      replacement: "top-level `generation`",
      stage: "warns",
      deprecatedIn: "0.26.0",
      removeIn: "0.28.0",
      waitsOn: {
         party: SERVICE,
         note: "ExtractInstruction.java sends both; MaterializationStore.java and ManifestPublisher.java read the entry's `extract.generation`",
         slips: [SLIP_TO_0_28],
      },
      uses: [
         {
            feature: "extract_generation",
            countedAt:
               "each extract's build instruction that names it alone, at the run's create",
            warning: {
               code: "deprecated-extract-generation-alias",
               text: "An extract's build instruction names its generation as extract.generation. Deprecated in 0.26.0, refusal (400) planned for 0.28.0: send BuildInstruction.generation",
            },
         },
         {
            feature: "extract_generation_entry",
            countedAt: "each bound extract entry that names it alone, per bind",
            warning: {
               code: "deprecated-extract-generation-entry",
               text: "A bound extract entry names its generation only as extract.generation. Deprecated in 0.26.0, refusal planned for 0.28.0: the host should send the entry's generation as top-level generation",
            },
         },
      ],
      docs: "docs/extracts.md",
   },
   {
      id: "build-instruction-destination",
      kind: "deprecation",
      surface: "api-field",
      oldForm:
         "`BuildInstruction.destination` on a managed connection's stored table, ignored",
      replacement: "omit it",
      stage: "warns",
      deprecatedIn: "0.26.0",
      removeIn: "0.28.0",
      waitsOn: {
         party: SERVICE,
         note: "the counter is the evidence; no send was found in CreateRequests.java",
         slips: [SLIP_TO_0_28],
      },
      uses: [
         {
            feature: "build_instruction_destination",
            countedAt: "each such build instruction, at the run's create",
            warning: {
               code: "deprecated-build-instruction-destination",
               text: "A build instruction names a destination for a stored table of a managed connection, which is ignored: the table is built in the connection. Deprecated in 0.26.0, refusal (400) planned for 0.28.0: omit destination for a stored table",
            },
         },
      ],
      docs: "docs/materialization.md",
   },
   {
      id: "entry-freshness-fields",
      kind: "deprecation",
      surface: "api-field",
      oldForm:
         "`ManifestEntry.freshnessWindowSeconds` and `freshnessFallback`, ignored",
      replacement: "the declaration's own freshness",
      stage: "ignored",
      deprecatedIn: "0.25.1",
      removeIn: "0.28.0",
      waitsOn: {
         party: SERVICE,
         note: "the service stops writing them once no cell rolls back below 0.25.1, and its stored manifests no longer carry them",
         slips: [
            {
               ...SLIP_TO_0_28,
               reason:
                  "the service keeps writing them so a cell can roll back below 0.25.1, and stored manifests carry them",
            },
         ],
      },
      uses: [
         {
            feature: "entry_freshness_fields",
            countedAt:
               "each bound database entry that carries either, per bind, a host's manifest bind and a rebind included (service/materialization/binding_lifecycle.ts)",
         },
      ],
      docs: "docs/freshness.md",
   },

   // ── The session broker's retirements (0.27.0): its response fields go in
   // 0.28.0, as the 0.27 guide announced; its settings stay until 1.0.0 ─────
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
   {
      id: "status-databases",
      kind: "deprecation",
      surface: "api-field",
      oldForm: "`/status` (and `get_status`) `databases`",
      replacement: "`connections`",
      stage: "accepted",
      deprecatedIn: "0.27.0",
      removeIn: "0.28.0",
      uses: [],
      uncountedBecause:
         "a field the server writes: it cannot see whether a client reads it",
      docs: "docs/database-sessions.md",
   },
   {
      id: "pool-lane",
      kind: "deprecation",
      surface: "api-field",
      oldForm:
         "`pool.lane` on a `QUERY_RESOURCES_EXHAUSTED` body's session-pool refusal",
      replacement:
         "`pool.class` (`query` or `build`), with `catalogConnection: true` for a catalog read",
      stage: "accepted",
      deprecatedIn: "0.27.0",
      removeIn: "0.28.0",
      uses: [],
      uncountedBecause:
         "a field the server writes: it cannot see whether a client reads it",
      docs: "docs/database-sessions.md",
   },
   {
      id: "db-session-metric-lane",
      kind: "deprecation",
      surface: "api-value",
      oldForm:
         "the `lane` label on the `publisher_db_session*` metrics (`query`, `build`, or `metadata` for a catalog read)",
      replacement:
         'the `class` and `catalog` labels (`lane="metadata"` is `catalog="true"`)',
      stage: "accepted",
      deprecatedIn: "0.27.0",
      removeIn: "0.28.0",
      uses: [],
      uncountedBecause:
         "a label the server writes: it cannot see whether a dashboard reads it",
      docs: "docs/database-sessions.md",
   },
   {
      id: "pool-cause-lane-statements",
      kind: "deprecation",
      surface: "api-value",
      oldForm:
         "`pool.cause` values `lane` and `statements`, still listed in the schema",
      replacement:
         "none: never sent since 0.27.0; a session-pool refusal's cause is `queue_full`, `cap`, `breaker`, `login_rate` or `total`",
      stage: "accepted",
      deprecatedIn: "0.27.0",
      removeIn: "0.28.0",
      uses: [],
      uncountedBecause:
         "never sent: they stay in the schema only, so a client that switches over the cause still compiles",
      docs: "docs/database-sessions.md",
   },

   // ── Removed in 0.29.0, with the stale-generation fence ─────────────────────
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
      removeIn: "0.29.0",
      waitsOn: {
         party: SERVICE,
         note: "the host binds only entries a 0.28.0 build wrote, each with its generation, and echoes `generation` on every stored entry it stores and sends",
      },
      uses: [
         {
            feature: "stored_entry_without_generation",
            countedAt:
               "each bound stored entry a build wrote (it names `builtAt` or `builtAddress`) that names no generation, per bind, a host's manifest bind and a rebind included (service/materialization/binding_lifecycle.ts)",
            warning: {
               code: "deprecated-stored-entry-without-generation",
               text: "A bound stored table's manifest entry names no generation. Accepted through 0.28.x, refusal planned for 0.29.0: bind the entry a 0.28.0 build wrote, which carries its generation",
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
      removeIn: "0.29.0",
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
      id: "agent-hidden-and-filters-annotations",
      kind: "tombstone",
      surface: "annotation",
      oldForm: "`#(agent-hidden)` and `##(filters)`",
      replacement: "`index.malloy` curation; `given:`",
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
         "`# artifact` on a query, `dashboard_columns`, a note below the tag, `#(description)` on a given",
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
         "old key forms (service/old_key_forms.ts), `##(text)`, `#(index_values)`, `#(dbt)` and `#(ingest)`",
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

   // ── Time-boxed: deprecated now, removed in 0.28.0 ─────────────────────────
   {
      id: "persist-directive",
      kind: "deprecation",
      surface: "annotation",
      oldForm:
         "a positive `#@ persist` an author writes: on a source, a view or a named query",
      replacement: "`#(materialize)` (`#@ -persist` stays valid)",
      stage: "warns",
      deprecatedIn: "0.27.0",
      removeIn: "0.28.0",
      waitsOn: {
         party: SERVICE,
         note: "customer packages, and the app's detectors (docAnnotations.ts, sourceMaterializationState.ts)",
      },
      uses: [
         {
            feature: "persist_directive",
            countedAt:
               "each `deprecated-persist` or `deprecated-persist-keys` package warning, per package load accepted for serving",
            findingCodes: ["deprecated-persist", "deprecated-persist-keys"],
            warning: {
               code: "deprecated-persist",
               text: "`#@ persist` on {{position}} is deprecated: write `#(materialize)`, which Publisher reads it as, and which plans, builds and serves it the same way. 0.28.0 fails the load (`persist-retired`)",
            },
         },
      ],
      docs: "docs/materialization-migration.md",
   },
   {
      id: "incremental-step-ledger-reasons",
      kind: "deprecation",
      surface: "api-value",
      oldForm:
         "the `reason` label values `ledger_unreadable`, `ledger_unheld`, `plan_error` and `merge_key_not_unique` on `publisher_materialization_incremental_step_total`",
      replacement:
         "none: retired with the per-process ledger, they are never counted, and stay known for one release so a query on them reads zero",
      stage: "accepted",
      deprecatedIn: "0.27.0",
      removeIn: "0.28.0",
      uses: [],
      uncountedBecause:
         "never emitted: no step is counted under them since the ledger was retired",
      docs: "docs/configuration.md",
   },
   {
      id: "content-manifest-location",
      kind: "deprecation",
      surface: "manifest",
      oldForm:
         "`manifestLocation` in the `publisher.json` of a package with no versions, read from the content and bound at every load",
      replacement:
         "`PUT …/versions/{version}/manifest`, on a published version: a request to this server names the manifest. Removal waits on Publisher's install record, which keeps a location a request named apart from content: an unversioned `PATCH` writes `manifestLocation` into `publisher.json` and is kept until 1.0.0, so removing the content read first would stop binding what a request named. If the record has not landed by 0.28.0, edit `removeIn`",
      stage: "accepted",
      deprecatedIn: "0.27.0",
      removeIn: "0.28.0",
      uses: [],
      uncountedBecause:
         "read as a stored value (a PATCH writes it there too), so a load cannot tell content from a request",
      docs: "docs/security-posture.md",
   },

   // ── Time-boxed: transitional at the address flip, removed in 0.29.0 ───────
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
      removeIn: "0.29.0",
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
