// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package warnings and publish rejections materialization raises, each a
 * pure function of what the facade holds (the plan, the bound tables, the
 * models): one wording per code, read by `Package` through the facade.
 */

import { queryNameOfBuildName } from "./domain/table_name";
import {
   findingSeverity,
   ROLLUP_NOT_BUILT_CODE,
   type PackageAnnotationFinding,
} from "../core/annotations/annotation_reader";
import { rollupLabel } from "./domain/rollup_measures";
import { SQL_EMBED_FIX } from "./domain/source_decline";
import { components } from "../../api";
import { PACKAGE_MANIFEST_NAME } from "../../constants";
import { CLASSIFICATION_COVERAGE } from "../governance/classification";
import type { Model } from "../package/model";
import type {
   PackagePlan,
   RefusalNotices,
   RefusedRollup,
} from "./domain/package_plan";
import {
   freshnessGateFindings,
   freshnessGateLines,
   loadGateText,
   refusalCodeOf,
} from "./plan/load_gate_text";
import type {
   CheckedMaterialization,
   FreshnessCheckFinding,
} from "./plan/freshness_checks";
import { DUCKLAKE_DATA_INLINING_ON } from "../connections/types/ducklake_inlining";
import { CronEvaluator } from "./run/cron_evaluator";
import type { Binding } from "./domain/binding";
import type { PlannedExtract } from "./domain/extract_generation";
import {
   INCREMENTAL_CHECK_FAILED_CODE,
   INCREMENTAL_LATE_ROWS_CODE,
   INCREMENTAL_MERGE_KEY_NOT_UNIQUE_CODE,
   MATERIALIZE_EXTENSION_GENERATION_UNPROVEN_CODE,
   type IncrementalCheck,
   type IncrementalCheckFinding,
} from "./domain/incremental";
import type { UnprovenGeneration } from "./domain/incremental";
import {
   isPersistedQuerySourceID,
   isRollupOrigin,
   type MaterializePlan,
   viewSubject,
} from "./domain/table_plans";
import type {
   BuildPlan,
   FreshnessManifest,
   KeptTable,
   LateRows,
   UnreadReason,
} from "./domain/types";
import { entryDestination } from "./domain/types";
import type { IndexFreshnessFact } from "./domain/freshness_facts";
import {
   SERVED_COPY_WARNING_CODE,
   type ServedCopyProblem,
} from "./serve/served_copy_serve";
import {
   NATIVE_SCHEMA_MISSING_CODE,
   type NativeSchemaNotice,
   nativeSchemaNotices,
} from "./serve/native_schema_notices";
import { ACCESS_UNPROVEN_DECLINE } from "./serve/leg";
import type { Leg } from "./domain/vocabulary";
import { verdictReasonFacts, type ServeVerdict } from "./serve/serve_verdict";

type ApiPackage = components["schemas"]["Package"];
type ApiPackageWarning = NonNullable<ApiPackage["warnings"]>[number];
type Models = ReadonlyMap<string, Model>;

/** The code on the warning for a rollup whose build found its join_one key repeated. */
const ROLLUP_JOIN_ONE_KEY_REPEATED_CODE = "rollup-join-one-key-repeated";

/**
 * The findings on authored annotations: an unservable one (a valid
 * annotation not built here) is `warn`. A malformed one fails the load, so a
 * serving package carries none; it would be `error`. One on a table the plan
 * keeps though no run can build it (`plannedSourceID`) names each of
 * `extracts` that cannot be built for want of it, and says as a refusal does
 * whether that table, in `sources`, is never answered live.
 */
export function annotationFindingWarnings(
   findings: readonly PackageAnnotationFinding[],
   extracts: readonly PlannedExtract[] = [],
   sources: BuildPlan["sources"] = {},
): ApiPackageWarning[] {
   const unbuildable = new Set(
      findings.flatMap((f) => f.plannedSourceID ?? []),
   );
   return findings.map((finding) => ({
      ...(finding.model ? { model: finding.model } : {}),
      ...(finding.subject ? { subject: finding.subject } : {}),
      message:
         (finding.rewrite
            ? `${finding.message}; ${finding.rewrite}`
            : finding.message) +
         extractsWithout(finding.plannedSourceID, unbuildable, extracts),
      code: finding.code,
      ...(finding.reason ? { reason: finding.reason } : {}),
      ...(finding.plannedSourceID
         ? {
              neverLive:
                 finding.plannedSourceID in sources
                    ? sources[finding.plannedSourceID].neverLive === true
                    : null,
           }
         : {}),
      severity: findingSeverity(finding),
   }));
}

/**
 * What the warning on the table `sourceID` adds of the extracts it leaves
 * unbuilt, or nothing. An extract needs each stored table it reads, but only
 * one of a base's rollups, so one rollup counts only when no other can be built.
 */
function extractsWithout(
   sourceID: string | undefined,
   unbuildable: ReadonlySet<string>,
   extracts: readonly PlannedExtract[],
): string {
   if (sourceID === undefined) return "";
   const names = extracts
      .filter(({ refusal, storedUpstreams = [] }) => {
         const read = storedUpstreams.find((u) => u.sourceID === sourceID);
         if (refusal || !read) return false;
         return (
            read.origin !== "rollup" ||
            storedUpstreams.every(
               (u) => u.origin !== "rollup" || unbuildable.has(u.sourceID),
            )
         );
      })
      .map((e) => `${e.label ?? e.queryName} (into="${e.target}")`)
      .sort();
   if (names.length === 0) return "";
   return ` Nor can a run build an extract that reads its table: ${names.join(", ")}.`;
}

/**
 * What a load of a derived plan would say of its annotations, for a compile
 * that checks the package without loading it: the load gate's lines, which
 * fail the load (plan/load_gate_text.ts, the same text and order the load
 * and a run read), and the warnings a valid annotation that is not built
 * here leaves on the package. Read off the worker's plan, as a re-derivation
 * reads it.
 */
export function loadVerdictOfPlan(
   outcome: Pick<
      PackagePlan<PackageAnnotationFinding>,
      | "plan"
      | "annotationFindings"
      | "incrementalDeclarations"
      | "materializePlans"
      | "modelGateLines"
      | "persistedViews"
      | "persistedQueries"
      | "freshnessFacts"
   >,
   judgement: {
      versionScoped: boolean;
      /** The package's `materialization`, which the freshness checks read. */
      materialization?: CheckedMaterialization | null;
      /** The package's `#(index)` dimensions, which checks 1, 3, 6 and 8 read. */
      indexes?: readonly IndexFreshnessFact[];
   },
): { refusals: string[]; warnings: ApiPackageWarning[] } {
   const freshness = freshnessGateFindings(
      outcome,
      judgement.materialization,
      judgement.indexes ?? [],
      scheduleGapSeconds,
   );
   const refusals = [
      ...loadGateText(outcome, judgement).split("\n"),
      ...freshnessGateLines(freshness),
   ].filter(Boolean);
   return {
      refusals,
      // A malformed finding, and an enforceable freshness finding, is one
      // of the refusals above.
      warnings: [
         ...annotationFindingWarnings(
            outcome.annotationFindings.filter((f) => f.outcome !== "malformed"),
         ),
         ...freshnessCheckWarnings(freshness),
      ],
   };
}

/**
 * The longest gap between a cron's firings (check 9), read by the cron
 * evaluator once per schedule and bound: the scan walks up to 50,000
 * firings, and the checks run on every package read.
 */
export function scheduleGapSeconds(
   schedule: string,
   stopAbove?: number,
): number | undefined {
   const key = `${schedule}\u0000${stopAbove ?? ""}`;
   if (scheduleGaps.has(key)) return scheduleGaps.get(key);
   const gap = new CronEvaluator().longestGapSeconds(schedule, stopAbove);
   // Bounded: a process sees few schedules, but nothing caps them.
   if (scheduleGaps.size >= SCHEDULE_GAP_MEMO_SIZE) scheduleGaps.clear();
   scheduleGaps.set(key, gap);
   return gap;
}

/** The memo of {@link scheduleGapSeconds}, by schedule and bound. */
const scheduleGaps = new Map<string, number | undefined>();
const SCHEDULE_GAP_MEMO_SIZE = 256;

/**
 * The freshness checks' findings that only warn, as package warnings, each
 * `warn`: a structural chain link. Every enforceable one fails the load
 * instead (`freshnessGateLines`), so it is left out, but `servedLate`: on a
 * package that loaded, an enforceable finding is one the gate could not
 * see (an extract's entry, planned after the gate when its planning
 * outlasted the bound), which is said rather than dropped.
 */
export function freshnessCheckWarnings(
   findings: readonly FreshnessCheckFinding[],
   options: { servedLate?: boolean } = {},
): ApiPackageWarning[] {
   return findings
      .filter((f) => options.servedLate || !f.enforceable)
      .map((f) => ({
         ...(f.model ? { model: f.model } : {}),
         ...(f.subject ? { subject: f.subject } : {}),
         code: f.code,
         message: f.message,
         severity: "warn",
      }));
}

/**
 * One warning per bound `#(rollup)` rollup whose last build found its
 * join_one key repeated (the rollup key check, `keyUniqueness`
 * false): the data breaks a `join_one` declared on that key, so queries that
 * read it beside other aggregates are answered live. One more, under the
 * same code, per join_one its grain reads whose key the build found repeated
 * in the joined source (`grainJoinKeys` false): queries that read nothing
 * through that join are answered live. Recomputed from what is bound, so it
 * clears once a build finds the key unique, or forgets the check.
 */
export function repeatedJoinOneKeyWarnings(
   plan: BuildPlan | null,
   databaseEntries: FreshnessManifest | undefined,
): ApiPackageWarning[] {
   const warnings: ApiPackageWarning[] = [];
   const bySourceEntity = new Map(
      Object.values(plan?.sources ?? {}).flatMap((source) =>
         source.sourceEntityId ? [[source.sourceEntityId, source]] : [],
      ),
   );
   // The rollup's own key check only: an entry may carry just the query
   // sources' primary key checks (`parentKeys`), which say nothing of a
   // join_one keyed on the rollup's grain.
   const checks = new Map<string, { keyColumn?: string; unique?: boolean }>(
      Object.entries(databaseEntries ?? {}).flatMap(([id, entry]) =>
         entry.keyUniqueness ? [[id, entry.keyUniqueness]] : [],
      ),
   );
   const grainJoins = new Map<string, Record<string, boolean>>(
      Object.entries(databaseEntries ?? {}).flatMap(([id, entry]) =>
         entry.keyUniqueness?.grainJoinKeys
            ? [[id, entry.keyUniqueness.grainJoinKeys]]
            : [],
      ),
   );
   for (const [sourceEntityId, keys] of grainJoins) {
      const source = bySourceEntity.get(sourceEntityId);
      const rollup = source?.preaggregate;
      if (!rollup) continue;
      for (const [joinKey, unique] of Object.entries(keys)) {
         if (unique) continue;
         const dot = joinKey.indexOf(".");
         const join = joinKey.slice(0, dot);
         const keyColumn = joinKey.slice(dot + 1);
         warnings.push({
            ...(source?.modelPath ? { model: source.modelPath } : {}),
            subject: rollup.baseSourceName,
            code: ROLLUP_JOIN_ONE_KEY_REPEATED_CODE,
            severity: "warn",
            message:
               `joins \`${join}\` on \`${keyColumn}\`, which the joined ` +
               `source holds more than once, found by its #(rollup) ` +
               `rollup's last build (grain ` +
               `${rollup.grainDimensions.join(", ")}): the rollup was built ` +
               `over that join_one, so its partials repeat the rows each ` +
               `key meets. Queries that read nothing through \`${join}\` are ` +
               `answered live. Fix the data or declare the join as join_many.`,
         });
      }
   }
   for (const [sourceEntityId, check] of checks) {
      if (check?.unique !== false || check.keyColumn === undefined) continue;
      const source = bySourceEntity.get(sourceEntityId);
      const rollup = source?.preaggregate;
      if (!rollup) continue;
      warnings.push({
         ...(source?.modelPath ? { model: source.modelPath } : {}),
         subject: rollup.baseSourceName,
         code: ROLLUP_JOIN_ONE_KEY_REPEATED_CODE,
         severity: "warn",
         message:
            `holds \`${check.keyColumn}\` more than once, found by its ` +
            `#(rollup) rollup's last build (grain ` +
            `${rollup.grainDimensions.join(", ")}): a join_one keyed on it ` +
            `is not unique in the data, so live repeats each joining row ` +
            `once per match. Queries that read that join_one beside other ` +
            `aggregates are answered live. Fix the data or declare the ` +
            `join as join_many.`,
      });
   }
   return warnings;
}

/**
 * One warning per incremental source whose bound table a run found missing
 * rows below its delta's lower bound (`ManifestEntry.lateRows`, see
 * domain/types.ts): the table undercounts them, and no later delta reads
 * them. A delta or skip carries them onto its entry, so the warning is
 * cleared only when a rebuild's manifest is bound. The window's bounds are values from
 * the data, so the message points at the run's entry rather than quoting
 * them.
 */
export function unprovenGenerationWarnings(
   plan: BuildPlan | null,
   unproven: readonly UnprovenGeneration[],
): ApiPackageWarning[] {
   if (unproven.length === 0) return [];
   const bySourceEntity = new Map(
      Object.values(plan?.sources ?? {}).flatMap((source) =>
         source.sourceEntityId ? [[source.sourceEntityId, source]] : [],
      ),
   );
   return unproven.map((u) => {
      const source = bySourceEntity.get(u.sourceEntityId);
      return {
         ...(source?.modelPath ? { model: source.modelPath } : {}),
         subject: source?.name ?? u.sourceName,
         code: MATERIALIZE_EXTENSION_GENERATION_UNPROVEN_CODE,
         severity: "warn" as const,
         message:
            `the newest run rebuilt this incremental extension in full over ` +
            `its parent '${u.parentName}''s table: it could not prove which ` +
            `build of that table it last read, so a delta could miss rows a ` +
            `parent refresh restated. Neither the run's ledger entry for it ` +
            `nor the bound manifest records the parent's build (a host that ` +
            `stores ledger entries keeps \`parent\` and \`builtFrom\` as ` +
            `written). The next run that reads its ledger entry refreshes ` +
            `it by delta again.`,
      };
   });
}

/** The warning on a package whose manifest simulated materialization left unbound. */
const SIMULATION_MANIFEST_BOUND_CODE = "simulation-manifest-bound";

/** The warning on a package with no versions whose own publisher.json names a guarded https manifest. */
const CONTENT_MANIFEST_NOT_BOUND_CODE = "content-manifest-not-bound";

/**
 * The one warning on a package with no versions whose publisher.json names a
 * guarded https manifest (`refused`): it is never bound from the package's own
 * content, so the package serves live. The location is not quoted: it can
 * carry a signed URL's secrets.
 */
export function contentManifestWarnings(refused: boolean): ApiPackageWarning[] {
   if (!refused) return [];
   return [
      {
         code: CONTENT_MANIFEST_NOT_BOUND_CODE,
         severity: "warn",
         message:
            `This package's own publisher.json names a guarded https ` +
            `manifestLocation (any but an Azure identity URL in its plain form), ` +
            `which a package with no versions never binds from its content, so ` +
            `the package serves live. Publish a version and bind its manifest ` +
            `with a request that names the location.`,
      },
   ];
}

/**
 * The one warning on a package or version whose `manifestLocation` simulated
 * materialization left unbound and unfetched (`skipped`): it serves live
 * here, whatever the host's manifest binds. The location is not quoted: it
 * can carry a signed URL's secrets.
 */
export function simulationManifestWarnings(
   skipped: boolean,
): ApiPackageWarning[] {
   if (!skipped) return [];
   return [
      {
         code: SIMULATION_MANIFEST_BOUND_CODE,
         severity: "warn",
         message:
            `This package names a manifestLocation, which binds a host's build manifest, ` +
            `but simulated materialization is on (PUBLISHER_MATERIALIZE_SIMULATE), so the manifest is ` +
            `neither fetched nor bound and the package serves live. Restart without simulation ` +
            `(--no-materialize-simulate) to serve from the host's tables.`,
      },
   ];
}

/**
 * One warning per source whose bound entry reports late rows.
 */
export function lateRowWarnings(
   plan: BuildPlan | null,
   bound: ReadonlyMap<string, LateRows>,
): ApiPackageWarning[] {
   if (bound.size === 0) return [];
   const bySourceEntity = new Map(
      Object.values(plan?.sources ?? {}).flatMap((source) =>
         source.sourceEntityId ? [[source.sourceEntityId, source]] : [],
      ),
   );
   return [...bound].flatMap(([sourceEntityId, late]) => {
      const source = bySourceEntity.get(sourceEntityId);
      if (!source) return [];
      const rows = late.count === 1 ? "1 row" : `${late.count} rows`;
      const them = late.count === 1 ? "it" : "them";
      // A positive `#@ persist` fails the load, so the source is `#(materialize)`.
      const annotation = "#(materialize)";
      const fields = source.annotationFields ?? {};
      // lookback= is valid only beside merge_key=, so the advice names both
      // when the source has no merge key.
      const lookback = fields.lookback
         ? `widen its lookback= (now ${JSON.stringify(fields.lookback)})`
         : fields.merge_key
           ? "declare a lookback= on it"
           : "declare a merge_key= (the row's identity) and a lookback= on it";
      return [
         {
            ...(source.modelPath ? { model: source.modelPath } : {}),
            subject: source.name,
            code: INCREMENTAL_LATE_ROWS_CODE,
            severity: "warn" as const,
            message:
               `its incremental refreshes found ${rows} in the source stamped ` +
               `just below where a delta started reading (the newest ` +
               `watermark its table held, less any lookback=), which the ` +
               `table does not hold. No delta reads below that point, so ` +
               `queries served from the table leave ${them} out, and this ` +
               `stays until the table is rebuilt. Rebuild it once (a run ` +
               `with reseed) to recover ${them}, and, so later deltas read ` +
               `such rows, ${lookback} in its ${annotation} annotation, as ` +
               `long as rows can arrive late. The count is a lower bound (a ` +
               `stretch of the source is checked once), and this warning ` +
               `stays until a full rebuild, even after a wider lookback= has ` +
               `written the rows. The run's manifest entry names the window ` +
               `(\`lateRows\`).`,
         },
      ];
   });
}

/** A source's unpassed incremental checks (PackageMaterialization's record). */
export type IncrementalCheckState = Partial<
   Record<IncrementalCheck, IncrementalCheckFinding>
>;

/**
 * The incremental checks to warn of, by content address: a repeated merge
 * key from the bound manifest's entries (`mergeKeyNotUnique`), which every
 * replica binds and a restart binds again, and a check that could not run
 * from this server's own record of its runs. A repeated key the record holds
 * is left to the bound manifest, which names it once that run's manifest is
 * bound, and clears it once a later run's check passes; a bound repeat
 * stands over the record's merge-key finding.
 */
export function incrementalCheckStates(
   noted: ReadonlyMap<string, IncrementalCheckState>,
   boundNotUnique: ReadonlyMap<string, unknown>,
): ReadonlyMap<string, IncrementalCheckState> {
   const states = new Map<string, IncrementalCheckState>();
   for (const [id, state] of noted) {
      const kept: IncrementalCheckState = {};
      for (const finding of Object.values(state)) {
         if (finding?.outcome === "failed") kept[finding.check] = finding;
      }
      if (Object.keys(kept).length > 0) states.set(id, kept);
   }
   for (const id of boundNotUnique.keys()) {
      states.set(id, {
         ...states.get(id),
         merge_key: { check: "merge_key", outcome: "not_unique" },
      });
   }
   return states;
}

/** What a failed check could not do, for its warning. */
const CHECK_DOES: Record<IncrementalCheck, string> = {
   merge_key:
      "check, after rebuilding it in full, that its table holds each merge_key= value once",
   delta_types:
      "read the column types of its delta to check the table's columns hold them",
};

/**
 * The warnings for incremental sources whose checks the newest refreshes
 * did not pass, each kept until that check passes:
 *
 *  - `incremental-merge-key-not-unique`: a refresh read one
 *    `merge_key=` value on more than one row of the source. No merge leaves
 *    its table equal to live, so the source is rebuilt in full, as it is on
 *    every refresh that reads a repeated key. Every delta reads the rows
 *    whose watermark is NULL, so a key repeated among them fails each one.
 *  - `incremental-check-failed`: a check could not run (named with
 *    its error's code, never its message), so the source is rebuilt in full
 *    on every refresh until it can, which would otherwise show only as a
 *    `refresh: full` on each run.
 */
export function incrementalCheckWarnings(
   plan: BuildPlan | null,
   checks: ReadonlyMap<string, IncrementalCheckState>,
): ApiPackageWarning[] {
   if (checks.size === 0) return [];
   return Object.values(plan?.sources ?? {}).flatMap((source) => {
      const state = source.sourceEntityId
         ? checks.get(source.sourceEntityId)
         : undefined;
      if (!state) return [];
      // A positive `#@ persist` fails the load, so the source is `#(materialize)`.
      const annotation = "#(materialize)";
      const key = source.annotationFields?.merge_key;
      const at = {
         ...(source.modelPath ? { model: source.modelPath } : {}),
         subject: source.name,
         severity: "warn" as const,
      };
      return Object.values(state).flatMap((finding) => {
         if (!finding || finding.outcome === "passed") return [];
         if (finding.outcome === "not_unique") {
            return [
               {
                  ...at,
                  code: INCREMENTAL_MERGE_KEY_NOT_UNIQUE_CODE,
                  message:
                     `its merge_key=${key ? JSON.stringify(key) : ""} is not ` +
                     `unique: an incremental refresh read the same key on more ` +
                     `than one row of the source. A merge cannot store both ` +
                     `rows, so the refresh was rolled back and the table ` +
                     `rebuilt in full (reason merge_key_not_unique), as it will ` +
                     `be on every refresh that reads a repeated key. Every ` +
                     `refresh reads the rows whose watermark is NULL, so a key ` +
                     `repeated among them fails every refresh. Declare a ` +
                     `merge_key= the source holds once per row in its ` +
                     `${annotation} annotation, or drop merge_key= to refresh ` +
                     `by watermark range.`,
               },
            ];
         }
         return [
            {
               ...at,
               code: INCREMENTAL_CHECK_FAILED_CODE,
               message:
                  `its incremental refresh could not ` +
                  `${CHECK_DOES[finding.check]} (${finding.errorCode}), so ` +
                  `the table is rebuilt in full on every refresh until it ` +
                  `can. The server log names the failure under the same ` +
                  `source.`,
            },
         ];
      });
   });
}

/**
 * The code on the warning for a table a run replaced that Publisher keeps:
 * after a rename or a move, or in a destination no longer
 * configured. Its `reason` is the kept table's.
 */
export const TABLE_KEPT_CODE = "table-kept";

/** Why a kept table stays, and what to do about it. */
const KEPT_REASON_TEXT: Record<KeptTable["reason"], string> = {
   author_name:
      "It is at a name= the author chose, which Publisher never drops, since " +
      "a reader outside Malloy may rely on it. Drop it yourself once nothing " +
      "reads it: check that no remaining run, of any version, names a table " +
      "with that name in any place, then drop it through its connection.",
   destination_missing:
      "Its storage destination is no longer configured under that name, so " +
      "Publisher cannot reach it to drop it. If the destination was renamed " +
      "rather than removed, this may be a table the package still serves " +
      "under the new name: check that before dropping anything. Configure " +
      "the destination again for the next run to decide it.",
   may_be_served:
      "A table's name does not say where it is: two places can reach one " +
      "table (two names for one DuckLake, a connection that reaches the " +
      "destination, or on DuckDB a catalog and a schema of one database). " +
      "So this may be the very table the package serves now, and Publisher " +
      "never drops it. Check whether it is before doing anything with it. " +
      "To clear this warning, delete the runs that built it here (a delete " +
      "is record-only); the next auto-run stops listing it.",
};

/**
 * One warning per table the newest auto-run lists as kept after a rename
 * (Reclaimer.reclaimRenamedTables), which Publisher does not drop: the
 * source no longer reads it, or (`may_be_served`) it may be the very table
 * the source reads now. `subject` the source (a rollup's base), the
 * message naming the table and where it is. Cleared once the run that lists
 * it no longer does: the table was dropped, or its name taken again.
 */
export function keptTableWarnings(
   plan: BuildPlan | null,
   kept: readonly KeptTable[],
): ApiPackageWarning[] {
   if (kept.length === 0) return [];
   const bySourceEntity = new Map(
      Object.values(plan?.sources ?? {}).flatMap((source) =>
         source.sourceEntityId ? [[source.sourceEntityId, source]] : [],
      ),
   );
   return kept.map((table) => {
      const source = bySourceEntity.get(table.sourceEntityId);
      const subject =
         source?.preaggregate?.baseSourceName ??
         source?.name ??
         table.sourceName;
      const destination = entryDestination(table);
      const where = destination
         ? `in storage destination \`${destination}\``
         : `on connection \`${table.connectionName}\``;
      return {
         ...(source?.modelPath ? { model: source.modelPath } : {}),
         ...(subject ? { subject } : {}),
         code: TABLE_KEPT_CODE,
         reason: table.reason,
         severity: "warn" as const,
         message:
            (table.reason === "may_be_served"
               ? `table \`${table.physicalTableName}\` ${where} was kept: ` +
                 `the package now serves a table of the same name from ` +
                 `another place or container. `
               : `table \`${table.physicalTableName}\` ${where} is no longer ` +
                 `read: the source's table was renamed or moved, and its new ` +
                 `table serves now. `) + KEPT_REASON_TEXT[table.reason],
      };
   });
}

/**
 * One warning per materialized source whose table is written into a DuckLake
 * catalog that records data inlining on ({@link DUCKLAKE_DATA_INLINING_ON}):
 * its own connection. A small table is then
 * kept as rows in the catalog database, which a read-only view scoped to the
 * catalog's files does not protect. Known once Publisher has attached the
 * catalog; cleared when an attach finds it recording 0.
 */
export function dataInliningWarnings(
   plan: BuildPlan | null,
   limitOf: (name: string) => number | undefined,
): ApiPackageWarning[] {
   const warnings: ApiPackageWarning[] = [];
   for (const source of Object.values(plan?.sources ?? {})) {
      const target = source.connectionName;
      const limit = target ? limitOf(target) : undefined;
      if (!target || !limit) continue;
      const where = `connection \`${target}\``;
      warnings.push({
         ...(source.modelPath ? { model: source.modelPath } : {}),
         subject: source.preaggregate?.baseSourceName ?? source.name,
         code: DUCKLAKE_DATA_INLINING_ON,
         severity: "warn",
         message:
            `is stored in ${where}, whose DuckLake catalog records ` +
            `data_inlining_row_limit ${limit}: a stored table of ${limit} rows ` +
            `or fewer can be kept as rows in the catalog database rather than ` +
            `a file, and inlined rows bypass read access scoped to the ` +
            `catalog's files. Record 0 on the catalog ` +
            `(set_option('data_inlining_row_limit', 0), or the admin API's ` +
            `PATCH /catalogs/{catalog}).`,
      });
   }
   return warnings;
}

/**
 * One `*-not-built` warning per refusal record in the plan's
 * `refusedSources`, whatever the mechanism. A record a planner's finding
 * made carries that finding's code and subject ({@link RefusalNotices}). A
 * compile-time gate's refusal is coded by its mechanism with the gate's
 * message verbatim: a rollup's {@link ROLLUP_NOT_BUILT_CODE}, naming
 * its base and grain, with its BASE source as `subject` (its own name is
 * generated). Each carries the record's `reason`, and always `neverLive`:
 * null when the plan could not tell, which the record's absence hides.
 */
export function persistRefusalWarnings(
   plan: BuildPlan | null,
   refusedRollups: Record<string, RefusedRollup>,
   materializePlans: Record<string, MaterializePlan>,
   notices: RefusalNotices = {},
   /** Each persisted view's and named query's names and spelling, by its build source's sourceID. */
   names: {
      persistedViews?: Readonly<
         Record<
            string,
            { sourceName: string; viewName: string; spelling?: "materialize" }
         >
      >;
      persistedQueries?: Readonly<
         Record<string, { queryName: string; spelling?: "materialize" }>
      >;
   } = {},
   /** Only the records it keeps; every one when absent. */
   only: (sourceID: string) => boolean = () => true,
   /** The records whose freshness was not resolved (PackagePlan.neverLiveUnknown). */
   neverLiveUnknown: ReadonlySet<string> = new Set(),
): ApiPackageWarning[] {
   const refused = plan?.refusedSources;
   if (!refused) return [];
   return Object.entries(refused).flatMap(([sourceID, source]) => {
      if (!only(sourceID)) return [];
      const neverLive = neverLiveUnknown.has(sourceID)
         ? null
         : source.neverLive === true;
      const notice = notices[sourceID];
      if (notice) {
         return [
            {
               ...(source.modelPath ? { model: source.modelPath } : {}),
               ...(notice.subject !== undefined
                  ? { subject: notice.subject }
                  : {}),
               message:
                  notice.line !== undefined && source.modelPath
                     ? `${source.modelPath}:${notice.line}: [${notice.code}] ${source.message}`
                     : source.message,
               code: notice.code,
               reason: source.reason,
               neverLive,
               severity: "warn" as const,
            },
         ];
      }
      const preaggregate = isRollupOrigin(source.origin);
      const rollup = preaggregate
         ? (refusedRollups[sourceID] ?? plan?.sources?.[sourceID]?.preaggregate)
         : undefined;
      const subject = preaggregate
         ? rollup?.baseSourceName
         : authoredSubject(sourceID, source.name, names.persistedViews ?? {});
      const code = preaggregate
         ? ROLLUP_NOT_BUILT_CODE
         : refusalCodeOf(
              sourceID,
              source.name,
              names,
              !!materializePlans[sourceID],
           );
      const warning: ApiPackageWarning = {
         message: preaggregate
            ? (rollup ? rollupLabel(rollup) : "A #(rollup) rollup") +
              ` is not built, so its measures are served live: ` +
              source.message
            : source.message,
         code,
         reason: source.reason,
         neverLive,
         severity: "warn",
      };
      if (source.modelPath) warning.model = source.modelPath;
      if (subject) warning.subject = subject;
      return [warning];
   });
}

/**
 * A stored table as its author names it: a persisted view as
 * `<source> -> <view>`, a persisted query by its name, else the source,
 * never a generated build source's name.
 */
function authoredSubject(
   sourceID: string,
   name: string,
   persistedViews: Readonly<
      Record<string, { sourceName: string; viewName: string }>
   >,
): string {
   const view = persistedViews[sourceID];
   if (view) return viewSubject(view);
   return isPersistedQuerySourceID(sourceID)
      ? queryNameOfBuildName(name)
      : name;
}

/**
 * The code on the warning for a table stored as of its build: a v1
 * `#@ persist` source, persisted view or persisted query whose build reads
 * the current time (`now`, or a relative time filter string).
 */
export const PERSIST_READS_CURRENT_TIME_CODE = "persist-reads-current-time";

/** {@link PERSIST_READS_CURRENT_TIME_CODE}, for a `#(materialize)` source. */
export const MATERIALIZE_READS_CURRENT_TIME_CODE =
   "materialize-reads-current-time";

/**
 * One warning per table stored as of its build ({@link PERSIST_READS_CURRENT_TIME_CODE},
 * or {@link MATERIALIZE_READS_CURRENT_TIME_CODE} for a `#(materialize)` source):
 * its answers are as of its last build, it is rebuilt on every run, where
 * its build reads the clock, and what to do to answer as of each read.
 * `subject` the source, the view (`<source> -> <view>`) or the query.
 */
export function asOfBuildWarnings(
   asOfBuild: Readonly<
      Record<
         string,
         {
            name: string;
            modelPath?: string;
            reads: string[];
            materialize?: true;
         }
      >
   >,
   persistedViews: Readonly<
      Record<string, { sourceName: string; viewName: string }>
   >,
): ApiPackageWarning[] {
   return Object.entries(asOfBuild).map(([sourceID, table]) => {
      const view = persistedViews[sourceID];
      const query =
         view === undefined && isPersistedQuerySourceID(sourceID)
            ? queryNameOfBuildName(table.name)
            : undefined;
      const subject = authoredSubject(sourceID, table.name, persistedViews);
      const what = view
         ? `view "${view.viewName}" of source "${view.sourceName}"`
         : query !== undefined
           ? `query "${query}"`
           : `source "${table.name}"`;
      const where =
         table.reads.length > 0 ? ` (${table.reads.join(", ")})` : "";
      if (table.materialize) {
         return {
            ...(table.modelPath ? { model: table.modelPath } : {}),
            subject,
            code: MATERIALIZE_READS_CURRENT_TIME_CODE,
            severity: "warn" as const,
            message:
               `#(materialize) on ${what} stores a relation that reads the ` +
               `current time${where}, so its answers are as of its last ` +
               `build rather than of each query, and it is rebuilt on every ` +
               `run. To answer as of each query instead, move the window ` +
               `out of the query into the source's own extend block as a ` +
               `rolling window (\`where: ts >= now - 7 days\`), which is ` +
               `applied again at every read, or materialize a finer source ` +
               `that keeps the time column and filter it at query time.`,
         };
      }
      return {
         ...(table.modelPath ? { model: table.modelPath } : {}),
         subject,
         code: PERSIST_READS_CURRENT_TIME_CODE,
         severity: "warn" as const,
         message:
            `#@ persist on ${what} stores a relation that reads the ` +
            `current time${where}, so its answers are as of its last build ` +
            `rather than of each query, and it is rebuilt on every run. To ` +
            `answer as of each query instead, move the window into the ` +
            `persisted source's own extend block (a \`where:\`, dimension ` +
            `or measure there is applied at every read), read a given there, ` +
            `or persist a finer source that keeps the time column and filter ` +
            `it at query time.`,
      };
   });
}

/** The code on the warning for an extract refused at load. */
export const EXTRACT_REFUSED_WARNING_CODE = "extract-refused";

/**
 * One warning per planned extract refused at load (`PlannedExtract.refusal`:
 * a column its origin's type cannot be mapped, an origin that cannot
 * describe it, an upstream refused): `/status` and the build plan say so,
 * and a publish's answer says so here. `reason` is the refusal's code in
 * snake_case; the message carries the code and the refusal's own message,
 * which names the column and its type when one is the cause.
 */
export function extractRefusalWarnings(
   extracts: readonly PlannedExtract[],
): ApiPackageWarning[] {
   return extracts.flatMap((e): ApiPackageWarning[] => {
      const refusal = e.refusal;
      if (!refusal) return [];
      const why = refusal.why ? ` (${refusal.why})` : "";
      return [
         {
            model: e.modelPath,
            subject: e.label ?? e.queryName,
            code: EXTRACT_REFUSED_WARNING_CODE,
            reason: refusal.code.replaceAll("-", "_"),
            // An extract has no origin to answer from (EXTRACT_FALLBACK).
            neverLive: true,
            severity: "warn",
            message:
               `${e.modelPath}:${e.line + 1}: [${EXTRACT_REFUSED_WARNING_CODE}] ` +
               `${e.label ?? e.queryName} (into="${e.target}") is refused at load: ` +
               `${refusal.code}: ${refusal.message}${why}`,
         },
      ];
   });
}

/**
 * Warnings for a model whose served copy leaves sources unserved: it did not
 * compile, or a source could not be re-rooted. Those sources answer live.
 */
export function servedCopyWarnings(models: Models): ApiPackageWarning[] {
   const warnings: ApiPackageWarning[] = [];
   for (const [modelPath, model] of models) {
      for (const p of model.servedCopyProblems() ?? []) {
         const subject = p.sourceName ? { subject: p.sourceName } : {};
         warnings.push({
            model: modelPath,
            ...subject,
            code: SERVED_COPY_WARNING_CODE,
            reason: p.reason,
            severity: "warn",
            message: servedCopyProblemMessage(p),
         });
         // The coded warning the compile of record's own check raises.
         for (const message of p.coverage ?? []) {
            warnings.push({
               model: modelPath,
               ...subject,
               code: CLASSIFICATION_COVERAGE,
               severity: "warn",
               message,
            });
         }
      }
   }
   return warnings;
}

const LEG_TABLE: Record<Leg, string> = {
   rollup: "a rollup",
   view: "a persisted view",
   query: "a persisted query",
   served: "a materialized table",
};

/**
 * One warning per model, leg and source for a stored answer governance could
 * not prove, so its query was answered another way.
 */
export function unprovenAnswerWarnings(models: Models): ApiPackageWarning[] {
   return [...models].flatMap(([modelPath, model]) =>
      model.unprovenAnswers().map(({ leg, queriedAs }) => ({
         model: modelPath,
         ...(queriedAs ? { subject: queriedAs } : {}),
         code: "materialization-answer-unproven",
         reason: ACCESS_UNPROVEN_DECLINE[leg],
         severity: "warn" as const,
         message:
            `A query${queriedAs ? ` on \`${queriedAs}\`` : ""} could not be answered from ${LEG_TABLE[leg]}: ` +
            `a filter the source inherits could not be proven on the stored answer. ` +
            `Another stored table or live answers instead: the rows are right, but this table is not used. ` +
            `Publisher usually finds the filter when it is declared on a named source in a file of its own that this file imports; a bare \`import\` will do. ` +
            `The server log names the filter.`,
      })),
   );
}

/**
 * Warnings for database tables bound with no captured warehouse type for a
 * big-integer column, one per source (by sourceID).
 */
export function nativeSchemaWarnings(
   bindings: readonly Binding[],
   models: Models,
   materializePlans: Record<string, MaterializePlan>,
): ApiPackageWarning[] {
   const warnings: ApiPackageWarning[] = [];
   const seen = new Set<string>();
   for (const [modelPath, model] of models) {
      const modelDef = model.getModelDef();
      if (!modelDef) continue;
      for (const n of nativeSchemaNotices(
         bindings,
         modelDef,
         materializePlans,
      )) {
         if (seen.has(n.sourceID)) continue;
         seen.add(n.sourceID);
         warnings.push({
            model: modelPath,
            subject: n.sourceName,
            code: NATIVE_SCHEMA_MISSING_CODE,
            severity: "warn",
            message: nativeSchemaMissingMessage(n),
         });
      }
   }
   return warnings;
}

/**
 * The publish warnings a serve verdict carries: `unreachable`, and the
 * deployment facts (a `storage=` destination the environment does not
 * configure, a database source on a connection that cannot create tables).
 * Unservable, not malformed: the source serves live, and a deployment warning
 * clears once the deployment changes, with no reload.
 */
export function verdictWarnings(
   verdicts: readonly ServeVerdict[],
): ApiPackageWarning[] {
   return verdicts.flatMap((v) => {
      const code = v.reason
         ? verdictReasonFacts(v.reason)?.warningCode
         : undefined;
      if (!code) return [];
      return [
         {
            model: v.modelPath ?? "",
            subject: v.sourceName,
            code,
            ...(v.reason ? { reason: v.reason } : {}),
            severity: "warn" as const,
            message: v.message + " " + (v.fixes ?? []).join(" "),
         },
      ];
   });
}

/**
 * The package manifest's Malloy Persistence policy REJECTION rules: a
 * non-empty result fails a publish and disarms the scheduler (warn-only at
 * load). Cross-package scope rules are not checked: the build plan is
 * intra-package only.
 */
export function persistencePolicyWarnings(
   plan: BuildPlan | null,
   metadata: ApiPackage,
): string[] {
   const warnings: string[] = [];
   const sources = plan?.sources ? Object.values(plan.sources) : [];
   // Present, not truthy: an empty string is a schedule that never fires,
   // so it must reach the cron rule rather than skip every rule.
   const packageSchedule = metadata.materialization?.schedule ?? null;
   const packageFreshness = metadata.materialization?.freshness ?? null;
   // A schedule holds in either scope (freshness design v1,
   // docs/freshness.md §3.3): a fire rebuilds everything the package builds.

   // Schedule and a freshness WINDOW are mutually exclusive: a package uses
   // one of the two modes (freshness design v1, docs/freshness.md §3.3).
   // Under a schedule, `freshness.fallback` and `freshness.max` are allowed:
   // what answers once a table expires, and when, with no default bound. The
   // message names where the window is declared: the package's manifest, or
   // a source in a model file (a refused source's window counts too, R-06).
   // The coded load warning that names every one is
   // `freshness-schedule-with-window` (plan/freshness_checks.ts).
   if (packageSchedule !== null) {
      const packageDeclares = !!packageFreshness?.window;
      const sourceDeclaring = [
         ...sources,
         ...Object.values(plan?.refusedSources ?? {}),
      ].find((s) => !!s.freshness?.window);
      if (packageDeclares) {
         warnings.push(
            `materialization.schedule and freshness.window are mutually ` +
               `exclusive in ${PACKAGE_MANIFEST_NAME}: declare either a ` +
               `schedule or a window, never both.`,
         );
      } else if (sourceDeclaring) {
         const where = sourceDeclaring.modelPath
            ? ` in ${sourceDeclaring.modelPath}`
            : "";
         warnings.push(
            `materialization.schedule and freshness.window are mutually ` +
               `exclusive: ${PACKAGE_MANIFEST_NAME} sets ` +
               `materialization.schedule, and source ` +
               `'${sourceDeclaring.name}'${where} declares ` +
               `freshness.window. Declare either a schedule or a window, ` +
               `never both: remove the schedule, or the source's window.`,
         );
      }
   }

   // A valid 5-field cron, here so publish, PATCH, load and the scheduler all
   // apply one rule and a bad cron cannot silently never arm.
   if (
      packageSchedule !== null &&
      !new CronEvaluator().isValid(packageSchedule)
   ) {
      warnings.push(
         `materialization.schedule in ${PACKAGE_MANIFEST_NAME} is not a valid ` +
            `5-field UNIX cron: ${JSON.stringify(packageSchedule)}. Use ` +
            `"minute hour day-of-month month day-of-week" (no L/W/#/? ` +
            `extensions).`,
      );
   }

   return warnings;
}

/**
 * The compiler's own reasons in a compile error, as `: <reason>; <reason>.`:
 * each diagnostic's message without its file and source excerpt, so a package
 * warning names why without the server's paths. `.` when there are none.
 */
function compilerReasons(detail: string | undefined): string {
   const reasons = [...(detail ?? "").matchAll(/^line \d+: (.+)$/gm)].map((m) =>
      m[1].trim(),
   );
   return reasons.length > 0 ? `: ${reasons.join("; ")}.` : ".";
}

/** The `database-native-type-missing` sentence for one source. */
function nativeSchemaMissingMessage(n: NativeSchemaNotice): string {
   const names = (columns: string[]) =>
      columns.map((c) => "`" + c + "`").join(", ");
   const parts: string[] = [];
   const types = [...new Set(n.inferred.map((i) => i.as))];
   if (n.inferred.length > 0) {
      parts.push(
         `${names(n.inferred.map((i) => i.column))} ` +
            `${n.inferred.length === 1 ? "is" : "are"} read as ` +
            `${names(types)}, the warehouse's only integer type, so ` +
            `${n.inferred.length === 1 ? "it still serves" : "they still serve"} ` +
            "from the table",
      );
   }
   if (n.leftOut.length > 0) {
      parts.push(
         `${names(n.leftOut)} cannot be read exactly without one, so ` +
            `${n.leftOut.length === 1 ? "it is" : "they are"} left out of the table's read: ` +
            "the source answers live wherever it needs " +
            `${n.leftOut.length === 1 ? "it" : "them"}, and wholly live when its other fields ` +
            `cannot be served without ${n.leftOut.length === 1 ? "it" : "them"} (the ` +
            "`served-copy-not-served` warning on the source says so)",
      );
   }
   return (
      "This source's database table is bound with no captured warehouse " +
      "type for its big-integer columns (its manifest entry records none): " +
      `${parts.join("; ")}. The next full rebuild captures the types.`
   );
}

/**
 * A caller-safe sentence for why a served copy leaves a source unserved. The
 * compiler's own message stays in the logs.
 */
function servedCopyProblemMessage(problem: ServedCopyProblem): string {
   const { reason, join } = problem;
   switch (reason) {
      case "compile_failed":
         // With a source: one extension table that does not compile over
         // its kept blocks, so the copy is compiled again without them.
         return problem.sourceName
            ? "This source's table does not compile with its kept blocks, so the served copy re-roots it with its own blocks only, or leaves it as written."
            : "This model's served copy does not compile, so its stored sources answer live.";
      case "column_types":
         return (
            "This source's stored column types differ from the types the model declares, or one cannot be declared on its table, so the served copy leaves it as written and it answers live" +
            // The columns, named with their declared and stored types.
            (problem.detail ? `: ${problem.detail}.` : ".")
         );
      case "no_declaration":
         return "This source's declaration was not found in the compiled model, so the served copy leaves it as written and it answers live.";
      case "definition_not_parsed":
         if (problem.hiddenUnstored?.length) {
            return (
               "This source's `include` hides " +
               problem.hiddenUnstored.map((c) => "`" + c + "`").join(", ") +
               " (private or internal), which its stored table does not hold (another source " +
               "with the same SQL may have built the table, without that column). The served copy " +
               "leaves the source as written, so it answers live."
            );
         }
         return "This source's declaration could not be re-rooted on its table, so the served copy leaves it as written and it answers live.";
      case "refinement_left_as_written":
         return "This source is declared by refinement alone (`<base> extend { … }`), so its stored table holds its base chain's rows, and that chain applies something a read of the table would not: a `where:` or row-level gate that filters rows, an `#(authorize)` lock that decides who may query, or a base the served copy could not serve from its own table. So the served copy leaves it as written: its table is not read, and it answers from its base (that base's own table, where the served copy reads it, otherwise live). Declare it as a query (`<base> -> { select: * } extend { … }`), or move a filter into its own `extend`, to serve it from its table.";
      case "pair_join_not_found":
         return "This source inlines a join_many that is not declared on its own in its own trailing `extend` (a source it is built from declares it, or its `join_many:` statement declares other joins too), so its pair table cannot be read with the join as a record and the served copy leaves it as written.";
      case "pair_not_compiled":
         return "This source's pair table (an inlined join_many) could not be read as the source with its join as a record (its text reads a measure or view of the joined source through the join, which the record does not carry), so the served copy leaves it as written.";
      case "reroot_not_compiled":
         return (
            "This source's re-root on its stored table does not compile in the served copy (the server log has the compiler's message)." +
            " The served copy leaves it as written, so it answers live, and the model's other stored sources still serve. This is a Publisher bug; please report it."
         );
      case "read_terms_not_kept":
         return "This source filters by a given in a place its stored table cannot keep, or is filtered and reached here only through a join, so the served copy leaves it as written rather than answer every caller alike.";
      case "fields_not_carried":
         return "This source inherits fields (a measure, view or join declared on the source it is built from) that its stored table does not carry, so the served copy leaves it as written.";
      case "inline_join_kept":
         return (
            `This source inlines its join${join ? ` \`${join}\`` : ""} (inline=), but its served copy does not compile ` +
            "with the join answered from the stored columns, so the join is kept as written and every query " +
            "through it reads the joined source through the join" +
            compilerReasons(problem.detail) +
            " A definition that reads the joined source past one hop (a join of the joined source), or reads " +
            "one of its measures or views, is the usual cause."
         );
      case "classification_not_kept":
         return (
            "This source's re-root changed what it exposes or how a field is classified, which the load's " +
            "classification checks flag on the served copy, so its queries are not answered from the " +
            "stored tables (a Publisher bug; please report it): " +
            [...(problem.leaks ?? []), ...(problem.coverage ?? [])].join(" ")
         );
      case "sql_embed_bare":
         return (
            "This source is embedded whole by a `.sql()` source's `%{}`" +
            (problem.detail ? ` (${problem.detail})` : "") +
            ", which Malloy allows only of a source it can compile to SQL, and its stored table is not " +
            "one. The served copy leaves this source as written, so its queries are answered live, and " +
            "the model's other stored sources still serve. " +
            SQL_EMBED_FIX
         );
   }
}

/** The code of the warning for a bound database table the bind could not read. */
const DATABASE_TABLE_UNREADABLE_CODE = "database-table-unreadable";

/** The longest read error a `database-table-unreadable` warning quotes. */
const UNREAD_DETAIL_MAX = 300;

/** `detail`'s first line, bounded, as a warning quotes it after its reason. */
function unreadDetailText(detail: string | undefined): string {
   const line = detail?.split("\n")[0]?.trim();
   if (!line) return "";
   return `: ${line.length > UNREAD_DETAIL_MAX ? `${line.slice(0, UNREAD_DETAIL_MAX - 3)}...` : line}`;
}

/** What a `database-table-unreadable` warning says of each reason. */
const UNREAD_REASON_TEXT: Readonly<Record<UnreadReason, string>> = {
   connection_failed: "its connection could not be opened",
   timed_out: "the catalog read timed out",
   catalog_query_failed: "the catalog query failed",
   not_found: "it was not found in its database's catalog",
   ambiguous: "its name matches more than one table",
   unparseable: "its name does not name a table the catalog can read",
   not_read: "it was not read at this bind",
};

/**
 * One warning per bound table whose columns the bind could not read
 * (`database-table-unreadable`): its sources answer live until a read succeeds.
 * The reason is a fixed class; the message also quotes the read's own
 * error (`detail`), its connection's secrets already redacted, first line
 * only and bounded. Named by the table, and by the source a query names (a
 * rollup's base), in the model that declares it; `sourceEntityId` and
 * `sourceName` name the unread table's own source (a rollup's, not its
 * base).
 */
export function databaseTableUnreadWarnings(
   unread: readonly {
      sourceEntityId: string;
      reason: UnreadReason;
      tableName?: string;
      /** The read's own error, its connection's secrets redacted. */
      detail?: string;
   }[],
   plan: BuildPlan | null,
   /** Whether a retry is pending: for every table, or for the table a source entity names. */
   retryPending: boolean | ((sourceEntityId: string) => boolean),
): ApiPackageWarning[] {
   const warnings: ApiPackageWarning[] = [];
   const pending = (id: string) =>
      typeof retryPending === "boolean" ? retryPending : retryPending(id);
   const sources = Object.values(plan?.sources ?? {});
   for (const { sourceEntityId, reason, tableName, detail } of unread) {
      const source = sources.find((s) => s.sourceEntityId === sourceEntityId);
      const name = source?.preaggregate?.baseSourceName ?? source?.name;
      const table = source?.preaggregate
         ? `The rollup \`${source.name}\``
         : tableName
           ? `The table \`${tableName}\``
           : "A table";
      warnings.push({
         ...(source?.modelPath ? { model: source.modelPath } : {}),
         ...(name ? { subject: name } : {}),
         code: DATABASE_TABLE_UNREADABLE_CODE,
         reason,
         // The unread table's own source, so a client routes it without
         // reading the message: `subject` is the source a query names (a
         // rollup's base).
         sourceEntityId,
         ...(source ? { sourceName: source.name } : {}),
         severity: "warn",
         message:
            `${table}${name ? ` of \`${name}\`` : ""} could not be read in its database when it was bound (${UNREAD_REASON_TEXT[reason]}${unreadDetailText(detail)}), so its queries are answered live. ` +
            (pending(sourceEntityId)
               ? "A retry is pending."
               : "It is read again at the next bind or manifest poll."),
      });
   }
   return warnings;
}
