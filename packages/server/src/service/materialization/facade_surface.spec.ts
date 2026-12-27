// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package facade's public surface, listed: every public method and
 * getter of `PackageMaterialization`, and every name `index.ts` re-exports.
 * A name added here is a new door into the module, so it is a reviewed
 * change; a name the module no longer has fails until it is deleted from
 * the list. It does not stop the list growing.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import * as ts from "typescript";
import {
   BINDING_VIEW_MEMBERS,
   PLAN_VIEW_MEMBERS,
} from "./package_materialization";

/** Every public member name of `className` in `file`, sorted. */
function publicMembersOf(file: string, className: string): string[] {
   const sf = ts.createSourceFile(
      file,
      fs.readFileSync(file, "utf8"),
      ts.ScriptTarget.Latest,
      true,
   );
   const names: string[] = [];
   const visit = (node: ts.Node): void => {
      if (ts.isClassDeclaration(node) && node.name?.text === className) {
         for (const member of node.members) {
            if (
               !(
                  ts.isMethodDeclaration(member) ||
                  ts.isGetAccessorDeclaration(member) ||
                  ts.isPropertyDeclaration(member)
               )
            ) {
               continue;
            }
            const modifiers = ts.getModifiers(member) ?? [];
            const hidden = modifiers.some(
               (m) =>
                  m.kind === ts.SyntaxKind.PrivateKeyword ||
                  m.kind === ts.SyntaxKind.ProtectedKeyword,
            );
            if (hidden || !member.name || ts.isPrivateIdentifier(member.name)) {
               continue;
            }
            names.push(member.name.getText(sf));
         }
      }
      ts.forEachChild(node, visit);
   };
   visit(sf);
   return [...new Set(names)].sort();
}

const FACADE_SURFACE = [
   "adopt",
   "annotationFindingWarnings",
   "applySimulation",
   "askStringsFor",
   "bindCompiled",
   "binding",
   "boundDataReachesIndex",
   "indexedDataIdentity",
   "onBoundDataChanged",
   "boundTables",
   "declaredOnSurface",
   "findingRefusalWarnings",
   "formatInvalidAnnotations",
   "formatFreshnessGateText",
   "formatInvalidPersistencePolicy",
   "freshnessCheckFindings",
   "freshnessCheckWarnings",
   "getBuildPlan",
   "hasBoundExtractEntries",
   "incrementalPolicyAdvisories",
   "recordIndexUpstreams",
   "isHostOwned",
   "loadGateText",
   "markHostOwned",
   "markManifestBound",
   "markManifestSkippedUnderSimulation",
   "markSimulated",
   "materializationDigest",
   "materializationMode",
   "materializationSummary",
   "nearMissLines",
   "noteIncrementalCheck",
   "noteRunOutcome",
   "persistRefusalWarnings",
   "persistenceCollisionWarnings",
   "persistencePolicyWarnings",
   "plan",
   "previewServeVerdicts",
   "refusalsPlannedBy",
   "missingContainers",
   "readContainers",
   "repeatedJoinOneKeyWarnings",
   "scheduleDisarmedReason",
   "serveBinding",
   "serveModel",
   "serveVerdicts",
   "servingSummary",
   "servedCopyWarnings",
   "setDeploymentFacts",
   "setKeptTables",
   "setUnprovenGenerations",
   "simulatedBuild",
   "simulationManifestWarnings",
   "snapshotOver",
   "unprovenGenerationWarnings",
   "verdictWarnings",
   "verdicts",
   "warnings",
   "wireServingResolvers",
   "withIndexUpstreams",
];

describe("the package facade's public surface", () => {
   it("is exactly the listed names", () => {
      expect(
         publicMembersOf(
            path.join(__dirname, "package_materialization.ts"),
            "PackageMaterialization",
         ),
      ).toEqual([...FACADE_SURFACE].sort());
   });

   // `Package.materialization()` hands out the plan and binding lifecycles
   // narrowed to these members. A bind outside `Package` goes through the
   // facade's `bindCompiled`, which tells its bound-data listeners (index
   // invalidation); the lifecycle's own `bindCompiled`, `publish`,
   // `dispose` and the setters a load writes stay out of reach.
   it("hands out only the listed plan and binding members", () => {
      expect([...PLAN_VIEW_MEMBERS]).toEqual([
         "connectionNames",
         "isStale",
         "lastRefreshFailedTransiently",
         "refresh",
         "whenCurrent",
      ]);
      expect([...BINDING_VIEW_MEMBERS]).toEqual([
         "bindingState",
         "boundManifestKey",
         "forgetKeyUniqueness",
         "getBuildManifestEntries",
         "getFreshCompilerManifest",
         "hasBoundTableNameManifest",
         "hasUnreadDatabaseTables",
         "holdBindingState",
         "markManifestBindFailed",
         "markServingLive",
         "markStoreBound",
         "readDatabaseColumns",
         "recordManifestBound",
         "releaseBindingState",
         "servedTableIds",
         "snapshot",
         "widenedTables",
      ]);
   });
});

/**
 * Every name a module's entry (`code`) exports, sorted: `module:name` for a
 * re-export, `module:*` for an `export *` (`module:* as ns` for a named
 * namespace), and `./index:name` for a declaration exported in place
 * (`export const`, `export function`, a class, type, interface or enum)
 * or a default export.
 */
function entryExportsOf(code: string): string[] {
   const sf = ts.createSourceFile(
      "index.ts",
      code,
      ts.ScriptTarget.Latest,
      true,
   );
   const names: string[] = [];
   for (const statement of sf.statements) {
      if (ts.isExportDeclaration(statement)) {
         const from = statement.moduleSpecifier
            ? (statement.moduleSpecifier as ts.StringLiteral).text
            : "./index";
         const clause = statement.exportClause;
         if (!clause) {
            names.push(`${from}:*`);
         } else if (ts.isNamespaceExport(clause)) {
            names.push(`${from}:* as ${clause.name.text}`);
         } else {
            for (const e of clause.elements) {
               names.push(`${from}:${e.name.text}`);
            }
         }
         continue;
      }
      if (ts.isExportAssignment(statement)) {
         names.push("./index:default");
         continue;
      }
      const exported = ts.canHaveModifiers(statement)
         ? ts
              .getModifiers(statement)
              ?.some((m) => m.kind === ts.SyntaxKind.ExportKeyword)
         : false;
      if (!exported) continue;
      if (ts.isVariableStatement(statement)) {
         for (const d of statement.declarationList.declarations) {
            names.push(`./index:${d.name.getText(sf)}`);
         }
      } else {
         const name = (statement as ts.DeclarationStatement).name;
         names.push(`./index:${name ? name.getText(sf) : "default"}`);
      }
   }
   return names.sort();
}

/**
 * The module's public entry, listed: every name `index.ts` re-exports, by
 * the module it comes from. A name added here is a new door into the
 * module, so it is a reviewed change, as for the facade's surface.
 */
const ENTRY_EXPORTS = [
   "./bind_version:BindFrom",
   "./bind_version:BindReads",
   "./bind_version:BindVersion",
   "./bind_version:BoundVersion",
   "./bind_version:ConnectionNow",
   "./bind_version:addressesNow",
   "./bind_version:boundVersion",
   "./bind_version:withoutPassedKeys",
   "./binding_lifecycle:askStringsLogged",
   "./binding_lifecycle:bindVersion",
   "./binding_lifecycle:noteEntriesWithoutGeneration",
   "./binding_lifecycle:columnsForBind",
   "./binding_lifecycle:logBindOutcome",
   "./domain/binding:addressMoved",
   "./domain/collation:unfinalizedPostgresSQL",
   "./domain/types:FetchedManifest",
   "./domain/types:FreshnessManifest",
   "./domain/types:ManifestPreread",
   "./host:*",
   "./host:OriginDescribe",
   "./ducklake_column_types:ducklakeColumnType",
   "./ducklake_column_types:ducklakeColumnValue",
   "./ducklake_column_types:selectAsStored",
   "./materialization_summary:MaterializationSummary",
   "./materialization_summary:materializationSummary",
   "./package_materialization:PackageMaterialization",
   "./package_warnings:loadVerdictOfPlan",
   "./plan/materialization_config_validation:MaterializationConfigInput",
   "./plan/stored_tables:StoredTables",
   "./domain/binding:Snapshot",
   "./domain/binding:WrittenSaves",
   "./plan/addressing:withheldKeysOf",
   "./plan/addressing:withoutWithheldKeys",
   "./plan/container_warnings:containerWarnings",
   "./plan/container_warnings:containersToRead",
   "./plan/freshness_checks:resolveIndexFreshness",
   "./plan/index_upstreams:unknownUpstreams",
   "./plan/load_gate_text:withNameProblems",
   "./domain/one_plan:plansAnyTable",
   "./text/source_map:sourceChain",
   "./plan_lifecycle:BUILD_PLAN_REFRESH_WAIT_MS",
   "./plan_lifecycle:reportRefusedLoadPlan",
   "./run/cron_evaluator:CronEvaluator",
   "./run/database_column_read:readTableColumns",
   "./run/ducklake_table_stats:readDuckLakeTableStats",
   "./run/extract_catalog:snapshotsChangingTables",
   "./run/manifest_loader:fetchManifestEntries",
   "./run/manifest_loader:isUsableTableName",
   "./run/manifest_loader:LocationNotAFileError",
   "./run/manifest_loader:LocationTooLargeError",
   "./run/manifest_loader:readLocationBounded",
   "./run/manifest_loader:readManifestBytes",
   "./serve/copy_report:CopyReport",
   "./serve/served_copy:ServedColumn",
   "./serve/served_copy:typeDeclaration",
   "./preview_tables:PreviewTables",
   "./preview_tables:fieldsStoredIn",
   "./preview_tables:previewTablesOf",
   "./serve_verdicts:CopiesAsIfBuilt",
   "./serve/string_answers:AskedStrings",
   "./serve/string_answers:StringAnswer",
   "./serve/string_answers:keepingLastStrings",
   "./serve/string_answers:stringCapabilitiesFrom",
   "./serve/string_answers:stringQuestions",
   "./serve/string_answers:stringsAreRead",
   "./run/materialization_build_session:applyLoadSessionSettings",
   "./run/materialization_build_session:CommitOutcomeUnknownError",
   "./run/materialization_build_session:createLocalDataPaths",
   "./run/materialization_build_session:inTransaction",
   "./run/materialization_build_session:isCatalogDestination",
   "./run/materialization_build_session:IsolatedSessionConnection",
   "./run/materialization_build_session:lockDownDestinationSession",
   "./run/materialization_build_session:lostCreateRace",
   "./run/materialization_build_session:pinSessionToUTC",
   "./run/materialization_build_session:removeStaleBuildDirs",
   "./run/materialization_build_session:withIsolatedSession",
   "./run/materialization_scheduler:MaterializationScheduler",
   "./run/materialization_service:MaterializationService",
   "./run/reclaimer:Reclaimer",
   "./run/reclaimer:keptTablesResolverFor",
   "./run/run_telemetry:reportAdoptedPlan",
   "./run/run_telemetry:reportPlanMade",
   "./run/storage_admin:createStorageSchemas",
   "./run/run_history:runStoreBindingResolverFor",
   "./run/live_upstream_types:readLiveUpstreamTypes",
   "./run/table_mark_sql:parseOwnedTableComment",
   "./run/table_metadata_read:ColumnCollations",
   "./run/table_metadata_read:TableStats",
   "./run/table_metadata_read:readColumnCollations",
   "./run/table_metadata_read:readTableStats",
   "./run/table_metadata_read:statsCountRows",
   "./run/target_container_read:readTargetContainers",
   "./run/upstream_schema_read:UpstreamReadFailure",
   "./run/upstream_schema_read:readUpstreamSchemas",
   "./run/warehouse_sql:driverStatements",
   "./run/warehouse_sql:resultField",
   "./run/warehouse_sql:wrappedRows",
   "./serve/bind:connectionMismatch",
   "./serve/bind:connectionsByAddress",
   "./serve/collation/bigquery:DRY_RUN_CANARY_SQL",
   "./serve/collation/bigquery:canaryPassed",
   "./serve/collation/bigquery:dryRunResult",
   "./serve/collation/catalog_io:catalogIO",
   "./simulated_build:SimulationCache",
   "./simulated_build:simulateBuild",
   "./simulation_facts:simulationNoteMessage",
   "./subselect:fromSubselect",
   "./text/generated_files:SynthesizedRuntimeFactory",
   "./written_models:WrittenModel",
   "./written_models:withoutThoseOnKeysOf",
   "./written_models:writtenModelsOf",
];

describe("the module's public entry", () => {
   it("re-exports exactly the listed names", () => {
      expect(
         entryExportsOf(
            fs.readFileSync(path.join(__dirname, "index.ts"), "utf8"),
         ),
      ).toEqual([...ENTRY_EXPORTS].sort());
   });

   it("lists every way a name can leave the entry", () => {
      expect(
         entryExportsOf(
            [
               'export { a, b as c } from "./m";',
               'export type { T } from "./t";',
               'export * from "./all";',
               'export * as ns from "./n";',
               "export const k = 1, j = 2;",
               "export function f() {}",
               "export class C {}",
               "export interface I {}",
               "export type U = string;",
               "export enum E { A }",
               "const local = 1;",
               "export { local };",
               "export default local;",
            ].join("\n"),
         ),
      ).toEqual(
         [
            "./m:a",
            "./m:c",
            "./t:T",
            "./all:*",
            "./n:* as ns",
            "./index:k",
            "./index:j",
            "./index:f",
            "./index:C",
            "./index:I",
            "./index:U",
            "./index:E",
            "./index:local",
            "./index:default",
         ].sort(),
      );
   });
});
