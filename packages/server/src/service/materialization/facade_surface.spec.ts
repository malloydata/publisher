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
   "annotationFindingWarnings",
   "applyLoadBuildPlan",
   "applySimulation",
   "bind",
   "bindCompiled",
   "incompatibleTables",
   "holdCarriedToContracts",
   "bindingState",
   "holdBindingState",
   "releaseBindingState",
   "boundTables",
   "databaseTableUnreadWarnings",
   "dispose",
   "findingRefusalWarnings",
   "forgetKeyUniqueness",
   "formatInvalidAnnotations",
   "formatInvalidPersistencePolicy",
   "getBuildManifestEntries",
   "getBuildPlan",
   "getExtractPlan",
   "getServedBuildPlan",
   "getFreshCompilerManifest",
   "hasBoundExtractEntries",
   "hasBoundTableNameManifest",
   "hasUnreadDatabaseTables",
   "incrementalPolicyAdvisories",
   "isBuildPlanStale",
   "isBuildPlanUnavailable",
   "recordIndexUpstreams",
   "isHostOwned",
   "lastBuildPlanRefreshFailedTransiently",
   "loadGateText",
   "markBuildPlanStale",
   "markHostOwned",
   "markManifestBindFailed",
   "markManifestBound",
   "markManifestSkippedUnderSimulation",
   "markServingLive",
   "markSimulated",
   "manifestRebindUnchanged",
   "servedTableIds",
   "boundManifestKey",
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
   "planConnectionNames",
   "previewServeVerdicts",
   "pushServedCopyContextToModels",
   "readDatabaseColumns",
   "recordManifestBound",
   "recordStringCapabilitiesAtLoad",
   "refreshBuildPlan",
   "refreshExtractPlan",
   "refusalsPlannedBy",
   "missingContainers",
   "repeatedJoinOneKeyWarnings",
   "reportIncompatible",
   "serveVerdicts",
   "servingSummary",
   "servedCopyWarnings",
   "setDeploymentFacts",
   "setKeptTables",
   "setUnprovenGenerations",
   "simulatedBuild",
   "simulationManifestWarnings",
   "snapshot",
   "unprovenGenerationWarnings",
   "verdictWarnings",
   "verdicts",
   "warnings",
   "whenBuildPlanCurrent",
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
});

/**
 * Every name `index.ts` re-exports, `module:name`, sorted; `module:*` for
 * an `export type *`.
 */
function entryExportsOf(file: string): string[] {
   const sf = ts.createSourceFile(
      file,
      fs.readFileSync(file, "utf8"),
      ts.ScriptTarget.Latest,
      true,
   );
   const names: string[] = [];
   for (const statement of sf.statements) {
      if (!ts.isExportDeclaration(statement)) continue;
      const from = (statement.moduleSpecifier as ts.StringLiteral).text;
      const clause = statement.exportClause;
      if (!clause) {
         names.push(`${from}:*`);
      } else if (ts.isNamedExports(clause)) {
         for (const e of clause.elements) {
            names.push(`${from}:${e.name.text}`);
         }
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
   "./host:*",
   "./host:OriginDescribe",
   "./materialization_summary:MaterializationSummary",
   "./materialization_summary:materializationSummary",
   "./package_materialization:PackageMaterialization",
   "./package_warnings:loadVerdictOfPlan",
   "./plan/addressing:withheldKeysOf",
   "./plan/addressing:withoutWithheldKeys",
   "./plan/load_gate_text:withNameProblems",
   "./plan_lifecycle:BUILD_PLAN_REFRESH_WAIT_MS",
   "./reads/gate_reads:gateReadsOfSource",
   "./reads/gate_reads:queryFilterReadsOfQuery",
   "./run/extract_catalog:snapshotsChanging",
   "./run/manifest_loader:isUsableTableName",
   "./run/materialization_build_session:removeStaleBuildDirs",
   "./run/materialization_scheduler:MaterializationScheduler",
   "./run/materialization_service:MaterializationService",
   "./run/reclaimer:Reclaimer",
   "./run/reclaimer:keptTablesResolverFor",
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
   "./serve/collation/bigquery:bqPathSegments",
   "./serve/collation/bigquery:canaryPassed",
   "./serve/collation/bigquery:dryRunResult",
   "./serve/collation/catalog_io:catalogIO",
   "./serve/collation/postgres:unfinalizedPostgresSQL",
   "./simulated_build:SimulationCache",
   "./simulated_build:simulateBuild",
   "./simulation_facts:simulationNoteMessage",
   "./subselect:fromSubselect",
   "./text/generated_files:SynthesizedRuntimeFactory",
];

describe("the module's public entry", () => {
   it("re-exports exactly the listed names", () => {
      expect(entryExportsOf(path.join(__dirname, "index.ts"))).toEqual(
         [...ENTRY_EXPORTS].sort(),
      );
   });
});
