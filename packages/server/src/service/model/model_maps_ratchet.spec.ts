// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the server hangs on a compiled model.
 *
 * A module-level `WeakMap` or `WeakSet` whose key is a model, or a part of
 * one, lives as long as the model does, and every version that reads the same
 * model reads the same entry. So it may hold only what follows from the model
 * alone. What a version adds (its connections, its bound tables, its files)
 * belongs in the version's facts (`version_facts.ts`), never in such a map.
 *
 * Every such map of the code that handles models is in one list below. A new
 * one fails here until it is in the list it belongs to. A map in a field of an object is not looked at: it goes with
 * its object.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "node:fs";
import * as path from "node:path";
import * as ts from "typescript";

const SRC = path.resolve(import.meta.dir, "../..");

/** Folders whose code handles no model. */
const NOT_SCANNED = [
   "service/connections/",
   "service/duckdb/",
   "service/package_sources/",
   "service/sessions/",
   "service/skills/",
   "test_helpers/",
];

/** Follows from the model alone, or has every other input in its key. */
const OF_THE_MODEL = [
   "service/governance/classification.ts#carriesMemo",
   "service/governance/classification.ts#lineageMemo",
   "service/governance/classification.ts#reachMemo",
   "service/governance/filter_binding_guard.ts#strippedJsonCache",
   "service/materialization/plan/addressing.ts#readsBySource",
   "service/materialization/plan/rollup_plan.ts#scopes",
   "service/materialization/plan/table_reads.ts#readsBySource",
   "service/materialization/reads/stored_upstream.ts#queryKeys",
   "service/materialization/reads/stored_upstream.ts#querySourcesMemo",
   "service/materialization/text/persist_build_ids.ts#buildIds",
   "service/materialization/text/persist_build_ids.ts#malloyModels",
   "service/materialization/text/source_map.ts#SourceMap.memo",
   "service/model/ir/array_query.ts#governsMemo",
   "service/model/ir/declared_notes.ts#fieldAnnotationHolders",
   "service/model/ir/source_graph.ts#definitionSignatures",
   "service/model/ir/source_graph.ts#fieldSignatures",
   "service/model/ir/source_graph.ts#inferredMemo",
   "service/model/ir/source_graph.ts#renamedSignatures",
   "service/model/ir/source_graph.ts#sourcesMemo",
   "service/model/model_annotation_findings.ts#byModelDef",
   "service/model/model_annotation_findings.ts#byNotebookModelDef",
   "service/package/join_bypass.ts#gatesMemo",
];

/** Keyed by something else: a plan, a run, a query's compile, a finding, a connection. */
const NOT_ON_A_MODEL = [
   "duckdb_fatal.ts#killers",
   "mcp/package_scope.ts#HOLDERS",
   "mcp/skills_extension.ts#warnedSkippedSkills",
   "service/extracts/describe_turned_away.ts#TURNED_AWAY",
   "service/extracts/extract_rerooter.ts#rerooters",
   "service/governance/caller_joins.ts#regionMapsCache",
   // By the surface rule, which is the version's, and then by model.
   "service/governance/surface_view.ts#viewDefs",
   "service/governance/surface_view.ts#views",
   // By a caller's own compile, never the served model.
   "service/governance/surface_view.ts#withHeld",
   "service/inputs/verdict.ts#recordedVerdicts",
   "service/materialization/plan/addressing.ts#buildTargets",
   "service/materialization/plan/addressing.ts#presentedSourceIDs",
   "service/materialization/plan/addressing.ts#testAddresses",
   "service/materialization/plan/addressing.ts#unkeyable",
   "service/materialization/plan/addressing.ts#withheldByPlan",
   "service/materialization/run/instructed_build.ts#authorNamedByRun",
   "service/materialization/run/passthrough/bigquery.ts#jobsBySession",
   "service/materialization/run/run_telemetry.ts#reportedRunFailures",
   "service/materialization/run/upstream_schema_read.ts#lastReadings",
   "service/materialization/serve/scope_facts.ts#tablesMemo",
   "service/materialization/serve/served_copy_lanes.ts#compileInputs",
   "service/materialization/serve/served_copy_serve.ts#callerCompiles",
   "service/materialization/serve/served_copy_serve.ts#knownRerootFailures",
   "service/materialization/serve/view_variants.ts#warnedFailures",
   "service/materialization/serve_verdicts.ts#copyGenerations",
   // By the version's own `Model` object, not the compiled model in it.
   "service/materialization/serve_verdicts.ts#sourceMaps",
   "service/model/compile_facts.ts#probeTexts",
   "service/package/load/check_reads.ts#cachedCheckLogged",
   "service/package/load/package_load_pool.ts#connectionGenerations",
   "service/package/load/package_load_pool.ts#pendingExtractAdoptions",
   "service/reports/notebook.ts#cellOffsets",
   "storage/StorageManager.ts#remoteCatalogFailures",
];

const isWeak = (node: ts.Expression | undefined): boolean =>
   node !== undefined &&
   ts.isNewExpression(node) &&
   ["WeakMap", "WeakSet"].includes(node.expression.getText());

/** The weak maps and sets that live as long as the module `text` does, by name. */
function moduleMapsIn(fileName: string, text: string): string[] {
   const names: string[] = [];
   const file = ts.createSourceFile(
      fileName,
      text,
      ts.ScriptTarget.Latest,
      true,
   );
   for (const statement of file.statements) {
      if (ts.isVariableStatement(statement)) {
         for (const d of statement.declarationList.declarations) {
            if (isWeak(d.initializer)) names.push(d.name.getText());
         }
      } else if (ts.isClassDeclaration(statement)) {
         for (const member of statement.members) {
            if (
               ts.isPropertyDeclaration(member) &&
               isWeak(member.initializer) &&
               member.modifiers?.some(
                  (m) => m.kind === ts.SyntaxKind.StaticKeyword,
               )
            ) {
               names.push(`${statement.name?.text}.${member.name.getText()}`);
            }
         }
      }
   }
   return names;
}

function moduleMaps(): string[] {
   return fs
      .readdirSync(SRC, { recursive: true })
      .map((f) => String(f).replaceAll("\\", "/"))
      .filter((f) => !NOT_SCANNED.some((folder) => f.startsWith(folder)))
      .filter((f) => f.endsWith(".ts") && !f.endsWith(".spec.ts"))
      .flatMap((f) => {
         const text = fs.readFileSync(path.join(SRC, f), "utf8");
         if (!/new Weak(Map|Set)/.test(text)) return [];
         return moduleMapsIn(f, text).map((name) => `${f}#${name}`);
      })
      .sort();
}

describe("the maps that hang data on a compiled model", () => {
   it("are each in the list they belong to", () => {
      expect(moduleMaps()).toEqual([...OF_THE_MODEL, ...NOT_ON_A_MODEL].sort());
   });

   it("are found at the top of a module and in static fields, not inside a function or an object", () => {
      expect(
         moduleMapsIn(
            "x.ts",
            `export const a = new WeakMap<object, string>();
const b: WeakMap<
   object, string
> = new WeakMap();
class C {
   private static readonly c = new WeakSet<object>();
   private readonly d = new WeakMap<object, string>();
}
function f() { const seen = new WeakSet<object>(); return seen; }`,
         ),
      ).toEqual(["a", "b", "C.c"]);
   });
});
