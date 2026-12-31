// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a compiled model serves, and the load-time checks that refuse it. One
 * function for both load paths (the package-load worker and `Model.create`),
 * so the two cannot drift. Worker-safe: it logs nothing, and returns the
 * non-fatal findings for the caller to report.
 */
import {
   isSourceDef,
   type Model as MalloyModel,
   type ModelMaterializer,
} from "@malloydata/malloy";
import * as Malloy from "@malloydata/malloy-interfaces";
import {
   recordAuthorizeAdmitAllGate,
   recordRowLevelGateRejected,
} from "../governance/authorize_metrics";
import {
   assertNoLegacyStringGate,
   assertNoMisplacedAuthorizeAnnotations,
   findLegacyStringGates,
   validateAuthorizeProbes,
} from "../governance/authorize";
import { assertModelTagCopies } from "../core/annotations/tag_copies";
import { type FilterDefinition } from "../governance/filter";
import {
   assertAuthorizeGrammarValid,
   assertNoRetiredRouteMarkers,
   collectRetiredRouteMarkers,
   computeGivenDeclaredTypes,
} from "../governance/gate_classification";
import {
   validateSourceLineGateGivenUsage,
   type ExpandableRefSummary,
} from "../governance/gate_dimension";
import {
   attachSuggestGivenNames,
   gateGivenSource,
   malloyGivensToApi,
   suggestGivenLookup,
   type MalloyGiven,
   type MalloyGivenApi,
} from "../governance/given";
import { walkForLoadChecks } from "../governance/load_walk";
import { assertNoSqlEmbedsOfGatedSources } from "../governance/sql_embed_gates";
import {
   collectSourceInfos,
   extractQueriesFromModelDef,
   extractSourcesFromModelDef,
   type ExtractedQuery,
   type ExtractedSource,
} from "./source_extraction";

export interface CheckedModel {
   sources: ExtractedSource[];
   queries: ExtractedQuery[];
   filterMap: Map<string, FilterDefinition[]>;
   givens: MalloyGivenApi[] | undefined;
   /** Every source this file can resolve; see `collectSourceInfos`. */
   sourceInfos: Malloy.SourceInfo[];
   /** Non-fatal gate findings: the model still serves, the caller reports them. */
   warnings: GateLoadWarning[];
   /**
    * Each gated entry point's gate field paths, from its row-level probe:
    * the gate compiled as a synthetic `where:`, so the columns it reads are
    * exact (docs/inputs.md, §2). Read by the version's inferred contract.
    */
   gateUsage: Map<string, string[][]>;
}

/**
 * The package warning code of each non-fatal gate finding at load:
 * `row-level-gate-unexpressible`, an inherited gate this entry point cannot
 * express, so it denies every request; `row-level-gate-reads-no-given`, a
 * gate that reads no given, a fixed predicate rather than an access rule;
 * `row-level-gate-negated-membership`, a gate that negates a membership test,
 * which an empty given turns into match-all; `row-level-gate-unchecked`, a
 * gate nested too deeply for that check to finish, so it was not made.
 */
export const GATE_LOAD_WARNING_CODES = {
   entry_point_unexpressible: "row-level-gate-unexpressible",
   source_line_gate_no_given_reference: "row-level-gate-reads-no-given",
   source_line_gate_negated_membership: "row-level-gate-negated-membership",
   source_line_gate_unchecked: "row-level-gate-unchecked",
} as const;

/** One non-fatal gate finding at load, as the package's warnings carry it. */
export interface GateLoadWarning {
   sourceName: string;
   code: (typeof GATE_LOAD_WARNING_CODES)[keyof typeof GATE_LOAD_WARNING_CODES];
   message: string;
}

/**
 * Extract `compiled`'s served shape and run every load-time check on it.
 * Throws on a check that refuses the model (it becomes the model's
 * compilation error); records the gate metrics as it goes.
 *
 * Order matters: a retired marker and a misplaced `#(authorize)` are checked
 * before the gates themselves, so each mistake gets its own message.
 */
export async function extractCheckedModel(
   materializer: ModelMaterializer,
   compiled: MalloyModel,
   onFilterParseError?: (sourceName: string, err: unknown) => void,
   /** `false` for a check that loads nothing (a compile), so the load's gate metrics count loads only. */
   {
      recordMetrics = true,
      throwWhenRanOut = false,
   }: {
      recordMetrics?: boolean;
      /** See {@link validateAuthorizeProbes} and {@link parseFilterNotes}. */
      throwWhenRanOut?: boolean;
   } = {},
): Promise<CheckedModel> {
   const rejected = recordMetrics ? recordRowLevelGateRejected : () => {};
   const admitAll = recordMetrics ? recordAuthorizeAdmitAllGate : () => {};
   const modelDef = compiled._modelDef;
   // What the checks that read the whole model have to look at.
   const walk = walkForLoadChecks(modelDef);
   assertModelTagCopies(compiled.modelAnnotations, walk.referring);
   // Malloy's `Model.givens` already collapses import inheritance.
   const malloyGivens = Array.from(compiled.givens.values());
   const givens =
      malloyGivens.length > 0
         ? malloyGivensToApi(malloyGivens as MalloyGiven[])
         : undefined;

   // The model's `##` notes at every level of its import lineage.
   const modelNotes = compiled.modelAnnotations.texts();
   const extracted = extractSourcesFromModelDef(
      modelDef,
      givens,
      onFilterParseError,
      modelNotes,
      throwWhenRanOut,
   );
   const { sources, authorizeMap, authorizeOwnNotes } = extracted;
   // Now that each source's EFFECTIVE gate is known, say which givens each
   // `suggest` needs in its request. In place, so the copies on `sources` see it.
   attachSuggestGivenNames(
      givens,
      suggestGivenLookup(
         modelDef,
         (name) => gateGivenSource(sources, name),
         new Set((givens ?? []).map((given) => given.name)),
      ),
   );
   const { queries, misplacedAuthorize: misplacedOnQueries } =
      extractQueriesFromModelDef(modelDef);

   // A retired route marker (e.g. `#(partition)`) is enforced by nothing.
   if (walk.retiredRoute) {
      assertNoRetiredRouteMarkers(
         collectRetiredRouteMarkers(modelDef, modelNotes),
      );
   }
   // A misplaced `#(authorize)` (on a `query:` or a field) is enforced by
   // nothing and would fail OPEN.
   assertNoMisplacedAuthorizeAnnotations([
      ...extracted.misplacedAuthorize,
      ...misplacedOnQueries,
   ]);
   // Presence-based `authorizeOwnNotes`, not the attributed map: a refusal
   // must not narrow (see `extractSourcesFromModelDef`).
   const legacyStringGates = findLegacyStringGates(authorizeOwnNotes);
   legacyStringGates.forEach(() => rejected("legacy_string_gate"));
   assertNoLegacyStringGate(legacyStringGates);
   assertAuthorizeGrammarValid(
      modelDef,
      authorizeMap,
      authorizeOwnNotes,
      computeGivenDeclaredTypes(givens),
      (_sourceName, route) => admitAll(route),
      extracted.attributedAuthorizeOwnNotes,
   );
   // A `sql()` that embeds a gated source reads it with no gate enforced.
   // After the grammar check, so a malformed gate gets its own message.
   if (walk.sqlEmbed) assertNoSqlEmbedsOfGatedSources(modelDef);

   const warnings: CheckedModel["warnings"] = [];
   const gateUsage: CheckedModel["gateUsage"] = new Map();
   // Probe-compiles every entry point's gate, so an unknown given or field
   // fails at load, not on first request. An inherited gate this entry point
   // cannot express only warns: every query against it is denied.
   await validateAuthorizeProbes(materializer, {
      authorizeMap,
      authorizeOwnNotes: extracted.attributedAuthorizeOwnNotes,
      onRowLevelGateRejected: rejected,
      throwWhenRanOut,
      onRowLevelGateUnexpressible: (sourceName, detail) => {
         warnings.push({
            sourceName,
            code: GATE_LOAD_WARNING_CODES.entry_point_unexpressible,
            message: `Row-level #(access_filter) gate not expressible at this entry point ("${sourceName}"); every query against it will be denied: ${detail}`,
         });
      },
      // Runs at EVERY entry point whose probe compiled, so `sourceName` may be
      // an inheritor; `modelDef.contents[sourceName]` is the struct the probe
      // was grafted onto.
      onOwnRowLevelConditionCompiled: (sourceName, condition, route) => {
         gateUsage.set(sourceName, [
            ...(gateUsage.get(sourceName) ?? []),
            ...gateFieldPaths(condition.refSummary),
         ]);
         const struct = modelDef.contents[sourceName];
         if (!struct || !isSourceDef(struct)) return;
         validateSourceLineGateGivenUsage(
            sourceName,
            route,
            struct,
            condition.refSummary as ExpandableRefSummary | undefined,
            condition.e,
            compiled.givens,
            modelDef,
            (cause, detail) => {
               rejected(cause);
               warnings.push({
                  sourceName,
                  code: GATE_LOAD_WARNING_CODES[cause],
                  // The code names the finding; the detail says what was
                  // found, or, for a gate too deep to scan, that it could
                  // not be checked.
                  message: `#(${route}) gate warning on "${sourceName}": ${detail}`,
               });
            },
         );
      },
   });

   return {
      sources,
      queries,
      filterMap: extracted.filterMap,
      givens,
      sourceInfos: collectSourceInfos(modelDef),
      warnings,
      gateUsage,
   };
}

/** The field paths a compiled gate condition's reference summary names. */
function gateFieldPaths(refSummary: unknown): string[][] {
   const usage = (refSummary as { fieldUsage?: unknown } | undefined)
      ?.fieldUsage;
   if (!Array.isArray(usage)) return [];
   return usage
      .map((u) => (u as { path?: unknown }).path)
      .filter(
         (p): p is string[] =>
            Array.isArray(p) &&
            p.length > 0 &&
            p.every((s) => typeof s === "string"),
      );
}
