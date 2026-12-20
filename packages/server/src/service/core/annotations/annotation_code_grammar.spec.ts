// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every annotation finding code is `<route>-<problem>` (0.29.0): the route's
 * code word, an owned tag's name, or `annotation` for a check across routes,
 * and one of the nine problems. A code that is not about an annotation as
 * written is a named exception, listed here with its reason, so a new code
 * either follows the grammar or is added to the list on purpose.
 */
import { describe, expect, it } from "bun:test";
import { ANNOTATION_FINDING_CODES } from "../../../materialization_metrics";
import {
   deprecatedRouteCodes,
   misplacedAndMultiDeclarationCodes,
   placementCodes,
} from "./annotation_placement";
import {
   ANNOTATION_PROBLEMS,
   PUBLISHER_ROUTES,
   nearMissCode,
   nearMissRoutes,
   routeCodeWord,
} from "./annotation_reader";
import { LOAD_CODE_SUBJECTS } from "../../extracts/extract_origin_state";
import { REPORT_TEXT_LINT_CODES } from "../../reports/notebook_lint";
import { REPORT_LINT_CODES } from "../../reports/report_manifest";
import { RENAMED_ANNOTATION_CODES, formerCodes } from "./former_codes";

/** The tags Publisher owns on the `#` route, and the report tags. */
const OWNED_TAG_WORDS = [
   "given-control",
   "drill",
   "dashboard",
   "artifact",
   "givens",
];

/** Codes that are not `<route>-<problem>`, each for the reason given. */
const NAMED_EXCEPTIONS: Readonly<Record<string, string>> = {
   // A valid declaration refused alone; its queries answer live.
   "persist-not-built": "refused alone",
   "persist-view-not-built": "refused alone",
   "persist-query-not-built": "refused alone",
   "materialize-not-built": "refused alone",
   "materialize-view-not-built": "refused alone",
   "materialize-query-not-built": "refused alone",
   "rollup-not-built": "refused alone",
   // Build advisories: a valid declaration that builds, with a cost.
   "materialize-pair-full-refresh": "build advisory",
   "materialize-inline-column-live": "build advisory",
   "materialize-extension-full-refresh": "build advisory",
   "materialize-extension-keeps-moved-rows": "build advisory",
   "incremental-no-merge-key": "build advisory",
   // About the check or two valid declarations, not one note as written.
   "annotation-walk-incomplete": "the check ran out of budget",
   "materialization-table-collision": "two valid sources on one table",
   "rollup-not-mergeable": "a valid rollup over an unmergeable measure",
   // About a key's spelling across forms or lines, not one of the nine.
   "annotation-old-key-form": "an old key form, with its rewrite",
   "annotation-deleted-key-reset": "a key set after its deletion",
   // A publisher.json key, not an annotation, beside materialization-key-unknown.
   "materialization-freshness-key-unknown": "a publisher.json key",
   // Extract declaration codes that name the key or the shape they are
   // about, which collapsing into extract-bad-value would lose (the extracts
   // contract table documents each), and the extract origin-state and build
   // codes, which are about the origin, not the note.
   ...Object.fromEntries(
      [
         "extract-and-stored",
         "extract-destination-unconfigured",
         "extract-in-notebook",
         "extract-into-invalid",
         "extract-merge-key-invalid",
         "extract-not-query",
         "extract-origin-unconfigured",
         "extract-refined",
         "extract-refinement-filters-output",
         "extract-target-duplicate",
         "extract-caller-dependent",
         "extract-connection-identity-incomplete",
         "extract-file-outside-package",
         "extract-key-not-output",
         "extract-origin-unsupported",
         "extract-table-unqualified",
      ].map((code) => [code, "an extract declaration code naming its key"]),
   ),
   ...Object.fromEntries(
      [
         "extract-origin-unreachable",
         "extract-origin-incompatible",
         "extract-type-unmapped",
         "extract-numeric-unconstrained",
         "extract-collation-unacknowledged",
         "extract-collation-unsupported",
         "extract-watermark-unsupported",
      ].map((code) => [code, "about the extract's origin, not the note"]),
   ),
   // Report structure lint: about a report's layout, tiles, blocks and
   // givens wiring, not an annotation's syntax, keys or values.
   ...Object.fromEntries(
      [...REPORT_LINT_CODES, ...REPORT_TEXT_LINT_CODES]
         .filter((code) => code.startsWith("report-"))
         .map((code) => [code, "report structure lint"]),
   ),
};

/**
 * The 0.28 codes these registries held (ANNOTATION_FINDING_CODES,
 * REPORT_LINT_CODES, REPORT_TEXT_LINT_CODES and ExtractDeclarationCode),
 * frozen: each is still written, or a 0.29 code names it as a former code.
 */
const CODES_0_28 = [
   "access-filter-invalid",
   "agent-hidden-invalid",
   "annotation-deleted-key-reset",
   "annotation-gate-near-miss",
   "annotation-malformed-route",
   "annotation-near-miss",
   "annotation-old-key-form",
   "annotation-walk-incomplete",
   "authorize-invalid",
   "carries-invalid",
   "classification-invalid",
   "column-invalid",
   "column-unknown-key",
   "column-unparseable",
   "dashboard-unknown-key",
   "dbmeta-invalid",
   "dbmeta-unknown-key",
   "dbmeta-unparseable",
   "dbt-retired",
   "deprecated-agent-hidden",
   "deprecated-filter",
   "deprecated-filters",
   "doc-invalid",
   "drill-unknown-key",
   "extract-and-stored",
   "extract-destination-unconfigured",
   "extract-in-notebook",
   "extract-into-invalid",
   "extract-invalid",
   "extract-merge-key-invalid",
   "extract-not-query",
   "extract-origin-unconfigured",
   "extract-refined",
   "extract-refinement-filters-output",
   "extract-target-duplicate",
   "extract-unknown-key",
   "extract-unparseable",
   "filter-invalid",
   "filter-unknown-key",
   "filter-unparseable",
   "filters-invalid",
   "freshness-key-unknown",
   "given-control-unknown-key",
   "incremental-no-merge-key",
   "index-invalid",
   "index-retired-key",
   "index-unknown-key",
   "index-unparseable",
   "index-values-retired",
   "ingest-retired",
   "markdown-invalid",
   "materialization-near-miss",
   "materialization-table-collision",
   "materialize-extension-full-refresh",
   "materialize-extension-keeps-moved-rows",
   "materialize-inline-column-live",
   "materialize-invalid",
   "materialize-not-built",
   "materialize-pair-full-refresh",
   "materialize-query-invalid",
   "materialize-query-not-built",
   "materialize-query-unparseable",
   "materialize-retired-key",
   "materialize-unknown-key",
   "materialize-unparseable",
   "materialize-view-invalid",
   "materialize-view-not-built",
   "materialize-view-unparseable",
   "persist-invalid",
   "persist-not-built",
   "persist-query-invalid",
   "persist-query-not-built",
   "persist-query-unparseable",
   "persist-retired",
   "persist-retired-key",
   "persist-unknown-key",
   "persist-unparseable",
   "persist-view-invalid",
   "persist-view-not-built",
   "persist-view-unparseable",
   "preaggregate-retired",
   "query-metadata-invalid",
   "report-annotation-unparsed",
   "report-artifact-on-view",
   "report-artifact-property-unknown",
   "report-artifact-unparsed",
   "report-block-closed-early",
   "report-block-opener-spacing",
   "report-block-swallows-run",
   "report-cells-removed",
   "report-columns-ignored",
   "report-dashboard-columns-invalid",
   "report-dashboard-columns-undeclared",
   "report-dashboard-columns-wide",
   "report-description-below-artifact",
   "report-drill-self-given-missing",
   "report-drill-target-invalid",
   "report-drill-target-missing",
   "report-drill-target-unknown",
   "report-givens-not-enabled",
   "report-givens-not-imported",
   "report-givens-start-not-imported",
   "report-givens-suggest-dimension-missing",
   "report-givens-suggest-incomplete",
   "report-givens-suggest-query-missing",
   "report-givens-suggest-source-missing",
   "report-givens-suggest-source-not-imported",
   "report-givens-tag-unparsed",
   "report-heading-line",
   "report-kind-removed",
   "report-layout-run",
   "report-layout-unknown",
   "report-markdown-attached-nowhere",
   "report-markdown-block-named",
   "report-markdown-block-unnamed",
   "report-markdown-block-unreferenced",
   "report-markdown-nested",
   "report-markdown-opener",
   "report-markdown-opener-text",
   "report-text-after-closer",
   "report-text-block-duplicate",
   "report-text-block-missing",
   "report-tile-colspan-clamped",
   "report-tile-kind-missing",
   "report-tile-layout-ignored",
   "report-tile-past-edge",
   "report-tile-position-invalid",
   "report-tile-property-unread",
   "report-tile-unresolved",
   "report-tiles-missing",
   "report-tiles-overlap",
   "report-unterminated-block",
   "report-view-colspan-invalid",
   "rollup-invalid",
   "rollup-not-a-measure",
   "rollup-not-built",
   "rollup-not-mergeable",
   "rollup-retired-key",
   "rollup-unknown-grain",
   "rollup-unknown-key",
   "rollup-unparseable",
   "secure-invalid",
   "storage-retired",
   "text-retired",
];

const GRAMMAR = (() => {
   const words = new Set<string>(["annotation", ...OWNED_TAG_WORDS]);
   for (const route of Object.keys(PUBLISHER_ROUTES)) {
      if (route === "" || route === "!") continue;
      words.add(routeCodeWord(route));
      // A retired alias reports `-retired` under its own word.
      words.add(route.replace(/_/g, "-"));
   }
   const word = [...words].sort((a, b) => b.length - a.length).join("|");
   return new RegExp(`^(${word})-(${ANNOTATION_PROBLEMS.join("|")})$`);
})();

function registeredCodes(): string[] {
   return [
      ...new Set([
         ...ANNOTATION_FINDING_CODES,
         ...placementCodes(),
         ...misplacedAndMultiDeclarationCodes(),
         ...deprecatedRouteCodes(),
         ...nearMissRoutes().map(nearMissCode),
         ...Object.keys(RENAMED_ANNOTATION_CODES),
         ...REPORT_LINT_CODES,
         ...REPORT_TEXT_LINT_CODES,
         ...Object.keys(LOAD_CODE_SUBJECTS),
      ]),
   ].sort();
}

describe("annotation code grammar", () => {
   it("spells every registered annotation finding code <route>-<problem>, or names it an exception", () => {
      const offenders = registeredCodes().filter(
         (code) => !GRAMMAR.test(code) && !(code in NAMED_EXCEPTIONS),
      );
      expect(offenders).toEqual([]);
   });

   it("lists no exception that already follows the grammar, or that no code is", () => {
      const codes = new Set(registeredCodes());
      for (const code of Object.keys(NAMED_EXCEPTIONS)) {
         expect([code, GRAMMAR.test(code)]).toEqual([code, false]);
         expect([code, codes.has(code)]).toEqual([code, true]);
      }
   });

   it("never names a view or a query in a code", () => {
      const subjects = registeredCodes().filter(
         (code) => /-(view|query)-/.test(code) && !(code in NAMED_EXCEPTIONS),
      );
      expect(subjects).toEqual([]);
   });

   it("keeps every 0.28 code: still written, or a former code of a 0.29 one", () => {
      const written = new Set(registeredCodes());
      const formers = new Set(registeredCodes().flatMap((c) => formerCodes(c)));
      expect(CODES_0_28).toHaveLength(144);
      expect(
         CODES_0_28.filter((c) => !written.has(c) && !formers.has(c)),
      ).toEqual([]);
   });

   it("has one producer of annotation-bad-value, the query_metadata check", () => {
      expect(formerCodes("annotation-bad-value")).toEqual([
         "query-metadata-invalid",
      ]);
   });

   it("has nine problems", () => {
      expect([...ANNOTATION_PROBLEMS].sort()).toEqual([
         "bad-value",
         "deprecated",
         "misplaced",
         "multi-declaration",
         "near-miss",
         "retired",
         "retired-key",
         "unknown-key",
         "unparseable",
      ]);
   });
});
