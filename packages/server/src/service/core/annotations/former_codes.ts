// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The 0.28 annotation codes 0.29.0 renamed to `<route>-<problem>`, kept for
 * one minor: a load failure's `codes`, and the `codes` of a package warning
 * or a compile problem, carry each renamed code followed by every 0.28 code
 * it replaces, so a client that matched an old code still matches
 * (deprecation register `annotation-codes-renamed`, removed in 0.30.0).
 *
 * The table writes old codes, which no finding is ever coded with, so the
 * metrics spec's scan of code producers skips this file.
 */

import {
   deprecatedRouteCodes,
   misplacedAndMultiDeclarationCodes,
   placementCodes,
} from "./annotation_placement";
import {
   PUBLISHER_ROUTES,
   nearMissCode,
   nearMissRoutes,
   routeCodeWord,
} from "./annotation_reader";

/**
 * A finding with its `codes`: its `code` followed by the 0.28 codes it
 * replaces, as a package warning and a compile problem carry it until 0.30.0.
 * A finding with no `code` is returned as it is.
 */
export function withFindingCodes<
   T extends { code?: string; message?: unknown },
>(finding: T): T & { codes?: string[] } {
   if (finding.code === undefined) return finding;
   return { ...finding, codes: withFormerCodes([finding.code]) };
}

/** `codes` with each renamed code followed by the 0.28 codes it replaces. */
export function withFormerCodes(codes: readonly string[]): string[] {
   return [...new Set(codes.flatMap((code) => [code, ...formerCodes(code)]))];
}

/**
 * The 0.28 codes a 0.29 annotation code replaces, which a load failure's
 * `codes` carries after it until 0.30.0: `materialize-bad-value` replaces
 * `materialize-invalid`, `materialize-view-invalid` and
 * `materialize-query-invalid`. Empty for a code that was not renamed.
 */
export function formerCodes(code: string): readonly string[] {
   return (formerCodeTable ??= buildFormerCodeTable()).get(code) ?? [];
}

let formerCodeTable: Map<string, readonly string[]> | undefined;

/** The materialization routes, whose near misses were one code in 0.28. */
const MATERIALIZATION_CODE_WORDS = new Set([
   "persist",
   "materialize",
   "extract",
   "rollup",
   "preaggregate",
   "column",
]);

/** Every renamed annotation code, with the 0.28 codes it replaces. */
export const RENAMED_ANNOTATION_CODES: Readonly<
   Record<string, readonly string[]>
> = {
   "materialize-bad-value": [
      "materialize-invalid",
      "materialize-view-invalid",
      "materialize-query-invalid",
   ],
   "materialize-unparseable": [
      "materialize-view-unparseable",
      "materialize-query-unparseable",
   ],
   "persist-bad-value": [
      "persist-invalid",
      "persist-view-invalid",
      "persist-query-invalid",
   ],
   "persist-unparseable": [
      "persist-view-unparseable",
      "persist-query-unparseable",
   ],
   "materialize-retired-key": ["storage-retired"],
   "persist-retired-key": ["storage-retired"],
   "rollup-retired-key": ["storage-retired"],
   "rollup-misplaced": ["rollup-not-a-measure"],
   "rollup-bad-value": ["rollup-invalid", "rollup-unknown-grain"],
   // 0.28's one code for three findings, each its own route's now.
   "annotation-retired-key": ["freshness-key-unknown"],
   "index-retired-key": ["freshness-key-unknown"],
   "materialization-freshness-key-unknown": ["freshness-key-unknown"],
   "annotation-unparseable": ["annotation-malformed-route"],
   "annotation-bad-value": ["query-metadata-invalid"],
   "artifact-unparseable": ["report-artifact-unparsed"],
   "artifact-bad-value": ["report-layout-unknown"],
   "artifact-unknown-key": ["report-artifact-property-unknown"],
   "dashboard-bad-value": ["report-dashboard-columns-invalid"],
   "givens-unparseable": ["report-givens-tag-unparsed"],
};

/** The `-bad-value` codes a route's own checks write, beside the registry's. */
const ROUTE_BAD_VALUE_CODES = [
   "materialize-bad-value",
   "persist-bad-value",
   "rollup-bad-value",
   "index-bad-value",
   "column-bad-value",
   "filter-bad-value",
   "extract-bad-value",
   "extract-misplaced",
   "filter-misplaced",
   "authorize-bad-value",
   "access-filter-bad-value",
];

function buildFormerCodeTable(): Map<string, readonly string[]> {
   const table = new Map<string, string[]>();
   const add = (code: string, former: readonly string[]) => {
      const list = table.get(code) ?? [];
      for (const f of former) if (f !== code && !list.includes(f)) list.push(f);
      table.set(code, list);
   };
   for (const [code, former] of Object.entries(RENAMED_ANNOTATION_CODES))
      add(code, former);
   // A route's family entries cover only the codes something writes.
   const emitted = new Set<string>([
      ...placementCodes(),
      ...misplacedAndMultiDeclarationCodes(),
      ...deprecatedRouteCodes(),
      ...nearMissRoutes().map(nearMissCode),
      ...ROUTE_BAD_VALUE_CODES,
   ]);
   const addEmitted = (code: string, former: readonly string[]) => {
      if (emitted.has(code)) add(code, former);
   };
   for (const route of Object.keys(PUBLISHER_ROUTES)) {
      if (route === "" || route === "!") continue;
      const word = routeCodeWord(route);
      const own = route.replaceAll("_", "-");
      addEmitted(`${word}-misplaced`, [`${word}-invalid`]);
      addEmitted(`${word}-multi-declaration`, [`${word}-invalid`]);
      addEmitted(`${word}-bad-value`, [`${word}-invalid`]);
      addEmitted(`${own}-deprecated`, [`deprecated-${own}`]);
      addEmitted(`${word}-near-miss`, [
         `${word}-invalid`,
         MATERIALIZATION_CODE_WORDS.has(word)
            ? "materialization-near-miss"
            : word === "authorize" || word === "access-filter"
              ? "annotation-gate-near-miss"
              : "annotation-near-miss",
      ]);
   }
   return table;
}
