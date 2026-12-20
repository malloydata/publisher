// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The 0.28 annotation codes 0.29.0 renamed to `<route>-<problem>`, kept for
 * one minor: a load failure's `codes` carries each renamed code followed by
 * every 0.28 code it replaces, so a client that matched an old code still
 * matches (deprecation register `annotation-codes-renamed`, removed in
 * 0.30.0). A package warning carries the new code alone.
 *
 * The table writes old codes, which no finding is ever coded with, so the
 * metrics spec's scan of code producers skips this file.
 */

import { PUBLISHER_ROUTES, routeCodeWord } from "./annotation_reader";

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
   "annotation-retired-key": ["freshness-key-unknown"],
   "annotation-unparseable": ["annotation-malformed-route"],
   "annotation-bad-value": ["query-metadata-invalid"],
   "artifact-unparseable": ["report-artifact-unparsed"],
   "artifact-bad-value": ["report-layout-unknown"],
   "artifact-unknown-key": ["report-artifact-property-unknown"],
   "dashboard-bad-value": ["report-dashboard-columns-invalid"],
   "givens-unparseable": ["report-givens-tag-unparsed"],
};

function buildFormerCodeTable(): Map<string, readonly string[]> {
   const table = new Map<string, string[]>();
   const add = (code: string, former: readonly string[]) => {
      const list = table.get(code) ?? [];
      for (const f of former) if (f !== code && !list.includes(f)) list.push(f);
      table.set(code, list);
   };
   for (const [code, former] of Object.entries(RENAMED_ANNOTATION_CODES))
      add(code, former);
   for (const route of Object.keys(PUBLISHER_ROUTES)) {
      if (route === "" || route === "!") continue;
      const word = routeCodeWord(route);
      const own = route.replaceAll("_", "-");
      add(`${word}-misplaced`, [`${word}-invalid`]);
      add(`${word}-multi-declaration`, [`${word}-invalid`]);
      add(`${word}-bad-value`, [`${word}-invalid`]);
      add(`${own}-deprecated`, [`deprecated-${own}`]);
      add(`${word}-near-miss`, [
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
