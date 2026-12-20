// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The 0.28 annotation codes 0.29.0 renamed to `<route>-<problem>`. Inside the
 * server every finding is coded with its new code. Through 0.29.x the wire
 * keeps the 0.28 code primary: where a finding leaves the server (a
 * `loadErrors` entry, a package warning, a compile problem, an error body)
 * its `code`, `codes[0]` and the `[code]` in its message are the 0.28 code,
 * and the new code follows in `codes`, then any other 0.28 code it replaces.
 * 0.30.0 swaps them: the new code is primary and the 0.28 codes go
 * (deprecation register `annotation-codes-renamed`). The
 * `publisher_annotation_findings_total` `code` label follows the wire `code`.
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
 * A finding as it leaves the server through 0.29.x: `code` the 0.28 code
 * (`legacyCode`), `codes` that code, then the new one, then any other 0.28
 * code the new one replaces, and the message's `[code]`s written as 0.28
 * codes. A finding whose code was not renamed keeps its `code`, with
 * `codes: [code]`. A finding with no `code` keeps its fields, its message's
 * `[code]`s still written as 0.28 codes.
 */
export function wireFinding<T extends { code?: string; message?: unknown }>(
   finding: T,
): T & { codes?: string[] } {
   const text = typeof finding.message === "string" ? finding.message : "";
   const message =
      typeof finding.message === "string"
         ? { message: legacyCodedText(finding.message) }
         : {};
   if (finding.code === undefined) return { ...finding, ...message };
   return {
      ...finding,
      ...message,
      code: legacyCode(finding.code, text),
      codes: wireCodes(finding.code, text),
   };
}

/**
 * The `codes` of one finding coded `code` through 0.29.x: its 0.28 code
 * first, then `code` itself when it was renamed, then any other 0.28 code it
 * replaces. `context` is the finding's message line, which tells apart the
 * 0.28 codes one new code merged (see `legacyCode`).
 */
export function wireCodes(code: string, context = ""): string[] {
   return [...new Set([legacyCode(code, context), code, ...formerCodes(code)])];
}

/**
 * The `codes` of a load failure's message through 0.29.x: the code each
 * coded line ends with (`codesOfLines`), in order, as `wireCodes` lists it
 * for its own line, each once.
 */
export function wireCodesOfText(text: string): string[] {
   const codes: string[] = [];
   for (const line of text.split("\n")) {
      const code = / \[([a-z][a-z0-9-]*)\]$/.exec(line)?.[1];
      if (code !== undefined) codes.push(...wireCodes(code, line));
   }
   return [...new Set(codes)];
}

/** `text` with each renamed `[code]` written as its line's 0.28 code. */
export function legacyCodedText(text: string): string {
   return text
      .split("\n")
      .map((line) =>
         line.replace(
            CODE_IN_TEXT,
            (_whole, code: string) => `[${legacyCode(code, line)}]`,
         ),
      )
      .join("\n");
}

const CODE_IN_TEXT = /\[([a-z][a-z0-9-]*)\]/g;

/**
 * The code a finding coded `code` carried on 0.28, which the wire keeps
 * primary through 0.29.x; `code` itself when it was not renamed. Where one
 * new code merged several 0.28 codes, the finding's message (`context`)
 * tells which:
 * - a `-retired-key` code was 0.28's own for every retired key but
 *   `storage=` on a source or a rollup, which was `storage-retired`;
 *   `index-retired-key` was its own except for `refresh=`, which was
 *   `freshness-key-unknown`;
 * - a `-near-miss` code was `<route>-invalid` for a bare tag named for the
 *   route or a reserved route word, and the shared near-miss code
 *   (`materialization-near-miss`, `annotation-gate-near-miss`,
 *   `annotation-near-miss`) for a misspelling;
 * - `rollup-misplaced` was `rollup-not-a-measure` from the rollup planner
 *   and `rollup-invalid` from the placement check.
 * The view and query variants of `materialize-`/`persist-bad-value` and
 * `-unparseable` are not told apart: such a finding is the route's base
 * 0.28 code (`materialize-invalid`, `materialize-unparseable`), and its
 * variant is in `codes` after it.
 */
export function legacyCode(code: string, context = ""): string {
   const former = formerCodes(code);
   if (former.length === 0) return code;
   if (code.endsWith("-retired-key") && SHARED_WITH_0_28.has(code)) {
      if (code === "index-retired-key") {
         return /\brefresh=/.test(context) ? "freshness-key-unknown" : code;
      }
      return /\bstorage=/.test(context) &&
         /#\(extract\)|on a rollup is retired/.test(context)
         ? "storage-retired"
         : code;
   }
   if (code.endsWith("-near-miss")) {
      const invalid = former.find((c) => c.endsWith("-invalid"));
      const shared = former.find((c) => !c.endsWith("-invalid"));
      if (BARE_TAG_NEAR_MISS.test(context) && invalid) return invalid;
      return shared ?? invalid ?? former[0];
   }
   if (code === "rollup-misplaced") {
      return /is not a measure|it goes on a measure/.test(context)
         ? "rollup-not-a-measure"
         : "rollup-invalid";
   }
   if (SHARED_WITH_0_28.has(code)) return code;
   return former[0];
}

/** New codes that 0.28 also wrote, for findings that kept them. */
const SHARED_WITH_0_28 = new Set([
   "materialize-retired-key",
   "persist-retired-key",
   "rollup-retired-key",
   "index-retired-key",
   "materialize-unparseable",
   "persist-unparseable",
]);

/** The message of a bare tag named for a route, or a reserved route word. */
const BARE_TAG_NEAR_MISS =
   /is a render tag named for|uses the reserved route word/;

/** Every 0.28 code the wire can write as a finding's `code` through 0.29.x. */
export function legacyWireCodes(): string[] {
   const table = (formerCodeTable ??= buildFormerCodeTable());
   return [...new Set([...table.values()].flat())];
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
