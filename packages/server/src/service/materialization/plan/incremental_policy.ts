// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The gate for a source's INCREMENTAL declaration, plus advisory findings.
 *
 * STRICT everywhere a package is admitted for an INVALID declaration:
 * publish/PATCH answer a 400 with these messages, and a package LOAD fails
 * the same way (see Package.loadViaWorker). A VALID declaration this
 * deployment cannot honour (rules 6, 7 and 12) refuses that source alone
 * instead ({@link incrementalUnbuildableReason}).
 * Unlike the persistence-policy gate, load is not lenient: a package can reach a
 * worker without the publish endpoint, and a rejection nobody sees means a
 * silent full rebuild forever. Advisories never block; they ride the package's
 * warnings array.
 *
 * The build path relies on this gate: `refresh=` may appear on unvalidated
 * packages, and without it a bare `refresh="incremental"` would be silently
 * incremental-eligible.
 *
 * Every rule reads the EFFECTIVE MERGED tag (see resolveIncrementalDeclaration),
 * which is why several messages offer `-watermark`: an inheriting child removes
 * a key by negating it.
 *
 * Surface: `incrementalPolicyRejections` (the gate) and
 * `incrementalPolicyAdvisories` (the warnings), each over one
 * {@link IncrementalPolicySource} per source, read by the facade; `package.ts`
 * reads the advisory code `INCREMENTAL_NO_MERGE_KEY_CODE`. Pure: it reads
 * resolved declarations (`incremental_declaration.ts`) and the dialect
 * capability table, and runs nothing.
 */

import { components } from "../../../api";
import {
   capabilitiesOf,
   describeDialects,
   dialectsWith,
} from "../domain/dialect";
import { DURATION_UNIT_TEXT } from "../domain/freshness";
import type {
   IncrementalDeclaration,
   ResolvedName,
} from "../domain/incremental";

type ApiPackage = components["schemas"]["Package"];
type ApiPackageWarning = NonNullable<ApiPackage["warnings"]>[number];

/** One source's inputs to the gate. */
export interface IncrementalPolicySource {
   /**
    * The author's source name: for a persisted view, the source the view is
    * declared on, never the generated build source's name.
    */
   sourceName: string;
   /** For a persisted view, the author's view name on {@link sourceName}. */
   viewName?: string;
   /** Package-relative model path, for the warning's `model` field. */
   modelPath?: string;
   /** The source's Malloy dialect name (`postgres`, `standardsql`, …). */
   dialect?: string;
   /** The source's `#@ persist storage=` destination, when it declares one. */
   storageDestination?: string;
   /**
    * The source's content address, for {@link sharedAddressAdvisories}; absent
    * when the plan could not report it, which silences that check.
    */
   sourceEntityId?: string;
   declaration: IncrementalDeclaration;
   /** The code an invalid declaration fails the load under, by its route. */
   invalidCode?: string;
}

const MODE = `refresh="incremental"`;

/** How a message names the declaration: the author's source, or view. */
function declaredOn(source: IncrementalPolicySource): string {
   const route =
      source.invalidCode === "materialize-invalid"
         ? "#(materialize)"
         : "#@ persist";
   // malloy-text: names quoted in a rejection message, not generated Malloy
   return source.viewName === undefined
      ? `${route} source "${source.sourceName}"`
      : `#@ persist on view "${source.viewName}" of source "${source.sourceName}"`;
}

/** A warning's `subject`, as a persisted view's other findings write it. */
function subjectOf(source: IncrementalPolicySource): string {
   return source.viewName === undefined
      ? source.sourceName
      : `${source.sourceName} -> ${source.viewName}`;
}

/** `"a", "b"` for a message. */
function quoteList(names: string[]): string {
   return names.map((n) => `"${n}"`).join(", ");
}

/** The declared names that did not resolve to an output column. */
function unresolved(names: (ResolvedName | undefined)[]): ResolvedName[] {
   return names.filter(
      (n): n is ResolvedName => n !== undefined && n.kind === "unresolved",
   );
}

/** The declared names that resolved to an `aggregate:`-produced column. */
function aggregateBacked(names: (ResolvedName | undefined)[]): ResolvedName[] {
   return names.filter(
      (n): n is ResolvedName => n !== undefined && n.kind === "aggregate",
   );
}

function malformedMessage(
   where: string,
   key: string,
   problem: string,
   detail: string | undefined,
): string {
   if (key === "lookback" && (problem === "array" || problem === "empty")) {
      return (
         `${where} declares lookback=${problem === "array" ? "[…] as a tag ARRAY" : '"" (empty)'}. ` +
         `Write ONE quoted duration, such as lookback="2 days", or remove the ` +
         `key (use -lookback to strip one inherited from a parent source).`
      );
   }
   switch (problem) {
      case "array":
         return (
            `${where} declares ${key}=[…] as a tag ARRAY. Write ONE quoted ` +
            `string instead: ${key}="order_date"` +
            (key === "merge_key"
               ? `, and separate a compound key with commas inside that one ` +
                 `string — merge_key="order_id, region".`
               : `.`) +
            ` An array value is dropped from the annotation's scalar fields, so ` +
            `the key would otherwise read as undeclared.`
         );
      case "empty":
         return (
            `${where} declares ${key}="" (empty). Name an output dimension of ` +
            `the source, or remove the key (use -${key} to strip one inherited ` +
            `from a parent source).`
         );
      case "empty-entry":
         return (
            `${where} declares a merge_key= list with an empty entry (e.g. ` +
            `merge_key="order_id,,region"). Remove the stray comma — an empty ` +
            `entry would silently narrow row identity to fewer columns than ` +
            `intended.`
         );
      case "duplicate":
         return (
            `${where} declares merge_key= with "${detail}" repeated. List each ` +
            `dimension once.`
         );
      default:
         return `${where} declares an unusable ${key}= value.`;
   }
}

/**
 * Every incremental-declaration REJECTION for one package's sources, in source
 * order then rule order. A non-empty result fails a publish.
 */
export function incrementalPolicyRejections(
   sources: IncrementalPolicySource[],
): string[] {
   const rejections: string[] = [];
   for (const source of sources) {
      rejections.push(...judgeSource(source).invalid);
   }
   return rejections;
}

/**
 * Why a VALID incremental declaration cannot be built incrementally here
 * (rules 6, 7 and 12: the dialect cannot bound or merge a delta, or a window
 * field would be recomputed wrongly), or undefined when it can, or when the
 * declaration is invalid (an invalid one fails the load instead). Such a
 * source is refused alone: not built, answered live, and the package loads.
 */
export function incrementalUnbuildableReason(
   source: IncrementalPolicySource,
): string | undefined {
   const { invalid, unbuildable } = judgeSource(source);
   return invalid.length === 0 && unbuildable.length > 0
      ? unbuildable.join("; ")
      : undefined;
}

/**
 * The rejections of a declaration's own keys, read as written with no
 * compiled source (rules 4, 5, 1, 3 and 2): a refresh mode that is not one,
 * a malformed value, and each broken link of the chain merge_key ⇒
 * watermark ⇒ incremental. `where` names the declaration, as the message's
 * subject. The first rules {@link incrementalPolicyRejections} runs, and the
 * ones a source with no build source (an unbound parameter) is judged by, so
 * an incoherent declaration fails the load whatever else refuses it.
 */
export function incrementalDeclarationRejections(
   where: string,
   d: Pick<
      IncrementalDeclaration,
      | "refresh"
      | "incremental"
      | "invalidRefresh"
      | "declaredWatermark"
      | "declaredMergeKey"
      | "declaredLookback"
      | "malformed"
   >,
): string[] {
   const out: string[] = [];
   // Rule 4: the mode itself must be one of the two known values. Checked first
   // because a misspelled mode is why the coherence rules below see no mode.
   if (d.invalidRefresh !== undefined) {
      out.push(
         `${where} declares refresh=${JSON.stringify(d.invalidRefresh)}, which ` +
            `is not a refresh mode. Use refresh="full" (the default: rebuild the ` +
            `whole table) or refresh="incremental" (advance it by a bounded ` +
            `delta). The value is case-sensitive.`,
      );
   }

   // Rule 5: malformed key VALUES, from the raw tag — otherwise the array form
   // would misdiagnose as rule 2's "no watermark declared".
   for (const m of d.malformed) {
      out.push(malformedMessage(where, m.key, m.problem, m.detail));
   }

   // ── The coherence chain: merge_key ⇒ watermark ⇒ incremental ──────────
   // Each broken link gets its own message, because each has a different fix.

   // Rule 1: a key that only means something in incremental mode, on a source
   // that is not in it.
   if (
      !d.incremental &&
      (d.declaredWatermark || d.declaredMergeKey || d.declaredLookback)
   ) {
      const keys = [
         d.declaredWatermark ? "watermark=" : undefined,
         d.declaredMergeKey ? "merge_key=" : undefined,
         d.declaredLookback ? "lookback=" : undefined,
      ].filter((k): k is string => k !== undefined);
      out.push(
         `${where} declares ${keys.join(" and ")} but is not ${MODE}` +
            (d.refresh
               ? ` (it declares refresh=${JSON.stringify(d.refresh)})`
               : "") +
            `. These keys describe how an INCREMENTAL refresh advances the ` +
            `table and are ignored by a full rebuild. Either add ${MODE}, or ` +
            `remove the key — and if the key is inherited from a parent source, ` +
            `strip it with a negation (e.g. -watermark), since removing the ` +
            `parent's key is not an option from the child.`,
      );
   }

   // Rule 3: merge_key= without watermark=, in ANY mode. Distinct from rule 2 so
   // the message can state the whole chain.
   if (d.declaredMergeKey && !d.declaredWatermark) {
      out.push(
         `${where} declares merge_key= without watermark=. The declaration is a ` +
            `chain: merge_key= needs watermark=, and watermark= needs ${MODE}. ` +
            `merge_key= only says how to match a row the delta rewrites; ` +
            `watermark= is what BOUNDS the delta in the first place, so a merge ` +
            `key on its own has no range to apply. Declare all three, or none.`,
      );
   }

   // Rule 2: the mode without the one key it cannot work without.
   if (d.incremental && !d.declaredWatermark) {
      out.push(
         `${where} declares ${MODE} but no watermark=. An incremental refresh ` +
            `derives its range from a monotone non-decreasing output dimension, ` +
            `so name one: watermark="order_date". Without it there is no ` +
            `boundary to advance and nothing to bound the delta.`,
      );
   }

   return out;
}

/**
 * {@link incrementalDeclarationRejections} of one source, named as the gate
 * names it: the rules a source refused before it is built is judged by.
 */
export function writtenDeclarationRejections(
   source: IncrementalPolicySource,
): string[] {
   return incrementalDeclarationRejections(
      declaredOn(source),
      source.declaration,
   );
}

/**
 * A source's incremental rules, split by outcome: `invalid` (the
 * declaration says something wrong; it fails the load) and `unbuildable`
 * (valid, but this deployment cannot honour it; the source is refused alone).
 */
function judgeSource(source: IncrementalPolicySource): {
   invalid: string[];
   unbuildable: string[];
} {
   const { declaration: d } = source;
   const where = declaredOn(source);
   const out: string[] = [];
   const unbuildable: string[] = [];

   out.push(...incrementalDeclarationRejections(where, d));

   // The remaining rules are about machinery; on a non-incremental source rule 1
   // has already named the real problem.
   if (!d.incremental) return { invalid: out, unbuildable };

   // Rule 6: a SOURCE dialect the publisher can derive a bounded range for (a
   // literal for every watermark type plus a frontier probe). An allowlist, not
   // a capability probe: a delta writes into a serving table, so an unproven
   // engine must read as no. The source's dialect, not the table's — the
   // warehouse expresses the range; where the DML lands is checked separately
   // (see the `incrementalTargetDml` capability).
   const dialect = source.dialect ?? "";
   if (!capabilitiesOf(dialect).incrementalSourceRange) {
      unbuildable.push(
         `it declares ${MODE}, which is not supported on dialect ` +
            `"${dialect || "unknown"}". Incremental refresh reads a bounded ` +
            `watermark range out of the source and applies it transactionally, ` +
            `so it is enabled only where the publisher has proven both: ` +
            `${describeDialects(dialectsWith("incrementalSourceRange"))}. Use ` +
            `refresh="full" to build it; the supported set widens in a later ` +
            `release`,
      );
   } else if (d.declaredMergeKey && !capabilitiesOf(dialect).merge) {
      // Rule 7: distinct from rule 6 though currently subsumed by it, so the
      // two can widen independently.
      unbuildable.push(
         `it declares merge_key=, which needs a MERGE statement that ` +
            `dialect "${dialect}" does not have. Remove merge_key= to replace ` +
            `the watermark range instead of merging by row identity`,
      );
   }

   // Rule 8: a name that is not a column of the compiled output schema — a typo,
   // a rename that moved on, or a derived dimension that compiles and queries but
   // is never materialized.
   const dangling = unresolved([d.watermark, ...d.mergeKeys]);
   if (dangling.length > 0) {
      out.push(
         `${where} declares ${quoteList(dangling.map((n) => n.name))} which ` +
            `${dangling.length === 1 ? "is not" : "are not"} ` +
            `${dangling.length === 1 ? "a column" : "columns"} of the source's ` +
            `materialized output. Available: ${quoteList(d.outputColumns)}. Note ` +
            `that a derived dimension: on a table-backed source is queryable but ` +
            `NOT materialized, so it cannot be a watermark or merge key.`,
      );
   }

   // Rule 11: a name that resolved to an aggregate-produced column.
   const aggregates = aggregateBacked([d.watermark, ...d.mergeKeys]);
   if (aggregates.length > 0) {
      out.push(
         `${where} declares ${quoteList(aggregates.map((n) => n.name))} which ` +
            `${aggregates.length === 1 ? "is" : "are"} produced by aggregate: in ` +
            `the source's query. An aggregate is a measured VALUE of a row, not ` +
            `an identity or an arrival order: it changes when new input lands, so ` +
            `it can neither bound a delta nor match a row. Name a group_by: ` +
            `dimension instead.`,
      );
   }

   // Rule 10: nothing to build a `<` range from (struct/array columns land in
   // rule 8, since they never reach the output schema).
   if (
      d.watermark !== undefined &&
      d.watermark.kind !== "unresolved" &&
      !d.watermarkOrderable
   ) {
      out.push(
         `${where} declares watermark="${d.watermark.name}", of type ` +
            `${d.watermark.malloyType}, which has no ordering to build a range ` +
            `from. A watermark must be a date, timestamp, number or string ` +
            `dimension that only moves forward.`,
      );
   }

   // Rule 9: a merge_key= that repeats the watermark.
   if (d.watermarkInMergeKeys && d.watermark !== undefined) {
      out.push(
         `${where} declares merge_key= including the watermark dimension ` +
            `"${d.watermark.name}". Row identity must be independent of the ` +
            `watermark: a row restated with a LATER watermark value would not ` +
            `match its predecessor, so it would be inserted alongside the old ` +
            `row rather than replacing it — the failure merge_key= exists to ` +
            `prevent. List only the identity dimensions.`,
      );
   }

   out.push(...lookbackRejections(d, where));

   // Rule 12: any window field. Conservative on purpose; the message states the
   // eventual criterion.
   if (d.calculateFields.length > 0) {
      unbuildable.push(
         `it declares ${MODE} but computes ` +
            `${quoteList([...new Set(d.calculateFields)])} with calculate:. A ` +
            `window function is not supported on an incremental source yet: a ` +
            `delta recomputes only rows inside its range, so a frame that reaches ` +
            `outside that range assigns already-materialized rows values that ` +
            `later data changes, below the range start where no delta ever ` +
            `rewrites them. Frames strictly BACKWARD along the watermark ordering ` +
            `are stable and will become legal; every other frame will not. Use ` +
            `refresh="full", or move the window computation into the query that ` +
            `reads this source (plain non-additive aggregates like ` +
            `count_distinct are fine: a delta recomputes whole output rows from ` +
            `full input and never merges partial aggregates)`,
      );
   }

   return { invalid: out, unbuildable };
}

/** The longest `lookback=` a source may declare: 365 days. */
export const MAX_LOOKBACK_SECONDS = 365 * 86_400;

/**
 * Rule 13: `lookback=` moves a delta's start back by a duration, below the
 * newest stored watermark, and re-reads rows the table already holds. A
 * duration is time, so the watermark must be a date or timestamp, and the
 * rows read again must be matched to their stored copies by row identity.
 * At most {@link MAX_LOOKBACK_SECONDS}: past it a bound would leave the
 * range a date can hold, and every refresh would re-read a year anyway.
 */
function lookbackRejections(
   d: IncrementalDeclaration,
   where: string,
): string[] {
   if (d.lookback === undefined) return [];
   const out: string[] = [];
   if (
      d.lookback.seconds !== undefined &&
      d.lookback.seconds > MAX_LOOKBACK_SECONDS
   ) {
      out.push(
         `${where} declares lookback=${JSON.stringify(d.lookback.text)}, ` +
            `longer than the most it takes, 365 days. Every refresh re-reads ` +
            `its whole lookback; to recompute that much history, rebuild the ` +
            `table (reseed) instead.`,
      );
   }
   if (d.lookback.seconds === undefined) {
      out.push(
         `${where} declares lookback=${JSON.stringify(d.lookback.text)}, ` +
            `which is not a duration. Write a positive whole number and one ` +
            `unit of ${DURATION_UNIT_TEXT}, such as lookback="2 days" or ` +
            `lookback="36h".`,
      );
   }
   if (!d.declaredMergeKey) {
      out.push(
         `${where} declares lookback= without merge_key=. lookback= re-reads ` +
            `rows the table already holds, below the newest stored ` +
            `watermark, and merge_key= is what matches each one to its stored ` +
            `copy instead of applying it again. Declare merge_key= with the ` +
            `row's identity dimensions, or remove lookback=.`,
      );
   }
   const watermark = d.watermark;
   if (
      watermark !== undefined &&
      watermark.kind !== "unresolved" &&
      watermark.malloyType !== "date" &&
      watermark.malloyType !== "timestamp"
   ) {
      out.push(
         `${where} declares lookback= with watermark="${watermark.name}", of ` +
            `type ${watermark.malloyType}. lookback= is a span of time, so it ` +
            `needs a date or timestamp watermark; a ${watermark.malloyType} ` +
            `watermark's delta already starts at the newest value the source ` +
            `held at the last refresh. Remove lookback=.`,
      );
   }
   return out;
}

/**
 * The declaration facts the covered_through ledger RECORDS, as one comparable
 * string. Only the recorded set: a difference the ledger does not store costs
 * nothing, so it should not fire an advisory.
 */
function recordedLineage(d: IncrementalDeclaration): string {
   const watermark = d.watermark;
   return [
      d.incremental ? "incremental" : "full",
      watermark?.name ?? "",
      watermark && watermark.kind !== "unresolved" ? watermark.malloyType : "",
      d.strategy ?? "",
      d.mergeKeys.map((k) => k.name).join("+"),
   ].join("|");
}

/**
 * Sources that resolve to ONE content address, when at least one declares
 * incremental refresh.
 *
 * The address hashes the connection and canonical SQL (not declarations, and
 * a `name=` only where it names a table of its own: foldDistinctTableNames),
 * so a copy-paste with no `name=`, or the same one, shares it, and downstream
 * there is one manifest entry and one covered_through row. For incremental
 * sources this fails silently: DIFFERING declarations re-seed each other
 * forever; AGREEING ones collapse onto one table. The build path is safe
 * either way, but neither is visible from the model text.
 */
function sharedAddressAdvisories(
   sources: IncrementalPolicySource[],
): ApiPackageWarning[] {
   const byAddress = new Map<string, IncrementalPolicySource[]>();
   for (const source of sources) {
      if (!source.sourceEntityId) continue;
      const group = byAddress.get(source.sourceEntityId);
      if (group) group.push(source);
      else byAddress.set(source.sourceEntityId, [source]);
   }

   const warnings: ApiPackageWarning[] = [];
   for (const group of byAddress.values()) {
      if (group.length < 2) continue;
      if (!group.some((s) => s.declaration.incremental)) continue;

      const conflicting =
         new Set(group.map((s) => recordedLineage(s.declaration))).size > 1;
      // Reported on EVERY source in the group: none is the "original".
      for (const source of group) {
         const others = group.filter((s) => s !== source).map(subjectOf);
         warnings.push({
            model: source.modelPath ?? "",
            subject: subjectOf(source),
            code: INCREMENTAL_SHARED_ADDRESS_CODE,
            severity: "warn",
            message:
               `compiles to the same SQL as ${quoteList(others)} on the same ` +
               `connection, so they share ONE content address — and therefore ` +
               `one materialized table and one covered_through boundary. ` +
               (conflicting
                  ? `Their incremental declarations DISAGREE, so that single ` +
                    `boundary cannot describe both: each refresh finds the ` +
                    `other's lineage recorded and rebuilds in full instead of ` +
                    `advancing, indefinitely. Give them different definitions ` +
                    `or keep only one.`
                  : `Only one table is materialized, and both are read from ` +
                    `it. Keep one, unless the duplication is intentional.`),
         });
      }
   }
   return warnings;
}

/** The code on the advisory for an incremental source with no `merge_key=`. */
export const INCREMENTAL_NO_MERGE_KEY_CODE = "persist-incremental-no-merge-key";

/** The code on the advisory for sources that share one content address. */
export const INCREMENTAL_SHARED_ADDRESS_CODE =
   "persist-incremental-shared-address";

/**
 * Advisory findings: surfaced on the package's warnings array, never blocking.
 * Each is a case where the declaration is legal and does something the author
 * probably did not intend.
 */
export function incrementalPolicyAdvisories(
   sources: IncrementalPolicySource[],
): ApiPackageWarning[] {
   const warnings: ApiPackageWarning[] = sharedAddressAdvisories(sources);
   for (const source of sources) {
      const { declaration: d } = source;
      const at = { model: source.modelPath ?? "", subject: subjectOf(source) };

      // An unknown key (a misspelled `merge_key=`, which would silently
      // degrade to range replace) is reported for every persist source, coded
      // `persist-unknown-key`, by the annotation reader; not again here.

      if (d.incremental && d.watermark !== undefined && !d.declaredMergeKey) {
         // Per-engine cost: a warehouse prunes a range DELETE by partitioning; a
         // `storage=` DuckLake table has no such knob and rewrites touched files.
         const rangeDeleteCost = source.storageDestination
            ? `(b) the range DELETE rewrites every stored file the range ` +
              `touches, so a wide range costs more than its row count suggests — ` +
              `a narrower refresh interval keeps each one small.`
            : `(b) if the destination table is not partitioned or clustered on ` +
              `"${d.watermark.name}", the range DELETE may re-read the whole ` +
              `table on every run.`;
         warnings.push({
            ...at,
            code: INCREMENTAL_NO_MERGE_KEY_CODE,
            severity: "warn",
            message:
               `is ${MODE} with no merge_key=, so each refresh REPLACES the ` +
               `watermark range it just computed. Two consequences worth ` +
               `checking: (a) a row that is later restated with an ADVANCED ` +
               `watermark value appears twice rather than replacing its ` +
               `predecessor, since the older row sits below the new range — ` +
               `declare merge_key= with the row's identity dimensions if that ` +
               `happens; ${rangeDeleteCost}`,
         });
      }
   }
   return warnings;
}
