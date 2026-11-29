// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The plan-diff classifier: two snapshots of one package's build plan (the
 * base Publisher's and the candidate's, `plan_snapshot.ts`) compared fact by
 * fact, keyed by `sourceID`, and each difference classed as one of the
 * changes the native `#@ persist` planner is expected to make, or as
 * `unexpected`.
 *
 * The expected classes are the persist-v2 design's E1 to E10
 * (its "The plan-diff" section; scripts/README.md lists them), and two
 * the flip's decisions add: E11, a `#@ preaggregate` line judged by
 * `#(rollup)`'s rules alone, and E12, an incremental declaration judged on a
 * source the plan refuses. E13 is a later decision: a source with an
 * unbound parameter is never stored, so one the base planned (a database
 * `#@ persist` query whose query does not read it) or left out (a rollup
 * whose companion failed) is refused `free_parameter`, with its finding,
 * and the refusal's message is reworded. E14 is another: a source the base
 * dropped silently as `unkeyable` (an extension of a bound invocation of a
 * source that reads the parameter it binds) is refused by name,
 * `bound_invocation_unkeyable`, with its warning. E15 is another: a
 * `storage=` persisted view, named query or `#@ persist` source over a pair
 * table in its own destination, refused `upstream_table_unusable` on the
 * base, is planned over that table with its join put back. Every other
 * difference is a bug until shown otherwise: a moved address, compiler key,
 * SQL, table name or edge; a changed refusal reason; a new or missing
 * finding; a plan or load that fails on one side only.
 *
 * Two plans from the same planner differ in nothing, so before the planner
 * changes a clean diff is the empty list.
 */

import { createHash } from "crypto";
import {
   narrowestFreshness,
   type DeclaredFreshness,
} from "../../service/materialization/domain/freshness";
import type {
   PlanSnapshot,
   SnapshotFinding,
   SnapshotSource,
} from "./plan_snapshot";

/** The classes a difference can take. */
export const DIFF_CLASSES = [
   "E1_inherited_only_left_plan",
   "E2_materialize_on_inherited_planned",
   "E3_shared_address_advisory_gone",
   "E4_omission_code_renamed",
   "E5_not_materializable_on_declarer_only",
   "E6_base_unrefused",
   "E7_persist_over_materialize_planned",
   "E8_sql_upstream_stored",
   "E9_preaggregate_warning_text",
   "E10_declaring_file_layers",
   "E11_preaggregate_judged_as_rollup",
   "E12_incremental_judged_on_refused",
   "E13_unbound_parameter_refused",
   "E14_unkeyable_refused_by_name",
   "E15_storage_over_pair_table_planned",
   "unexpected",
] as const;

export type DiffClass = (typeof DIFF_CLASSES)[number];

/** One difference. `sourceID` names a source, a file, or a finding's subject. */
export interface DiffRow {
   sourceID: string;
   class: DiffClass;
   /** What differs, for a person: long values are cut. */
   detail: string;
   /**
    * A digest of the whole difference (sourceID, class and the detail with
    * no value cut), which a hand-accepted row matches: two differences that
    * share a cut detail never share a digest.
    */
   digest?: string;
}

/**
 * What an `unexpected` row is about, for the classes judged once every row
 * is built (E11, E12): a finding, a source, a refusal, or the load.
 */
type RowSubject =
   | { kind: "load" }
   | { kind: "finding"; side: "base" | "candidate"; finding: SnapshotFinding }
   | { kind: "source"; side: "base" | "candidate"; id: string }
   | { kind: "refusal"; side: "base" | "candidate"; id: string };

/**
 * A row while it is built: its detail with no value cut, for its digest, and
 * what it is about.
 */
type BuildingRow = DiffRow & { full?: string; about?: RowSubject };

/** The facts compared on a source both plans hold, each a move when it differs. */
const SOURCE_FACTS: (keyof SnapshotSource)[] = [
   "origin",
   "kind",
   "modelPath",
   "sourceEntityId",
   "compilerKey",
   "sql",
   "tableName",
   "annotationFields",
   "freshness",
   "refresh",
   "queryMetadata",
   "gate",
   "tier",
   "stringReads",
   "incremental",
   "gateKept",
   "ungated",
];

/**
 * The facts an imported source takes from its declaring file's `##` layers
 * under the native planner, rather than from the last importing model's
 * (E10).
 */
const LAYERED_FACTS = new Set<keyof SnapshotSource>([
   "freshness",
   "queryMetadata",
]);

const same = (a: unknown, b: unknown) =>
   JSON.stringify(a ?? null) === JSON.stringify(b ?? null);

/**
 * `fact` as compared: a string read's `held` (the names its upstream's table
 * holds it under) defaults to its `names`, which is what a read recorded
 * without one (before `held` existed) meant, so only a `held` that differs
 * from `names` is a move.
 */
function compared(fact: keyof SnapshotSource, value: unknown): unknown {
   const reads = (value as { reads?: unknown } | null | undefined)?.reads;
   if (fact !== "stringReads" || !Array.isArray(reads)) return value;
   return {
      ...(value as object),
      reads: reads.map((read: unknown) => {
         if (read === null || typeof read !== "object") return read;
         const { held, ...rest } = read as { held?: unknown; names?: unknown };
         return { ...rest, held: held ?? rest.names };
      }),
   };
}

/** Diff `base` against `candidate`. Rows are sorted by sourceID, then class. */
export function diffPlans(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
): DiffRow[] {
   const rows: BuildingRow[] = [];
   if (base.loadFailed !== candidate.loadFailed) {
      rows.push({
         sourceID: "",
         class: "unexpected",
         detail: `the load ${base.loadFailed ? "failed" : "succeeded"} on the base and ${candidate.loadFailed ? "failed" : "succeeded"} on the candidate`,
         about: { kind: "load" },
      });
   }
   if (base.planUnavailable !== candidate.planUnavailable) {
      rows.push({
         sourceID: "",
         class: "unexpected",
         detail: `the build plan is ${base.planUnavailable ? "unavailable" : "available"} on the base and ${candidate.planUnavailable ? "unavailable" : "available"} on the candidate`,
      });
   }
   const e1 = inheritedOnlyLeft(base, candidate);
   const e2 = materializeOnInheritedPlanned(base, candidate);
   diffSources(base, candidate, rows, e1, e2);
   diffRefusals(base, candidate, rows);
   diffOmissions(base, candidate, rows);
   diffFindings(base, candidate, rows, e1, e2);
   judgedAsRollup(base, candidate, rows);
   judgedOnRefused(base, candidate, rows);
   // The expected classes describe the move from Malloy core's walk to the
   // native persist leg, and hold across that move only.
   // A snapshot from before the field was recorded was planned by v1.
   const baseLeg = base.persistLeg ?? "v1";
   const candidateLeg = candidate.persistLeg ?? "v1";
   const acrossTheFlip = baseLeg === "v1" && candidateLeg === "v2";
   if (!acrossTheFlip) {
      for (const row of rows) {
         // E13 to E15 are decisions of the native planner itself: they hold
         // from a v2 base too.
         if (
            row.class === "unexpected" ||
            row.class === "E13_unbound_parameter_refused" ||
            row.class === "E14_unkeyable_refused_by_name" ||
            row.class === "E15_storage_over_pair_table_planned"
         ) {
            continue;
         }
         row.detail = `${row.detail} (looks like ${row.class}, which holds only from a v1 base to a v2 candidate; this diff is ${baseLeg} to ${candidateLeg})`;
         row.class = "unexpected";
      }
   }
   return rows
      .map(({ full, about: _about, ...row }) => ({
         ...row,
         digest: createHash("sha256")
            .update(
               JSON.stringify([row.sourceID, row.class, full ?? row.detail]),
            )
            .digest("hex"),
      }))
      .sort(
         (a, b) =>
            a.sourceID.localeCompare(b.sourceID) ||
            a.class.localeCompare(b.class) ||
            a.detail.localeCompare(b.detail),
      );
}

/** A row's digest, as {@link diffPlans} computes it from its whole detail. */
function rowDigest(sourceID: string, cls: string, full: string): string {
   return createHash("sha256")
      .update(JSON.stringify([sourceID, cls, full]))
      .digest("hex");
}

/** Whether `rows` holds only expected classes. */
export function onlyExpected(rows: readonly DiffRow[]): boolean {
   return rows.every((r) => r.class !== "unexpected");
}

/**
 * The names `name`, declared in `file`, extends, nearest first, read from
 * the snapshot's declarations (`source: name is base extend …`); empty when
 * the snapshot has none, so a class that needs it cannot be claimed.
 */
function extendsChain(
   s: PlanSnapshot,
   file: string | undefined,
   name: string,
): string[] {
   const declarations = s.declarations ?? {};
   const imports = s.imports ?? {};
   // A name resolves in the file that uses it, else in a file it imports
   // (transitively), never in an unrelated file.
   const baseOf = (n: string, f: string) => {
      const seen = new Set<string>();
      const queue = [f];
      while (queue.length > 0) {
         const g = queue.shift()!;
         if (seen.has(g)) continue;
         seen.add(g);
         const found = declarations[`${g}#${n}`];
         if (found !== undefined) return { base: found, file: g };
         queue.push(...(imports[g] ?? []));
      }
      return undefined;
   };
   if (file === undefined) return [];
   const chain: string[] = [];
   let at = baseOf(name, file);
   while (at !== undefined && !chain.includes(at.base) && at.base !== name) {
      chain.push(at.base);
      at = baseOf(at.base, at.file);
   }
   return chain;
}

/**
 * E1 as the design defines it: each base-only `persist` source that is not
 * own by the ownership rule (the candidate records its owner as `none`) and
 * extends a source both plans hold at the same address (its inherited
 * `#@ persist` gave it that source's table), by sourceID, with that retained
 * source. Two unrelated sources that happen to compile to one address do
 * not qualify.
 */
function inheritedOnlyLeft(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
): Map<string, { address: string; retained: string }> {
   const out = new Map<string, { address: string; retained: string }>();
   const retained = Object.entries(candidate.sources).filter(
      ([id]) => id in base.sources,
   );
   for (const [id, b] of Object.entries(base.sources)) {
      if (id in candidate.sources || b.origin !== "persist") continue;
      // Not own by the ownership rule: an extension that owns a table of
      // its own and left the plan is a lost table, never E1.
      if (candidate.tableOwners?.[id] !== "none") continue;
      const chain = extendsChain(base, b.modelPath, b.name);
      const holder = retained.find(
         ([, r]) =>
            r.sourceEntityId === b.sourceEntityId && chain.includes(r.name),
      );
      if (holder) {
         out.set(id, { address: b.sourceEntityId, retained: holder[0] });
      }
   }
   return out;
}

type InheritedOnly = ReturnType<typeof inheritedOnlyLeft>;

/**
 * `value` with every inherited-only source it names (`name@<file>`, written
 * in full) renamed to the retained source that holds its table, in the same
 * file: a fact that named the extension as an upstream names its base.
 */
function withE1Mapped(value: unknown, e1: InheritedOnly): unknown {
   if (value === undefined) return value;
   let text = JSON.stringify(value);
   for (const [id, left] of e1) {
      const [name, file] = splitLabel(id);
      const [retainedName, retainedFile] = splitLabel(left.retained);
      if (file !== retainedFile) continue;
      const tail = regexText(jsonText(file.replace(/^<pkg>\//, "")));
      text = text.replace(
         new RegExp(`"${regexText(jsonText(name))}@([^"]*/${tail})"`, "g"),
         (_, at: string) => `"${jsonText(retainedName)}@${at}"`,
      );
   }
   return JSON.parse(text);
}

/**
 * The freshness the retained source `id` carries once its table's sources
 * fold theirs into one (the narrowest window, the stamping rule's fallback):
 * the inherited-only sources that left the plan at its address, and the
 * base's other planned sources at that address, which every wire entry of
 * the table now carries alike. Undefined when it shares its address with
 * none.
 */
function foldedWithE1(
   id: string,
   b: SnapshotSource,
   base: PlanSnapshot,
   e1: InheritedOnly,
): unknown {
   const left = [...e1]
      .filter(([, l]) => l.retained === id)
      .map(([leftID]) => leftID);
   const sharers = Object.entries(base.sources)
      .filter(
         ([other, s]) =>
            other !== id &&
            s.sourceEntityId === b.sourceEntityId &&
            !left.includes(other),
      )
      .map(([other]) => other);
   const all = [...left, ...sharers];
   if (all.length === 0) return undefined;
   return narrowestFreshness([
      b.freshness,
      ...all.map((other) => base.sources[other]?.freshness),
   ] as (DeclaredFreshness | null | undefined)[]);
}

/** Whether `c`'s freshness is `b`'s folded with the E1 sources at its address. */
function foldsWithE1(
   id: string,
   b: SnapshotSource,
   c: SnapshotSource,
   base: PlanSnapshot,
   e1: InheritedOnly,
): boolean {
   const folded = foldedWithE1(id, b, base, e1);
   return folded !== undefined && same(folded, c.freshness);
}

/** `text` as it appears inside a JSON string, quotes left off. */
const jsonText = (text: string) => JSON.stringify(text).slice(1, -1);

/** `text` matched literally inside a RegExp. */
const regexText = (text: string) => text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

/** A `name@file` label's two parts. */
function splitLabel(id: string): [string, string] {
   const at = id.indexOf("@");
   return [id.slice(0, at), id.slice(at + 1)];
}

/**
 * E2 as a base before the flip reports it: the source was planned as a
 * `#@ persist` source at the address of a source it extends (Malloy core's
 * walk read the inherited line), its own `#(materialize)` left unbuilt, and
 * the candidate plans it as its own `#(materialize)` table with an edge to
 * that source, which both plans hold at that address. By sourceID, the
 * source it is built over.
 */
function materializeOnInheritedPlanned(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
): Map<string, string> {
   const out = new Map<string, string>();
   for (const [id, b] of Object.entries(base.sources)) {
      const c = candidate.sources[id];
      if (!c || b.origin !== "persist" || c.origin !== "materialize") continue;
      const over = c.dependsOn.find(
         (edge) =>
            edge !== id &&
            edge in candidate.sources &&
            base.sources[edge]?.origin === "persist" &&
            base.sources[edge]?.sourceEntityId === b.sourceEntityId &&
            candidate.sources[edge]?.sourceEntityId === b.sourceEntityId,
      );
      if (
         over &&
         extendsChain(base, b.modelPath, b.name).includes(
            base.sources[over].name,
         )
      ) {
         out.set(id, over);
      }
   }
   return out;
}

function diffSources(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
   rows: BuildingRow[],
   e1: InheritedOnly,
   e2: ReadonlyMap<string, string>,
): void {
   for (const [id, b] of Object.entries(base.sources)) {
      const c = candidate.sources[id];
      const over = e2.get(id);
      if (c && over) {
         rows.push({
            sourceID: id,
            class: "E2_materialize_on_inherited_planned",
            detail: `planned on the base at ${over}'s address as an inherited #@ persist, its #(materialize) unbuilt; planned on the candidate as its own #(materialize) table over ${over}'s table`,
         });
         continue;
      }
      if (c) {
         diffSource(id, b, c, base, candidate, rows, e1);
         continue;
      }
      const left = e1.get(id);
      if (left) {
         rows.push({
            sourceID: id,
            class: "E1_inherited_only_left_plan",
            detail: `left the plan; it extends ${left.retained}, which still holds its address ${left.address}`,
         });
      } else if (candidate.refused[id] || isOmitted(candidate, id)) {
         // Reported by the refusal or omission diff.
      } else {
         rows.push({
            sourceID: id,
            class: "unexpected",
            detail: `planned on the base (${b.origin}) and absent on the candidate`,
            about: { kind: "source", side: "base", id },
         });
      }
   }
   for (const [id, c] of Object.entries(candidate.sources)) {
      if (id in base.sources) continue;
      rows.push(newlyPlanned(id, c, base, candidate));
   }
}

/** The row for a source only the candidate plans. */
function newlyPlanned(
   id: string,
   c: SnapshotSource,
   base: PlanSnapshot,
   candidate: PlanSnapshot,
): BuildingRow {
   const refusal = base.refused[id];
   const pair = refusal ? pairUpstreamOf(id, c, base, candidate) : undefined;
   if (pair !== undefined) {
      return {
         sourceID: id,
         class: "E15_storage_over_pair_table_planned",
         detail: `refused upstream_table_unusable on the base, planned on the candidate over the pair table ${pair} in its destination`,
      };
   }
   if (refusal?.reason === "inherited_persist" && c.origin !== "persist") {
      return {
         sourceID: id,
         class: "E2_materialize_on_inherited_planned",
         detail: `refused inherited_persist on the base, planned as ${c.origin} on the candidate`,
      };
   }
   if (
      refusal?.reason === "upstream_table_unusable" &&
      c.origin === "persist" &&
      storageOf(c) !== undefined
   ) {
      return {
         sourceID: id,
         class: "E7_persist_over_materialize_planned",
         detail: `refused upstream_table_unusable on the base, planned over its upstream's table on the candidate (reads ${c.dependsOn.join(", ") || "nothing"})`,
      };
   }
   // Refused only for a source sharing its table, which then left the plan.
   if (
      refusal?.sharedWith?.length &&
      refusal.sharedWith.every(
         (sibling) =>
            !(sibling in candidate.sources) && !(sibling in candidate.refused),
      )
   ) {
      return {
         sourceID: id,
         class: "E6_base_unrefused",
         detail: `refused on the base only through ${refusal.sharedWith.join(", ")}, which shares its table and left the plan (${refusal.reason}); planned on the candidate`,
      };
   }
   return {
      sourceID: id,
      class: "unexpected",
      detail:
         isOmitted(base, id) || refusal
            ? `${refusal ? `refused ${refusal.reason}` : "omitted"} on the base, planned on the candidate`
            : `absent on the base, planned on the candidate (${c.origin})`,
      about: { kind: "source", side: "candidate", id },
   };
}

function diffSource(
   id: string,
   b: SnapshotSource,
   c: SnapshotSource,
   base: PlanSnapshot,
   candidate: PlanSnapshot,
   rows: BuildingRow[],
   e1: InheritedOnly,
): void {
   // A source another file imports: under the native planner it takes its
   // declaring file's layers, not the last importer's.
   for (const fact of SOURCE_FACTS) {
      if (!same(compared(fact, b[fact]), compared(fact, c[fact]))) {
         rows.push({
            sourceID: id,
            class:
               LAYERED_FACTS.has(fact) &&
               movedToDeclaringLayers(base, b, c, fact)
                  ? "E10_declaring_file_layers"
                  : (fact === "stringReads" &&
                         same(
                            compared(fact, withE1Mapped(b[fact], e1)),
                            compared(fact, c[fact]),
                         )) ||
                      (fact === "freshness" && foldsWithE1(id, b, c, base, e1))
                    ? "E1_inherited_only_left_plan"
                    : fact === "stringReads" &&
                        b[fact] == null &&
                        readsOnlySqlUpstreams(c[fact], candidate)
                      ? "E8_sql_upstream_stored"
                      : fact === "tableName" &&
                          namesUnderivedOnBase(base, candidate)
                        ? "E14_unkeyable_refused_by_name"
                        : "unexpected",
            detail: `${fact} moved: ${short(b[fact])} -> ${short(c[fact])}`,
            full: `${fact} moved: ${whole(b[fact])} -> ${whole(c[fact])}`,
         });
      }
   }
   const after = new Set(c.dependsOn);
   const explained = new Set<string>();
   // A lost edge. One to an inherited-only source that left the plan is
   // expected only when it moved to the retained source holding its table.
   for (const edge of b.dependsOn) {
      if (after.has(edge) || !(edge in base.sources)) continue;
      const left = e1.get(edge);
      if (left && after.has(left.retained)) {
         explained.add(left.retained);
         rows.push({
            sourceID: id,
            class: "E1_inherited_only_left_plan",
            detail: `its edge to ${edge}, which left the plan, moved to ${left.retained}, which holds the same table`,
         });
         continue;
      }
      rows.push({
         sourceID: id,
         class: "unexpected",
         detail:
            edge in candidate.sources
               ? `lost its edge to ${edge}`
               : `lost its edge to ${edge}, which left the plan`,
      });
   }
   // A new edge, among the sources both plans hold.
   const held = (s: string) => s in base.sources && s in candidate.sources;
   for (const edge of c.dependsOn) {
      if (b.dependsOn.includes(edge) || !held(edge) || explained.has(edge)) {
         continue;
      }
      const upstream = candidate.sources[edge];
      rows.push(
         upstream?.sqlSelect && upstream.origin === "persist"
            ? {
                 sourceID: id,
                 class: "E8_sql_upstream_stored",
                 detail: `a new edge to the persisted .sql() source ${edge}`,
              }
            : upstream && upstream.origin !== "persist" && storageOf(c)
              ? {
                   sourceID: id,
                   class: "E7_persist_over_materialize_planned",
                   detail: `a new edge to the ${upstream.origin} table ${edge}`,
                }
              : {
                   sourceID: id,
                   class: "unexpected",
                   detail: `a new edge to ${edge}`,
                },
      );
   }
}

/**
 * The persisted `.sql()` source a candidate refusal names (`'name'` in its
 * message), which the candidate plans: E8's refusal at plan.
 */
function namedSqlUpstream(
   candidate: PlanSnapshot,
   message: string | undefined,
): string | undefined {
   const names = [...(message ?? "").matchAll(/'([^']+)'/g)].map((m) => m[1]);
   return Object.values(candidate.sources).find(
      (s) => s.origin === "persist" && s.sqlSelect && names.includes(s.name),
   )?.name;
}

/** The finding text of a refusal for an unbound parameter (`free_parameter`). */
const UNBOUND_PARAMETER_TEXT = /unbound parameter/;

/**
 * Whether either side's compiled models record the source a refusal names
 * with an unbound parameter (`unboundParameters`), by its sourceID: its name
 * (a rollup's `<source>.<measure>` by its source) at its declaring file (a
 * rollup's companion by the file it was generated beside). The evidence E13
 * needs, so a bound source refused `free_parameter` by mistake, or one that
 * only shares its name with a parameterized source in another file, is never
 * expected.
 */
function declaresUnboundParameter(
   refusalID: string,
   name: string,
   base: PlanSnapshot,
   candidate: PlanSnapshot,
): boolean {
   const file = splitLabel(refusalID)[1].replace(/\.preaggregate\.malloy$/, "");
   const id = `${name.split(".")[0]}@${file}`;
   return [base, candidate].some(
      (s) => (s.unboundParameters?.[id] ?? []).length > 0,
   );
}

/**
 * The source names the candidate refuses `free_parameter` that declare an
 * unbound parameter: a rollup's refusal, named `<source>.<measure>`, by its
 * source.
 */
function unboundParameterRefused(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
): Set<string> {
   return new Set(
      Object.entries(candidate.refused)
         .filter(
            ([id, r]) =>
               r.reason === "free_parameter" &&
               declaresUnboundParameter(id, r.name, base, candidate),
         )
         .map(([, r]) => r.name.split(".")[0]),
   );
}

/**
 * E13: a finding about a source the candidate refuses `free_parameter`
 * (its new `*-not-built` warning, or the base's refusal reworded).
 */
function unboundParameterFinding(
   f: SnapshotFinding,
   base: PlanSnapshot,
   candidate: PlanSnapshot,
): boolean {
   return (
      UNBOUND_PARAMETER_TEXT.test(f.message) &&
      unboundParameterRefused(base, candidate).has(subjectOf(f).split(".")[0])
   );
}

/** A rollup omission's source name (`<source>__rollup__…@…`), else its own name. */
function omittedName(sourceID: string): string {
   return /^([^@]+?)__rollup__/.exec(sourceID)?.[1] ?? splitLabel(sourceID)[0];
}

/**
 * The refusal names a finding's subject may stand for: a source's or a
 * rollup measure's (`<source>.<measure>`, by its source), a persisted
 * query's (`<query>__query`), and a persisted view's (`<source> -> <view>`,
 * as `<source>__<view>__view`).
 */
function refusedNamesOfSubject(subject: string): string[] {
   const view = /^(.+) -> (.+)$/.exec(subject);
   return view
      ? [`${view[1]}__${view[2]}__view`]
      : [subject.split(".")[0], `${subject}__query`];
}

/**
 * E14's table names: the base's self-instructed run derived no table name at
 * all (an unkeyable source in its run plan made the derivation throw), and
 * E14 holds for a source. Then every name the candidate derives is new.
 */
function namesUnderivedOnBase(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
): boolean {
   return (
      Object.values(base.sources).every((s) => s.tableName === undefined) &&
      unkeyableRefusedByName(base, candidate).size > 0
   );
}

/**
 * The source names E14 holds for: each the candidate refuses
 * `bound_invocation_unkeyable` that the base omitted `unkeyable` (by its
 * sourceID, or a rollup's by its source's name), never one the base planned
 * or did not know.
 */
function unkeyableRefusedByName(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
): Set<string> {
   // A rollup over such a source was left out as its companion failed.
   const omitted = new Set(
      base.omittedSources
         .filter(
            (o) =>
               o.reason === "unkeyable" ||
               (o.reason === "rollup_companion_failed" &&
                  o.sourceID.includes("__rollup__")),
         )
         .map((o) => omittedName(o.sourceID)),
   );
   return new Set(
      Object.values(candidate.refused)
         .filter((r) => r.reason === "bound_invocation_unkeyable")
         .map((r) => r.name.split(".")[0])
         .filter((name) => omitted.has(name)),
   );
}

function diffRefusals(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
   rows: BuildingRow[],
): void {
   for (const [id, b] of Object.entries(base.refused)) {
      const c = candidate.refused[id];
      if (c) {
         if (c.reason !== b.reason) {
            rows.push({
               sourceID: id,
               class: "unexpected",
               detail: `refusal reason changed: ${b.reason} -> ${c.reason}`,
            });
         }
         continue;
      }
      // A base refusal the candidate plans is classed by the source diff.
      if (id in candidate.sources) continue;
      rows.push({
         sourceID: id,
         class: "unexpected",
         detail: `refused ${b.reason} on the base, neither planned nor refused on the candidate`,
         about: { kind: "refusal", side: "base", id },
      });
   }
   for (const [id, c] of Object.entries(candidate.refused)) {
      if (id in base.refused) continue;
      const wasPlanned = base.sources[id];
      const sqlUpstream =
         wasPlanned &&
         (c.reason === "upstream_table_unusable" ||
            c.reason === "generated_build_failed")
            ? namedSqlUpstream(candidate, c.message)
            : undefined;
      if (
         c.reason === "bound_invocation_unkeyable" &&
         unkeyableRefusedByName(base, candidate).has(c.name.split(".")[0])
      ) {
         rows.push({
            sourceID: id,
            class: "E14_unkeyable_refused_by_name",
            detail:
               "omitted unkeyable on the base, refused bound_invocation_unkeyable on the candidate",
         });
         continue;
      }
      if (
         c.reason === "free_parameter" &&
         declaresUnboundParameter(id, c.name, base, candidate)
      ) {
         rows.push({
            sourceID: id,
            class: "E13_unbound_parameter_refused",
            detail: `${wasPlanned ? "planned" : "absent"} on the base, refused free_parameter on the candidate: a source with an unbound parameter is not stored`,
         });
         continue;
      }
      rows.push(
         sqlUpstream
            ? {
                 sourceID: id,
                 class: "E8_sql_upstream_stored",
                 detail: `planned on the base, refused ${c.reason} at plan on the candidate, over the persisted .sql() source '${sqlUpstream}'`,
              }
            : {
                 sourceID: id,
                 class: "unexpected",
                 detail: `${wasPlanned ? "planned" : "absent"} on the base, refused ${c.reason} on the candidate`,
                 about: { kind: "refusal", side: "candidate", id },
              },
      );
   }
}

function diffOmissions(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
   rows: DiffRow[],
): void {
   const keyed = (s: PlanSnapshot) =>
      new Map<string, string>([
         ...s.omittedSources.map((o) => [o.sourceID, o.reason] as const),
         ...s.omittedFiles.map((o) => [`file:${o.file}`, o.reason] as const),
      ]);
   const b = keyed(base);
   const c = keyed(candidate);
   const label = (k: string) => k.replace(/^file:/, "");
   for (const [k, reason] of b) {
      const now = c.get(k);
      if (now === reason) continue;
      if (
         reason === "v1_build_companion_failed" &&
         now === "persist_companion_failed"
      ) {
         rows.push({
            sourceID: label(k),
            class: "E4_omission_code_renamed",
            detail:
               "v1_build_companion_failed is reported as persist_companion_failed",
         });
         continue;
      }
      if (
         !now &&
         (reason === "unkeyable" || reason === "rollup_companion_failed") &&
         unkeyableRefusedByName(base, candidate).has(omittedName(label(k)))
      ) {
         rows.push({
            sourceID: label(k),
            class: "E14_unkeyable_refused_by_name",
            detail:
               "omitted unkeyable on the base, refused bound_invocation_unkeyable by name on the candidate",
         });
         continue;
      }
      const rollupOf = /^([^@]+?)__rollup__/.exec(label(k))?.[1];
      if (
         !now &&
         reason === "rollup_companion_failed" &&
         rollupOf !== undefined &&
         unboundParameterRefused(base, candidate).has(rollupOf)
      ) {
         rows.push({
            sourceID: label(k),
            class: "E13_unbound_parameter_refused",
            detail: `omitted (${reason}) on the base; its base has an unbound parameter, so the candidate refuses it free_parameter`,
         });
         continue;
      }
      rows.push({
         sourceID: label(k),
         class: "unexpected",
         detail: now
            ? `omission reason changed: ${reason} -> ${now}`
            : `omitted (${reason}) on the base only`,
      });
   }
   for (const [k, reason] of c) {
      if (b.has(k)) continue;
      rows.push({
         sourceID: label(k),
         class: "unexpected",
         detail: `omitted (${reason}) on the candidate only`,
      });
   }
}

const findingKey = (f: SnapshotFinding) =>
   [f.code, f.tier, f.subject ?? "", f.message].join("\u0000");

/** A finding's subject: its own, else the first quoted name in its message. */
const subjectOf = (f: SnapshotFinding) =>
   f.subject ?? /"([^"]+)"/.exec(f.message)?.[1] ?? "";

/** The model a load-failure line names (`model.malloy: …`). */
const modelOf = (f: SnapshotFinding) =>
   /^([^:\s]+\.malloy): /.exec(f.message)?.[1];

/**
 * The retained source that keeps a finding of `f`'s code when `f` is a
 * warning on an inherited-only source that left the plan (its own copy of
 * its base's storage advisory, say), else undefined.
 */
function e1Advisory(
   f: SnapshotFinding,
   candidate: PlanSnapshot,
   e1: InheritedOnly,
): string | undefined {
   if (f.tier === "malformed") return undefined;
   for (const [id, left] of e1) {
      if (splitLabel(id)[0] !== subjectOf(f)) continue;
      const retained = splitLabel(left.retained)[0];
      if (
         candidate.findings.some(
            (g) => g.code === f.code && subjectOf(g) === retained,
         )
      ) {
         return retained;
      }
   }
   return undefined;
}

/**
 * Whether a finding's code is one a `#@ preaggregate` line raises: its
 * deprecation warning, or a `#(rollup)` code, which the line is read under.
 */
const preaggregateCode = (code: string) =>
   code === "deprecated-preaggregate-annotation" || code.startsWith("rollup-");

/**
 * Whether `f` was raised by a `#@ preaggregate` line, not a `#(rollup)` one:
 * its deprecation warning; a line that names the spelling (every message
 * v1's reader wrote, and the synonym's own); or a `#(rollup)`-worded
 * finding about a measure a `#@ preaggregate` line annotates in the
 * package's files (`preaggregateMeasures`), named by its subject
 * (`source.measure`), by the message's measure and source, or by the
 * measure alone in v1's wording, which names no source.
 */
function raisedByPreaggregate(
   f: SnapshotFinding,
   measures: ReadonlySet<string>,
): boolean {
   if (!preaggregateCode(f.code)) return false;
   if (f.code === "deprecated-preaggregate-annotation") return true;
   if (f.message.includes("#@ preaggregate")) return true;
   if (f.subject !== undefined && measures.has(f.subject)) return true;
   const worded = /measure "([^"]+)" of source "([^"]+)"/.exec(f.message);
   if (worded !== null) return measures.has(`${worded[2]}.${worded[1]}`);
   // v1's reader: "Measure `m` declares …", naming no source.
   const v1 = /^(?:\S+\.malloy: )?Measure `([^`]+)` /.exec(f.message)?.[1];
   return v1 !== undefined && [...measures].some((m) => m.endsWith(`.${v1}`));
}

/**
 * The name a `#@ preaggregate` finding is about: its own subject, else the
 * first name its message quotes, in backticks or double quotes (a load's
 * refusal line carries no subject, and the two readers quote differently).
 */
const preaggregateSubjectOf = (f: SnapshotFinding) =>
   f.subject ?? /[`"]([^`"]+)[`"]/.exec(f.message)?.[1] ?? "";

/**
 * E9: the findings a `#@ preaggregate` line raises whose code, subject and
 * tier are unchanged and only their text or their number differs, now that
 * the line is read as `#(rollup)`. Called only when the load's outcome is the
 * same on both sides. One row per code, subject and tier; returns every
 * finding the rows account for, on either side.
 */
function preaggregateRewording(
   onlyBase: readonly SnapshotFinding[],
   onlyCandidate: readonly SnapshotFinding[],
   rows: BuildingRow[],
   measures: ReadonlySet<string>,
): Set<SnapshotFinding> {
   const keyOf = (f: SnapshotFinding) =>
      [f.code, f.tier, preaggregateSubjectOf(f)].join("\u0000");
   const group = (fs: readonly SnapshotFinding[]) => {
      const out = new Map<string, SnapshotFinding[]>();
      for (const f of fs) {
         if (!raisedByPreaggregate(f, measures)) continue;
         out.set(keyOf(f), [...(out.get(keyOf(f)) ?? []), f]);
      }
      return out;
   };
   const b = group(onlyBase);
   const c = group(onlyCandidate);
   const accounted = new Set<SnapshotFinding>();
   for (const [key, was] of b) {
      const now = c.get(key);
      if (!now) continue;
      for (const f of [...was, ...now]) accounted.add(f);
      rows.push({
         sourceID: preaggregateSubjectOf(was[0]),
         class: "E9_preaggregate_warning_text",
         detail:
            was.length === now.length
               ? `[${was[0].code}] text changed`
               : `[${was[0].code}] text changed, ${was.length} -> ${now.length}`,
      });
   }
   return accounted;
}

function diffFindings(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
   rows: BuildingRow[],
   e1: InheritedOnly,
   e2: ReadonlyMap<string, string> = new Map(),
): void {
   const e2Names = new Map(
      [...e2].map(([id, over]) => [splitLabel(id)[0], over] as const),
   );
   const b = new Map(base.findings.map((f) => [findingKey(f), f]));
   const c = new Map(candidate.findings.map((f) => [findingKey(f), f]));
   const onlyBase = [...b].filter(([k]) => !c.has(k)).map(([, f]) => f);
   const onlyCandidate = [...c].filter(([k]) => !b.has(k)).map(([, f]) => f);
   const e1Addresses = new Set([...e1.values()].map((v) => v.address));
   const rewordedPreaggregate =
      base.loadFailed === candidate.loadFailed
         ? preaggregateRewording(
              onlyBase,
              onlyCandidate,
              rows,
              new Set([
                 ...(base.preaggregateMeasures ?? []),
                 ...(candidate.preaggregateMeasures ?? []),
              ]),
           )
         : new Set<SnapshotFinding>();
   for (const f of onlyBase) {
      if (rewordedPreaggregate.has(f)) continue;
      const declarer =
         f.code === "persist-not-materializable" && candidate.loadFailed
            ? keptDeclarer(base, candidate, f)
            : undefined;
      if (declarer) {
         rows.push({
            sourceID: subjectOf(f),
            class: "E5_not_materializable_on_declarer_only",
            detail: `no longer raised on this source, which extends '${declarer}'; '${declarer}''s finding is unchanged and the load still fails`,
         });
         continue;
      }
      const builtOver =
         f.code === "materialize-not-built" && f.subject !== undefined
            ? e2Names.get(f.subject)
            : undefined;
      if (builtOver) {
         rows.push({
            sourceID: subjectOf(f),
            class: "E2_materialize_on_inherited_planned",
            detail: `its #(materialize) is no longer left unbuilt for inheriting #@ persist; it is built over ${builtOver}'s table`,
         });
         continue;
      }
      if (
         NOT_BUILT_CODES.has(f.code) &&
         newlyOverPairTable(base, candidate, f)
      ) {
         rows.push({
            sourceID: subjectOf(f),
            class: "E15_storage_over_pair_table_planned",
            detail: `its [${f.code}] refusal over a pair table in its destination is gone; it is planned over that table`,
         });
         continue;
      }
      if (
         f.code === "persist-not-built" &&
         newlyOverMaterialized(base, candidate, f)
      ) {
         rows.push({
            sourceID: subjectOf(f),
            class: "E7_persist_over_materialize_planned",
            detail:
               "its refusal over a #(materialize) table in its destination is gone; it is planned over that table",
         });
         continue;
      }
      if (unboundParameterFinding(f, base, candidate)) {
         rows.push({
            sourceID: subjectOf(f),
            class: "E13_unbound_parameter_refused",
            detail: `its [${f.code}] refusal for an unbound parameter is reworded`,
         });
         continue;
      }
      const keptOnBase = e1Advisory(f, candidate, e1);
      if (keptOnBase) {
         rows.push({
            sourceID: subjectOf(f),
            class: "E1_inherited_only_left_plan",
            detail: `this source's [${f.code}] finding left with it; '${keptOnBase}', which holds its table, keeps its own`,
         });
         continue;
      }
      if (
         f.code === "persist-incremental-shared-address" &&
         sharedWithInheritedOnly(base, f, e1Addresses)
      ) {
         rows.push({
            sourceID: subjectOf(f),
            class: "E3_shared_address_advisory_gone",
            detail:
               "the shared-address advisory is gone with the inherited-only source that shared its address",
         });
         continue;
      }
      rows.push({
         sourceID: subjectOf(f),
         class: "unexpected",
         detail: `finding on the base only: [${f.code}] ${short(f.message)}`,
         full: `finding on the base only: [${f.code}] ${f.message}`,
         about: { kind: "finding", side: "base", finding: f },
      });
   }
   for (const f of onlyCandidate) {
      if (rewordedPreaggregate.has(f)) continue;
      if (
         STORAGE_ADVISORIES.has(f.code) &&
         newlyOverPairTable(base, candidate, f)
      ) {
         rows.push({
            sourceID: subjectOf(f),
            class: "E15_storage_over_pair_table_planned",
            detail: `its [${f.code}] advisory comes with its table, now planned over a pair table in its destination`,
         });
         continue;
      }
      if (
         STORAGE_ADVISORIES.has(f.code) &&
         newlyOverMaterialized(base, candidate, f)
      ) {
         rows.push({
            sourceID: subjectOf(f),
            class: "E7_persist_over_materialize_planned",
            detail: `its [${f.code}] advisory comes with its table, now planned over a #(materialize) table in its destination`,
         });
         continue;
      }
      if (unboundParameterFinding(f, base, candidate)) {
         rows.push({
            sourceID: subjectOf(f),
            class: "E13_unbound_parameter_refused",
            detail: `its [${f.code}] warning comes with its free_parameter refusal`,
         });
         continue;
      }
      if (
         /bound invocation/.test(f.message) &&
         refusedNamesOfSubject(subjectOf(f)).some((name) =>
            unkeyableRefusedByName(base, candidate).has(name),
         )
      ) {
         rows.push({
            sourceID: subjectOf(f),
            class: "E14_unkeyable_refused_by_name",
            detail: `its [${f.code}] warning comes with its bound_invocation_unkeyable refusal`,
         });
         continue;
      }
      rows.push({
         sourceID: subjectOf(f),
         class: "unexpected",
         detail: `finding on the candidate only: [${f.code}] ${short(f.message)}`,
         full: `finding on the candidate only: [${f.code}] ${f.message}`,
         about: { kind: "finding", side: "candidate", finding: f },
      });
   }
}

/**
 * The rules v1 applied to a `#@ preaggregate` line alone, which `#(rollup)`
 * does not, each by its code and v1's wording: a grain through a join,
 * conflicting destinations or containers at one grain, a `storage=` with a
 * quote or backslash, and a source with a fan-out join, whose rollups v1
 * refused. Each gives the source or measure it names.
 */
const PREAGGREGATE_ONLY_RULES: {
   code: string;
   match: RegExp;
   names: "source" | "measure";
}[] = [
   {
      code: "rollup-unknown-grain",
      match: /Measure `([^`]+)` declares a grain of `[^`]+`, which reaches through the join `/,
      names: "measure",
   },
   {
      code: "rollup-invalid",
      match: /Measures on `([^`]+)` declare `#@ preaggregate` at the grain `[^`]*` with different (?:containers|storage destinations)/,
      names: "source",
   },
   {
      code: "rollup-invalid",
      match: /Measure `([^`]+)` declares `#@ preaggregate storage=` naming a destination that contains a quote or backslash/,
      names: "measure",
   },
   {
      code: "rollup-not-built",
      match: /Source `([^`]+)` declares `#@ preaggregate` but joins .* with a fan-out join/,
      names: "source",
   },
];

/**
 * The sources a base finding of {@link PREAGGREGATE_ONLY_RULES} is about,
 * or undefined when it is not one: a measure resolved to the sources whose
 * `#@ preaggregate` lines annotate it (`preaggregateMeasures`).
 */
function preaggregateOnlyRuleSources(
   f: SnapshotFinding,
   measures: readonly string[],
): string[] | undefined {
   for (const rule of PREAGGREGATE_ONLY_RULES) {
      if (f.code !== rule.code) continue;
      const named = rule.match.exec(f.message)?.[1];
      if (named === undefined) continue;
      if (rule.names === "source") return [named];
      return measures
         .filter((m) => m.endsWith(`.${named}`))
         .map((m) => m.slice(0, -named.length - 1));
   }
   return undefined;
}

/**
 * E11: the rows a `#@ preaggregate` line being judged by `#(rollup)`'s rules
 * alone explains, reclassed from
 * `unexpected`:
 *
 *  - a base-only finding of one of v1's four `#@ preaggregate`-only rules;
 *  - the base's refusal of a source's rollups for its fan-out join;
 *  - a rollup of a source such a finding names, newly planned at a grain a
 *    `#@ preaggregate` line on it declares (`preaggregateGrains`), and its
 *    placement advisories; a rollup at any other grain stays unexpected;
 *  - when the base's load failed for those findings alone and the
 *    candidate's loads: the load row, and everything the candidate now
 *    plans or warns about.
 */
function judgedAsRollup(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
   rows: BuildingRow[],
): void {
   const measures = base.preaggregateMeasures ?? [];
   const named = new Set<string>();
   const ruled = new Set<SnapshotFinding>();
   for (const f of base.findings) {
      const sources = preaggregateOnlyRuleSources(f, measures);
      if (sources === undefined || sources.length === 0) continue;
      ruled.add(f);
      for (const s of sources) named.add(s);
   }
   if (ruled.size === 0) return;
   const loadNowSucceeds =
      base.loadFailed &&
      !candidate.loadFailed &&
      base.findings
         .filter((f) => f.tier === "malformed")
         .every((f) => ruled.has(f));
   // A newly planned rollup is accepted only at a grain a `#@ preaggregate`
   // line on its base declares, of a source a dropped rule named (any base
   // when the base's load failed for those rules alone).
   const grains = candidate.preaggregateGrains ?? base.preaggregateGrains ?? {};
   const rollupNames = new Set(
      Object.values(candidate.sources)
         .filter((c) => c.origin === "rollup")
         .map((c) => c.name),
   );
   const accepted = new Set(
      Object.values(candidate.sources)
         .filter((c) => {
            const of = c.rollupOf;
            return (
               c.origin === "rollup" &&
               of !== undefined &&
               (loadNowSucceeds || named.has(of.base)) &&
               (grains[of.base] ?? []).some((g) => same(g, of.grain))
            );
         })
         .map((c) => c.name),
   );
   for (const row of rows) {
      if (row.class !== "unexpected" || row.about === undefined) continue;
      const a = row.about;
      let why: string | undefined;
      if (a.kind === "finding" && a.side === "base" && ruled.has(a.finding)) {
         why =
            "a rule v1 applied to #@ preaggregate alone, which #(rollup) does not";
      } else if (a.kind === "load" && loadNowSucceeds) {
         why =
            "the load failed on the base only for rules #(rollup) does not apply";
      } else if (
         a.kind === "refusal" &&
         a.side === "base" &&
         base.refused[a.id]?.reason === "join_not_in_grain" &&
         named.has(base.refused[a.id].name)
      ) {
         why =
            "v1 refused this source's #@ preaggregate rollups for its fan-out join; #(rollup) builds them";
      } else if (
         a.kind === "source" &&
         a.side === "candidate" &&
         (candidate.sources[a.id]?.origin === "rollup"
            ? accepted.has(candidate.sources[a.id].name)
            : loadNowSucceeds)
      ) {
         why = loadNowSucceeds
            ? "planned now that the load succeeds"
            : "a rollup the line now builds, as #(rollup) does";
      } else if (
         a.kind === "finding" &&
         a.side === "candidate" &&
         (rollupNames.has(subjectOf(a.finding))
            ? accepted.has(subjectOf(a.finding)) &&
              (loadNowSucceeds || STORAGE_ADVISORIES.has(a.finding.code))
            : loadNowSucceeds)
      ) {
         why = loadNowSucceeds
            ? "raised now that the load succeeds"
            : "the placement advisory of a rollup the line now builds";
      }
      if (why !== undefined) {
         row.class = "E11_preaggregate_judged_as_rollup";
         row.detail = `${row.detail} (${why})`;
         if (row.full !== undefined) row.full = `${row.full} (${why})`;
      }
   }
}

/**
 * The incremental-declaration rejections the plan now judges on a source it
 * refuses (`refresh="incremental"` with no `watermark=`, and the other keys
 * judged without the build's columns), by the code and the wording of
 * `incrementalDeclarationRejections`.
 */
const INCREMENTAL_REJECTION =
   /^(?:#@ persist|#\(materialize\)) source "([^"]+)" declares (?:refresh=|merge_key=|watermark=|lookback=)/;

/**
 * E12: an incremental declaration judged on a source the base refused
 * `free_parameter` (a `#@ persist` or `#(materialize)` with an unbound
 * parameter): the candidate's load now fails with that rejection, so the
 * load row, the rejection, and everything the base planned, refused or
 * warned about in that package are reclassed from `unexpected`. Holds only
 * when every malformed finding the candidate adds is such a rejection, on a
 * source the base refused `free_parameter`.
 */
function judgedOnRefused(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
   rows: BuildingRow[],
): void {
   if (base.loadFailed || !candidate.loadFailed) return;
   const freeParameter = new Set(
      Object.values(base.refused)
         .filter((r) => r.reason === "free_parameter")
         .map((r) => r.name),
   );
   const kept = new Set(base.findings.map(findingKey));
   const added = candidate.findings.filter(
      (f) => f.tier === "malformed" && !kept.has(findingKey(f)),
   );
   const rejection = (f: SnapshotFinding) => {
      const named = INCREMENTAL_REJECTION.exec(f.message)?.[1];
      return (
         (f.code === "persist-invalid" || f.code === "materialize-invalid") &&
         named !== undefined &&
         freeParameter.has(named)
      );
   };
   if (added.length === 0 || !added.every(rejection)) return;
   for (const row of rows) {
      if (row.class !== "unexpected" || row.about === undefined) continue;
      const a = row.about;
      const moved =
         a.kind === "load" ||
         (a.kind === "finding" &&
            (a.side === "base" || rejection(a.finding))) ||
         ((a.kind === "source" || a.kind === "refusal") && a.side === "base");
      if (!moved) continue;
      const why =
         a.kind === "finding" && a.side === "candidate"
            ? "an incremental declaration judged on a source refused free_parameter"
            : "the load now fails on an incremental declaration of a source refused free_parameter";
      row.class = "E12_incremental_judged_on_refused";
      row.detail = `${row.detail} (${why})`;
      if (row.full !== undefined) row.full = `${row.full} (${why})`;
   }
}

/** The advisories a planned `storage=` table carries for its placement. */
const STORAGE_ADVISORIES = new Set([
   "materialization-storage-mode",
   "materialization-destination-missing",
]);

/** The `*-not-built` warning codes of the three legs E15 plans. */
const NOT_BUILT_CODES = new Set([
   "persist-not-built",
   "persist-view-not-built",
   "persist-query-not-built",
]);

/**
 * E15's evidence: the pair table a source the base refused
 * `upstream_table_unusable` is planned over on the candidate, when it is a
 * `storage=` persisted view, named query or `#@ persist` source whose
 * build reads a `#(materialize)` pair table (`kind: "pair"`) stored in the
 * same destination; else undefined.
 */
function pairUpstreamOf(
   id: string,
   c: SnapshotSource,
   base: PlanSnapshot,
   candidate: PlanSnapshot,
): string | undefined {
   const destination = storageOf(c);
   if (
      base.refused[id]?.reason !== "upstream_table_unusable" ||
      destination === undefined ||
      !["view", "query", "persist"].includes(c.origin)
   ) {
      return undefined;
   }
   return c.dependsOn.find((edge) => {
      const upstream = candidate.sources[edge];
      return upstream?.kind === "pair" && storageOf(upstream) === destination;
   });
}

/**
 * Whether `f`'s subject (a source, `<query>`, or `<source> -> <view>`) names
 * a source E15 holds for: the base refused it, and the candidate plans it
 * over a pair table in its destination.
 */
function newlyOverPairTable(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
   f: SnapshotFinding,
): boolean {
   const subject = subjectOf(f);
   const names = new Set([subject, ...refusedNamesOfSubject(subject)]);
   return Object.entries(candidate.sources).some(
      ([id, c]) =>
         names.has(c.name) &&
         pairUpstreamOf(id, c, base, candidate) !== undefined,
   );
}

/**
 * Whether `f`'s subject is a `storage=` `#@ persist` source the base refused
 * `upstream_table_unusable` and the candidate plans with an edge to a
 * `#(materialize)` table (E7).
 */
function newlyOverMaterialized(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
   f: SnapshotFinding,
): boolean {
   return Object.entries(candidate.sources).some(
      ([id, c]) =>
         splitLabel(id)[0] === subjectOf(f) &&
         c.origin === "persist" &&
         storageOf(c) !== undefined &&
         base.refused[id]?.reason === "upstream_table_unusable" &&
         c.dependsOn.some(
            (edge) => candidate.sources[edge]?.origin === "materialize",
         ),
   );
}

/**
 * Whether every string read `reads` records names, as its upstream, a
 * persisted `.sql()` source of the candidate (E8): a read recorded where
 * the base recorded none because it did not count that upstream as stored.
 */
function readsOnlySqlUpstreams(
   reads: unknown,
   candidate: PlanSnapshot,
): boolean {
   const list = (reads as { reads?: { upstream?: unknown }[] } | null)?.reads;
   if (!Array.isArray(list) || list.length === 0) return false;
   return list.every((r) => {
      const upstream = typeof r.upstream === "string" ? r.upstream : "";
      const name = upstream.slice(0, upstream.indexOf("@"));
      const file = upstream.slice(upstream.indexOf("@") + 1);
      return Object.entries(candidate.sources).some(
         ([id, c]) =>
            c.name === name &&
            c.sqlSelect &&
            c.origin === "persist" &&
            file.endsWith(`/${splitLabel(id)[1].replace(/^<pkg>\//, "")}`),
      );
   });
}

/**
 * E5's declarer: a source `f`'s subject extends whose own
 * `persist-not-materializable` finding both plans carry unchanged.
 */
function keptDeclarer(
   base: PlanSnapshot,
   candidate: PlanSnapshot,
   f: SnapshotFinding,
): string | undefined {
   const chain = extendsChain(base, modelOf(f), subjectOf(f));
   const kept = new Set(candidate.findings.map(findingKey));
   return chain.find((name) =>
      base.findings.some(
         (g) =>
            g.code === "persist-not-materializable" &&
            subjectOf(g) === name &&
            kept.has(findingKey(g)),
      ),
   );
}

/**
 * Whether the advisory `f` was about an address an inherited-only source
 * that left the plan (an E1) shared: E3 is that advisory gone, and only it.
 */
function sharedWithInheritedOnly(
   base: PlanSnapshot,
   f: SnapshotFinding,
   e1Addresses: ReadonlySet<string>,
): boolean {
   const subject = subjectOf(f);
   return Object.values(base.sources).some(
      (s) => s.name === subject && e1Addresses.has(s.sourceEntityId),
   );
}

function isOmitted(s: PlanSnapshot, sourceID: string): boolean {
   return s.omittedSources.some((o) => o.sourceID === sourceID);
}

function storageOf(s: SnapshotSource): string | undefined {
   const fields = s.annotationFields as { storage?: string } | undefined;
   return fields?.storage;
}

/** A value whole, for a row's digest. */
function whole(value: unknown): string {
   return typeof value === "string"
      ? value
      : (JSON.stringify(value) ?? "absent");
}

/**
 * E10: `fact` (freshness or queryMetadata) moved on a persisted source that
 * another file imports, and that importer's `##` layer text for the fact
 * differs from the declaring file's, so the native planner reading the
 * declaring file's layers rather than the importer's explains the move. A
 * freshness that loosened is never explained this way.
 */
function movedToDeclaringLayers(
   base: PlanSnapshot,
   b: SnapshotSource,
   c: SnapshotSource,
   fact: keyof SnapshotSource,
): boolean {
   const declaring = b.modelPath;
   if (b.origin !== "persist" || declaring === undefined) return false;
   const layers = base.layers ?? {};
   const own = layers[declaring]?.[fact as "freshness" | "queryMetadata"];
   if (own === undefined) return false;
   const importerDiffers = Object.entries(base.imports ?? {}).some(
      ([importer, imported]) =>
         importer !== declaring &&
         imported.includes(declaring) &&
         layers[importer]?.[fact as "freshness" | "queryMetadata"] !== own,
   );
   if (!importerDiffers) return false;
   return fact !== "freshness" || !freshnessLoosened(b.freshness, c.freshness);
}

/** A duration string (`90s`, `15m`, `24h`, `7d`, `2w`) in seconds, or undefined. */
function durationSeconds(text: unknown): number | undefined {
   const m = /^\s*(\d+(?:\.\d+)?)\s*([smhdw])\s*$/.exec(String(text ?? ""));
   if (!m) return undefined;
   const unit = { s: 1, m: 60, h: 3600, d: 86400, w: 604800 }[m[2]]!;
   return Number(m[1]) * unit;
}

/**
 * Whether a freshness moved looser: a window that grew or was dropped (or
 * cannot be compared), or a fallback that serves staler answers
 * (`fail` and `live` never serve stale rows; `stale_ok` does).
 */
function freshnessLoosened(before: unknown, after: unknown): boolean {
   const b = (before ?? {}) as { window?: string; fallback?: string };
   const a = (after ?? {}) as { window?: string; fallback?: string };
   if (b.window !== undefined) {
      const was = durationSeconds(b.window);
      const now = durationSeconds(a.window);
      if (was === undefined || now === undefined || now > was) return true;
   }
   const rank = (f: string | undefined) =>
      f === undefined ? undefined : f === "stale_ok" ? 0 : 1;
   if (b.fallback !== undefined && a.fallback === undefined) return true;
   if (a.fallback !== undefined) {
      const was = rank(b.fallback);
      const now = rank(a.fallback)!;
      if (was === undefined ? now === 0 : now < was) return true;
   }
   return false;
}

/** A value for a detail line: short, and never a whole SQL text. */
function short(value: unknown): string {
   const text = typeof value === "string" ? value : JSON.stringify(value);
   if (text === undefined) return "absent";
   return text.length > 120 ? `${text.slice(0, 117)}...` : text;
}

/** A row someone reviewed and accepted by hand, matched exactly. */
export interface AcceptedRow {
   /** The package the row is about (its `publisher.json` name). */
   package: string;
   sourceID: string;
   class: string;
   /** The row's `digest`: the whole difference, not its cut detail. */
   digest: string;
   /** The row's detail, for the person reading the file; not matched. */
   detail?: string;
}

/**
 * `rows`, each one an `accepted` entry matches exactly (the package, sourceID,
 * class and digest) marked `accepted`: a hand-reviewed difference, such as a
 * planned change between a pinned release and the base commit that no class
 * describes. An accepted row does not fail the diff. The digest covers the
 * whole difference, and the package keeps one fixture's acceptance from
 * matching another's row of the same `<pkg>` sourceID.
 */
export function withAccepted(
   rows: readonly DiffRow[],
   accepted: readonly AcceptedRow[],
   packageName: string,
): (DiffRow & { accepted?: true })[] {
   const keys = new Set(
      accepted.map((a) =>
         JSON.stringify([a.package, a.sourceID, a.class, a.digest]),
      ),
   );
   return rows.map((r) =>
      keys.has(JSON.stringify([packageName, r.sourceID, r.class, r.digest]))
         ? { ...r, accepted: true as const }
         : r,
   );
}

/** Whether every row is an expected class or accepted. */
export function onlyExpectedOrAccepted(
   rows: readonly (DiffRow & { accepted?: true })[],
): boolean {
   return rows.every((r) => r.class !== "unexpected" || r.accepted);
}

/**
 * The differences between `candidate` and `twin`, the same package with each
 * `#@ preaggregate` line written as its `#(rollup)` line, both planned by the
 * candidate: every one but the deprecation warning, which only the synonym
 * raises, as an `unexpected` row. Empty when E11's rows are proven: the
 * synonym plans exactly as `#(rollup)`.
 */
export function rollupTwinDifferences(
   twin: PlanSnapshot,
   candidate: PlanSnapshot,
): DiffRow[] {
   return diffPlans(
      { ...twin, persistLeg: "v2" },
      { ...candidate, persistLeg: "v2" },
   )
      .filter(
         (r) =>
            !/\[deprecated-preaggregate-annotation\]/.test(
               r.detail.split(" (looks like")[0],
            ),
      )
      .map((r) => ({
         ...r,
         class: "unexpected" as const,
         detail: `differs from its #(rollup) twin: ${r.detail}`,
      }));
}

/**
 * The rows the base and `twin` differ by, where `twin` is the package with
 * the incremental keys of the sources E12 names removed, planned by the
 * candidate: every source but those is compared there, since the candidate
 * itself fails to load. Each row that is not an expected class (or E12's
 * own) is returned, `unexpected`.
 */
export function incrementalTwinRows(
   base: PlanSnapshot,
   twin: PlanSnapshot,
): DiffRow[] {
   return diffPlans(base, twin)
      .filter((r) => r.class === "unexpected")
      .map((r) => ({
         ...r,
         detail: `with its incremental keys removed: ${r.detail}`,
      }));
}

/**
 * The sources whose incremental declaration the candidate's load rejects
 * (E12), by name: the ones E12's twin removes the incremental keys of.
 */
export function incrementalRejectionsOf(candidate: PlanSnapshot): Set<string> {
   return new Set(
      candidate.findings
         .map((f) => INCREMENTAL_REJECTION.exec(f.message)?.[1])
         .filter((n): n is string => n !== undefined),
   );
}

/**
 * The rows the base's plan of the package with its `#@ preaggregate` lines
 * removed (`baseTwin`, planned by the base) and the candidate's plan differ
 * by, for every source but a rollup: an E11 package whose base load failed
 * only on the rules v1 applied to that spelling compared none of its other
 * sources with v1, and this does. A rollup's rows, and the findings a
 * `#@ preaggregate` line raises, are the rollup twin's to compare
 * ({@link rollupTwinDifferences}); every other row that is not an expected
 * class is returned, `unexpected`.
 */
export function strippedBaseRows(
   baseTwin: PlanSnapshot,
   candidate: PlanSnapshot,
): DiffRow[] {
   const rollups = new Set(
      [baseTwin, candidate].flatMap((s) =>
         Object.entries(s.sources)
            .filter(([, src]) => src.origin === "rollup")
            .flatMap(([id, src]) => [id, src.name]),
      ),
   );
   const measures = new Set(candidate.preaggregateMeasures ?? []);
   // A rollup's placement advisory is raised on its base, worded by the
   // measures pre-aggregated there.
   const rollupBases = new Set(
      Object.values(candidate.sources)
         .map((src) => src.rollupOf?.base)
         .filter((b): b is string => b !== undefined),
   );
   const preaggregateFinding = (f: SnapshotFinding) =>
      raisedByPreaggregate(f, measures) ||
      rollups.has(subjectOf(f)) ||
      (STORAGE_ADVISORIES.has(f.code) &&
         rollupBases.has(subjectOf(f)) &&
         /pre-aggregated|rollup/i.test(f.message));
   const findingOf = (r: DiffRow) =>
      /^finding on the (?:base|candidate) only: \[([a-z0-9-]+)\]/.exec(
         r.detail,
      )?.[1];
   // With its rollups' lines gone the base may plan nothing, and so have no
   // build plan: that is no sources, compared as such.
   return diffPlans(
      baseTwin.planUnavailable
         ? { ...baseTwin, planUnavailable: candidate.planUnavailable }
         : baseTwin,
      candidate,
   )
      .filter((r) => r.class === "unexpected")
      .filter((r) => !rollups.has(r.sourceID))
      .filter((r) => {
         if (findingOf(r) === undefined) return true;
         // Matched by the whole finding, its full message included (the
         // row's digest holds it), so a base's own advisory of the same code
         // that changed is never taken for its rollup's.
         const side = r.detail.startsWith("finding on the base only")
            ? { label: "base", findings: baseTwin.findings }
            : { label: "candidate", findings: candidate.findings };
         return !side.findings.some(
            (f) =>
               preaggregateFinding(f) &&
               subjectOf(f) === r.sourceID &&
               r.digest ===
                  rowDigest(
                     r.sourceID,
                     r.class,
                     `finding on the ${side.label} only: [${f.code}] ${f.message}`,
                  ),
         );
      })
      .map((r) => ({
         ...r,
         detail: `with its #@ preaggregate lines removed on the base: ${r.detail}`,
      }));
}
