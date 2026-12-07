// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where a persist source's givens sit, and whether that lets the source be
 * materialized and served per caller.
 *
 * The rule this module turns on (established by probing Malloy): a persist
 * source's build SQL is the persisted relation ALONE. Its own `filterList`
 * (extend-block `where:`) and `fields` (`dimension:` / `measure:` / `join:`)
 * are NOT in it; they refine the relation when it is READ. A given there is
 * never frozen into the artifact and is re-applied per caller at read.
 *
 * A given ANYWHERE ELSE is substituted at build time with the declaration
 * default, so every caller is served one caller's slice:
 * {@link buildSubstitutesAGiven}, a hard refusal on both tiers.
 *
 * Of the read-time positions only an extend-block `where:` is a stripped term,
 * which the build plan reports and the incremental merge scopes by. A given
 * anywhere else at read (a field, a join's `on:`, a source joined that is
 * itself scoped by a given) is not in the build either: the served copy keeps
 * it as written, so the database tier answers it per caller, as live does
 * (persist_join_given_scoped_target.component.spec.ts). {@link
 * admitGivenPositions} classifies such a source `reads_given`, naming the
 * position, which is what marks it an access input to the current-time check
 * (materialization_eligibility.ts) and leaves its stripped terms off the
 * plan. Neither use serves or refuses it.
 *
 * Surface: `admitGivenPositions`, `buildSubstitutesAGiven`,
 * `inheritedGivenWhereRefusal` and `readTimeDynamicTerms` for the eligibility
 * gates (and the build plan's stripped terms, and the incremental
 * declaration's merge scope); `classifyWhereTerms`, the one `where:` term
 * classifier, for the `#(materialize)`, rollup and rolling-window planners;
 * `givenTerms` and `givenReadingFilterTerms` for the served copy and the
 * filter-binding guard; and the field readers (`givenReadingFields`,
 * `currentTimeFields`, `readsCurrentTime`, `withinDeclaration`) for the
 * planners and the probe compiler. Reads compiled IR only; unreadable IR is
 * a refusal.
 */

import { sourceDefOf } from "../../governance/ir/compiled_model";
import { Annotations, type PersistSource } from "@malloydata/malloy";
import { TemporalFilterExpression } from "@malloydata/malloy-filter";
import { collectGivenRefs } from "../../given";
import { sigilLineOpens } from "../../annotation_reader";
import { readsAGiven } from "../../probe_compiler";
import { forEachFieldPath } from "../../governance/ir/array_query";
import {
   NOW_OFFSET_UNITS,
   type MalloyRange,
   type NowComparisonOp,
   type NowOffsetUnit,
   type RollingWindow,
   type TermUse,
} from "../domain/read_time_terms";

/**
 * Why a read-time position of a given is refused. A given the stored relation
 * would read, wherever it sits (the persisted query, a field, a join's `on:`,
 * a joined source), is `reads_given`, the reason every other
 * route reports; the detail names where it sits.
 */
type DynamicTermRefusal = "reads_given" | "inherited_where_with_given";

/**
 * One extend-block `where:` conjunct that references a given: absent from the
 * build, re-applied at read. `code` is the term's verbatim text; `givens`
 * are the names it reads.
 */
export interface DynamicTerm {
   code: string;
   givens: string[];
   /**
    * The source's OWN columns this term constrains (single-segment paths). An
    * empty list means the term cannot be expressed over the stored table's
    * columns. Read by the incremental apply to scope a `merge_key=` match; not
    * on the wire.
    */
   columns: string[];
}

type DynamicTermClassification =
   | { ok: true; terms: DynamicTerm[] }
   | { ok: false; reason: DynamicTermRefusal; detail: string };

type FieldRefusal = { ok: false; reason: DynamicTermRefusal; detail: string };

/** Max IR depth to walk; deep enough for real sources, a hang backstop. */
const MAX_WALK_DEPTH = 200;

/** The given names referenced anywhere in a slice of IR, in first-seen order. */
function givenNames(node: unknown): string[] {
   const names = new Set<string>();
   collectGivenRefs(node, names);
   return [...names];
}

/**
 * Whether the BUILD substitutes a given's value into the relation it writes.
 *
 * For a query-shaped source, the query's transitive `givenUsage` answers it
 * (verified against `getSQL()`: givens inside the persisted query or the input
 * source's `where:` report there; the persist source's own extend block does
 * not). A non-query source (`base extend { where: … }`) builds the base
 * unfiltered, so a structural walk over everything but the two read-time keys
 * answers instead. Fails closed: unreadable IR is a refusal.
 */
export function buildSubstitutesAGiven(persistSource: PersistSource): boolean {
   let def: unknown;
   try {
      def = sourceDefOf(persistSource) as unknown;
   } catch {
      return true;
   }
   return defSubstitutesAGiven(def);
}

/** {@link buildSubstitutesAGiven} over a compiled source definition. */
function defSubstitutesAGiven(def: unknown): boolean {
   try {
      if (def === null || typeof def !== "object") {
         throw new Error("compiled source definition is not readable");
      }
      const query = (def as { query?: unknown }).query;
      if (query !== null && typeof query === "object") {
         const usage = (query as { givenUsage?: unknown }).givenUsage;
         // The marker summarises what the pipeline REFERENCES, and a source
         // ARGUMENT (`pp(x is $ORG_ID) -> { … }`) binds without being
         // referenced — so an empty marker is only trusted once the argument
         // holders are clear.
         if (Array.isArray(usage) && usage.length > 0) return true;
         if (argumentBindsAGiven(query)) return true;
         if (Array.isArray(usage)) return false;
      }
      const {
         filterList: _readTimeFilters,
         fields: _readTimeFields,
         ...relation
      } = def as Record<string, unknown>;
      return readsAGiven(relation, new WeakSet());
   } catch {
      return true;
   }
}

/**
 * Whether a given is bound into the relation as a source ARGUMENT
 * (`pp(x is $ORG_ID) -> { … }`). That bakes the default into the build SQL
 * but binds at `structRef` construction, so the `givenUsage` marker reads empty.
 *
 * Every `arguments` holder under the query is searched, not just the query's
 * own: a given binding a JOINED source on the input sits under
 * `structRef.fields` and the marker misses it too (measured), as does a chain
 * of parameterized sources. The cost, accepted: a parameterized given-filtered
 * join the query does NOT read is refused as well. Over-refusal loses a tier;
 * under-refusal loses tenant isolation.
 *
 * A CONSTANT argument bakes too but has no per-caller binding, so it is left
 * alone (the shape `parameter-eligibility` admits).
 */
function argumentBindsAGiven(node: unknown, depth = 0): boolean {
   if (depth > MAX_WALK_DEPTH) {
      throw new Error("argument walk exceeded max depth");
   }
   if (node === null || typeof node !== "object") return false;
   if (Array.isArray(node)) {
      return node.some((item) => argumentBindsAGiven(item, depth + 1));
   }
   for (const [key, value] of Object.entries(node)) {
      if (
         (key === "arguments" || key === "sourceArguments") &&
         readsAGiven(value, new WeakSet())
      ) {
         return true;
      }
      if (argumentBindsAGiven(value, depth + 1)) return true;
   }
   return false;
}

/**
 * Whether the BUILD of a v1 `#@ persist` source reads the current time
 * (`now`), so its table holds the rows as of the build while a live query
 * reads them as of each read. The build is the persisted relation alone
 * (probed: the relation's own SQL, never the source's extend block), so the
 * positions are those of {@link buildSubstitutesAGiven}: the persisted query
 * ({@link pipelineReadsCurrentTime}) and, for a non-query source, everything
 * but the read-time `filterList` and `fields`. Fails closed: unreadable IR is
 * a refusal.
 */
export function buildReadsCurrentTime(persistSource: PersistSource): boolean {
   try {
      return relationReadsCurrentTime(sourceDefOf(persistSource) as unknown);
   } catch {
      return true;
   }
}

/**
 * {@link buildReadsCurrentTime} over a compiled source definition: its query
 * when it is query-shaped, else everything but its `filterList` and
 * `fields`, which are applied at every read. For a `#(materialize)` source,
 * whose own `where:` the served copy applies again at read, this is the
 * relation nothing applies again. Fails closed: unreadable IR reads it.
 */
export function relationReadsCurrentTime(def: unknown): boolean {
   try {
      if (def === null || typeof def !== "object") return true;
      const query = (def as { query?: unknown }).query;
      if (query !== null && typeof query === "object") {
         return queryReadsCurrentTime(query, 0);
      }
      const {
         filterList: _readTimeFilters,
         fields: _readTimeFields,
         ...relation
      } = def as Record<string, unknown>;
      return readsCurrentTime(relation);
   } catch {
      return true;
   }
}

/**
 * Whether a planned table is stored as of its build: a v1 `#@ persist`
 * source, a persisted view or a persisted query (`kind` `persist` or `view`)
 * whose build reads the current time ({@link buildReadsCurrentTime}). Such a
 * table is rebuilt on every run, never carried forward as unchanged, and its
 * package says its answers are as of its build. A `#(materialize)` table is
 * judged by its plan's `buildReadsCurrentTime` instead (build_plan.ts), and
 * a rollup that reads the clock is refused, so neither is one here.
 */
export function storedAsOfBuild(
   persistSource: PersistSource,
   kind: string | undefined,
): boolean {
   if (kind !== "persist" && kind !== "view") return false;
   // A source whose definition cannot be read is refused elsewhere; it is
   // not called stored as of its build.
   let def: unknown;
   try {
      def = sourceDefOf(persistSource) as unknown;
   } catch {
      return false;
   }
   if (def === null || typeof def !== "object") return false;
   return buildReadsCurrentTime(persistSource);
}

/**
 * Where the BUILD of a persist source reads the current time, in the
 * author's words, for a message: each `where:` term (`where: ts ~ f'last 7
 * days'`) and each field (`` the field `recent` ``) of the persisted relation
 * that reads it, at most `limit`, first found first. Empty when none is
 * named (the clock is read somewhere the compiler records no text).
 */
export function currentTimeReadsOf(
   persistSource: PersistSource,
   limit = 3,
): string[] {
   let relation: unknown;
   try {
      const def = sourceDefOf(persistSource) as unknown;
      if (def === null || typeof def !== "object") return [];
      const query = (def as { query?: unknown }).query;
      if (query !== null && typeof query === "object") {
         relation = query;
      } else {
         const {
            filterList: _readTimeFilters,
            fields: _readTimeFields,
            ...rest
         } = def as Record<string, unknown>;
         relation = rest;
      }
   } catch {
      return [];
   }
   const out: string[] = [];
   const seen = new WeakSet<object>();
   const walk = (node: unknown, depth: number): void => {
      if (out.length >= limit || depth > MAX_WALK_DEPTH) return;
      if (node === null || typeof node !== "object") return;
      if (seen.has(node)) return;
      seen.add(node);
      if (Array.isArray(node)) {
         for (const item of node) walk(item, depth + 1);
         return;
      }
      const record = node as Record<string, unknown>;
      const e = record.e;
      if (e !== undefined && readsCurrentTime(e)) {
         const code = record.code;
         const name = record.as ?? record.name;
         // malloy-text: the author's own text, quoted in a warning's message,
         // not generated Malloy
         const said =
            record.node === "filterCondition" && typeof code === "string"
               ? `\`where: ${code}\``
               : typeof name === "string" && record.join === undefined
                 ? `the field \`${name}\``
                 : undefined;
         if (said !== undefined) {
            if (!out.includes(said)) out.push(said);
            return;
         }
      }
      for (const [key, value] of Object.entries(record)) {
         if (
            key === "at" ||
            key === "location" ||
            key === "annotations" ||
            key === "stableFilter"
         ) {
            continue;
         }
         walk(value, depth + 1);
      }
   };
   walk(relation, 0);
   return out;
}

/**
 * Whether a compiled query reads the current time, as its SQL would: its
 * stages ({@link pipelineReadsCurrentTime}) over the source it reads. A source
 * referenced by name rather than inlined is decided by the whole query.
 */
function queryReadsCurrentTime(query: unknown, depth: number): boolean {
   if (depth > MAX_WALK_DEPTH) return true; // fail closed
   if (query === null || typeof query !== "object") return false;
   const { structRef, pipeline } = query as {
      structRef?: unknown;
      pipeline?: unknown;
   };
   if (structRef === null || typeof structRef !== "object") {
      return readsCurrentTime(query);
   }
   return pipelineReadsCurrentTime(
      structRef,
      Array.isArray(pipeline) ? pipeline : [],
      depth,
   );
}

/**
 * Whether a pipeline's result reads the current time: `now` in a stage, or in
 * the `where:` of the source it reads (inherited terms included), or in a
 * field or join of that source a stage reads (a `select: *` included), or
 * anywhere in the query that source is itself built from (a query-shaped base
 * at any depth, imported or not, or an upstream persist inlined into it).
 * The rule both a v1 `#@ persist` build and a persisted view or query use.
 */
export function pipelineReadsCurrentTime(
   input: unknown,
   stages: readonly unknown[],
   depth = 0,
): boolean {
   const source = (input ?? {}) as {
      fields?: unknown;
      filterList?: unknown;
      query?: unknown;
   };
   if (readsCurrentTime(source.filterList) || readsCurrentTime(stages)) {
      return true;
   }
   if (
      source.query !== undefined &&
      queryReadsCurrentTime(source.query, depth + 1)
   ) {
      return true;
   }
   const timed = currentTimeFields(source.fields);
   if (timed.size === 0) return false;
   return stagesReadPaths(stages).some((p) => dependsOnCurrentTime(p, timed));
}

const STAGE_PATH_SKIPPED_KEYS: ReadonlySet<string> = new Set([
   "at",
   "location",
   "annotations",
   "outputStruct",
]);

/**
 * The dotted field paths of the input source a compiled pipeline reads: its
 * first stage's expanded usage, and every field reference in that stage, its
 * nests included (a `select: *` names each field of the source as a
 * `fieldref`, and its expanded usage lists only the columns those fields read
 * in turn). A later stage names the previous stage's outputs, not the
 * source's fields; its own `now` is caught by the walk over every stage.
 */
function stagesReadPaths(stages: readonly unknown[]): string[] {
   const out = new Set<string>();
   const first = stages[0];
   if (first === undefined) return [];
   const usage = (first as { expandedFieldUsage?: unknown } | null)
      ?.expandedFieldUsage;
   for (const u of Array.isArray(usage) ? usage : []) {
      const p = (u as { path?: unknown } | null)?.path;
      if (Array.isArray(p) && p.length > 0) out.add(p.join("."));
   }
   forEachFieldPath(first, (path) => out.add(path.join(".")), {
      fieldrefs: true,
      skipKeys: STAGE_PATH_SKIPPED_KEYS,
   });
   return [...out];
}

/**
 * Admit or refuse a persist source by the POSITION of every given it reads,
 * returning the extend-block `where:` terms that may be stripped from the
 * build and re-applied at read, or the first position that cannot be.
 *
 * The terms are the given-reading subset of {@link classifyWhereTerms}, the one
 * `where:` term classifier; this pass decides only where the givens may sit.
 * The baked check runs FIRST: a baked given is the one position nothing at
 * read can rescue, so reporting anything else would send the author to the wrong
 * line. Fails closed: a given in a position this pass does not know is
 * classified `reads_given`, so the source counts as an access input.
 *
 * A baked given refuses the source (see the eligibility gates); every other
 * `reads_given` here names a read-time position the served copy keeps as
 * written and evaluates per caller (see the module comment).
 */
export function admitGivenPositions(
   persistSource: PersistSource,
): DynamicTermClassification {
   let def: unknown;
   try {
      def = sourceDefOf(persistSource) as unknown;
   } catch (err) {
      return unreadable(err, "which givens the build would bake in");
   }
   return classifyDef(def);
}

/** {@link admitGivenPositions} over a compiled source definition. */
function classifyDef(def: unknown): DynamicTermClassification {
   if (defSubstitutesAGiven(def)) {
      return {
         ok: false,
         reason: "reads_given",
         detail:
            `a given is read while the persisted relation is BUILT, so its ` +
            `value is substituted at build time — from the declaration's ` +
            `default, the only value available then — and every caller is ` +
            `served that one slice. Move the given out of the persisted query ` +
            `and into the source's extend block (\`where: …\`), where it is ` +
            `left out of the build and applied per caller when the artifact ` +
            `is read`,
      };
   }
   if (def === null || typeof def !== "object") {
      return unreadable(
         new Error("compiled source definition is not readable"),
         "which givens the build would bake in",
      );
   }
   const record = def as Record<string, unknown>;

   try {
      const fieldRefusal = classifyFields(record.fields);
      if (fieldRefusal) return fieldRefusal;

      // Only the persisted source's own declaration is re-applied at read
      // by the served copy, so a given-reading `where:` it inherits from a
      // base is refused (the source answers live, under the term).
      const inherited = inheritedGivenTerm(record);
      if (inherited !== undefined) {
         return {
            ok: false,
            reason: "inherited_where_with_given",
            detail: inheritedWhereDetail(inherited),
         };
      }

      const terms = givenTerms(classifyWhereTerms(record));

      // Fail-closed sweep: `filterList` and `fields` were classified above and
      // `query` cleared by the baked check; a given anywhere else is refused.
      const {
         filterList: _accounted,
         fields: _alsoAccounted,
         query: _cleared,
         ...rest
      } = record;
      if (readsAGiven(rest, new WeakSet())) {
         return {
            ok: false,
            reason: "reads_given",
            detail:
               `a given sits in a part of the source this pass cannot place ` +
               `— it is neither an extend-block \`where:\` nor a field ` +
               `declared on the source — so the publisher cannot prove the ` +
               `build leaves it out`,
         };
      }
      return { ok: true, terms };
   } catch (err) {
      return unreadable(err, "the build leaves every given out");
   }
}

/**
 * Why a persisted source whose given-reading `where:` is inherited is refused
 * (`inherited_where_with_given`), on either tier: the refusal's detail, or
 * undefined when every such term is the source's own. Unreadable IR is a
 * refusal.
 */
export function inheritedGivenWhereRefusal(
   persistSource: PersistSource,
): string | undefined {
   let def: unknown;
   try {
      def = sourceDefOf(persistSource) as unknown;
   } catch {
      return inheritedWhereDetail("");
   }
   if (def === null || typeof def !== "object") return inheritedWhereDetail("");
   const inherited = inheritedGivenTerm(def as Record<string, unknown>);
   return inherited === undefined ? undefined : inheritedWhereDetail(inherited);
}

function inheritedWhereDetail(code: string): string {
   return (
      // malloy-text: markdown code formatting in a refusal reason, not Malloy
      `${code ? `\`where: ${code}\`` : "a `where:`"} reads a given and is ` +
      "inherited from a source this one is built from, so it would not be " +
      "re-applied over the stored table at read; the source is answered " +
      "live under it. To serve it from a table, move the given-reading " +
      "`where:` onto the persisted source itself"
   );
}

/**
 * The code of the first given-reading `where:` a persisted source applies that
 * the declaration carrying its `#@ persist` does not write (one inherited from
 * a base, in its file or another), "" when such a term has no recorded code,
 * or undefined when every one is written there.
 *
 * Anchored on the `#@ persist` that applies, not the source's own statement:
 * an extension that declares no `#@ persist` inherits its parent's, shares
 * the parent's table and is read through it, so the parent's own term is its
 * too. A term is accepted when it lies in the source's own statement, or when
 * every use of it lies after that annotation in its file and, when the source
 * itself is declared there, before the end of the source's statement: that is,
 * in any declaration after the annotation that the served copy keeps as text
 * (a base is declared before the annotation, so its term lies ahead of it).
 * What a term in an unannotated declaration between the annotation and the
 * source leaves to the read is guarded there: the served copy re-roots no
 * source whose base chain filters, and refuses any re-root that lost a
 * given-reading term. Fails closed: a term with no location, a source with
 * no readable location, or one with no readable annotation counts as
 * inherited.
 */
function inheritedGivenTerm(
   record: Record<string, unknown>,
): string | undefined {
   const list = Array.isArray(record.filterList) ? record.filterList : [];
   const own = declarationLocation(record.location);
   const anchor = own && persistAnnotationAt(record.annotations, own);
   for (const entry of list) {
      if (entry === null || typeof entry !== "object") continue;
      if (!readsAGiven(entry, new WeakSet())) continue;
      const uses = termLocations(entry).at;
      const written =
         own !== undefined &&
         (withinDeclaration(uses, own) ||
            (anchor !== undefined &&
               uses.length > 0 &&
               uses.every(
                  (use) =>
                     use.url === anchor.url &&
                     notBefore(use.range.start, anchor.range.end) &&
                     (own.url !== anchor.url ||
                        notBefore(own.range.end, use.range.end)),
               )));
      if (!written) {
         const code = (entry as { code?: unknown }).code;
         return typeof code === "string" ? code : "";
      }
   }
   return undefined;
}

/**
 * Where the `#@ persist` that applies to a source was written: the last one
 * in its own file ahead of its statement (its own, or the nearest it
 * inherits there), else the last one it inherits from another file (the
 * annotation chain lists what a source inherits before its own notes, so the
 * last is the nearest).
 */
function persistAnnotationAt(
   annotations: unknown,
   own: TermUse,
): TermUse | undefined {
   let notes: { text?: unknown; at?: TermUse }[];
   try {
      notes = new Annotations(
         (annotations ?? {}) as ConstructorParameters<typeof Annotations>[0],
      ).forRoute("@") as { text?: unknown; at?: TermUse }[];
   } catch {
      return undefined;
   }
   const persists = notes
      .map((note) => note.at)
      .filter(
         (at, i): at is TermUse =>
            at !== undefined &&
            typeof notes[i].text === "string" &&
            sigilLineOpens(notes[i].text as string, "@", "persist"),
      );
   const here = persists.filter(
      (at) => at.url === own.url && notBefore(own.range.start, at.range.end),
   );
   if (here.length > 0) {
      // In the source's own file: the one written last ahead of it.
      return here.reduce((last, at) =>
         notBefore(at.range.start, last.range.start) ? at : last,
      );
   }
   return persists[persists.length - 1];
}

/** Whether position `a` is at or after position `b`. */
function notBefore(
   a: { line: number; character: number },
   b: { line: number; character: number },
): boolean {
   return a.line > b.line || (a.line === b.line && a.character >= b.character);
}

/** A compiled declaration's `location`, when it has a readable one. */
function declarationLocation(location: unknown): TermUse | undefined {
   const at = location as { url?: unknown; range?: MalloyRange } | undefined;
   return typeof at?.url === "string" &&
      typeof at.range?.start?.line === "number" &&
      typeof at.range?.end?.line === "number"
      ? { url: at.url, range: at.range }
      : undefined;
}

/**
 * Whether every one of `uses` lies within the declaration at `own`: the text
 * the served copy keeps of a persisted source, so the only place a term the
 * build leaves out is re-applied at read. False with no location.
 */
export function withinDeclaration(
   uses: readonly TermUse[],
   own: TermUse | undefined,
): boolean {
   return (
      own !== undefined &&
      uses.length > 0 &&
      uses.every(
         (use) =>
            use.url === own.url &&
            notBefore(use.range.start, own.range.start) &&
            notBefore(own.range.end, use.range.end),
      )
   );
}

function unreadable(err: unknown, cannotProve: string): FieldRefusal {
   return {
      ok: false,
      reason: "reads_given",
      detail:
         `its given usage could not be determined ` +
         `(${err instanceof Error ? err.message : String(err)}), so the ` +
         `publisher cannot prove ${cannotProve}`,
   };
}

/**
 * The first field position carrying a given, or undefined, as `reads_given`
 * with the position in its detail: a given in a join's `on:`; a join to a
 * source itself scoped by a given; and a dimension or measure reading a given
 * itself. No field is in the build SQL, and the served copy keeps each as
 * written, evaluated per caller at read; the classification only says the
 * source's answer depends on the caller (see the module comment).
 */
function classifyFields(fields: unknown): FieldRefusal | undefined {
   if (!Array.isArray(fields)) return undefined;
   for (const field of fields) {
      if (field === null || typeof field !== "object") continue;
      const f = field as Record<string, unknown>;
      // `name` on a join is the joined source's identity (a `sql://…` URL);
      // `as` is the alias the author wrote, which is the one worth naming.
      const label =
         typeof f.as === "string"
            ? f.as
            : typeof f.name === "string"
              ? f.name
              : "(unnamed)";

      if (f.join !== undefined) {
         if (readsAGiven(f.onExpression, new WeakSet())) {
            return {
               ok: false,
               reason: "reads_given",
               detail:
                  `the join '${label}' has a given in its \`on:\` condition, ` +
                  `which decides which rows join per caller`,
            };
         }
         // Everything else under the join: its target's own `where:`, and its
         // target's fields.
         if (readsAGiven(f, new WeakSet())) {
            return {
               ok: false,
               reason: "reads_given",
               detail:
                  `the source joined as '${label}' is itself scoped by a ` +
                  `given, so which of its rows join depends on the caller`,
            };
         }
         continue;
      }

      if (readsAGiven(f, new WeakSet())) {
         return {
            ok: false,
            reason: "reads_given",
            detail:
               `the field '${label}' reads a given, so its value would ` +
               `differ per caller`,
         };
      }
   }
   return undefined;
}

/**
 * The single-segment field paths a filter entry reads, from its `refSummary`.
 * Any joined path (`["vis","user_id"]`, not a stored column) yields `[]`:
 * scoping a merge by a subset of a term's columns would match rows the term
 * excludes. See {@link DynamicTerm.columns}.
 */
function localFieldNames(entry: unknown): string[] {
   const usage = (
      entry as {
         refSummary?: { fieldUsage?: { path?: unknown }[] };
      }
   )?.refSummary?.fieldUsage;
   if (!Array.isArray(usage)) return [];
   const names = new Set<string>();
   for (const use of usage) {
      const path = use?.path;
      if (
         !Array.isArray(path) ||
         path.length !== 1 ||
         typeof path[0] !== "string"
      ) {
         // A joined path: report nothing rather than a subset of columns.
         return [];
      }
      names.add(path[0]);
   }
   return [...names];
}

/**
 * The source's own read-time dynamic terms, INDEPENDENT of whether
 * {@link admitGivenPositions} admits it. That classification returns no terms
 * on a refusal, and the database gate does not refuse the positional cases, so
 * reading terms off it would yield an empty ("no scoping needed") scope for a
 * caller-scoped source. Callers that must not fail open (the incremental merge
 * scope) read this instead.
 */
export function readTimeDynamicTerms(
   persistSource: PersistSource,
): DynamicTerm[] {
   try {
      const def = sourceDefOf(persistSource) as unknown as {
         filterList?: unknown;
         fields?: unknown;
      };
      return givenTerms(classifyWhereTerms(def ?? {}));
   } catch {
      // Unreadable is not "none": a caller that cannot see the terms must treat
      // the source as unscopable, which one empty-column term expresses.
      return [{ code: "<unreadable>", givens: [], columns: [] }];
   }
}

function termUse(use: unknown): TermUse | undefined {
   const at = (use as { at?: { url?: unknown; range?: unknown } } | null)?.at;
   const range = at?.range as MalloyRange | undefined;
   if (
      typeof at?.url !== "string" ||
      typeof range?.start?.line !== "number" ||
      typeof range?.start?.character !== "number" ||
      typeof range?.end?.line !== "number" ||
      typeof range?.end?.character !== "number"
   ) {
      return undefined;
   }
   return { url: at.url, range };
}

/**
 * Every place a filter entry reads a field or a given, as its `refSummary`
 * records them, and the compiler's ids of the givens it reads (keys of
 * `ModelDef.givens`). `at` is empty when any use carries no location: such a
 * term cannot be placed, and a caller that must remove it from the build has
 * to refuse rather than guess.
 */
function termLocations(entry: object): { at: TermUse[]; givenIds: string[] } {
   const summary = (
      entry as {
         refSummary?: { fieldUsage?: unknown; givenUsage?: unknown };
      }
   ).refSummary;
   const givenUsage = Array.isArray(summary?.givenUsage)
      ? summary.givenUsage
      : [];
   const uses = [
      ...(Array.isArray(summary?.fieldUsage) ? summary.fieldUsage : []),
      ...givenUsage,
   ].map(termUse);
   const givenIds = givenUsage
      .map((use) => (use as { id?: unknown } | null)?.id)
      .filter((id): id is string => typeof id === "string");
   return {
      givenIds: [...new Set(givenIds)],
      at:
         uses.length > 0 && uses.every((u) => u !== undefined)
            ? (uses as TermUse[])
            : [],
   };
}

/**
 * The `where:` terms a compiled source applies that read a given, as their
 * source text and the givens they read. These must be applied when a stored
 * table is read; a source served from its table that lost one would answer
 * every caller alike. A term whose text the compiler did not record has an
 * empty `code`, so a caller comparing texts fails closed on it.
 */
export function givenReadingFilterTerms(
   def: unknown,
): { code: string; givens: string[] }[] {
   const source = (def ?? {}) as { filterList?: unknown; fields?: unknown };
   return givenTerms(classifyWhereTerms(source)).map((t) => ({
      code: t.code,
      givens: [...t.givens].sort(),
   }));
}

/**
 * The given-reading terms of a classification, in `where:` order: every term
 * that reads a given, whether or not it also reads the current time. This is
 * what v1 persistence strips from the build and re-applies at read
 * (`strippedTerms`, the incremental merge scope, the merge-key check).
 */
export function givenTerms(
   classified: readonly ClassifiedWhereTerm[],
): DynamicTerm[] {
   const out: DynamicTerm[] = [];
   for (const { dependsOn } of classified) {
      if (
         dependsOn.kind === "given" ||
         dependsOn.kind === "given_and_current_time"
      ) {
         out.push(dependsOn.term);
      }
   }
   return out;
}

/**
 * One extend-block `where:` conjunct that reads a given, classified whole (an
 * `or` or range re-applies whole at read).
 *
 * {@link DynamicTerm.columns} ignores composition, so `a = $X or b = $Y`
 * contributes BOTH; a merge on `key AND a AND b` is narrower than the author's
 * disjunction. The error direction is a duplicate row, never another caller's
 * row; see the incremental section of `docs/materialization.md`.
 *
 * A term whose given names cannot be read is still returned, with none. Safe:
 * the shape re-emits every `filterList` entry, so the missing `given:`
 * declaration fails its compile and the binding is withheld (serves live).
 */
function dynamicTerm(entry: object): DynamicTerm {
   const code = (entry as { code?: unknown }).code;
   return {
      code: typeof code === "string" ? code : "",
      givens: givenNames(entry),
      columns: localFieldNames(entry),
   };
}

// ---------------------------------------------------------------------------
// The one `where:` term classifier (materialization v2 plan, Consolidation):
// every term of a compiled source by what it depends on beside the stored
// columns: nothing (fixed), a given, the current time, or both.
// ---------------------------------------------------------------------------

/** What one `where:` term of a compiled source depends on. */
type WhereTermDependency =
   /** Neither a given nor the current time: built once, never re-applied. */
   | { kind: "fixed" }
   /**
    * A given: {@link DynamicTerm} as {@link dynamicTerm} reads it, with
    * where it reads each field and given (see {@link termLocations}).
    */
   | {
        kind: "given";
        term: DynamicTerm;
        at: TermUse[];
        givenIds: string[];
     }
   /**
    * The current time, directly or through a field or join that reads it.
    * `windows` is set only when the term is a {@link RollingWindow}, or an
    * `and` of them (a two-sided window), one per comparison in the order
    * written; `at` is then where the term reads each field, as for a given
    * term, so a build that leaves it out can find it.
    */
   | { kind: "current_time"; windows?: RollingWindow[]; at?: TermUse[] }
   /**
    * Both a given and the current time. `term` is the whole term as v1
    * persistence reads it (see {@link givenTerms}).
    */
   | { kind: "given_and_current_time"; term: DynamicTerm };

/** One `where:` term of a compiled source, classified. */
export interface ClassifiedWhereTerm {
   /** The author's text of the term, or "" when the compiler recorded none. */
   code: string;
   dependsOn: WhereTermDependency;
}

/**
 * Classify every `where:` term of a compiled source (its whole `filterList`,
 * inherited terms included: an extension's list carries its parent's) by what
 * it depends on. A term reads the current time when it spells `now`, or reads
 * a field of the source whose value depends on it ({@link currentTimeFields}).
 *
 * This is the one reader of a source's `where:` terms for materialization:
 * the build generator decides from it which terms build, which are re-applied
 * at read and which refuse the source, and v1 persistence reads its
 * given-reading subset ({@link givenTerms}).
 */
export function classifyWhereTerms(def: {
   filterList?: unknown;
   fields?: unknown;
}): ClassifiedWhereTerm[] {
   const list = Array.isArray(def.filterList) ? def.filterList : [];
   const timeFields = currentTimeFields(def.fields);
   const out: ClassifiedWhereTerm[] = [];
   for (const entry of list) {
      if (entry === null || typeof entry !== "object") continue;
      const rawCode = (entry as { code?: unknown }).code;
      const code = typeof rawCode === "string" ? rawCode : "";
      const e = (entry as { e?: unknown }).e;
      const readsTime = readsCurrentTime(e) || readsTimeField(e, timeFields);
      const readsGiven = readsAGiven(entry, new WeakSet());
      if (readsTime && readsGiven) {
         out.push({
            code,
            dependsOn: {
               kind: "given_and_current_time",
               term: dynamicTerm(entry),
            },
         });
      } else if (readsGiven) {
         out.push({
            code,
            dependsOn: {
               kind: "given",
               term: dynamicTerm(entry),
               ...termLocations(entry),
            },
         });
      } else if (readsTime) {
         // A window over a per-read field reads no stored column; the
         // caller's stored-column check refuses it.
         const windows = readRollingWindows(entry);
         out.push({
            code,
            dependsOn: windows
               ? { kind: "current_time", windows, at: termLocations(entry).at }
               : { kind: "current_time" },
         });
      } else {
         out.push({ code, dependsOn: { kind: "fixed" } });
      }
   }
   return out;
}

/**
 * Whether a slice of compiled IR reads the current time: `now`, or a filter
 * expression over a date or timestamp whose window is anchored to the clock
 * (`ts ~ f'last 7 days'`, `f'today'`, `f'this month'`, `f'7 days ago to
 * now'`). Such a filter compiles to no `now` node, but its SQL reads the
 * clock all the same. An absolute filter (`f'2024'`, a range between two
 * literal days) does not.
 */
export function readsCurrentTime(node: unknown, depth = 0): boolean {
   if (depth > MAX_WALK_DEPTH) return true; // fail closed
   if (node === null || typeof node !== "object") return false;
   if (Array.isArray(node)) {
      return node.some((item) => readsCurrentTime(item, depth + 1));
   }
   const record = node as Record<string, unknown>;
   if (record.node === "now") return true;
   if (record.node === "filterMatch") {
      return filterMatchReadsCurrentTime(record, depth);
   }
   // A filter string outside a `~` match (Malloy's `ts ? f'…' | f'…'`
   // alternation): its type is not recorded beside it, so it reads the clock
   // when it parses as a relative time filter.
   if (record.node === "filterLiteral") {
      return relativeTemporalFilter(record.filterSrc, false);
   }
   for (const [key, value] of Object.entries(record)) {
      // Locations and annotations carry no expression. `stableFilter` repeats
      // a filter condition's own expression in another form.
      if (
         key === "at" ||
         key === "location" ||
         key === "annotations" ||
         key === "stableFilter"
      ) {
         continue;
      }
      if (readsCurrentTime(value, depth + 1)) return true;
   }
   return false;
}

const TEMPORAL_FILTER_TYPES: ReadonlySet<string> = new Set([
   "date",
   "timestamp",
   "timestamptz",
]);

/**
 * A `~` match (`filterMatch`): it reads the current time when the value it
 * tests does, or when it tests a date or timestamp against a filter string
 * anchored to the clock. A filter string over any other type never reads it
 * (`s ~ f'today'` matches the text). A filter that is not a literal (a
 * given) is the caller's value, applied wherever the given is.
 */
function filterMatchReadsCurrentTime(
   record: Record<string, unknown>,
   depth: number,
): boolean {
   const kids = (record.kids ?? {}) as { expr?: unknown; filterExpr?: unknown };
   if (readsCurrentTime(kids.expr, depth + 1)) return true;
   const filter = kids.filterExpr as
      | { node?: unknown; filterSrc?: unknown }
      | undefined;
   if (filter?.node !== "filterLiteral") {
      return readsCurrentTime(filter, depth + 1);
   }
   if (
      typeof record.dataType !== "string" ||
      !TEMPORAL_FILTER_TYPES.has(record.dataType)
   ) {
      return false;
   }
   return relativeTemporalFilter(filter.filterSrc, true);
}

/** Temporal filter operators whose window ends at the current time. */
const RELATIVE_TEMPORAL_OPERATORS: ReadonlySet<string> = new Set([
   "last",
   "next",
   "in_last",
]);

/**
 * Whether a temporal filter string is anchored to the clock: it uses a
 * relative operator (`last 7 days`, `next 2 weeks`) or names any moment but
 * a literal one (`now`, `today`, `this month`, `3 days ago`, `monday`).
 * `unparseable` is the answer for text that does not parse as a temporal
 * filter: fail closed where it is known to be one.
 */
function relativeTemporalFilter(src: unknown, unparseable: boolean): boolean {
   if (typeof src !== "string") return unparseable;
   if (src.trim() === "") return false;
   let parsed: unknown;
   try {
      parsed = TemporalFilterExpression.parse(src).parsed;
   } catch {
      return unparseable;
   }
   if (parsed === null || parsed === undefined) return unparseable;
   return temporalFilterIsRelative(parsed, 0);
}

function temporalFilterIsRelative(node: unknown, depth: number): boolean {
   if (depth > MAX_WALK_DEPTH) return true; // fail closed
   if (node === null || typeof node !== "object") return false;
   if (Array.isArray(node)) {
      return node.some((item) => temporalFilterIsRelative(item, depth + 1));
   }
   const record = node as Record<string, unknown>;
   if (
      typeof record.operator === "string" &&
      RELATIVE_TEMPORAL_OPERATORS.has(record.operator)
   ) {
      return true;
   }
   if (typeof record.moment === "string" && record.moment !== "literal") {
      return true;
   }
   return Object.values(record).some((value) =>
      temporalFilterIsRelative(value, depth + 1),
   );
}

const COMPARISONS: ReadonlySet<string> = new Set([">=", ">", "<", "<="]);
const MIRROR: Record<NowComparisonOp, NowComparisonOp> = {
   ">=": "<=",
   ">": "<",
   "<": ">",
   "<=": ">=",
};

interface NowExpr {
   node?: unknown;
   kids?: Record<string, unknown>;
   path?: unknown;
   op?: unknown;
   units?: unknown;
   literal?: unknown;
}

/** `now` or `now ± <n> <unit>`, read as an offset; undefined for any other shape. */
function readNow(
   e: NowExpr | undefined,
): { offset?: RollingWindow["offset"] } | undefined {
   if (!e || typeof e !== "object") return undefined;
   if (e.node === "now") return {};
   if (e.node !== "delta") return undefined;
   const base = e.kids?.base as NowExpr | undefined;
   const delta = e.kids?.delta as NowExpr | undefined;
   if (base?.node !== "now") return undefined;
   if (delta?.node !== "numberLiteral" || typeof delta.literal !== "string") {
      return undefined;
   }
   if (!/^\d+$/.test(delta.literal)) return undefined;
   const amount = Number(delta.literal);
   if (!Number.isSafeInteger(amount)) return undefined;
   if (e.op !== "+" && e.op !== "-") return undefined;
   if (
      typeof e.units !== "string" ||
      !(NOW_OFFSET_UNITS as readonly string[]).includes(e.units)
   ) {
      return undefined;
   }
   return {
      offset: {
         sign: e.op === "-" ? -1 : 1,
         amount,
         unit: e.units as NowOffsetUnit,
      },
   };
}

/** A one-segment field reference's name, or undefined. */
function readField(e: NowExpr | undefined): string | undefined {
   if (!e || e.node !== "field" || !Array.isArray(e.path)) return undefined;
   if (e.path.length !== 1 || typeof e.path[0] !== "string") return undefined;
   return e.path[0];
}

/** One filter entry as a {@link RollingWindow}, or undefined when its shape is not one. */
export function readRollingWindow(entry: unknown): RollingWindow | undefined {
   const e = (entry as { e?: NowExpr } | null)?.e;
   if (!e || typeof e.node !== "string" || !COMPARISONS.has(e.node)) {
      return undefined;
   }
   const left = e.kids?.left as NowExpr | undefined;
   const right = e.kids?.right as NowExpr | undefined;
   const op = e.node as NowComparisonOp;
   const leftField = readField(left);
   const rightNow = readNow(right);
   if (leftField !== undefined && rightNow) {
      return { field: leftField, op, ...rightNow };
   }
   const rightField = readField(right);
   const leftNow = readNow(left);
   if (rightField !== undefined && leftNow) {
      return { field: rightField, op: MIRROR[op], ...leftNow };
   }
   return undefined;
}

/**
 * One filter entry as its {@link RollingWindow}s: one for a single comparison,
 * one per conjunct for an `and` whose every conjunct is one (a two-sided
 * window, `ts >= now - 60 days and ts < now - 30 days`, parenthesised or
 * not, or Malloy's range `ts ? now - 60 days to now - 30 days`, which compiles
 * to the same `and`), or undefined for any other shape.
 */
function readRollingWindows(entry: unknown): RollingWindow[] | undefined {
   const e = (entry as { e?: NowExpr } | null)?.e;
   const out: RollingWindow[] = [];
   const walk = (node: NowExpr | undefined, depth: number): boolean => {
      if (!node || depth > MAX_WALK_DEPTH) return false;
      if (node.node === "()") {
         return walk((node as { e?: NowExpr }).e, depth + 1);
      }
      if (node.node === "and") {
         return (
            walk(node.kids?.left as NowExpr | undefined, depth + 1) &&
            walk(node.kids?.right as NowExpr | undefined, depth + 1)
         );
      }
      const window = readRollingWindow({ e: node });
      if (!window) return false;
      out.push(window);
      return true;
   };
   return walk(e, 0) ? out : undefined;
}

/**
 * The dotted field paths an expression reads; one inside an array query is
 * re-rooted under its array.
 */
function fieldPaths(node: unknown, out: Set<string>): void {
   forEachFieldPath(
      node,
      (path) => {
         if (path.length > 0) out.add(path.join("."));
      },
      { skipKeys: FIELD_PATH_SKIPPED_KEYS, maxDepth: MAX_WALK_DEPTH },
   );
}

const FIELD_PATH_SKIPPED_KEYS = new Set(["at", "location", "annotations"]);

/**
 * Whether a dotted path names a field in `timeFields`, or reads through a join
 * there (a join whose own `where:` or `on` reads the current time makes every
 * value read through it depend on it).
 */
function dependsOnCurrentTime(
   path: string,
   timeFields: ReadonlySet<string>,
): boolean {
   const parts = path.split(".");
   for (let i = 1; i <= parts.length; i++) {
      if (timeFields.has(parts.slice(0, i).join("."))) return true;
   }
   return false;
}

/** Whether an expression reads a field whose value depends on the current time. */
function readsTimeField(e: unknown, timeFields: ReadonlySet<string>): boolean {
   if (timeFields.size === 0) return false;
   const paths = new Set<string>();
   fieldPaths(e, paths);
   return [...paths].some((p) => dependsOnCurrentTime(p, timeFields));
}

/**
 * Every field of a source whose value depends on the current time, as a dotted
 * path: it reads `now`, or reads (through any chain of the source's fields,
 * joined ones included) one that does. A join whose own `where:` or `on` reads
 * the current time, or whose query does, is listed by its own name, since every value read through
 * it depends on it. Such a dimension is never stored, since its value differs
 * per read.
 */
export function currentTimeFields(fields: unknown): Set<string> {
   return fieldsDependingOn(fields, {
      field: (f) => readsCurrentTime(f.e),
      // A joined query-shaped source whose query reads it (its own stages or
      // the source it is built from) is read through the join every time.
      join: (f) =>
         readsCurrentTime(f.filterList) ||
         readsCurrentTime(f.onExpression) ||
         (f.query !== undefined && queryReadsCurrentTime(f.query, 0)),
   });
}

/**
 * Every field of a source whose value reads a given, as a dotted path, by the
 * same rule as {@link currentTimeFields}: it reads one itself (the IR walk
 * {@link readsAGiven}, which also reads Malloy's `givenUsage` summary), or
 * reads a field or join that does. The caller-dependence IR signal, beside the
 * probe compiler's: such a dimension is never stored, since its value differs
 * per caller. Fails closed: a field the walk cannot finish is listed.
 */
export function givenReadingFields(fields: unknown): Set<string> {
   const reads = (node: unknown): boolean => {
      try {
         return readsAGiven(node);
      } catch {
         return true;
      }
   };
   return fieldsDependingOn(fields, {
      field: (f) => reads(f),
      join: (f) => reads(f.filterList) || reads(f.onExpression),
   });
}

interface FieldLikeForDependence {
   name?: unknown;
   as?: unknown;
   e?: unknown;
   join?: unknown;
   fields?: unknown;
   filterList?: unknown;
   onExpression?: unknown;
   query?: unknown;
}

/**
 * The fields of a source that depend on something, transitively: a field that
 * `reads.field` marks, a join `reads.join` marks (every path through it), the
 * same inside each joined source, and any field or join `on` that reads one
 * of those.
 */
function fieldsDependingOn(
   fields: unknown,
   reads: {
      field: (f: FieldLikeForDependence) => boolean;
      join: (f: FieldLikeForDependence) => boolean;
   },
   depth = 0,
): Set<string> {
   const out = new Set<string>();
   if (!Array.isArray(fields) || depth > MAX_WALK_DEPTH) return out;
   const deps = new Map<string, Set<string>>();
   for (const raw of fields) {
      const f = raw as FieldLikeForDependence;
      const name =
         typeof f.as === "string"
            ? f.as
            : typeof f.name === "string"
              ? f.name
              : undefined;
      if (name === undefined) continue;
      const refs = new Set<string>();
      if (f.join !== undefined) {
         if (reads.join(f)) {
            out.add(name);
            continue;
         }
         for (const inner of fieldsDependingOn(f.fields, reads, depth + 1)) {
            out.add(`${name}.${inner}`);
         }
         // An `on` that reads one of this source's dependent dimensions.
         fieldPaths(f.onExpression, refs);
      } else {
         if (reads.field(f)) out.add(name);
         fieldPaths(f.e, refs);
      }
      deps.set(name, refs);
   }
   for (let changed = true; changed; ) {
      changed = false;
      for (const [name, refs] of deps) {
         if (out.has(name)) continue;
         if ([...refs].some((r) => dependsOnCurrentTime(r, out))) {
            out.add(name);
            changed = true;
         }
      }
   }
   return out;
}
