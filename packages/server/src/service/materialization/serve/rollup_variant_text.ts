// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Rollup variant text: the Malloy a rollup variant's query model is written
 * in, for the rollup leg (rollup_variants.ts). The query model's flag line and
 * imports, the declaration of the query's source over the rollup (its merged
 * measures with the author's notes, its internal partials, the records of its
 * path columns and its re-applied terms), and a database or stored rollup's
 * served source. Every name is emitted through `identifier`; author text is
 * re-emitted verbatim where marked.
 */

import type { ColumnCast } from "./stored_typed_source";
import type { JoinRollupBranch } from "./join_rollup";
import { routeOfNote } from "../../annotation_reader";
import { ownModelNoteObjects } from "../../annotations";
import { doubleQuotedString, identifier } from "../../malloy_text";
import { experimentalFlagKeys } from "../../motly";
import type { Binding } from "../domain/binding";
import { grainColumnOf, grainPathOf } from "../domain/rollup_grain";
import { hiddenAccess } from "../../governance/ir/compiled_model";
import type {
   RollupPathColumn,
   RollupVariantPlan,
} from "../domain/table_plans";
import { fieldNotes, noteSource } from "../text/field_notes";
import { TIMEFRAMES } from "../text/inlined_join_text";
import { emitMeasureExpr } from "../text/read_text";
import { authorNameImports, type AuthorImportOptions } from "./author_imports";
import { storedTypedSource } from "./stored_typed_source";

/**
 * A database rollup's served source: its build source imported from the
 * rollup companion (`from`, relative to the importing file), so the build
 * manifest substitutes its table, extended with the rollup's merged measures.
 */
export function databaseRollupSource(
   plan: RollupVariantPlan,
   /** The rollup's base declaration, wherever the package declares it. */
   baseDef: unknown,
   servedName: string,
   from: string | undefined,
   /** Stored columns the served source drops ({@link withoutLeftOut}). */
   dropped: readonly string[] = [],
): string {
   const built = `${plan.rollupSourceName}__built`;
   const except =
      dropped.length > 0
         ? ` include { *; except: ${dropped.map((g) => identifier(g)).join(", ")} }`
         : "";
   return `import { ${identifier(built)} is ${identifier(plan.rollupSourceName)} } from ${doubleQuotedString(from ?? "")}
source: ${identifier(servedName)} is ${identifier(built)}${except} extend {${rollupStatements(plan, baseDef)}
}`;
}

/**
 * A rollup altered outside its build declared over its table, as
 * `servedName`, without the columns no read gives live's values: a `type:`
 * of its stored columns (each grain column with its dimension's notes, as
 * the served copy's stored columns carry theirs), the `virtual()` source on
 * its own connection, its
 * timeframes and big-integer reads restated ({@link storedRollupReads}) and
 * its merged measures.
 */
export function storedRollupDeclaration(
   plan: RollupVariantPlan,
   binding: Binding,
   reads: StoredRollupReads,
   servedName: string,
   /** The rollup's base declaration, wherever the package declares it. */
   baseDef: unknown,
   /** Stored columns not declared ({@link withoutLeftOut}). */
   dropped: readonly string[] = [],
): string {
   const out = new Set(
      [...dropped, ...reads.leftOut].map((c) => c.toLowerCase()),
   );
   const { typeText, timeframes } = storedTypedSource({
      columns: reads.columns,
      casts: reads.casts,
      binding: {
         ...binding,
         schema: binding.schema.filter((c) => !out.has(c.name.toLowerCase())),
      },
      typeName: `${plan.rollupSourceName}__type`,
      stored: servedName,
   });
   // malloy-text: storedTypedSource's text; rollupStatements re-emits the grammar's parse through malloy_text
   return `${typeText} extend {${timeframes}${rollupStatements(plan, baseDef)}
}`;
}

/** The author's source, imported for a join branch under this name. */
export function parentAlias(plan: RollupVariantPlan): string {
   return `${plan.rollupSourceName}__parent`;
}

/**
 * The variant's declaration of the query's source over `servedName`: the
 * rollup itself under the source's name, or the author's source with
 * the join re-pointed at the rollup on its key. `include { *; except: … }`
 * keeps every other field's access modifier and annotations as written.
 */
export function sourceOverRollup(
   plan: RollupVariantPlan,
   use: VariantUse,
   servedName: string,
   /** For `base`: the ` extend { … }` of {@link variantAdditions}. */
   additions: string,
): string {
   if (use.kind === "base") {
      // malloy-text: variantAdditions emits names through identifier, and the author's own notes, expressions and view definitions (marked there)
      const extension = additions;
      return `source: ${identifier(use.localName)} is ${identifier(servedName)}${internalPartials(plan, use.struct)}${pathRecords(plan)}${reappliedTerms(plan)}${extension}`;
   }
   const { join } = use.branch;
   const keyword = use.branch.relationship === "one" ? "join_one" : "join_many";
   const joined = `${plan.rollupSourceName}__joined`;
   const j = identifier(join.name);
   const kept = ` include { *; except: ${j} }`;
   return `source: ${identifier(joined)} is ${identifier(servedName)}${internalPartials(plan)}
source: ${identifier(use.localName)} is ${identifier(parentAlias(plan))}${kept} extend {
  ${keyword}: ${j} is ${identifier(joined)} on ${j}.${identifier(join.keyColumn)} = ${identifier(join.baseKey)}
}`;
}

/**
 * The rollup's merged measures, each with the author's measure's annotation
 * lines (`#(classification)`, `#(doc)`, a render tag such as `# currency`):
 * a measure's notes are its own, kept on the result column, so a query's
 * result carries what live's does.
 */
function rollupStatements(plan: RollupVariantPlan, baseDef: unknown): string {
   const notes = baseFieldNotes(baseDef);
   // malloy-text: the author's own notes, then each merged measure re-emitted from the grammar's parse through malloy_text
   const measures = plan.rollupMeasures
      .map(
         (m) =>
            (notes.get(m.name) ?? [])
               .map((n) => noteSource(n, "    "))
               .join("") +
            `    ${identifier(m.name)} is ${emitMeasureExpr(m.merged)}`,
      )
      .join("\n");
   return measures ? `\n  measure:\n${measures}` : "";
}

/** The base's fields' annotation lines, by name. */
function baseFieldNotes(baseDef: unknown): Map<string, string[]> {
   const base = baseDef as
      | { fields?: { name?: unknown; as?: unknown }[] }
      | undefined;
   return new Map(
      (base?.fields ?? []).map((f) => [String(f.as ?? f.name), fieldNotes(f)]),
   );
}

/**
 * ` include { internal: … private: … public: * }`: the partial columns,
 * readable by the merged measures and by no query, so a caller cannot
 * aggregate them; each grain dimension and stored measure with the access the
 * author gives it, readable by the grafted gate and by no query, as on live.
 * That access is the base's (`internalGrain`, `privateGrain`), and, for a
 * query on a source that refines the base (`struct`), that source's own, from
 * its compiled definition: an `include { private: … }` hides a base field,
 * and one it leaves out entirely is read as private, so the variant never
 * shows a field the queried source does not.
 */
function internalPartials(plan: RollupVariantPlan, struct?: object): string {
   const access = new Map<string, "internal" | "private">();
   const hide = (name: string, how: "internal" | "private") => {
      if (access.get(name) !== "private") access.set(name, how);
   };
   for (const m of plan.rollupMeasures) {
      for (const p of m.partials) hide(p.column, "internal");
   }
   for (const g of plan.internalGrain ?? []) hide(g, "internal");
   // A path grain's stored column (`account__region`): read through the
   // join's record, as live reads the path, and by no query by its name.
   for (const c of storedPathColumns(plan)) hide(c, "internal");
   for (const g of plan.privateGrain ?? []) hide(g, "private");
   if (struct) {
      const queried = queriedSourceAccess(struct);
      const shown = [
         ...plan.grainDimensions.filter((g) => !grainPathOf(g)),
         ...plan.rollupMeasures.map((m) => m.name),
      ];
      for (const name of shown) {
         const how = queried.has(name) ? queried.get(name) : "private";
         if (how) hide(name, how);
      }
   }
   // A measure's partials are at least as hidden as the measure: a private
   // measure's `total__partial` is private too, as `keepsAccess` requires.
   for (const m of plan.rollupMeasures) {
      if (access.get(m.name) !== "private") continue;
      for (const p of m.partials) hide(p.column, "private");
   }
   // So is a partial whose name starts with a private field's
   // (`foo__bar__partial` beside a private `foo`): `keepsAccess` reads a
   // generated column as that field's stored column.
   if (struct) {
      const privateFields = [...queriedSourceAccess(struct)]
         .filter(([, how]) => how === "private")
         .map(([name]) => name);
      for (const m of plan.rollupMeasures) {
         for (const p of m.partials) {
            if (privateFields.some((f) => p.column.startsWith(`${f}__`))) {
               hide(p.column, "private");
            }
         }
      }
   }
   const list = (how: "internal" | "private") =>
      [...access]
         .filter(([, h]) => h === how)
         .map(([n]) => identifier(n))
         .join(", ");
   const hidden = list("internal");
   const priv = list("private");
   // None left (every measure's partials left out of a stored rollup).
   if (!hidden && !priv) return "";
   return ` include {${hidden ? ` internal: ${hidden}` : ""}${priv ? ` private: ${priv}` : ""} public: * }`;
}

/** Each field of a compiled source by name, with its access when hidden. */
function queriedSourceAccess(
   struct: object,
): Map<string, "internal" | "private" | undefined> {
   const fields = (struct as { fields?: unknown }).fields;
   const out = new Map<string, "internal" | "private" | undefined>();
   if (!Array.isArray(fields)) return out;
   for (const f of fields as {
      name?: unknown;
      as?: unknown;
      accessModifier?: unknown;
   }[]) {
      const name = typeof f.as === "string" ? f.as : f.name;
      if (typeof name === "string") out.set(name, hiddenAccess(f));
   }
   return out;
}

/** The stored columns of the plan's path grains (`account__region`). */
function storedPathColumns(plan: RollupVariantPlan): string[] {
   return (plan.pathColumns ?? [])
      .filter((p) => p.column !== p.grain)
      .map((p) => p.column);
}

/**
 * ` extend { dimension: account is { region is account__region } }`: each
 * join a stored column holds a one-hop path through, declared as a record
 * of those columns (a timeframe restored, as the served copy's `inline=`
 * record restores one), so `account.region` in a query, a view or a
 * filter compiles against the rollup and reads the stored column. Any
 * other field of the join, its measures and an aggregate through it
 * (`account.count()`) are not in the record and do not compile.
 */
function pathRecords(plan: RollupVariantPlan): string {
   const byJoin = new Map<string, Map<string, RollupPathColumn>>();
   for (const p of plan.pathColumns ?? []) {
      const fields = byJoin.get(p.join) ?? new Map();
      if (!fields.has(p.field)) fields.set(p.field, p);
      byJoin.set(p.join, fields);
   }
   if (byJoin.size === 0) return "";
   // malloy-text: names through identifier, a timeframe from TIMEFRAMES
   const records = [...byJoin]
      .map(([join, fields]) => {
         const lines = [...fields.values()]
            .map((p) => {
               const read =
                  p.timeframe && TIMEFRAMES.has(p.timeframe)
                     ? `${identifier(p.column)}.${p.timeframe}`
                     : identifier(p.column);
               return `      ${identifier(p.field)} is ${read}`;
            })
            .join(",\n");
         return `    ${identifier(join)} is {\n${lines}\n    }`;
      })
      .join("\n");
   return ` extend {\n  dimension:\n${records}\n}`;
}

/** Each path a stored column holds, dotted (`account.region`), to its grain entry. */
export function pathGrainEntries(plan: RollupVariantPlan): Map<string, string> {
   const out = new Map<string, string>();
   for (const p of plan.pathColumns ?? []) {
      const path = `${p.join}.${p.field}`;
      if (!out.has(path)) out.set(path, p.grain);
   }
   return out;
}

/**
 * The base's given-reading `where:` terms, as the author wrote them, written
 * again on the variant: the build left them out, so each caller's givens bind
 * them over the rollup's groups, as live applies them over the base's rows.
 */
function reappliedTerms(plan: RollupVariantPlan): string {
   const terms = plan.readTimeTerms ?? [];
   // malloy-text: each term is the author's own `where:` text, verbatim
   return terms.length > 0
      ? ` extend {\n${terms.map((t) => `  where: ${t.code}`).join("\n")}\n}`
      : "";
}

/**
 * The rollup's grain columns, each with the author's timeframe if it has one
 * and its dimension's annotation lines.
 */
export function grainColumns(
   plan: RollupVariantPlan,
   /** The rollup's base declaration, wherever the package declares it. */
   baseDef: unknown,
): { name: string; timeframe?: string; notes: string[] }[] {
   const base = baseDef as
      | { fields?: { name?: unknown; as?: unknown; timeframe?: unknown }[] }
      | undefined;
   const timeframes = new Map<string, string>();
   for (const f of base?.fields ?? []) {
      if (typeof f.timeframe === "string") {
         timeframes.set(String(f.as ?? f.name), f.timeframe);
      }
   }
   const notes = baseFieldNotes(baseDef);
   // A path grain is stored under its column's name, with the joined
   // dimension's timeframe; a record's field carries no notes.
   for (const p of plan.pathColumns ?? []) {
      if (p.column !== p.grain && p.timeframe !== undefined) {
         timeframes.set(p.column, p.timeframe);
      }
   }
   return plan.grainDimensions.map((grain) => {
      const name = grainColumnOf(grain);
      const timeframe = timeframes.get(name);
      return {
         name,
         ...(timeframe === undefined ? {} : { timeframe }),
         notes: notes.get(name) ?? [],
      };
   });
}

/**
 * The query model: the author's model's names, imported from the files that
 * declare them, and `declaration`, which declares `localName` itself.
 */
export function queryModelText(
   modelDef: unknown,
   queryModelURL: URL,
   modelURL: string,
   names: AuthorImportOptions,
   declaration: string,
): string {
   // Every name but the one the variant declares (or that name under an
   // alias, for a join branch), givens included, so a query that supplies or
   // reads a given compiles against the rollup.
   const imports = authorNameImports(modelDef, queryModelURL, modelURL, names);
   return `${flagLine(modelDef)}
${imports}

${declaration}
`;
}

/** The author's experimental flags, and the two the query model needs. */
export function flagLine(modelDef: unknown): string {
   const flags = new Set(["persistence", "virtual_source", "access_modifiers"]);
   try {
      const notes = ownModelNoteObjects(modelDef as never).filter(
         (n) => routeOfNote(n.text) === "!",
      );
      if (notes.length > 0) {
         for (const key of experimentalFlagKeys(notes)) {
            if (/^[A-Za-z_][A-Za-z0-9_]*$/.test(key)) flags.add(key);
         }
      }
   } catch {
      // The author's model compiled with its flags; the query model keeps the
      // two it needs either way.
   }
   return `##! experimental { ${[...flags]
      .sort()
      .map((f) => identifier(f))
      .join(" ")} }`;
}

/**
 * How a variant model declares the query's source: as the rollup itself
 * (`base`, the source's own rollup), or as the author's source with one join
 * re-pointed at a joined source's rollup (`join`).
 */
export type VariantUse =
   | ({ kind: "base" } & VariantTarget)
   | {
        kind: "join";
        localName: string;
        branch: JoinRollupBranch;
        /**
         * Set past an entry-point gate: the query source's `sourceID`, whose
         * declaring file the variant redeclares it in, so it keeps the
         * author's `sourceID` and gates (`compileJoinGated`).
         */
        gated?: { sourceID: string };
     };

/** An extension's dimension, re-declared on the variant. */
export interface ExtensionDimension {
   name: string;
   /** The compiler's record of the author's expression. */
   code: string;
   notes: string[];
}

/**
 * A measure the run target declares over the rollup's stored measures alone
 * (`avg is total / nullif(n, 0)`), re-declared on the variant
 * ({@link derivedMeasures}).
 */
export interface DerivedMeasure {
   name: string;
   /** The compiler's record of the author's expression. */
   code: string;
   notes: string[];
   /** The derived measures it reads by name. */
   derived: string[];
   /** The stored measures it reads, through any derived measure it reads. */
   stored: string[];
}

/** What a variant declares for the queried source beyond the rollup's fields. */
export interface VariantTarget {
   localName: string;
   /** The run target's `sourceID`: the variant redeclares it in its declaring file. */
   sourceID: string;
   struct: object;
   views: readonly string[];
   dimensions: readonly ExtensionDimension[];
   /** The derived measures the query reads, each after those it reads. */
   measures: readonly DerivedMeasure[];
}

/** A held rollup's stored columns, as {@link storedTypedSource} reads them. */
export interface StoredRollupReads {
   columns: {
      name: string;
      timeframe?: string;
      notes: string[];
      kind: "measure" | "dimension";
      timestamptz?: true;
   }[];
   casts: Map<string, ColumnCast>;
   /**
    * Each stored column no read gives live's values (`refusal` says why of
    * the first): left out, with every merged measure over it, so only a
    * query that reads one answers live.
    */
   leftOut: string[];
   refusal?: string;
}
