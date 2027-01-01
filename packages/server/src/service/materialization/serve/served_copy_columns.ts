// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Served copy columns: what a re-root declares of its stored table, for the
 * served copy (served_copy_serve.ts). The `type:` columns of a `#(materialize)`
 * or persisted re-root (their live types, notes and access, read as live
 * reads them), the joins it inlines as records, its big-integer reads, and
 * the phrases a caller's detail names a column left out with. Pure over the
 * author's compiled sources and the binding; nothing here compiles.
 */

import { activeName, fieldNameOf } from "../../model/ir/fields";
import { cutZonesOf, oneZone } from "./cut_zones";
import type { JoinedTruncations, Reroot } from "./served_copy";
import {
   readSourceClassifications,
   type FieldClassification,
   type IrField,
} from "../../governance/classification";
import {
   hiddenAccess,
   holdsZonedQuery,
   queryTimezoneOf,
} from "../../model/ir/compiled_model";
import { annotationValue } from "../../core/malloy_text";
import type { Binding } from "../domain/binding";
import type { MaterializePlan } from "../domain/table_plans";
import { storesOwnOutput } from "../domain/identity_build";
import { givenReadingFilterTerms } from "../plan/persist_dynamic_terms";
import {
   bigIntegerReads,
   declaredColumnsOf,
   isZonedTimestamp,
   nativeTypeLookup,
   storedColumnReadPlan,
   storedTypeServesAs,
   type BigIntegerReadOptions,
   spelledNativeType,
   storedMalloyTypeFor,
} from "../stored_column_types";
import { fieldNotes } from "../text/field_notes";
import {
   storedMalloyType,
   type InlinedJoin,
   type JoinedColumn,
   type ServedColumn,
   type ServedCopyRange,
} from "./served_copy";
import type { ServedCopyProblem } from "./served_copy_types";

/**
 * One binding's author declaration, as each phase of its re-root
 * ({@link ServedCopyServe}'s `rerootFor`) reads it.
 */
export interface RerootSubject {
   binding: Binding;
   node: { sourceID: string; def: unknown };
   sourceName: string;
   def: {
      fields?: unknown[];
      location?: { url?: string; range?: ServedCopyRange };
   };
   /** The author's field of each name. */
   fieldsByName: ReadonlyMap<
      string,
      { name?: unknown; as?: unknown; timeframe?: unknown }
   >;
   /** The timeframe a truncation carries, to restore on the field. */
   timeframeOf(name: string): { timeframe?: string };
   problems: ServedCopyProblem[];
   /**
    * The table stores each column under its query's output name (a v1
    * table, no `#(materialize)` plan), not under the field's own name
    * after its renames (`BigIntegerReadOptions.storesOutputNames`).
    */
   storesOutputNames: boolean;
   /** How a caller's detail names a column: `column \`x\``, or `a hidden column`. */
   columnRef(name: string): string;
   /** Why each column left out so far is, by name ({@link leftOutPhrase}). */
   leftOutWhy: Map<string, string>;
}

/**
 * A live field's Malloy type as the author would write it (`string[]`,
 * `{ a::string, n::number }[]`), for a caller's detail; undefined when it is
 * not a basic type, or a list or record of them.
 */
function liveTypeText(field: unknown, depth = 0): string | undefined {
   const f = field as
      | { type?: unknown; elementTypeDef?: unknown; fields?: unknown }
      | undefined;
   if (typeof f?.type !== "string" || depth > 16) return undefined;
   if (f.type === "record") return recordTypeText(f.fields, depth);
   if (f.type !== "array") return f.type;
   const element = f.elementTypeDef as { type?: unknown } | undefined;
   const inner =
      element?.type === "record_element"
         ? recordTypeText(f.fields, depth)
         : liveTypeText(element, depth + 1);
   return inner === undefined ? undefined : `${inner}[]`;
}

/** {@link liveTypeText} of a record's fields, `{ a::string, n::number }`. */
function recordTypeText(fields: unknown, depth: number): string | undefined {
   if (!Array.isArray(fields) || fields.length === 0) return undefined;
   const parts: string[] = [];
   for (const raw of fields) {
      const name = fieldNameOf(raw);
      const type = liveTypeText(raw, depth + 1);
      if (typeof name !== "string" || type === undefined) return undefined;
      parts.push(`${name}::${type}`);
   }
   return `{ ${parts.join(", ")} }`;
}

/** Whether live answers a field as a list (of scalars or records) or a record. */
function isListOrRecord(field: unknown): boolean {
   const type = (field as { type?: unknown } | undefined)?.type;
   return type === "array" || type === "record";
}

/**
 * Whether a list or record column the warehouse holds as `native` reads back
 * as live's shape for `field`: true for any other field, or when the type
 * cannot be judged (no dialect).
 */
function nativeReadsAsLive(
   native: string,
   dialect: unknown,
   field: unknown,
): boolean {
   if (!isListOrRecord(field) || typeof dialect !== "string") return true;
   let spelled: string | undefined;
   try {
      spelled = spelledNativeType(native, dialect);
   } catch {
      return true;
   }
   // A DuckDB LIST or STRUCT is already in the spelling a stored type takes.
   return storedMalloyTypeFor(spelled ?? native, field, true) !== undefined;
}

/** How a caller's detail names a column the author's source hides. */
const HIDDEN_COLUMN = "a hidden column";

/**
 * Why a stored column is left out, or cannot be carried, in a caller's
 * words: the column (as {@link RerootSubject.columnRef} names it) with its
 * declared type and its stored type, or that the table does not hold it.
 */
export function leftOutPhrase(
   ref: string,
   field: unknown,
   storedType: string | undefined,
): string {
   const missing = storedType === undefined;
   // A hidden column's types would tell a caller what it holds: none given.
   if (ref === HIDDEN_COLUMN) {
      return missing
         ? `${ref} is not in the stored table`
         : `${ref} has no declaration that reads it back as live answers it`;
   }
   const live = liveTypeText(field);
   const declared = live === undefined ? "" : `declared \`${live}\``;
   if (missing) {
      return `${ref}${declared ? ` (${declared})` : ""} is not in the stored table`;
   }
   return (
      `${ref} (${declared ? `${declared}, ` : ""}stored as ${storedType}) ` +
      "has no declaration that reads it back as live answers it"
   );
}

/**
 * {@link leftOutPhrase} for one of the re-root's stored columns, named with the
 * type the warehouse holds it in (`BIGNUMERIC`) where its build captured one.
 */
export function leftOutPhraseOf(
   subject: RerootSubject,
   c: ServedColumn,
): string {
   return leftOutPhrase(
      subject.columnRef(c.name),
      subject.fieldsByName.get(c.name),
      nativeTypeLookup(subject.binding.nativeSchema)(c.name) ?? c.type,
   );
}

/** The phrase for a column no cast reads as declared, as a decline has said it. */
export function noCastPhrase(ref: string): string {
   return `no cast reads ${ref} as declared`;
}

/** The phrase for a time truncation left out for the zone its source's query computed it in. */
function zonedPhrase(ref: string): string {
   return `${ref} is a time truncation computed in the time zone of the source's query, and a read of its table would compute it again in another`;
}

/**
 * A `#(materialize)` re-root's stored computed dimensions, those zoned, and
 * whether its rows are, less the columns it leaves out.
 */
export function planDimensionsOf(
   plan: MaterializePlan,
   columnsLeftOut: readonly string[],
): Pick<AuthorReroot, "storedDimensions" | "zonedRows" | "zonedDimensions"> {
   const stored = plan.columns.filter(
      (c) =>
         c.computed &&
         c.join === undefined &&
         !columnsLeftOut.includes(c.dimension),
   );
   const zonedDimensions = stored
      .filter((c) => !c.zoneFree)
      .map((c) => c.dimension);
   return {
      storedDimensions: stored.map((c) => c.dimension),
      ...(!plan.zoneFreeRows ? { zonedRows: true } : {}),
      ...(zonedDimensions.length > 0 ? { zonedDimensions } : {}),
   };
}

/**
 * How a caller's detail names a re-root's column: `column \`x\``, or `a
 * hidden column` when the author's source hides it (a plan column with an
 * access modifier, or a field with one).
 */
export function columnRefOf(
   plan: MaterializePlan | undefined,
   fieldsByName: ReadonlyMap<string, unknown>,
): (name: string) => string {
   const hidden = new Set([
      ...(plan?.columns ?? [])
         .filter((c) => c.access !== undefined)
         .flatMap((c) => [c.column, c.dimension]),
      ...[...fieldsByName]
         .filter(
            ([, f]) =>
               (f as { accessModifier?: unknown }).accessModifier !== undefined,
         )
         .map(([name]) => name),
   ]);
   return (name) => (hidden.has(name) ? HIDDEN_COLUMN : `column \`${name}\``);
}

/** A re-root's `columnsLeftOut` and why, when it leaves any out. */
export function withLeftOut(
   subject: RerootSubject,
   columns: readonly string[],
): { columnsLeftOut?: string[]; leftOutWhy?: Map<string, string> } {
   if (columns.length === 0) return {};
   const unique = [...new Set(columns)];
   return { columnsLeftOut: unique, leftOutWhy: leftOutWhyOf(subject, unique) };
}

/** Why each of `columns` is left out, by name, for a decline's detail. */
function leftOutWhyOf(
   subject: RerootSubject,
   columns: readonly string[],
): Map<string, string> {
   return new Map(
      columns.map((c) => [
         c,
         subject.leftOutWhy.get(c) ?? noCastPhrase(subject.columnRef(c)),
      ]),
   );
}

/** A `column_types` problem's `detail` naming `columns`, when there are any. */
export function leftOutDetail(
   subject: RerootSubject,
   columns: readonly string[],
   /** Those left out for the time zone they were truncated in, and for no type. */
   zoned: readonly string[] = [],
): { detail?: string } {
   if (columns.length === 0) return {};
   return {
      detail: columns
         .map((c) =>
            zoned.includes(c)
               ? zonedPhrase(subject.columnRef(c))
               : (subject.leftOutWhy.get(c) ??
                 noCastPhrase(subject.columnRef(c))),
         )
         .join("; "),
   };
}

/** The casts a read plan reads stored columns through, by column. */
function castsByColumn(
   read: ReturnType<typeof storedColumnReadPlan>,
): Map<string, "boolean" | "date"> {
   return new Map(
      read.casts.map((c) => [
         c.column,
         c.castTo === "BOOLEAN" ? ("boolean" as const) : ("date" as const),
      ]),
   );
}

/** Leave column `name` out of the re-root, onto `out`, saying why. */
function leaveOutColumn(
   subject: RerootSubject,
   out: string[],
   name: string,
   field: unknown,
   storedType: string | undefined,
): void {
   out.push(name);
   subject.leftOutWhy.set(
      name,
      leftOutPhrase(subject.columnRef(name), field, storedType),
   );
}

/**
 * A stored column as the re-root declares it: with its notes, the timeframe
 * its field truncates to, its access modifier and faithful cast, and as a
 * `timestamptz` when its field is one and the table holds a zoned timestamp,
 * as live types it.
 */
function servedColumn(
   subject: RerootSubject,
   column: { name: string; type: string },
   notes: readonly string[],
   extra: { access?: ServedColumn["access"]; castTo?: "boolean" | "date" },
): ServedColumn {
   const field = subject.fieldsByName.get(column.name) as
      | { type?: unknown }
      | undefined;
   return {
      ...column,
      ...(notes.length > 0 ? { notes } : {}),
      ...subject.timeframeOf(column.name),
      ...(extra.access ? { access: extra.access } : {}),
      ...(extra.castTo ? { castTo: extra.castTo } : {}),
      ...(field?.type === "timestamptz" && isZonedTimestamp(column.type)
         ? { timestamptz: true as const }
         : {}),
   };
}

/**
 * A `#(materialize)` re-root's columns: exactly what the build stored, the
 * plan's columns, and its inlined joins' records. Undefined, with a
 * `column_types` problem naming the column, when the table does not hold
 * what the plan says. A column no stored declaration reads back as live's,
 * the source's own or an inlined join's, is left out instead.
 */
export function materializedColumnsOf(
   subject: RerootSubject,
   plan: MaterializePlan,
   /** Keep an inlined join's truncations cut in a zone, for the read checks. */
   keepsZoned: boolean,
):
   | {
        columns: ServedColumn[];
        columnsLeftOut: string[];
        inlinedJoins: InlinedJoin[];
        joinedTruncations: JoinedTruncations[];
        /** The inlined joins' fields left out of their records, by name. */
        joinedLeftOut: string[];
     }
   | undefined {
   const { binding, node, sourceName, def, problems } = subject;
   let inlinedJoins: InlinedJoin[] = [];
   // Exactly what the build stored: the plan's columns (the source's
   // atomic dimensions, computed ones too, each under its own name, a
   // hidden one with its access modifier), typed as stored, with each
   // field's annotations.
   const stored = new Map(binding.schema.map((c) => [c.name, c.type]));
   // Each field's class as the compile of record reads it, so a stored
   // column whose field infers its class (a dimension computed from a
   // classified one, an output of the source's own query) declares it: the
   // column has no expression to read it from.
   const lineage = readSourceClassifications(
      def.fields as IrField[] | undefined,
      (def as IrField).query,
   );
   // A stored column whose type is not live's (the upstream column's type
   // changed under the same content address, or the table was altered): read
   // through a faithful cast, else left out so only a query reading it
   // answers live, as a v1 table's is (persistColumnsOf). Never declared as the
   // stored type, which would answer a number as text.
   const typePlan = materializedReadPlan(
      plan.columns.flatMap((c) => {
         const type = stored.get(c.column);
         return c.join === undefined &&
            c.column === c.dimension &&
            type !== undefined
            ? [{ name: c.column, type }]
            : [];
      }),
      def,
   );
   const own = materializedOwnColumns(subject, plan, {
      stored,
      lineage,
      leftOut: new Set(typePlan.leftOut.map((m) => m.column)),
      castTo: castsByColumn(typePlan),
   });
   if (!own) return undefined;
   const { columns, columnsLeftOut } = own;
   const joined = inlinedJoinsOf(plan, def.fields, stored, lineage, keepsZoned);
   if ("missing" in joined) {
      problems.push({
         sourceName,
         sourceID: node.sourceID,
         reason: "column_types",
         detail: joined.missing,
      });
      return undefined;
   }
   // An inlined join's column no stored declaration reads back as live's
   // (one live types as warehouse-native or JSON, one no read keeps exact,
   // one whose stored type drifted) is left out of the join's record, as
   // the source's own are: only a query reading it answers live, named, and
   // every other query reads the table.
   const joinedLeftOut: string[] = [];
   const leaveOut = (name: string, why: string) => {
      joinedLeftOut.push(name);
      if (!subject.leftOutWhy.has(name)) subject.leftOutWhy.set(name, why);
   };
   for (const c of joined.leftOut) leaveOut(c.name, c.why);
   // A joined big-integer field is read through its native type in the
   // record; one no cast reads exactly is left out.
   const readOptions = {
      ...bigIntegerOptionsOf(def, binding),
      inRecord: true,
   };
   inlinedJoins = joined.joins.flatMap((j) => {
      const fields = joinedFieldsAt(def.fields, [j.join]);
      const fieldOf = (name: string) =>
         fields.find((f) => fieldNameOf(f) === name);
      const ref = (name: string) =>
         joinedColumnRef(j, fieldOf(name), `${j.join}.${name}`);
      const declarable = j.columns.filter((c) => {
         if (
            storedMalloyType(c.type) !== undefined &&
            !liveTypesAsNative(fieldOf(c.name))
         ) {
            return true;
         }
         leaveOut(c.name, leftOutPhrase(ref(c.name), fieldOf(c.name), c.type));
         return false;
      });
      const read = storedColumnReadPlan(
         declarable.map((c) => ({ name: c.column, type: c.type })),
         declarable.map((c) => ({
            name: c.column,
            type: "",
            field: fieldOf(c.name),
         })),
         readOptions,
      );
      const unread = new Set([
         ...read.refusals.map((r) => r.column),
         ...read.leftOut.map((m) => m.column),
      ]);
      const columns = declarable.flatMap((c) => {
         if (unread.has(c.column)) {
            leaveOut(
               c.name,
               leftOutPhrase(
                  ref(c.name),
                  fieldOf(c.name),
                  readOptions.nativeTypeOf?.(c.column) ?? c.type,
               ),
            );
            return [];
         }
         const nativeCast = read.casts.find(
            (r) => r.column === c.column,
         )?.castTo;
         return [nativeCast ? { ...c, nativeCast } : c];
      });
      return columns.length > 0 ? [{ ...j, columns }] : [];
   });
   return {
      columns,
      columnsLeftOut,
      inlinedJoins,
      joinedLeftOut,
      joinedTruncations: joined.zoned,
   };
}

/**
 * {@link materializedColumnsOf}'s own (not joined) columns: each plan column
 * the table stores as live's type or through a faithful cast, the ones no
 * read gives exactly left out with why. Undefined, with a `column_types`
 * problem, when the table lacks a column that is not a list, or stored one
 * under another name.
 */
function materializedOwnColumns(
   subject: RerootSubject,
   plan: MaterializePlan,
   read: {
      stored: ReadonlyMap<string, string>;
      lineage: ReturnType<typeof readSourceClassifications>;
      leftOut: ReadonlySet<string>;
      castTo: ReadonlyMap<string, "boolean" | "date">;
   },
): { columns: ServedColumn[]; columnsLeftOut: string[] } | undefined {
   const { binding, node, sourceName, def, fieldsByName, problems } = subject;
   const { stored, lineage, leftOut, castTo } = read;
   const columns: ServedColumn[] = [];
   const columnsLeftOut: string[] = [];
   for (const c of plan.columns) {
      // An inlined join's columns are read under the join's name
      // (inlinedJoinsOf, below), not as fields of the source.
      if (c.join !== undefined) continue;
      if (leftOut.has(c.column)) {
         leaveOutColumn(
            subject,
            columnsLeftOut,
            c.column,
            fieldsByName.get(c.dimension),
            stored.get(c.column),
         );
         continue;
      }
      const type = stored.get(c.column);
      // A column live types as warehouse-native (a UUID) has no stored
      // spelling, so a database table's captured columns leave it out: it is
      // left out here too, so only a query reading it answers live.
      if (
         type === undefined &&
         liveTypesAsNative(fieldsByName.get(c.dimension))
      ) {
         // Named with the type the warehouse holds it in (`jsonb`), as the
         // v1 re-root names it; an entry that captured no native type for
         // it keeps the plain phrase, since the table does hold it.
         const native = nativeTypeLookup(binding.nativeSchema)(c.column);
         if (native === undefined) {
            columnsLeftOut.push(c.column);
         } else {
            leaveOutColumn(
               subject,
               columnsLeftOut,
               c.column,
               fieldsByName.get(c.dimension),
               native,
            );
         }
         continue;
      }
      // A list or record the table does not hold is left out as one no declaration reads back is: only a
      // query reading it (the copy's compile of it fails, directly or
      // through a field, filter or nest over it) answers live, and every
      // other query reads the table. One the warehouse holds in a type no
      // stored column spells (a nest stored as JSON) is named with that type.
      if (
         type === undefined &&
         c.column === c.dimension &&
         isListOrRecord(fieldsByName.get(c.dimension))
      ) {
         leaveOutColumn(
            subject,
            columnsLeftOut,
            c.column,
            fieldsByName.get(c.dimension),
            nativeTypeLookup(binding.nativeSchema)(c.column),
         );
         continue;
      }
      // A list or record the warehouse holds in a type that does not read
      // back as live's shape (a list held as JSON) is left out the same way,
      // named with the type the table holds: declared as live's, it would
      // be read as that type, not live's.
      const native = nativeTypeLookup(binding.nativeSchema)(c.column);
      if (
         type !== undefined &&
         native !== undefined &&
         !nativeReadsAsLive(
            native,
            (def as { dialect?: unknown }).dialect,
            fieldsByName.get(c.dimension),
         )
      ) {
         leaveOutColumn(
            subject,
            columnsLeftOut,
            c.column,
            fieldsByName.get(c.dimension),
            native,
         );
         continue;
      }
      // A build that stored a dimension under another name cannot be
      // read back as that field.
      if (type === undefined || c.column !== c.dimension) {
         problems.push({
            sourceName,
            sourceID: node.sourceID,
            reason: "column_types",
            detail:
               type === undefined
                  ? leftOutPhrase(
                       subject.columnRef(c.dimension),
                       fieldsByName.get(c.dimension),
                       undefined,
                    )
                  : `${subject.columnRef(c.dimension)} is stored under another name`,
         });
         return undefined;
      }
      // Stored under the field's own name (`c.column === c.dimension`).
      columns.push(
         servedColumn(
            subject,
            { name: c.column, type },
            storedColumnNotes(
               fieldsByName.get(c.dimension),
               lineage.get(c.dimension),
            ),
            { access: c.access, castTo: castTo.get(c.column) },
         ),
      );
   }
   return { columns, columnsLeftOut };
}

/**
 * How a caller's detail names an inlined join's column: through its join
 * (`path`), unless the join or the field is hidden.
 */
function joinedColumnRef(
   join: { access?: unknown },
   field: unknown,
   path: string,
): string {
   const hidden =
      join.access !== undefined ||
      (field as { accessModifier?: unknown } | undefined)?.accessModifier !==
         undefined;
   return hidden ? HIDDEN_COLUMN : `column \`${path}\``;
}

/**
 * How a `#(materialize)` table's own stored columns read as the types live
 * gives their fields ({@link storedColumnReadPlan}): each stored column named
 * for a scalar field of the author's source, against that field's type, as
 * the served copy's re-root ({@link materializedColumnsOf}) reads them.
 */
export function materializedReadPlan(
   schema: readonly { name: string; type: string }[],
   def: { fields?: unknown[] } | undefined,
): ReturnType<typeof storedColumnReadPlan> {
   const live = new Map<string, string>();
   for (const f of (def?.fields ?? []) as {
      name?: unknown;
      as?: unknown;
      type?: unknown;
      join?: unknown;
      expressionType?: unknown;
   }[]) {
      const name = fieldNameOf(f);
      if (
         name === undefined ||
         typeof f.type !== "string" ||
         f.join !== undefined ||
         (f.expressionType !== undefined && f.expressionType !== "scalar")
      ) {
         continue;
      }
      live.set(name, f.type);
   }
   const own = schema.filter((c) => live.has(c.name));
   return storedColumnReadPlan(
      own,
      own.map((c) => ({ name: c.name, type: live.get(c.name) as string })),
      { queryTimezone: queryTimezoneOf(def) },
   );
}

/** Whether a stored column of `storedType` does not serve as `field`'s live type. */
export function driftsFromLive(storedType: string, field: unknown): boolean {
   const type = (field as { type?: unknown } | undefined)?.type;
   return (
      typeof type === "string" && storedTypeServesAs(storedType, type) === false
   );
}

/**
 * A v1 table's columns: the stored columns its source's fields read, each
 * cast on read or left out (`columnsLeftOut`) where its stored type is not
 * the field's. Undefined, with a `column_types` problem, when none is left.
 */
export function persistColumnsOf(
   subject: RerootSubject,
): { columns: ServedColumn[]; columnsLeftOut: string[] } | undefined {
   const { binding, node, sourceName, def, fieldsByName, problems } = subject;
   const columnsLeftOut: string[] = [];
   // A v1 table holds the columns its build query
   // emits, hidden ones too: its columns are every column it holds, with no
   // access modifier, and the author's own text after the query (kept
   // whole, `keepsIncludes`) renames, drops and re-hides them, so a measure
   // over a hidden column compiles and the column stays exactly as hidden as
   // live. A kept `include` that hides a column the table lacks is refused
   // (`hiddenUnstored`) and the source answers live.
   // A stored column no field of the source names is one its own `extend`
   // block drops (`except:`, `accept:`) or an `include` re-hides under
   // another name: it stays on the stored table so the author's text
   // compiles and removes it again. Should the text not remove it, the access
   // check below finds a public field the author's source lacks and leaves
   // the source as written.
   const narrowed = persistStoredColumns(binding.schema, def.fields);
   // A column the served copy cannot read as its declared type: cast on read
   // when a cast is faithful, else left out so only a query reading it
   // answers live.
   const typePlan = storedColumnReadPlan(
      narrowed,
      declaredColumnsOf(def.fields),
      { queryTimezone: queryTimezoneOf(def) },
   );
   const castTo = castsByColumn(typePlan);
   const leftOut = new Set(typePlan.leftOut.map((m) => m.column));
   const storedTypeOf = new Map(narrowed.map((c) => [c.name, c.type]));
   // A list or record the warehouse holds in a type that does not read back
   // as live's shape (a BigQuery list held as JSON): left out, named with the
   // type the table holds, as for a `#(materialize)` table.
   const nativeOf = nativeTypeLookup(binding.nativeSchema);
   for (const c of narrowed) {
      const native = nativeOf(c.name);
      if (
         native !== undefined &&
         !nativeReadsAsLive(
            native,
            (def as { dialect?: unknown }).dialect,
            fieldsByName.get(c.name),
         )
      ) {
         leftOut.add(c.name);
         storedTypeOf.set(c.name, native);
      }
   }
   for (const name of leftOut) {
      leaveOutColumn(
         subject,
         columnsLeftOut,
         name,
         fieldsByName.get(name),
         storedTypeOf.get(name),
      );
   }
   // A nest of the persisted query the table did not store: left out like a column no
   // type reads, so only a query through it answers live, as the serve
   // shape kept the traversal local. A list or record the warehouse does
   // hold, but in a type no stored column spells (a Postgres nest stored
   // as JSON, a Snowflake ARRAY), is named with the type it holds, never as
   // missing.
   const nativeTypeOf = nativeTypeLookup(binding.nativeSchema);
   const stored = new Set(binding.schema.map((c) => c.name.toLowerCase()));
   for (const f of (def.fields ?? []) as {
      name?: unknown;
      as?: unknown;
      join?: unknown;
      type?: unknown;
   }[]) {
      const name = String(f.as ?? f.name ?? "");
      // A nest is a repeated (or single) record; a join the source
      // declares (`join_one: c is …`) is never a stored column, and
      // its re-root keeps it as written.
      if (
         typeof f.join === "string" &&
         (f.type === "array" || f.type === "record") &&
         name !== "" &&
         !stored.has(name.toLowerCase())
      ) {
         leaveOutColumn(
            subject,
            columnsLeftOut,
            name,
            f,
            nativeTypeOf(typeof f.name === "string" ? f.name : name),
         );
      }
   }
   // A column the table holds whose field live types as `json` or `sql
   // native` (a Postgres `jsonb`, DuckDB's MAP, BLOB, INTERVAL, UUID or
   // JSON): no stored type spells it, so the table's captured columns, and
   // those derived from its source, leave it out. Left out like a column no
   // type reads, so only a query reading it answers live, with the type the
   // warehouse holds it as for the reason.
   for (const f of (def.fields ?? []) as {
      name?: unknown;
      as?: unknown;
      join?: unknown;
      type?: unknown;
      e?: unknown;
   }[]) {
      if (
         typeof f.name !== "string" ||
         f.join !== undefined ||
         f.e !== undefined ||
         !liveTypesAsNative(f)
      ) {
         continue;
      }
      const name = typeof f.as === "string" ? f.as : f.name;
      if (stored.has(f.name.toLowerCase()) || stored.has(name.toLowerCase())) {
         continue;
      }
      leaveOutColumn(subject, columnsLeftOut, name, f, nativeTypeOf(f.name));
   }
   // Each with its field's annotations (`#(doc)`, `# label`, `#
   // percent` on the query's output field), as a `#(materialize)` column
   // carries them, so the stored field reads back as the author's.
   const columns: ServedColumn[] = narrowed
      .filter((c) => !leftOut.has(c.name))
      .map((c) =>
         servedColumn(subject, c, fieldNotes(fieldsByName.get(c.name)), {
            castTo: castTo.get(c.name),
         }),
      );
   if (columns.length === 0) {
      problems.push({
         sourceName,
         sourceID: node.sourceID,
         reason: "column_types",
      });
      return undefined;
   }
   return { columns, columnsLeftOut };
}

/**
 * The notes a stored column carries in the `type:`: its field's own
 * ({@link fieldNotes}), and, when the field declares no class but the
 * compile of record infers one from what its expression reads, that class
 * declared, since the column stands in for the expression. A malformed
 * declaration is left as written.
 */
export function storedColumnNotes(
   field: unknown,
   classified: FieldClassification | undefined,
): string[] {
   const notes = fieldNotes(field);
   if (
      !classified ||
      classified.declared.length > 0 ||
      classified.malformed !== undefined ||
      classified.classifications.length === 0
   ) {
      return notes;
   }
   const classes = classified.classifications.map(annotationValue).join(", ");
   return [...notes, `#(classification) [${classes}]`];
}

/**
 * A joined field's stored column, as both records of stored columns read it
 * (an inlined join_one's and a pair table's child columns): `notes` go on
 * the column in the `type:` ({@link storedColumnNotes}, an inferred class
 * included), so the record's field, which reads it, keeps its class; and
 * `annotated` says the author's field carries notes of its own (inherited
 * ones included), which a result column of the record's field cannot carry,
 * so a query returning it is answered live (`joined_annotations`). An
 * inferred class is not a note on the result either way, so it alone does
 * not make the field annotated.
 */
export function joinedColumnNotes(
   field: unknown,
   classified: FieldClassification | undefined,
): { notes: string[]; annotated: boolean } {
   return {
      notes: storedColumnNotes(field, classified),
      annotated: fieldNotes(field).length > 0,
   };
}

/**
 * The fields of the source reached through `path` (join names from the
 * re-rooted source down), read off the author's compiled fields; empty when
 * the path does not resolve.
 */
function joinedFieldsAt(
   fields: readonly unknown[] | undefined,
   path: readonly string[],
): unknown[] {
   let level: readonly unknown[] = fields ?? [];
   for (const join of path) {
      const next = level.find(
         (f) =>
            (f as { join?: unknown }).join !== undefined &&
            fieldNameOf(f) === join,
      ) as { fields?: unknown } | undefined;
      if (!next || !Array.isArray(next.fields)) return [];
      level = next.fields;
   }
   return [...level];
}

/**
 * The big-integer columns among `columns`, by name, to
 * the native type each is read through, or to undefined when no cast reads it
 * exactly ({@link bigIntegerReads}). Decided by the author's source's dialect
 * (the one live answers on) and where the binding's table is.
 */
export function bigIntegerReadsOf(
   columns: readonly { name: string; type: string }[],
   fields: readonly unknown[] | undefined,
   def: unknown,
   binding: Binding,
   /** The table stores its query's output names (a v1 table). */
   storesOutputNames: boolean,
   /** A build reads the stored column in SQL, where no digit is lost. */
   asStored?: boolean,
): Map<string, string | undefined> {
   if (asStored) return new Map();
   return new Map(
      bigIntegerReads(columns, fields, {
         ...bigIntegerOptionsOf(def, binding),
         storesOutputNames,
      }).map((r) => [r.column, r.castTo] as const),
   );
}

/**
 * What decides a big-integer column's read for a binding: the author's
 * source's dialect and the warehouse types its build captured
 * (`nativeSchema`).
 */
export function bigIntegerOptionsOf(
   def: unknown,
   binding: Binding,
): BigIntegerReadOptions {
   return {
      dialect: (def as { dialect?: unknown }).dialect,
      nativeTypeOf: nativeTypeLookup(binding.nativeSchema),
   };
}

/**
 * The join_ones a `#(materialize)` plan inlines, as the served copy answers
 * them from stored columns: each stored `<join>__<field>` column with its
 * stored type and the joined field's timeframe, and the join's own access
 * modifier when the author hides it, read off the author's compiled source. A join whose joined source
 * filters by a given is left out (kept as written, so each caller's read
 * applies the filter through the join). A column the table lacks because
 * no stored column spells it (one live types as warehouse-native or JSON,
 * a list or record), or whose stored type drifted from live's, is in
 * `leftOut`, named with why, as the source's own are. `missing` names a
 * column the plan stores that the table otherwise lacks.
 */
function inlinedJoinsOf(
   plan: MaterializePlan,
   fields: unknown[] | undefined,
   stored: ReadonlyMap<string, string>,
   lineage: ReadonlyMap<string, FieldClassification>,
   keepsZoned: boolean,
):
   | {
        joins: InlinedJoin[];
        leftOut: { name: string; why: string }[];
        zoned: JoinedTruncations[];
     }
   | { missing: string } {
   const joinDefs = new Map(
      (
         (fields ?? []) as {
            name?: unknown;
            as?: unknown;
            join?: unknown;
            fields?: unknown;
            accessModifier?: unknown;
         }[]
      )
         // A join the author hides is replaced by a record under the
         // join's own modifier ({@link InlinedJoin.access}).
         .filter((f) => f.join === "one")
         .map((f) => [activeName(f), f] as const),
   );
   const out: InlinedJoin[] = [];
   const leftOut: { name: string; why: string }[] = [];
   const zoned: JoinedTruncations[] = [];
   for (const join of plan.inline ?? []) {
      const def = joinDefs.get(join);
      if (!def || givenReadingFilterTerms(def).length > 0) continue;
      const access = hiddenAccess(def);
      const zonedQuery = holdsZonedQuery(def);
      const joinedFields = new Map(
         (
            (Array.isArray(def.fields) ? def.fields : []) as {
               name?: unknown;
               as?: unknown;
               timeframe?: unknown;
            }[]
         ).map((f) => [activeName(f), f] as const),
      );
      const columns: JoinedColumn[] = [];
      const annotatedFields: string[] = [];
      for (const c of plan.columns) {
         if (c.join !== join) continue;
         const type = stored.get(c.column);
         const field = joinedFields.get(c.dimension);
         const ref = () =>
            joinedColumnRef({ access }, field, `${join}.${c.dimension}`);
         if (type === undefined) {
            const why = leftOutPhrase(ref(), field, undefined);
            if (liveTypesAsNative(field) || isListOrRecord(field)) {
               leftOut.push({ name: c.dimension, why });
               continue;
            }
            return { missing: why };
         }
         // A record field has no cast to read it as live's type, so a
         // drifted one is left out.
         if (driftsFromLive(type, field)) {
            leftOut.push({
               name: c.dimension,
               why: leftOutPhrase(ref(), field, type),
            });
            continue;
         }
         const timeframe = field?.timeframe;
         // Cut in the joined source's own query: a query may read it only in
         // that zone, which a compile with no read checks leaves out.
         if (typeof timeframe === "string" && type !== "date") {
            const cutIn = keepsZoned ? cutZonesOf(def, [c.dimension]) : [];
            if (cutIn.length > 0) {
               zoned.push({ names: [c.dimension], cutIn: oneZone(cutIn) });
            } else if (!keepsZoned && zonedQuery) {
               leftOut.push({
                  name: c.dimension,
                  why: `${ref()} holds a time truncation its source computed in a time zone of its own`,
               });
               continue;
            }
         }
         const { notes, annotated } = joinedColumnNotes(
            field,
            lineage.get(`${join}.${c.dimension}`),
         );
         if (annotated) annotatedFields.push(c.dimension);
         columns.push({
            name: c.dimension,
            column: c.column,
            type,
            ...(notes.length > 0 ? { notes } : {}),
            ...(typeof timeframe === "string" ? { timeframe } : {}),
         });
      }
      if (columns.length > 0) {
         out.push({
            join,
            columns,
            annotatedFields,
            ...(access ? { access } : {}),
         });
      }
   }
   return { joins: out, leftOut, zoned };
}

/**
 * A v1 table's columns as its source's fields: every stored
 * column matched to the author's field of its name (exactly, else one field
 * whose name folds to it, a warehouse folding the case DESCRIBE reports), with the
 * field's access modifier when it is `internal` or `private`. Malloy built
 * the table from the source's own query, hidden columns included, so a column
 * no field names is left out (the served copy finds it missing).
 */
export function storedColumnsWithAccess(
   schema: readonly { name: string; type: string }[],
   fields: readonly unknown[] | undefined,
): { name: string; type: string; access?: "private" | "internal" }[] {
   const byName = new Map<string, { accessModifier?: unknown }>();
   const byFold = new Map<string, string[]>();
   for (const f of fields ?? []) {
      const name = (f as { name?: unknown }).name;
      if (typeof name !== "string") continue;
      byName.set(name, f as { accessModifier?: unknown });
      const folded = name.toLowerCase();
      byFold.set(folded, [...(byFold.get(folded) ?? []), name]);
   }
   const out: {
      name: string;
      type: string;
      access?: "private" | "internal";
   }[] = [];
   const emitted = new Set<string>();
   for (const c of schema) {
      const fold = byFold.get(c.name.toLowerCase());
      const name = byName.has(c.name)
         ? c.name
         : fold?.length === 1
           ? fold[0]
           : undefined;
      if (name === undefined || emitted.has(name)) continue;
      emitted.add(name);
      const access = hiddenAccess(byName.get(name)!);
      out.push({ name, type: c.type, ...(access ? { access } : {}) });
   }
   return out;
}

/**
 * A v1 table's stored columns as its source reads them: each one a field
 * names ({@link storedColumnsWithAccess}), then each one none names. The one
 * list the served copy re-roots on and the type warning checks.
 */
function persistStoredColumns(
   schema: readonly { name: string; type: string }[],
   fields: readonly unknown[] | undefined,
): { name: string; type: string }[] {
   return [
      ...storedColumnsWithAccess(schema, fields).map(({ name, type }) => ({
         name,
         type,
      })),
      ...unnamedStoredColumns(schema, fields),
   ];
}

/**
 * The stored columns no field of the source names, exactly or by a unique
 * case-fold (see {@link storedColumnsWithAccess}): what the source's own text
 * drops or renames away after the build.
 */
function unnamedStoredColumns(
   schema: readonly { name: string; type: string }[],
   fields: readonly unknown[] | undefined,
): { name: string; type: string }[] {
   const names = new Set<string>();
   for (const f of fields ?? []) {
      const x = f as { name?: unknown; as?: unknown };
      for (const n of [x.name, x.as]) {
         if (typeof n === "string") names.add(n.toLowerCase());
      }
   }
   return schema
      .filter((c) => !names.has(c.name.toLowerCase()))
      .map((c) => ({ name: c.name, type: c.type }));
}

/**
 * Whether live types a field as a warehouse-native type Malloy has no type
 * of its own for (`sql native`, or `json`): no `type:` declaration of a
 * stored scalar reads back as that.
 */
export function liveTypesAsNative(field: unknown): boolean {
   const type = (field as { type?: unknown } | undefined)?.type;
   return type === "sql native" || type === "json";
}

/**
 * A re-root with the author's declaration it was made from: the guards compare
 * the served copy's compile of it against this definition, which is the
 * declaring model's when this model reaches the source only through a join.
 */
export type AuthorReroot = Reroot & {
   sourceID: string;
   authorDef: unknown;
   /**
    * Reached only as the declared base of a source this model names, in a
    * file it does not import ({@link ServedCopyServe.authorNode}):
    * the model holds no node for it, yet these named sources read it.
    */
   declaredAncestor?: readonly string[];
   /**
    * For a `#(materialize)` re-root: its rows depend on the zone it was built
    * in, which the probe compiler did not clear: a `where:` term or base
    * relation whose SQL moves with the zone. Any read in another zone is
    * declined.
    */
   zonedRows?: true;
   /**
    * For a `#(materialize)` re-root: the stored computed dimensions the probe
    * compiler did not clear of the zone, each as the build evaluated it
    * in the re-root's zone. Only a read of one in another zone is declined.
    */
   zonedDimensions?: string[];
   /**
    * The timestamp truncations its `type:` restates over the stored value,
    * which truncate it again in the reading query's zone
    * ({@link zonedTruncations}).
    */
   restatedTruncations?: string[];
   /** The timestamp truncations it leaves out, stored in another zone than any read's. */
   zonedLeftOut?: string[];
   /**
    * For a query-shaped re-root whose query computed in a zone: its
    * timestamp truncations, restated over the stored value, and the one
    * zone its query's stages truncated them in ({@link zonedTruncations}).
    */
   stageZonedTruncations?: { zone: string | undefined; names: string[] };
   /** Its truncations cut in the query of a source it joins. */
   joinedTruncations?: JoinedTruncations[];
   /**
    * The stored columns left out of the `type:`, so only a query reading
    * one fails to compile here and answers live; their absence is not a lost
    * field. For a v1 re-root, the columns no cast reads as their declared
    * type; on any re-root, the big-integer columns no native cast reads
    * exactly (one stored as a float, a warehouse whose
    * bigint type Malloy does not read back as one).
    */
   columnsLeftOut?: readonly string[];
   /**
    * Why each of {@link columnsLeftOut} is left out, as a caller-safe phrase
    * (`leftOutPhrase`), for the decline of a query that reads one.
    */
   leftOutWhy?: ReadonlyMap<string, string>;
};

/**
 * Whether a re-root keeps its source's own `extend` run whole, as a v1 table
 * was: no plan, or a `#@ persist` source's identity build, whose table holds
 * its own query output or root rows. Such a plan's binding is read as that
 * table holds it ({@link storedOutputSchema}).
 */
export function asWrittenBinding(
   boundAs: Binding,
   plan: MaterializePlan | undefined,
   def: unknown,
): { asWritten: boolean; binding: Binding } {
   if (!plan) return { asWritten: true, binding: boundAs };
   if (!storesOwnOutput(plan)) return { asWritten: false, binding: boundAs };
   return {
      asWritten: true,
      binding: { ...boundAs, schema: storedOutputSchema(boundAs.schema, def) },
   };
}

/**
 * A build source's `schema`, as the identity build of a `#@ persist` source
 * stores it: each output column under its own name (`name`, where a
 * `rename:` reads it `as` another), and none its `extend` computes.
 */
function storedOutputSchema(
   schema: Binding["schema"],
   def: unknown,
): Binding["schema"] {
   const fields = ((def as { fields?: unknown[] }).fields ?? []) as {
      name?: unknown;
      as?: unknown;
   }[];
   // A stored list or record column reads as a join, and is an output too.
   const output = new Set([
      ...queryOutputNames(fields),
      ...fields.flatMap((f) => {
         const { name, e, type } = f as {
            name?: unknown;
            e?: unknown;
            type?: unknown;
         };
         return typeof name === "string" &&
            e === undefined &&
            (type === "array" || type === "record")
            ? [name]
            : [];
      }),
   ]);
   const ownName = new Map(
      fields.flatMap((f) =>
         typeof f.as === "string" && typeof f.name === "string"
            ? [[f.as, f.name] as const]
            : [],
      ),
   );
   return schema.flatMap((c) => {
      const name = ownName.get(c.name) ?? c.name;
      return output.has(name) ? [{ ...c, name }] : [];
   });
}

export function queryOutputNames(
   fields: readonly unknown[] | undefined,
): string[] {
   return (fields ?? []).flatMap((f) => {
      const { name, e, join, type } = (f ?? {}) as {
         name?: unknown;
         e?: unknown;
         join?: unknown;
         type?: unknown;
      };
      return typeof name === "string" &&
         e === undefined &&
         join === undefined &&
         type !== "turtle"
         ? [name]
         : [];
   });
}
