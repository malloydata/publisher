// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a condition of a query would be judged on a number that a stored table's
 * record of an inlined join does not give exactly (`reads/record_reads.ts`): what the
 * tables that an answer reads hold, by the types that their contracts record. And
 * whether it reads a stored field over a name that is declared again
 * (`reads/redeclared_fields.ts`).
 */

import type { QueryMaterializer } from "@malloydata/malloy";
import { canonicalJson } from "../../address/digest";
import { parseSourceID } from "../../core/source_identity";
import { fieldsByName, isRealJoin } from "../../model/ir/fields";
import { readPreparedQuery } from "../../model/ir/prepared_query";
import type { Binding } from "../domain/binding";
import type { ColumnContract } from "../domain/column_contract";
import { capabilitiesOf } from "../domain/dialect";
import type { TableRead } from "../domain/gate_policy";
import {
   type InexactReads,
   inexactMemberReads,
   type StoredMembers,
} from "../reads/record_reads";
import { nodesIn } from "../reads/access_terms";
import { sumsStoredByJoin } from "../reads/join_grain";
import { bareFieldPath } from "../reads/read_walk";
import {
   type AnsweredSource,
   isSameField,
   RedeclaredFields,
} from "../reads/redeclared_fields";
import { exactInRecord, isRecordExact } from "../stored_column_types";
import { SourceMap } from "../text/source_map";
import type { LegAnswer } from "./leg";

type Def = Record<string, unknown>;

/** A stored column of an inlined join's field is `<join>__<field>`. */
const columnOf = (path: readonly string[]) => path.join("__").toLowerCase();

/** What is answered where the tables do not say what they hold. */
const all = (output = true): InexactReads => ({
   gate: true,
   scope: true,
   query: true,
   output,
   redeclared: false,
});

const NOTHING: InexactReads = {
   gate: false,
   scope: false,
   query: false,
   output: false,
   redeclared: false,
};

/** A stored source, with what its own table holds. */
interface StoredSource {
   readonly def: Def;
   /** Each column, and whether a record gives it exactly. */
   readonly columns: ReadonlyMap<string, boolean>;
   /** Those of {@link columns} that are an inlined join's. */
   readonly members: ReadonlyMap<string, boolean>;
   /** Whether its dialect's records give each number exactly. */
   readonly isExact: boolean;
}

/** {@link InexactReads} of an answer that reads `tables`; undefined where it reads nothing of the kind. */
export async function inexactMembersRead(
   authorRunnable: QueryMaterializer,
   answer: Pick<LegAnswer, "rollupBaseSourceID">,
   tables: readonly TableRead[],
   contracts: ReadonlyMap<string, ColumnContract> | undefined,
   siblingModelDef?: (url: string) => unknown,
): Promise<InexactReads | undefined> {
   const held = tables.map((t) => {
      const {
         virtualHandle,
         sourceIDs,
         sourceName = "",
      } = t as Partial<Binding>;
      const base = answer.rollupBaseSourceID;
      return {
         name: sourceName,
         contract: contracts?.get(virtualHandle ?? ""),
         sourceIDs: base === undefined ? (sourceIDs ?? []) : [base],
      };
   });
   if (held.some(({ contract }) => !contract)) return all();
   const asksOutput = held.some(
      ({ contract }) => capabilitiesOf(contract!.dialect).answersInexactLive,
   );
   try {
      const view = await readPreparedQuery(authorRunnable);
      const map = SourceMap.of(view.modelDef);
      // A file that the model reaches through an import of an import is not in it.
      const defOf = (id: string) => {
         const url = parseSourceID(id)?.url;
         const sibling = url && siblingModelDef?.(url);
         return (map.node(id) ?? SourceMap.of(sibling).node(id))?.def as
            | Def
            | undefined;
      };
      const stored: StoredSource[] = [];
      const answered: AnsweredSource[] = [];
      const isRollup = answer.rollupBaseSourceID !== undefined;
      for (const { name, contract, sourceIDs } of held) {
         const columns = columnsOf(contract!);
         const defs = sourceIDs.flatMap((id) => {
            const def = map.node(id)?.def;
            return def ? [def as unknown as Def] : [];
         });
         if (defs.length === 0 && !isRecordExact(contract!.dialect)) {
            // Which of its columns are a join's is not known but by their names.
            const isLeft = [...columns].some(
               ([name, isExact]) => !isExact && name.includes("__"),
            );
            if (isLeft) return all(asksOutput);
         }
         for (const def of defs) {
            const isExact = isRecordExact(contract!.dialect);
            const members = membersOf(def, columns);
            stored.push({ def, columns, members, isExact });
         }
         // A binding with no ids, which no bind makes, is read by its source's name alone.
         const byName = map.sourceIDOf(name);
         const ids = sourceIDs.length > 0 || !byName ? sourceIDs : [byName];
         for (const id of ids) {
            const def = defOf(id);
            // What its table holds is not known.
            if (!def) return { ...NOTHING, redeclared: true };
            const members = membersOf(def, columns);
            answered.push({
               def,
               // A rollup's columns are not named as what they answer.
               answers: (name) =>
                  isRollup ||
                  columns.has(name.toLowerCase()) ||
                  isHeld({ members }, [name]),
            });
         }
      }
      const fields = new RedeclaredFields(answered);
      const redeclared =
         !view.query ||
         !view.modelDef ||
         fields.inQuery(view.query, view.modelDef)
            ? fields
            : undefined;
      const members = storedMembers(stored);
      const byJoin =
         stored.some(hasColumnOverJoin) && sumsStoredByJoin(view, members);
      if (!redeclared && !stored.some(hasInexact)) {
         return byJoin ? { ...NOTHING, byJoin } : undefined;
      }
      const reads = inexactMemberReads(view, members, asksOutput, redeclared);
      return byJoin ? { ...reads, byJoin } : reads;
   } catch {
      return all(asksOutput);
   }
}

/** Whether the table has a column that the source computes from a join. */
function hasColumnOverJoin({ def, columns }: StoredSource): boolean {
   const fields = fieldsByName<Def>(def);
   const readsJoin = (e: unknown, seen: ReadonlySet<string>): boolean =>
      nodesIn(e).some(({ node, path }) => {
         if (node !== "field") return false;
         const [name, ...rest] = path as string[];
         if (rest.length > 0) return true;
         const next = fields.get(name)?.e;
         return !seen.has(name) && readsJoin(next, new Set([...seen, name]));
      });
   return [...fields].some(
      ([name, { e }]) =>
         columns.has(name.toLowerCase()) && readsJoin(e, new Set([name])),
   );
}

function columnsOf({ columns, dialect }: ColumnContract): Map<string, boolean> {
   const out = new Map<string, boolean>();
   // By a name without its case, which a warehouse may fold.
   for (const { name, nativeType } of columns) {
      const key = name.toLowerCase();
      const isExact = exactInRecord(nativeType, dialect);
      out.set(key, isExact && out.get(key) !== false);
   }
   return out;
}

/** Those of `columns` that `source` has from a join. */
function membersOf(
   source: Def,
   columns: ReadonlyMap<string, boolean>,
): Map<string, boolean> {
   const members = new Map<string, boolean>();
   for (const [name, def] of fieldsByName<Def>(source)) {
      const exact = columns.get(name.toLowerCase());
      // A rollup's record also reads a grain that is no more than a joined field.
      const path = exact === undefined ? undefined : bareFieldPath(def.e);
      if (path && path.length > 1) members.set(columnOf(path), exact!);
      if (!isRealJoin(def)) continue;
      for (const [column, isExact] of columns) {
         if (column.startsWith(`${name.toLowerCase()}__`)) {
            members.set(column, isExact);
         }
      }
   }
   return members;
}

function storedMembers(stored: readonly StoredSource[]): StoredMembers {
   /** Each stored source that `joins` may begin at, with the joins from it. */
   const from = (joins: readonly string[]) =>
      stored.flatMap((one) =>
         joins.map((_, i) => ({ one, joins: joins.slice(i) })),
      );
   return {
      member(joins, name, def, struct) {
         const places = from(joins);
         const held = (place: (typeof places)[number]) =>
            place.one.members.get(columnOf([...place.joins, name]));
         // By names alone: a join that only looks like the stored one is answered live.
         if (places.some((place) => held(place) === false)) return "inexact";
         const own = places.filter(({ one, joins: path }) =>
            isSameField(joinAt(one.def, path), struct),
         );
         if (own.some((place) => held(place) === true)) return "exact";
         const isUnrecorded =
            !def.e &&
            own.some(
               ({ one, joins: path }) => !one.isExact && isHeld(one, path),
            );
         return isUnrecorded ? "inexact" : undefined;
      },
      isColumn: (name, def, struct) =>
         stored.some(
            (one) =>
               one.columns.has(name.toLowerCase()) &&
               isSameField(fieldsByName<Def>(one.def).get(name), def) &&
               // A column has no text of its own: it is the same where its source is.
               (def.e !== undefined || isSameBody(one.def, struct)),
         ),
      isInlined: (joins, def) =>
         from(joins).some(
            ({ one, joins: path }) =>
               isHeld(one, path) && isSameField(joinAt(one.def, path), def),
         ),
   };
}

/** Whether the table of `one` holds a field of the join at `path`. */
const isHeld = (
   { members }: Pick<StoredSource, "members">,
   path: readonly string[],
) => [...members.keys()].some((name) => name.startsWith(`${columnOf(path)}__`));

/** Whether a join of `one` has a number that is not exact, or a field that is not recorded. */
function hasInexact(one: StoredSource): boolean {
   if (one.isExact) return false;
   if ([...one.members.values()].includes(false)) return true;
   const isLeft = (source: Def, joins: readonly string[]): boolean =>
      [...fieldsByName<Def>(source)].some(([name, def]) => {
         const path = [...joins, name];
         if (isRealJoin(def)) return isHeld(one, path) && isLeft(def, path);
         const isRecorded = def.e || one.members.has(columnOf(path));
         return joins.length > 0 && !isRecorded;
      });
   return isLeft(one.def, []);
}

const joinAt = (source: Def, path: readonly string[]): Def | undefined =>
   path.reduce<Def | undefined>(
      (at, name) => at && fieldsByName<Def>(at).get(name),
      source,
   );

/** Whether the columns of `a` and `b` are taken from the same query or members. */
const isSameBody = (a: Def, b: Def | undefined): boolean =>
   b !== undefined &&
   a.type === b.type &&
   ((a.query === b.query && a.sources === b.sources) ||
      canonicalJson({ q: a.query, s: a.sources }) ===
         canonicalJson({ q: b.query, s: b.sources }));
