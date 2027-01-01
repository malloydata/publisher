// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a condition of a query would be judged on a number that a stored table's
 * record of an inlined join does not give exactly (`reads/record_reads.ts`): what the
 * tables that an answer reads hold, by the types that their contracts record.
 */

import type { QueryMaterializer } from "@malloydata/malloy";
import { canonicalJson } from "../../address/digest";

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
import { bareFieldPath } from "../reads/read_walk";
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
});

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

/** {@link InexactReads} of an answer that reads `tables`; undefined where they hold no such number. */
export async function inexactMembersRead(
   authorRunnable: QueryMaterializer,
   answer: Pick<LegAnswer, "rollupBaseSourceID">,
   tables: readonly TableRead[],
   contracts: ReadonlyMap<string, ColumnContract> | undefined,
): Promise<InexactReads | undefined> {
   const held = tables.map((t) => {
      const { virtualHandle, sourceIDs } = t as Partial<Binding>;
      const base = answer.rollupBaseSourceID;
      return {
         contract: contracts?.get(virtualHandle ?? ""),
         sourceIDs: base === undefined ? (sourceIDs ?? []) : [base],
      };
   });
   if (held.some(({ contract }) => !contract)) return all();
   if (held.every(({ contract }) => isRecordExact(contract!.dialect))) {
      return undefined;
   }
   const asksOutput = held.some(
      ({ contract }) => capabilitiesOf(contract!.dialect).answersInexactLive,
   );
   try {
      const view = await readPreparedQuery(authorRunnable);
      const map = SourceMap.of(view.modelDef);
      const stored: StoredSource[] = [];
      for (const { contract, sourceIDs } of held) {
         const columns = columnsOf(contract!);
         const defs = sourceIDs.flatMap((id) => {
            const def = map.node(id)?.def;
            return def ? [def as unknown as Def] : [];
         });
         if (defs.length === 0) {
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
      }
      if (!stored.some(hasInexact)) return undefined;
      return inexactMemberReads(view, storedMembers(stored), asksOutput);
   } catch {
      return all(asksOutput);
   }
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
            isSame(joinAt(one.def, path), struct),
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
               isSame(fieldsByName<Def>(one.def).get(name), def) &&
               // A column has no text of its own: it is the same where its source is.
               (def.e !== undefined || isSameBody(one.def, struct)),
         ),
      isInlined: (joins, def) =>
         from(joins).some(
            ({ one, joins: path }) =>
               isHeld(one, path) && isSame(joinAt(one.def, path), def),
         ),
   };
}

/** Whether the table of `one` holds a field of the join at `path`. */
const isHeld = ({ members }: StoredSource, path: readonly string[]) =>
   [...members.keys()].some((name) => name.startsWith(`${columnOf(path)}__`));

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

const isSame = (a: Def | undefined, b: Def | undefined): boolean =>
   a !== undefined &&
   b !== undefined &&
   (a === b || definitionOf(a) === definitionOf(b));

/** What the author wrote, and where: another field of the same name has another place. */
const definitionOf = ({ e, onExpression, location }: Def): string =>
   canonicalJson({ e, onExpression, location });

/** Whether the columns of `a` and `b` are taken from the same query or members. */
const isSameBody = (a: Def, b: Def | undefined): boolean =>
   b !== undefined &&
   a.type === b.type &&
   ((a.query === b.query && a.sources === b.sources) ||
      canonicalJson({ q: a.query, s: a.sources }) ===
         canonicalJson({ q: b.query, s: b.sources }));
