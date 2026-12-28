// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which fields of a compiled source read a column of a table, among those a
 * caller may list: a public field, reached through public joins, that no
 * `# hidden` tag of its source names.
 *
 * It says only what it can show. A column that raw SQL names in its text, a
 * field of a query's output and a composite's field are left out, since what
 * they read is not told by name. So are views: the fields they are made of are named. A field
 * that is not in the answer may still be affected.
 *
 * Pure: reads only what it is handed.
 */

import { annotationTexts } from "../core/annotations/annotations";
import { hiddenByTag } from "../core/annotations/motly";
import { inputKey } from "../model/ir/column_reads";
import { hiddenAccess } from "../model/ir/compiled_model";
import { fieldNameOf, fieldsByName, isRealJoin } from "../model/ir/fields";
import { relationKey } from "./refusal";

/** A compiled field, a join's source included. */
interface Field {
   name?: unknown;
   type?: unknown;
   join?: unknown;
   e?: unknown;
   refSummary?: { fieldUsage?: { path: string[] }[] };
   accessModifier?: unknown;
}

/** A column of an input, as one key. */
export const columnKey = (
   input: { connectionName: string; handle: string },
   column: string,
): string => at(inputKey(input.connectionName, input.handle), column);

const at = (relation: string, column: string): string =>
   JSON.stringify([relation, column]);

/** A column that a field reads. */
interface ColumnRead {
   column: string;
   /** The field is the column, under its own name or another. */
   isColumn: boolean;
}

interface AffectedField {
   /** The dotted path a query names it with. */
   name: string;
   /** A broken column it reads, by {@link columnKey}: a listed one, if there is one. */
   column: string;
   /** A field that a caller may list is this column, so its type is no news. */
   columnListed: boolean;
}

/** The fields of `source` that read a column of `broken` (by {@link columnKey}). */
export function affectedFields(
   source: unknown,
   broken: ReadonlySet<string>,
): AffectedField[] {
   const affected: { name: string; columns: string[] }[] = [];
   const listed = new Set<string>();
   const visit = (struct: unknown, prefix: string): void => {
      const hidden = hiddenIn(struct);
      for (const [name, field] of fieldsByName<Field>(struct)) {
         if (hiddenAccess(field) !== undefined || hidden(name)) continue;
         if (isRealJoin(field)) {
            visit(field, `${prefix}${name}.`);
            continue;
         }
         const read = columnsRead(struct, name).filter((c) =>
            broken.has(c.column),
         );
         if (read.length === 0) continue;
         const columns = read.map((c) => c.column);
         affected.push({ name: prefix + name, columns });
         if (read[0].isColumn) listed.add(columns[0]);
      }
   };
   visit(source, "");
   return affected.map(({ name, columns }) => {
      const shown = columns.find((c) => listed.has(c));
      return {
         name,
         column: shown ?? columns[0],
         columnListed: shown !== undefined,
      };
   });
}

/** Which fields the `# hidden` tag of `struct` names: all, for a pattern that cannot be read. */
function hiddenIn(struct: unknown): (field: string) => boolean {
   const { annotations } = struct as {
      annotations?: Parameters<typeof annotationTexts>[0];
   };
   try {
      return hiddenByTag(annotationTexts(annotations) ?? []);
   } catch (error) {
      if (error instanceof SyntaxError) return () => true;
      throw error;
   }
}

/** The columns that field `name` of `struct` is shown to read. */
function columnsRead(struct: unknown, name: string): ColumnRead[] {
   const columns: ColumnRead[] = [];
   const seen = new Set<Field>();
   const pending: { from: unknown; path: string[]; only: boolean }[] = [
      { from: struct, path: [name], only: true },
   ];
   for (const { from, path, only } of pending) {
      let owner = from;
      for (const [i, step] of path.entries()) {
         const field = fieldsByName<Field>(owner).get(step);
         if (field !== undefined && isRealJoin(field)) {
            owner = field;
            continue;
         }
         if (field === undefined || field.type === "turtle") break;
         if (seen.has(field)) break;
         seen.add(field);
         if (field.e === undefined) {
            // The table's own name for it: a rename is only an alias.
            const relation = relationKey(owner as Record<string, unknown>);
            const column = fieldNameOf({ name: field.name });
            if (relation !== undefined && column !== undefined) {
               columns.push({
                  column: at(relation, column),
                  isColumn: only && i === path.length - 1,
               });
            }
         } else {
            const { node } = field.e as { node?: unknown };
            for (const used of field.refSummary?.fieldUsage ?? []) {
               pending.push({
                  from: owner,
                  path: used.path,
                  only: only && node === "field",
               });
            }
         }
         // What is left of the path is a member of a record or an array.
         break;
      }
   }
   return columns;
}
