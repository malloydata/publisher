// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The columns of an SQL text with a source or a query inside it, `%{ … }`, once
 * that one reads a stored table. The text is then another one, which no database was
 * asked about; but a table is read by the columns and types that its source declares,
 * so the author's own text has the same ones.
 *
 * Which of the author's texts it was is read from what stands around the embeds and
 * from the names of the columns that they give, which every read keeps. Where that fits
 * texts with different columns it is an error, and nothing in the file reads a stored
 * table: what stands inside an embed may be written otherwise over a table, so it tells
 * no text from another.
 */

import {
   sqlKey,
   type Connection,
   type LookupConnection,
   type ModelDef,
   type SQLSourceDef,
} from "@malloydata/malloy";
import { canonicalJson } from "../address/digest";
import { activeName } from "../model/ir/fields";
import { sqlSelectsWithin } from "../model/ir/sql_embeds";

/** The error, which names nothing of the file, where the author's text is not known. */
export const EMBEDS_ALIKE =
   "two SQL texts of the file embed stored sources and cannot be told apart, though their columns have other types";

/**
 * `connections`, which also know the texts of `models` with other tables in their
 * embeds.
 */
export function knowingEmbeds(
   models: readonly ModelDef[],
   connections: LookupConnection<Connection>,
): LookupConnection<Connection> {
   const selects = models.flatMap(
      sqlSelectsWithin,
   ) as unknown as SQLSourceDef[];
   const own = new Set(selects.map(({ selectStr }) => selectStr));
   const wrapped = (connection: Connection): Connection => ({
      ...connection,
      fetchSchemaForSQLStruct: async (request, options) => {
         const { selectStr } = request;
         const texts = own.has(selectStr)
            ? []
            : authorsOf(
                 selectStr,
                 selects.filter((one) => one.connection === request.connection),
              );
         if (texts.length === 0) {
            return connection.fetchSchemaForSQLStruct(request, options);
         }
         const found = new Map<string, SQLSourceDef>();
         for (const text of texts) {
            const answer = await connection.fetchSchemaForSQLStruct(
               { ...request, selectStr: text },
               options,
            );
            if (!answer.structDef) return answer;
            const { fields } = answer.structDef;
            found.set(canonicalJson(fields), answer.structDef);
         }
         const [structDef, other] = found.values();
         if (other) {
            return { error: EMBEDS_ALIKE };
         }
         const name = sqlKey(request.connection, selectStr);
         return { structDef: { ...structDef!, name, selectStr } };
      },
   });
   return {
      lookupConnection: async (name) =>
         wrapped(await connections.lookupConnection(name)),
   };
}

/** Which texts of `selects` may have become `text`: the one that did is always among them. */
function authorsOf(text: string, selects: readonly SQLSourceDef[]): string[] {
   const mayBe = selects.filter(({ selectSegments = [] }) => {
      const written: string[] = [""];
      const embeds: Segment[] = [];
      for (const segment of selectSegments) {
         if ("sql" in segment && !("type" in segment)) {
            written[written.length - 1] += segment.sql;
         } else {
            written.push("");
            embeds.push(segment);
         }
      }
      if (!holds(text, written)) return false;
      const given = embeds.map(columnsOf);
      const [before, after] = written;
      const only =
         written.length === 2
            ? selectedIn(
                 text.slice(before!.length, -after!.length || undefined),
              )
            : undefined;
      return only
         ? given[0] === undefined ||
              canonicalJson(given[0].toSorted()) === canonicalJson(only)
         : given.every(
              (names) => names?.every((name) => text.includes(name)) ?? true,
           );
   });
   return [...new Set(mayBe.map(({ selectStr }) => selectStr))];
}

type Segment = NonNullable<SQLSourceDef["selectSegments"]>[number];

/** The names of the columns that a query inside a text gives, without those that are quoted there otherwise. */
function columnsOf(segment: Segment): string[] | undefined {
   if (!("pipeline" in segment)) return undefined;
   const fields = segment.pipeline.at(-1)?.outputStruct.fields ?? [];
   const names = fields.map((field) => activeName(field));
   return names.every((name) => PLAIN.test(name)) ? names : undefined;
}

const PLAIN = /^\w+$/;

/** The names of the columns of `sql`, sorted, where it is one plain SELECT that names each. */
function selectedIn(sql: string): string[] | undefined {
   if (sql.match(/\bselect\b/gi)?.length !== 1) return undefined;
   const [list, ...rest] = sql.split(/^FROM /m);
   if (rest.length !== 1) return undefined;
   const names = [...list!.matchAll(/ as ["`](\w+)["`],?$/gm)].map(
      ([, name]) => name!,
   );
   return names.length > 0 ? names.toSorted() : undefined;
}

/** Whether `text` is `pieces` in this order, with anything between them. */
function holds(text: string, pieces: readonly string[]): boolean {
   if (pieces.length === 1) return text === pieces[0];
   const last = pieces.at(-1)!;
   let at = 0;
   for (const [i, piece] of pieces.slice(0, -1).entries()) {
      const found = text.indexOf(piece, at);
      if (found < 0 || (i === 0 && found > 0)) return false;
      at = found + piece.length;
   }
   return text.length - last.length >= at && text.endsWith(last);
}
