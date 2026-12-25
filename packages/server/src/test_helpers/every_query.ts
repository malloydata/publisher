// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every way to ask a loaded model, made from the model itself, and each
 * answer as plain data: for a spec that asks two models, or one model twice,
 * and compares.
 */

import type { GivenValue } from "@malloydata/malloy";
import { unrecordedAudit } from "../service/governance/access_record";
import type { FilterParams } from "../service/governance/filter";
import type { Model } from "../service/package/model";
import { attachedCells } from "./attached_cells";

export type Caller = Record<string, GivenValue>;

type Field = {
   name: string;
   kind: string;
   schema?: { fields: Field[] };
};

/** The queries over one source: whole, by field, by view, extended, indexed, and joined by the caller. */
function queriesOver(name: string, fields: Field[], other: string): string[] {
   const paths = (at: Field[], prefix: string): [string, string][] =>
      at.flatMap((field) => {
         const path = `${prefix}\`${field.name}\``;
         return field.kind === "join"
            ? prefix.length > 0
               ? []
               : paths(field.schema?.fields ?? [], `${path}.`)
            : [[field.kind, path] as [string, string]];
      });
   return [
      `run: ${name} -> { aggregate: rows_ is count() }`,
      `run: ${name} -> { select: * }`,
      `run: ${name} -> { index: * }`,
      `run: ${name} extend { dimension: extra_ is 1 } -> { group_by: extra_; aggregate: rows_ is count() }`,
      `source: mine_ is ${name} extend {}\nrun: mine_ -> { aggregate: rows_ is count() }`,
      `source: mine_ is ${name} extend { dimension: extra_ is 1 }\nrun: mine_ -> { group_by: extra_; aggregate: rows_ is count() }`,
      `run: ${other} extend { join_cross: other_ is ${name} } -> { aggregate: rows_ is count(), joined_ is other_.count() }`,
      ...paths(fields, "").flatMap(([kind, path]) =>
         kind === "dimension"
            ? [`run: ${name} -> { group_by: asked_ is ${path} }`]
            : kind === "measure"
              ? [`run: ${name} -> { aggregate: asked_ is ${path} }`]
              : kind === "view" && !path.includes(".")
                ? [`run: ${name} -> ${path}`]
                : [],
      ),
   ];
}

/** A report's tiles, each as the query its viewer runs. */
const tilesOf = (text: string): string[] =>
   [
      ...(/^## artifact .*tiles=\[(.*)\]/m.exec(text)?.[1] ?? "").matchAll(
         /"([^"]+)"/g,
      ),
   ].map((tile) => `run: ${tile[1]}`);

/** Every query a caller can make of `model`'s sources, its named queries, and its cells and tiles. */
export function everyQuery(model: Model): string[] {
   const infos = (model.getSourceInfos(true) ?? []) as {
      name: string;
      schema: { fields: Field[] };
   }[];
   const first = infos[0]?.name ?? "";
   return [
      ...infos.flatMap(({ name, schema }) =>
         queriesOver(name, schema.fields, first),
      ),
      ...(model.getQueries() ?? []).map((query) => `run: ${query.name}`),
      ...(model.isNotebook()
         ? attachedCells(model)
              .filter((cell) => /^\s*run:/.test(cell.text))
              .map((cell) => cell.text)
         : tilesOf(model.getCompiledSourceText() ?? "")),
   ];
}

/** Ids a compile makes up, which no two compiles share. */
const steady = (text: string) =>
   text.replace(/internal:\/\/\w+\/[0-9a-f-]+/g, "<id>");

/** `value` as JSON holds it, with a compile's made-up ids replaced. */
export const plain = (value: unknown): unknown =>
   JSON.parse(
      steady(
         JSON.stringify(value ?? null, (_key, v: unknown) =>
            typeof v === "bigint" ? `${v}` : v,
         ),
      ),
   );

/** An error by what a caller could tell it by. */
export const refusal = (error: unknown) => {
   const { name, message, status, code } = error as Error & {
      status?: unknown;
      code?: unknown;
   };
   return { refused: { name, message: steady(message), status, code } };
};

/** What `query` answers `givens`: rows in no order, SQL, what served it and the access summary, or the error. */
export async function answerTo(
   model: Model,
   query: string,
   givens: Caller = {},
   /** Values for the deprecated `#(filter)`. */
   filterParams: FilterParams = {},
): Promise<unknown> {
   const audit = unrecordedAudit();
   try {
      const { result, compactResult, servedFrom, path } = await model.runQuery(
         audit,
         { query, givens, filterParams },
      );
      return plain({
         rows: (plain(compactResult) as unknown[])
            .map((row) => JSON.stringify(row))
            .sort(),
         sql: (result as { sql?: string }).sql,
         servedFrom,
         // When its table was built is not part of what was asked.
         servedBy: path?.servedBy && { ...path.servedBy, dataAsOf: undefined },
         summary: audit.summary,
      });
   } catch (error) {
      return { ...refusal(error), summary: plain(audit.summary) };
   }
}
