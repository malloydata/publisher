// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The author SQL a compiled model holds on DuckDB-dialect sources, read from
 * its IR: what `authorSqlRefusals` (duckdb_lockdown.ts) parses and judges.
 * Reading it walks the whole IR, so the load worker reads it and ships it with
 * the compiled model (`SerializedModel.authorSql`); the main thread only runs
 * the parses. Plain data, so it crosses the worker boundary as it is.
 */
import type { DocumentLocation } from "@malloydata/malloy";
import { invalidCast } from "../core/native_type_names";

export interface AuthorSqlInventory {
   /** Each `.sql()` source's SELECT text, once, in the order first met. */
   sqlSources: string[];
   /** Each table path a `.table()` source names, once, in the order first met. */
   tablePaths: string[];
   /** Raw SQL expressions, by their fragments and how many arguments each places. */
   expressions: AuthorSqlExpression[];
   /** Author SQL by the connection it runs on, for the managed and extract scopes. */
   byConnection: {
      connection: string;
      what: string;
      sql: string;
   }[];
   /** Why each cast that may not be written into SQL may not, on any database. */
   invalidCasts?: string[];
}

export interface AuthorSqlExpression {
   fragments: string[];
   argCount: number;
   /** The name of the given whose default this is, or is part of. */
   given?: string;
   /**
    * Set on an expression written in a model-level query, not in a source: the
    * DuckDB connections it is listed for, and where it is written (the nearest
    * definition the compiler placed). `authorSqlRefusals` warns of one case
    * there that it refuses in a source.
    */
   inQuery?: { connections: string[]; at?: DocumentLocation };
}

/** A raw SQL expression with `argument` where Malloy places each of its arguments. */
export function textOfExpression(
   fragments: readonly string[],
   argCount: number,
   argument: string,
): string {
   const after = Math.max(argCount - fragments.length + 1, 0);
   return fragments.join(argument) + argument.repeat(after);
}

/** The SELECT that holds a raw SQL expression, each argument standing as NULL. */
export function selectOfExpression(
   fragments: readonly string[],
   argCount: number,
): string {
   return `SELECT ${textOfExpression(fragments, argCount, " NULL ")}`;
}

/** Where author SQL runs: a source's dialect and the connection it reads. */
interface Place {
   dialect: string;
   connection: string | undefined;
}

/** The place a source definition names itself, or undefined. */
function placeOf(
   node: Record<string, unknown>,
   outer?: Place,
): Place | undefined {
   if (typeof node.dialect !== "string") return undefined;
   return {
      dialect: node.dialect,
      connection:
         typeof node.connection === "string"
            ? node.connection
            : outer?.connection,
   };
}

/**
 * The place a query runs: its source's. A query names a source of the model
 * by name (`structRef`), and holds any other source whole. An imported query
 * can name a source that was not imported with it; the shape of its rows
 * (`outputStruct`) says where it runs then.
 */
function placeOfQuery(
   query: Record<string, unknown>,
   contents: Record<string, unknown>,
): Place | undefined {
   const followed = new Set<unknown>();
   let ref = query.structRef;
   while (ref && !followed.has(ref)) {
      followed.add(ref);
      const source = (
         typeof ref === "string"
            ? Object.hasOwn(contents, ref) && contents[ref]
            : ref
      ) as Record<string, unknown> | undefined;
      const place = source && placeOf(source);
      if (place) return place;
      ref = source && source.structRef;
   }
   const stages = Array.isArray(query.pipeline) ? query.pipeline : [];
   for (const stage of stages) {
      const place = stage?.outputStruct && placeOf(stage.outputStruct);
      if (place) return place;
   }
   return undefined;
}

/**
 * The author SQL in `modelDef` on sources of the DuckDB dialect: `.sql()`
 * sources, `.table()` paths, and raw SQL expressions (`sql_number()` and its
 * siblings). A built-in function's own template (its `overload`) is the
 * compiler's SQL and is not read.
 *
 * A query's text runs where its source does. A given's default stands on no
 * source and can run on any connection the model reads, so it is listed for
 * each, as any other text whose place cannot be found is. Where the model
 * reads no connection it runs nowhere, and the model that imports it lists it.
 *
 * `cellQueries` are the queries a notebook's cells run. Its model keeps only
 * the last cell's.
 */
export function authorSqlInventory(
   modelDef: unknown,
   cellQueries: unknown = [],
): AuthorSqlInventory {
   const sqlSources = new Set<string>();
   const tablePaths = new Set<string>();
   const expressions: AuthorSqlExpression[] = [];
   const byConnection: AuthorSqlInventory["byConnection"] = [];
   const invalidCasts = new Set<string>();
   const model = (modelDef ?? {}) as Record<string, unknown>;
   const contents = (model.contents ?? {}) as Record<string, unknown>;

   // One object per place, so a place can key what it has read.
   const places = new Map<string, Place>();
   const known = (place: Place | undefined): Place | undefined => {
      if (!place) return undefined;
      const key = JSON.stringify([place.dialect, place.connection]);
      const first = places.get(key);
      if (!first) places.set(key, place);
      return first ?? place;
   };
   const listed = new Map<object, Set<Place>>();
   const byRecord = new Map<object, AuthorSqlExpression>();
   const list = (record: Record<string, unknown>, place: Place) => {
      if (place.dialect !== "duckdb") return;
      const at = listed.get(record) ?? new Set();
      if (at.has(place)) return;
      listed.set(record, at.add(place));
      const on = (what: string, sql: string) => {
         if (place.connection) {
            byConnection.push({ connection: place.connection, what, sql });
         }
      };
      if (
         record.type === "sql_select" &&
         typeof record.selectStr === "string"
      ) {
         sqlSources.add(record.selectStr);
         on("A .sql() source", record.selectStr);
      }
      if (record.type === "table" && typeof record.tablePath === "string") {
         tablePaths.add(record.tablePath);
         on("A .table() source", `SELECT * FROM ${record.tablePath}`);
      }
      if (record.node === "genericSQLExpr" && Array.isArray(record.src)) {
         // Each argument stands as its own column reference, placed where
         // Malloy places it (between, or after, the fragments). The parse
         // must read every one back as a column reference: an argument a
         // fragment leaves inside a string, a dollar quote or a comment
         // fails, since its value could end the statement at run time.
         const args = (record.kids as { args?: unknown[] } | undefined)?.args;
         const fragments = (record.src as unknown[]).map(String);
         const argCount = Array.isArray(args) ? args.length : 0;
         if (!byRecord.has(record)) {
            const expression = { fragments, argCount };
            byRecord.set(record, expression);
            expressions.push(expression);
         }
         on("A raw SQL expression", selectOfExpression(fragments, argCount));
      }
   };

   /** What a node stands in, as the walk carries it down. */
   interface Standing {
      place?: Place;
      /** A source's own text, a source's query, or a model-level query. */
      within?: "source" | "source query" | "query";
      /** The given whose default it is in. */
      given?: string;
      at?: DocumentLocation;
   }
   type Given = { name?: string };
   // The compiler shares nodes between places, so a node is read once for each
   // place it stands in. A stack, not recursion: an expression can nest deeper
   // than a call stack should, and none of it may go unread.
   const seen = new Map<Place | undefined, Map<unknown, Set<object>>>();
   const firstRead = (node: object, { place, within }: Standing) => {
      const inPlace = seen.get(place) ?? new Map<unknown, Set<object>>();
      const read = inPlace.get(within) ?? new Set();
      if (read.has(node)) return false;
      seen.set(place, inPlace.set(within, read.add(node)));
      return true;
   };
   /** Every raw SQL expression, with each place it stands in. */
   const standings = new Map<Record<string, unknown>, Standing[]>();
   const stack: { node: unknown; standing: Standing }[] = [
      { node: [model, cellQueries], standing: {} },
      // Read first, so each default is read as its given's.
      ...Object.values((model.givens ?? {}) as Record<string, Given>).map(
         (given) => ({ node: given, standing: { given: given.name } }),
      ),
   ];
   for (let next = stack.pop(); next; next = stack.pop()) {
      const { node, standing } = next;
      if (node === null || typeof node !== "object") continue;
      const record = node as Record<string, unknown>;
      const { place, within } = standing;
      const source = placeOf(record, place);
      const query = !source && "structRef" in record;
      const here: Standing = {
         ...standing,
         place:
            known(source ?? (query ? placeOfQuery(record, contents) : place)) ??
            place,
         within: source
            ? "source"
            : !query
              ? within
              : within && within !== "query"
                ? "source query"
                : "query",
         at: (record.location as DocumentLocation | undefined) ?? standing.at,
      };
      if (!firstRead(node, here)) continue;
      if (here.place) list(record, here.place);
      if (record.node === "cast") {
         const message = invalidCast(record, here.place?.dialect);
         if (message !== undefined) invalidCasts.add(message);
      }
      if (record.node === "genericSQLExpr") {
         standings.set(record, [...(standings.get(record) ?? []), here]);
      }
      const children = Object.entries(record);
      for (let index = children.length - 1; index >= 0; index--) {
         const [name, child] = children[index];
         if (record.node === "function_call" && name === "overload") continue;
         stack.push({ node: child, standing: here });
      }
   }

   for (const [record, stands] of standings) {
      if (stands.some(({ place }) => !place)) {
         for (const place of places.values()) list(record, place);
      }
      const expression = byRecord.get(record);
      const given = stands.find((stand) => stand.given)?.given;
      if (expression && given) expression.given = given;
      if (
         !expression ||
         !stands.some(({ within }) => within === "query") ||
         stands.some(({ within }) => within === "source")
      ) {
         continue;
      }
      const at = stands[0].at;
      expression.inQuery = {
         connections: [...(listed.get(record) ?? [])].flatMap(
            ({ connection }) => connection ?? [],
         ),
         ...(at ? { at } : {}),
      };
   }
   return {
      sqlSources: [...sqlSources],
      tablePaths: [...tablePaths],
      expressions,
      byConnection,
      ...(invalidCasts.size > 0 ? { invalidCasts: [...invalidCasts] } : {}),
   };
}
