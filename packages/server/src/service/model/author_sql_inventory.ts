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
      /**
       * The sources and named queries of the file, imports included, whose
       * definition holds the text at any depth, a join's too. Empty: it stands
       * for the whole file, since it is outside every definition too, as in a
       * given's default, a `run:` or a notebook's cell. Absent where it was not
       * asked for.
       */
      definitions?: string[];
      /** See {@link minusBeforeArgument}. */
      minusBeforeArgument?: true;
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

/** Whether an argument of a raw SQL expression stands directly after a `-`. */
export const minusBeforeArgument = ({
   fragments,
   argCount,
}: Pick<AuthorSqlExpression, "fragments" | "argCount">): boolean =>
   fragments.some((f, i) => i < argCount && f.endsWith("-"));

/** The author SQL that `record` itself holds, not what is in it. */
function textOf(
   record: Record<string, unknown>,
): { what: string; sql: string; expression?: AuthorSqlExpression } | undefined {
   if (record.type === "sql_select" && typeof record.selectStr === "string") {
      return { what: "A .sql() source", sql: record.selectStr };
   }
   if (record.type === "table" && typeof record.tablePath === "string") {
      return {
         what: "A .table() source",
         sql: `SELECT * FROM ${record.tablePath}`,
      };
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
      return {
         what: "A raw SQL expression",
         sql: selectOfExpression(fragments, argCount),
         expression: { fragments, argCount },
      };
   }
   return undefined;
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

/** A node of the model as read in one place, with the nodes it stands in. */
interface Reading {
   parents: Reading[];
   /** Where it is a definition of the model: the names it has. */
   names?: readonly string[];
}

/** `readings` and all they stand in, going on up from those that `passes`. */
function upFrom(
   readings: readonly Reading[],
   passes: (reading: Reading) => boolean,
): Set<Reading> {
   const reached = new Set(readings);
   // The set grows while it is walked, and the walk takes in what is added.
   for (const reading of reached) {
      if (!passes(reading)) continue;
      for (const parent of reading.parents) reached.add(parent);
   }
   return reached;
}

/** Whether a way up from one of `readings` to the whole model passes no definition. */
const isOutside = (readings: readonly Reading[]) =>
   [...upFrom(readings, ({ names }) => !names)].some(
      ({ parents, names }) => !names && parents.length === 0,
   );

/** A node that holds a text. */
interface Holder {
   reading: Reading;
   sql: string;
   /** Undefined: it runs on any connection the model reads. */
   connection: string | undefined;
   /** It is in a given's default. */
   given: boolean;
}

/**
 * The names of the definitions that hold a text, found by going up from the text.
 * None when it is outside every definition too.
 */
function definitionsByText(
   holders: readonly Holder[],
): (text: { connection: string; sql: string }) => string[] {
   const bySql = new Map<string, Holder[]>();
   for (const holder of holders) {
      const same = bySql.get(holder.sql);
      if (same) same.push(holder);
      else bySql.set(holder.sql, [holder]);
   }
   const found = new Map<string, string[]>();
   return ({ connection, sql }) => {
      const id = JSON.stringify([connection, sql]);
      const known = found.get(id);
      if (known) return known;
      const same = bySql.get(sql) ?? [];
      const at = same
         .filter((one) => (one.connection ?? connection) === connection)
         .map(({ reading }) => reading);
      const names = new Set<string>();
      // Any query can read a given, so its default is in no one definition.
      if (!same.some(({ given }) => given) && !isOutside(at)) {
         for (const { names: own } of upFrom(at, () => true)) {
            for (const name of own ?? []) names.add(name);
         }
      }
      const sorted = [...names].sort();
      found.set(id, sorted);
      return sorted;
   };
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
 * the last cell's. `definitionsOf`, the model and those of its cells, has it
 * also told which of their definitions hold each text.
 */
export function authorSqlInventory(
   modelDef: unknown,
   cellQueries: unknown = [],
   definitionsOf?: readonly { contents: Record<string, unknown> }[],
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
      const text = textOf(record);
      if (!text) return;
      const { what, sql, expression } = text;
      if (expression) {
         if (!byRecord.has(record)) {
            byRecord.set(record, expression);
            expressions.push(expression);
         }
      } else if (record.type === "table") {
         tablePaths.add(String(record.tablePath));
      } else sqlSources.add(sql);
      if (place.connection) {
         byConnection.push({
            connection: place.connection,
            what,
            sql,
            ...(expression &&
               minusBeforeArgument(expression) && {
                  minusBeforeArgument: true,
               }),
         });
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
   const seen = new Map<
      Place | undefined,
      Map<unknown, Map<object, Reading | undefined>>
   >();
   const readingsIn = ({ place, within }: Standing) => {
      const inPlace = seen.get(place) ?? new Map();
      seen.set(place, inPlace);
      const read: Map<object, Reading | undefined> =
         inPlace.get(within) ?? new Map();
      inPlace.set(within, read);
      return read;
   };
   /** The nodes that hold a text, and those that name a source: see {@link definitionsByText}. */
   const holders: Holder[] = [];
   const naming: { source: string; from: Reading }[] = [];
   const definitions = new Map<string, Reading[]>();
   const names = new Map<unknown, string[]>();
   // Each cell's model has its own copy of the definitions before it.
   for (const { contents } of definitionsOf ?? []) {
      for (const [name, definition] of Object.entries(contents)) {
         const { sourceID } = definition as { sourceID?: string };
         for (const id of sourceID ? [definition, sourceID] : [definition]) {
            names.set(id, [...(names.get(id) ?? []), name]);
         }
      }
   }
   // Malloy copies a source where one is used as it is, and says so. Arguments are
   // the user's own.
   const namesOf = (record: Record<string, unknown>) =>
      names.get(record) ??
      (Object.keys(record.arguments ?? {}).length === 0
         ? names.get(record.referenceID)
         : undefined);
   /** Every raw SQL expression, with each place it stands in. */
   const standings = new Map<Record<string, unknown>, Standing[]>();
   const stack: {
      node: unknown;
      standing: Standing;
      parent?: Reading;
   }[] = [
      { node: [model, cellQueries], standing: {} },
      // Read first, so each default is read as its given's.
      ...Object.values((model.givens ?? {}) as Record<string, Given>).map(
         (given) => ({ node: given, standing: { given: given.name } }),
      ),
   ];
   for (let next = stack.pop(); next; next = stack.pop()) {
      const { node, standing, parent } = next;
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
      const readings = readingsIn(here);
      const first = !readings.has(record);
      let reading = readings.get(record);
      if (definitionsOf) {
         reading ??= { parents: [], names: namesOf(record) };
         if (parent) reading.parents.push(parent);
      }
      if (!first) continue;
      readings.set(record, reading);
      if (reading) {
         for (const name of reading.names ?? []) {
            definitions.set(name, [...(definitions.get(name) ?? []), reading]);
         }
         const text = textOf(record);
         if (text) {
            const { connection } = here.place ?? {};
            const given = here.given !== undefined;
            holders.push({ reading, sql: text.sql, connection, given });
         }
         const { structRef } = record;
         if (typeof structRef === "string") {
            naming.push({ source: structRef, from: reading });
         }
      }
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
         stack.push({
            node: child,
            standing: here,
            parent: reading,
         });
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
   if (definitionsOf) {
      // A query that names a source holds what the source holds.
      for (const { source, from } of naming) {
         for (const reading of definitions.get(source) ?? []) {
            reading.parents.push(from);
         }
      }
      const holding = definitionsByText(holders);
      for (const text of byConnection) {
         text.definitions = holding(text);
      }
   }
   return {
      sqlSources: [...sqlSources],
      tablePaths: [...tablePaths],
      expressions,
      byConnection,
      ...(invalidCasts.size > 0 ? { invalidCasts: [...invalidCasts] } : {}),
   };
}
