// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The columns of each table that a change may not touch: every column some
 * compiled model still holds for it, wherever in a model the table stands. A
 * column that `accept:` or `except:` took off the only source holding it is
 * in no model, so no query over the models can name it and it is free.
 *
 * It reads which columns a table has, never what an expression reads, so it
 * watches more than `column_reads.ts` and never less. Two things name columns
 * where no model shows them, and each watches whole, as captured, the tables
 * it can reach. A raw SQL expression (`sql_number()` and the like) reaches
 * every table of each source or query that holds it, itself or through a join
 * or its base. An `.sql()` text reaches those of the sources embedded in it.
 *
 * Not seen: a raw SQL expression that names a column its own source does not
 * have, and so runs only in a caller's query that joins a source that has it.
 *
 * Pure: reads only what it is handed.
 */

import type { ModelDef } from "@malloydata/malloy";
import {
   createEventLoopYielder,
   type EventLoopYielder,
} from "../core/event_loop_yield";
import { inputKey } from "../model/ir/column_reads";
import { holdsRawSqlExpression, MAX_DEPTH } from "../model/ir/source_reads";

/** A table as a capture read it. */
interface CapturedTable {
   connectionName: string;
   path: string;
   columns: readonly string[];
}

/** What one compiled model tells of the columns to watch. Plain data. */
export interface ModelColumns {
   /** The columns it holds for each table, by `inputKey`. */
   held: [key: string, columns: string[]][];
   /** The tables to watch whole, by `inputKey`. */
   whole: string[];
}

export async function columnsOfModel(
   model: ModelDef,
   yielder: EventLoopYielder = createEventLoopYielder(),
): Promise<ModelColumns> {
   const { tables, embedded, facts } = await scan(model, yielder);
   const roots = [...embedded, ...holdRawSql(model, facts)];
   return {
      held: [...tables].map(([key, columns]) => [key, [...columns]]),
      whole: [...(await tablesUnder(roots, model, yielder))],
   };
}

/** The watched columns of each of `tables`, by `inputKey`, over every model of one capture. */
export function watchedColumns(
   tables: readonly CapturedTable[],
   models: Iterable<ModelColumns>,
): Map<string, Set<string>> {
   const held = new Map<string, Set<string>>();
   const whole = new Set<string>();
   for (const found of models) {
      for (const [key, names] of found.held) {
         const all = held.get(key) ?? new Set();
         for (const name of names) all.add(name);
         held.set(key, all);
      }
      for (const key of found.whole) whole.add(key);
   }
   return new Map(
      tables.map(({ connectionName, path, columns }) => {
         const key = inputKey(connectionName, path);
         // A table no model holds is one the scan cannot speak for.
         const names = whole.has(key) ? undefined : held.get(key);
         return [key, new Set(columns.filter((c) => names?.has(c) ?? true))];
      }),
   );
}

/** What stands under one object of a model. */
interface Facts {
   /** Whether a raw SQL expression does, as {@link holdsRawSqlExpression} counts them. */
   rawSql: boolean;
   /** The most levels below the object: what no walk from it can exceed. */
   depth: number;
   /** The sources that queries read by name, if any. */
   names?: ReadonlySet<string>;
}

interface Scan {
   /** The columns held for each table struct, by `inputKey`. */
   tables: Map<string, Set<string>>;
   /** The sources embedded in an `.sql()` text. */
   embedded: unknown[];
   facts: Map<object, Facts>;
}

/** An object whose children have all been visited. */
class Visited {
   constructor(readonly object: object) {}
}

/** So many objects take well under a yielder's budget. */
const OBJECTS_AT_ONCE = 2_000;

/**
 * Everything in `model`, each object of it visited once, however many
 * definitions hold it: a join holds the joined source, and a query its base.
 */
async function scan(model: ModelDef, yielder: EventLoopYielder): Promise<Scan> {
   const tables = new Map<string, Set<string>>();
   const embedded: unknown[] = [];
   const facts = new Map<object, Facts>();
   const seen = new Set<object>();
   const pending: unknown[] = [model];
   while (pending.length > 0) {
      const next = pending.pop();
      if (next instanceof Visited) {
         facts.set(next.object, factsOf(next.object, facts));
         continue;
      }
      if (typeof next !== "object" || next === null || seen.has(next)) continue;
      seen.add(next);
      if (seen.size % OBJECTS_AT_ONCE === 0) await yielder.maybeYield();
      const { type, connection, tablePath, fields, selectSegments } =
         next as Record<string, unknown>;
      if (type === "table" && typeof tablePath === "string") {
         const key = inputKey(String(connection), tablePath);
         const columns = tables.get(key) ?? new Set();
         // A renamed column keeps its own name and takes the new one as `as`.
         for (const field of fields as { name: string; e?: unknown }[]) {
            if (field.e === undefined) columns.add(field.name);
         }
         tables.set(key, columns);
      }
      if (Array.isArray(selectSegments)) {
         embedded.push(...selectSegments.filter((s) => typeof s !== "string"));
      }
      pending.push(new Visited(next));
      for (const child of Object.values(next)) pending.push(child);
   }
   return { tables, embedded, facts };
}

/** The facts of `object`, from those of its children. */
function factsOf(object: object, known: ReadonlyMap<object, Facts>): Facts {
   const { node, structRef } = object as Record<string, unknown>;
   let rawSql = node === "genericSQLExpr";
   let depth = 0;
   // Its own set, once it has more names than one child has.
   let own = typeof structRef === "string" ? new Set([structRef]) : undefined;
   let names: ReadonlySet<string> | undefined = own;
   for (const key in object) {
      const child = (object as Record<string, unknown>)[key];
      let below = 0;
      if (typeof child === "object" && child !== null) {
         const facts = known.get(child);
         if (facts?.names && facts.names !== names) {
            if (names) {
               names = own ??= new Set(names);
               for (const name of facts.names) own.add(name);
            } else names = facts.names;
         }
         // A built-in's template is the compiler's SQL, not an author's.
         if (node === "function_call" && key === "overload") continue;
         rawSql ||= facts?.rawSql ?? false;
         // One not known yet holds this object, so no limit is enough for it.
         below = facts?.depth ?? Infinity;
      }
      depth = Math.max(depth, below + 1);
   }
   return { rawSql, depth, names };
}

/** The sources and queries of `model` that raw SQL runs in, by themselves or by one they name. */
function holdRawSql(
   model: ModelDef,
   facts: ReadonlyMap<object, Facts>,
): Iterable<object> {
   const definitions = new Set(
      Object.values(model)
         .flatMap((part: unknown) =>
            typeof part === "object" && part !== null
               ? Object.values(part)
               : [],
         )
         .filter((d): d is object => typeof d === "object" && d !== null),
   );
   const readers = new Map<object, object[]>();
   const holding = new Set<object>();
   for (const definition of definitions) {
      const { rawSql, depth, names } = facts.get(definition)!;
      if (
         rawSql ||
         depth === Infinity ||
         // That walk also answers yes past its limit.
         (depth > MAX_DEPTH && holdsRawSqlExpression(definition))
      ) {
         holding.add(definition);
      }
      for (const name of names ?? []) {
         const named = model.contents[name];
         if (typeof named !== "object") continue;
         const others = readers.get(named);
         if (others) others.push(definition);
         else readers.set(named, [definition]);
      }
   }
   // The set grows while it is read, so this follows names of names.
   for (const definition of holding) {
      for (const reader of readers.get(definition) ?? []) holding.add(reader);
   }
   return holding;
}

/** The tables, by `inputKey`, under `roots` and under each source a query there reads by name. */
async function tablesUnder(
   roots: Iterable<unknown>,
   { contents }: ModelDef,
   yielder: EventLoopYielder,
): Promise<Set<string>> {
   const tables = new Set<string>();
   const seen = new Set<unknown>();
   const pending = [...roots];
   while (pending.length > 0) {
      const next = pending.pop();
      if (typeof next !== "object" || next === null || seen.has(next)) continue;
      seen.add(next);
      if (seen.size % OBJECTS_AT_ONCE === 0) await yielder.maybeYield();
      const { type, connection, tablePath, structRef } = next as Record<
         string,
         unknown
      >;
      if (type === "table" && typeof tablePath === "string") {
         tables.add(inputKey(String(connection), tablePath));
      }
      if (typeof structRef === "string") pending.push(contents[structRef]);
      for (const child of Object.values(next)) pending.push(child);
   }
   return tables;
}
