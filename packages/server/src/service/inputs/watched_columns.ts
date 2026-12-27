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
import { inputKey } from "../model/ir/column_reads";
import { holdsRawSqlExpression } from "../model/ir/source_reads";

/** A table as a capture read it. */
interface CapturedTable {
   connectionName: string;
   path: string;
   columns: readonly string[];
}

/** The watched columns of each of `tables`, by `inputKey`, over every model of one capture. */
export async function watchedColumns(
   tables: readonly CapturedTable[],
   models: Iterable<ModelDef> | AsyncIterable<ModelDef>,
): Promise<Map<string, Set<string>>> {
   const held = new Map<string, Set<string>>();
   const whole = new Set<string>();
   for await (const model of models) {
      for (const [key, names] of scan(model).tables) {
         const all = held.get(key) ?? new Set();
         for (const name of names) all.add(name);
         held.set(key, all);
      }
      for (const root of opaqueRoots(model)) {
         for (const key of scan(root, model).tables.keys()) whole.add(key);
      }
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

/** The sources and queries of `model` that raw SQL runs in, and the sources its `.sql()` texts embed. */
function opaqueRoots(model: ModelDef): unknown[] {
   const definitions = Object.values(model).flatMap((part: unknown) =>
      typeof part === "object" && part !== null ? Object.values(part) : [],
   );
   return [
      ...scan(model).embedded,
      ...definitions.filter((root) =>
         scan(root, model).roots.some(holdsRawSqlExpression),
      ),
   ];
}

interface Scan {
   /** The columns held for each table struct, by `inputKey`. */
   tables: Map<string, Set<string>>;
   /** The sources embedded in an `.sql()` text. */
   embedded: unknown[];
   /** The scanned definition, and those it names in `names`. */
   roots: unknown[];
}

/** Everything under `root`, and under each source of `names` a query in it reads by name. */
function scan(root: unknown, names?: ModelDef): Scan {
   const tables = new Map<string, Set<string>>();
   const embedded: unknown[] = [];
   const roots: unknown[] = [root];
   const seen = new Set<unknown>();
   const pending: unknown[] = [root];
   while (pending.length > 0) {
      const node = pending.pop();
      if (typeof node !== "object" || node === null || seen.has(node)) continue;
      seen.add(node);
      const { type, connection, tablePath, fields, selectSegments, structRef } =
         node as Record<string, unknown>;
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
      if (names && typeof structRef === "string") {
         const named = names.contents[structRef];
         if (named !== undefined && !seen.has(named)) {
            roots.push(named);
            pending.push(named);
         }
      }
      for (const child of Object.values(node)) pending.push(child);
   }
   return { tables, embedded, roots };
}
