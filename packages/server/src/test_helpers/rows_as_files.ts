// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Fixture sources over `duckdb.sql(...)`, read from data files of their package
 * instead. A stored table answers an access rule only over columns of a real table
 * or a data file, never over SQL, so a fixture about what a table answers under a
 * rule keeps its rows in one.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import * as fs from "fs";
import * as path from "path";

const SOURCE = (name: string) =>
   new RegExp(
      `(source: ${name} is )duckdb\\.sql\\((?:"""([\\s\\S]*?)"""|"([^"\\n]*)")\\)`,
      "g",
   );

/**
 * `files`, with each of the sources `names` over a Parquet file in `data/` that holds
 * its rows in their types. A collation is not kept. The files are written under `folder`.
 */
export async function rowsAsFiles(
   folder: string,
   files: Record<string, string>,
   names: readonly string[],
): Promise<Record<string, string>> {
   const data = path.join(folder, "data");
   fs.mkdirSync(data, { recursive: true });
   for (const [name, text] of Object.entries(files)) {
      if (name.endsWith(".malloy")) continue;
      fs.mkdirSync(path.dirname(path.join(folder, name)), { recursive: true });
      fs.writeFileSync(path.join(folder, name), text);
   }
   const out = { ...files };
   const writer = new DuckDBConnection("writer", ":memory:", folder);
   try {
      for (const name of names) {
         const writes: string[] = [];
         for (const [file, text] of Object.entries(out)) {
            out[file] = text.replace(
               SOURCE(name),
               (_all, head: string, long?: string, short?: string) => {
                  writes.push(long ?? short!);
                  return `${head}duckdb.table('data/${name}.parquet')`;
               },
            );
         }
         if (writes.length === 0) {
            throw new Error(`No source ${name} is over duckdb.sql(...).`);
         }
         const target = path.join(data, `${name}.parquet`);
         await writer.runSQL(`COPY (${writes[0]}) TO '${target}'`);
      }
   } finally {
      await writer.close();
   }
   return out;
}
