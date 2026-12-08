// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How a storage destination's DuckDB settings change a read of a large stored
 * table from object storage: `memory_limit`, `threads` and
 * `validate_external_file_cache`, the values `duckdb.destinationMemoryLimit`,
 * `duckdb.destinationThreads` and `duckdb.destinationCacheValidation` set.
 *
 * Writes a Parquet file shaped like a stored table (--rows rows, about 91k a
 * row group, as 32MB row groups give a narrow table), serves it over HTTP with
 * a fixed delay before every request (--delay-ms, standing in for an object
 * store's round trip), and reads it on a fresh DuckDB instance per
 * configuration: a distinct count over a 2M-value column, one over the unique
 * column, then both again. Each line of output is one statement: its time, the
 * HEAD and GET requests it made, and the most spill seen in its temp directory.
 *
 *   bun run perf:destination-read [--rows 45000000] [--delay-ms 100] [--dir <tmp>]
 *
 * It drives DuckDB directly, with the statements Publisher issues on a
 * destination's instance; the server is not involved.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { mkdirSync, mkdtempSync, readdirSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseArgs } from "node:util";

const { values } = parseArgs({
   options: {
      rows: { type: "string", default: "45000000" },
      "delay-ms": { type: "string", default: "100" },
      dir: { type: "string" },
   },
});
const rows = Number(values.rows);
const delayMs = Number(values["delay-ms"]);
const dir = values.dir ?? mkdtempSync(join(tmpdir(), "destination-read-"));
const file = join(dir, "stored.parquet");

interface Config {
   name: string;
   memoryLimit: string;
   threads: number;
   validation?: "NO_VALIDATION";
}

const CONFIGS: Config[] = [
   { name: "768MB, 4 threads", memoryLimit: "768MB", threads: 4 },
   { name: "768MB, 16 threads", memoryLimit: "768MB", threads: 16 },
   { name: "2GB, 16 threads", memoryLimit: "2GB", threads: 16 },
   {
      name: "2GB, 16 threads, NO_VALIDATION",
      memoryLimit: "2GB",
      threads: 16,
      validation: "NO_VALIDATION",
   },
];

const QUERIES: [string, string][] = [
   ["distinct sub_id (2M values), first", "count(DISTINCT sub_id)"],
   ["distinct obs_id (every row), first", "count(DISTINCT obs_id)"],
   ["distinct sub_id, again", "count(DISTINCT sub_id)"],
   ["distinct obs_id, again", "count(DISTINCT obs_id)"],
];

async function writeFile(): Promise<void> {
   const db = await DuckDBInstance.create(":memory:");
   const c = await db.connect();
   await c.run(
      `COPY (SELECT range AS obs_id,
                    (hash(range) % 2000000)::BIGINT AS sub_id,
                    (hash(range * 7) % 60000)::INTEGER AS loc_id,
                    (range % 36)::INTEGER AS season,
                    (hash(range * 13) % 1000)::INTEGER AS species
             FROM range(${rows}))
       TO '${file}' (FORMAT parquet, ROW_GROUP_SIZE 91000)`,
   );
   c.closeSync();
   db.closeSync();
}

const requests = { HEAD: 0, GET: 0 };

function serve(): ReturnType<typeof Bun.serve> {
   return Bun.serve({
      port: 0,
      async fetch(req) {
         if (req.method === "HEAD" || req.method === "GET")
            requests[req.method]++;
         await Bun.sleep(delayMs);
         const f = Bun.file(file);
         const headers = {
            "Accept-Ranges": "bytes",
            "Last-Modified": new Date(statSync(file).mtimeMs).toUTCString(),
            ETag: '"stored"',
         };
         if (req.method === "HEAD") {
            return new Response(null, {
               headers: { ...headers, "Content-Length": String(f.size) },
            });
         }
         const range = /bytes=(\d+)-(\d*)/.exec(req.headers.get("range") ?? "");
         if (!range) return new Response(f, { headers });
         const start = Number(range[1]);
         const end = range[2] ? Number(range[2]) : f.size - 1;
         return new Response(f.slice(start, end + 1), {
            status: 206,
            headers: {
               ...headers,
               "Content-Range": `bytes ${start}-${end}/${f.size}`,
               "Content-Length": String(end - start + 1),
            },
         });
      },
   });
}

function directoryBytes(path: string): number {
   let total = 0;
   try {
      for (const name of readdirSync(path)) {
         try {
            total += statSync(join(path, name)).size;
         } catch {
            // Removed between the listing and the stat.
         }
      }
   } catch {
      // Not created yet.
   }
   return total;
}

await writeFile();
const server = serve();
const url = `http://127.0.0.1:${server.port}/stored.parquet`;
try {
   for (const config of CONFIGS) {
      const spill = join(dir, `spill-${config.threads}-${config.memoryLimit}`);
      mkdirSync(spill, { recursive: true });
      const db = await DuckDBInstance.create(":memory:", {
         threads: String(config.threads),
      });
      const c = await db.connect();
      // Installed from the network when it is not already present.
      await c.run("INSTALL httpfs");
      await c.run("LOAD httpfs");
      await c.run(`SET memory_limit = '${config.memoryLimit}'`);
      await c.run(`SET temp_directory = '${spill}'`);
      if (config.validation) {
         await c.run(
            `SET validate_external_file_cache = '${config.validation}'`,
         );
      }
      for (const [label, aggregate] of QUERIES) {
         requests.HEAD = 0;
         requests.GET = 0;
         let peakSpill = 0;
         const poll = setInterval(() => {
            peakSpill = Math.max(peakSpill, directoryBytes(spill));
         }, 50);
         const started = performance.now();
         await c.runAndReadAll(
            `SELECT ${aggregate} FROM read_parquet('${url}')`,
         );
         const seconds = (performance.now() - started) / 1000;
         clearInterval(poll);
         peakSpill = Math.max(peakSpill, directoryBytes(spill));
         console.log(
            JSON.stringify({
               config: config.name,
               statement: label,
               seconds: Number(seconds.toFixed(2)),
               head: requests.HEAD,
               get: requests.GET,
               peakSpillMB: Math.round(peakSpill / 1e6),
            }),
         );
      }
      c.closeSync();
      db.closeSync();
      rmSync(spill, { recursive: true, force: true });
   }
} finally {
   server.stop(true);
   if (!values.dir) rmSync(dir, { recursive: true, force: true });
}
