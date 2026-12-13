// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How much memory the process holds while an admin load replaces a large keyed
 * DuckLake table, against what DuckDB itself accounts for. The gap between the
 * two is the memory DuckDB has freed and its allocator has kept; on Linux it is
 * what `duckdb.bulkDeallocationFlushThreshold` gives back.
 *
 * Builds a table of --stored rows keyed on (station, day), with eight DOUBLE,
 * two INTEGER and one VARCHAR column, in a file-catalog DuckLake under --dir,
 * and a Parquet object holding the first --replace of those rows. Then, in a
 * fresh process, it runs the load Publisher runs for a keyed `replace`
 * (`mergeIntoTable`) on a session set up as an admin load's is: the session
 * funnel, `applyLoadSessionSettings`, one thread. A second connection polls
 * `duckdb_memory()` while it runs. The defaults are the size of a table whose
 * replace was killed in a 4 GiB pod: 18,558,380 stored rows, and a replace
 * keeping 27% of them, the share that similar replaces which finished kept.
 *
 *   bun run perf:keyed-replace-memory [--stored 18558380] [--replace 4940000]
 *     [--memory-limit 2GB] [--dir <tmp>]
 *
 * The flush threshold is the server setting, so set
 * PUBLISHER_DUCKDB_BULK_DEALLOCATION_FLUSH_THRESHOLD to compare (DuckDB's own
 * default is 512MB). The effect is Linux's: macOS and Windows use the system
 * allocator. Run it in a container capped like the pod, where the process is
 * killed rather than swapping:
 *
 *   docker run --rm --memory=4g --memory-swap=4g -v "$PWD":/src -w /src/packages/server \
 *     oven/bun:1.4.4 bun run perf:keyed-replace-memory
 */

import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseArgs } from "node:util";
import {
   applySessionResourceLimits,
   escapeSQL,
} from "../../src/service/duckdb_session_setup";
import { duckDBInstanceOf } from "../../src/service/duckdb_lockdown";
import {
   applyLoadSessionSettings,
   createIsolatedBuildSession,
} from "../../src/service/materialization/run/materialization_build_session";
import { mergeIntoTable } from "../../src/service/materialization/run/storage_table_load";

const { values } = parseArgs({
   options: {
      stored: { type: "string", default: "18558380" },
      replace: { type: "string", default: "4940000" },
      "memory-limit": { type: "string", default: "2GB" },
      dir: { type: "string" },
      phase: { type: "string" },
   },
});
const stored = Number(values.stored);
const replace = Number(values.replace);
const STATIONS = 5000;
const mib = (bytes: number) => Math.round(bytes / 2 ** 20);

/** The rows `0 .. n-1`: the first `n` rows of the stored table, identical, so a replace keeps them and deletes the rest. */
const rowsSql = (n: number) =>
   `SELECT 'ST' || lpad((i % ${STATIONS})::VARCHAR, 6, '0') AS station, ` +
   `(DATE '1990-01-01' + (i // ${STATIONS})::INTEGER) AS day, ` +
   Array.from(
      { length: 8 },
      (_, k) => `(hash(i, ${k}) % 100000)::DOUBLE / 7 AS v${k}`,
   ).join(", ") +
   `, (i % 1000)::INTEGER AS n1, (i % 37)::INTEGER AS n2, 'label-' || (i % 97)::VARCHAR AS label ` +
   `FROM range(${n}) AS r(i)`;

/** RSS from /proc when there is one (Linux), so anonymous memory is told apart; the process total otherwise. */
function rss(): { total: number; anon?: number } {
   try {
      const status = readFileSync("/proc/self/status", "utf8");
      const kb = (key: string) =>
         Number(new RegExp(`${key}:\\s+(\\d+)`).exec(status)?.[1] ?? 0) * 1024;
      return { total: kb("VmRSS"), anon: kb("RssAnon") };
   } catch {
      return { total: process.memoryUsage.rss() };
   }
}

async function attachedSession(dir: string) {
   const lake = createIsolatedBuildSession("keyed_replace_bench");
   const { session, workDir } = lake;
   await applySessionResourceLimits(session, { tempDirectory: workDir });
   await session.runSQL(`SET memory_limit = '${values["memory-limit"]}'`);
   await session.runSQL("INSTALL ducklake");
   await session.runSQL("LOAD ducklake");
   await session.runSQL(
      `ATTACH 'ducklake:${escapeSQL(join(dir, "catalog.ducklake"))}' AS lake ` +
         `(DATA_PATH '${escapeSQL(join(dir, "data"))}/', DATA_INLINING_ROW_LIMIT 0)`,
   );
   return lake;
}

async function setup(dir: string) {
   const lake = await attachedSession(dir);
   try {
      await lake.session.runSQL("CREATE SCHEMA IF NOT EXISTS lake.s");
      await lake.session.runSQL("DROP TABLE IF EXISTS lake.s.t");
      await lake.session.runSQL(`CREATE TABLE lake.s.t AS ${rowsSql(stored)}`);
      await lake.session.runSQL(
         `COPY (${rowsSql(replace)}) TO '${escapeSQL(join(dir, "object.parquet"))}' (FORMAT parquet)`,
      );
   } finally {
      await lake.session.runSQL("DETACH lake");
      await lake.dispose();
   }
}

async function load(dir: string) {
   const lake = await attachedSession(dir);
   const { session } = lake;
   // As an admin load's session: the load caps, then one thread.
   await applyLoadSessionSettings(session);
   await session.runSQL(`SET memory_limit = '${values["memory-limit"]}'`);
   await session.runSQL("SET threads = 1");
   const threshold = (
      (await session.runSQL(
         "SELECT current_setting('allocator_bulk_deallocation_flush_threshold') AS f",
      )) as unknown as { rows: { f: string }[] }
   ).rows[0].f;

   const instance = duckDBInstanceOf(session) as unknown as {
      connect(): Promise<{
         runAndReadAll(sql: string): Promise<{
            getRowObjects(): Record<string, unknown>[];
         }>;
      }>;
   };
   const probe = await instance.connect();
   let peakRss = rss();
   let peakDuck = 0;
   let polling = true;
   const poll = (async () => {
      while (polling) {
         const rows = (
            await probe.runAndReadAll(
               "SELECT sum(memory_usage_bytes)::BIGINT AS m FROM duckdb_memory()",
            )
         ).getRowObjects();
         peakDuck = Math.max(peakDuck, Number(rows[0].m));
         const now = rss();
         if (now.total > peakRss.total) peakRss = now;
         await new Promise((resolve) => setTimeout(resolve, 25));
      }
   })();

   const started = performance.now();
   try {
      const outcome = (await mergeIntoTable(session, {
         destinationName: "lake",
         destinationConnection: {
            name: "lake",
            type: "ducklake",
            ducklakeConnection: {
               storage: { bucketUrl: "gs://bench/data" },
               catalog: {
                  postgresConnection: {
                     host: "h",
                     databaseName: "d",
                     userName: "u",
                  },
                  metadataSchema: "bench",
               },
            },
         } as never,
         schemaName: "s",
         tableName: "t",
         mode: "replace",
         key: ["station", "day"],
         objects: [join(dir, "object.parquet")],
         maxDeletedRows: Number.MAX_SAFE_INTEGER,
         record: { id: "bench", table: "s.t", requestDigest: "bench" },
         assertLockHeld: async () => undefined,
      } as never)) as unknown as { result?: Record<string, number> };
      const seconds = (performance.now() - started) / 1000;
      polling = false;
      await poll;
      const r = outcome.result ?? {};
      console.log(
         [
            `memory_limit ${values["memory-limit"]}, flush threshold ${threshold}, 1 thread`,
            `  load: ${seconds.toFixed(1)} s, ${r.rowsDeleted ?? "?"} rows deleted, ${r.rowsInserted ?? "?"} inserted`,
            `  peak process memory ${mib(peakRss.total)} MiB` +
               (peakRss.anon === undefined
                  ? ""
                  : ` (anonymous ${mib(peakRss.anon)} MiB)`),
            `  peak DuckDB accounting (duckdb_memory) ${mib(peakDuck)} MiB`,
         ].join("\n"),
      );
   } finally {
      polling = false;
      await poll.catch(() => undefined);
      await session.runSQL("DETACH lake").catch(() => undefined);
      await lake.dispose();
   }
}

if (values.phase === "setup") {
   await setup(values.dir!);
} else if (values.phase === "load") {
   await load(values.dir!);
} else {
   // Each phase in its own process, so building the table leaves nothing behind in the load's.
   const dir = values.dir ?? mkdtempSync(join(tmpdir(), "keyed-replace-"));
   mkdirSync(dir, { recursive: true });
   const args = (phase: string) => [
      process.argv[1],
      "--phase",
      phase,
      "--dir",
      dir,
      "--stored",
      String(stored),
      "--replace",
      String(replace),
      "--memory-limit",
      values["memory-limit"]!,
   ];
   console.log(
      `building ${stored} stored rows and a ${replace}-row replace in ${dir}`,
   );
   const built = spawnSync(process.execPath, args("setup"), {
      stdio: "inherit",
   });
   if (built.status !== 0) process.exit(built.status ?? 1);
   const loaded = spawnSync(process.execPath, args("load"), {
      stdio: "inherit",
   });
   if (loaded.signal === "SIGKILL") {
      console.log(
         "  the load was killed (SIGKILL): over the container's memory",
      );
   }
   if (!values.dir) rmSync(dir, { recursive: true, force: true });
   process.exit(loaded.status ?? 1);
}
