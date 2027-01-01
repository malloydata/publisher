// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `bun list_on_worker.ts <folder> <stops>`: lists a version on a load worker, some
 * of the times stopped, and prints what the last one answers, how many were stopped,
 * and how many of those while this thread judged their SQL.
 */
import { DuckDBConnection } from "@malloydata/db-duckdb";
import * as fs from "fs";
import * as path from "path";
import { logger } from "../logger";
import { listingJob } from "../service/compile/saves/version_to_list";
import {
   __setPackageLoadPoolForTests,
   getPackageLoadPool,
} from "../service/package/load/package_load_pool";
import { Package } from "../service/package/package";
import { wholeSavesOf } from "./models_from_saves";

const [, , root, stops] = process.argv;
const folder = path.join(root, "package");
const directory = path.join(root, "saves");
fs.mkdirSync(folder, { recursive: true });
fs.mkdirSync(directory, { recursive: true });
fs.writeFileSync(
   path.join(folder, "publisher.json"),
   JSON.stringify({ name: "p", version: "1.0.0" }),
);
const fields = Array.from(
   { length: 200 },
   (_, i) => `dimension: d${i} is sql_number("abs(\${a}) + ${i}")`,
);
fs.writeFileSync(
   path.join(folder, "m.malloy"),
   `##! experimental.sql_functions
source: one is duckdb.sql("SELECT 1 AS a") extend {
   ${fields.join("\n   ")}
}`,
);

let listed = () => {};
const log = logger.log.bind(logger) as (...args: unknown[]) => typeof logger;
logger.log = ((...args: unknown[]) => {
   const [entry] = args as [{ message?: string }];
   if (entry?.message === "Package entities computed") listed();
   return log(...args);
}) as typeof logger.log;

let judging = 0;
const pool = getPackageLoadPool();
const listVersion = pool.listVersion.bind(pool);
pool.listVersion = (request, listing, judge) =>
   listVersion(request, listing, async (authorSql, stopped) => {
      judging++;
      try {
         return await judge(authorSql, stopped);
      } finally {
         judging--;
      }
   });

const duckdb = new DuckDBConnection("duckdb", ":memory:", folder);
const job = listingJob({
   environmentName: "env",
   packageName: "p",
   folder,
   directory,
   saves: await wholeSavesOf(folder, directory, duckdb),
});
let stopped = 0;
let whileJudged = 0;
for (let i = 0; i < Number(stops); i++) {
   const stop = new AbortController();
   let judged = false;
   listed = () =>
      setTimeout(
         () => {
            judged = judging > 0;
            stop.abort(new Error("stopped"));
         },
         20 + 2 * i,
      );
   await Package.listOnWorker(job, { signal: stop.signal }).catch((error) => {
      if (error !== stop.signal.reason) throw error;
      stopped++;
      if (judged) whileJudged++;
   });
   // The file in hand is judged to its end.
   while (judging > 0) await new Promise((turn) => setTimeout(turn, 5));
}
listed = () => {};
const { refusals } = await Package.listOnWorker(job);
await __setPackageLoadPoolForTests(null);
await duckdb.close();
console.log(`RESULT ${JSON.stringify({ stopped, whileJudged, refusals })}`);
process.exit(0);
