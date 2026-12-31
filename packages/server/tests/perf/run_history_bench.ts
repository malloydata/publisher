// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What one commit costs in reads of a package's run history. A package with
 * RUNS committed runs (each with a manifest of ENTRIES entries) is loaded
 * LOADS times between commits, over COMMITS commits; each load folds the
 * history (runStoreBindingResolverFor). With the history kept per slot the
 * store is read once per commit; read per load it is once per load.
 *
 *   bun tests/perf/run_history_bench.ts [runs] [entries] [loads] [commits]
 */

import { runStoreBindingResolverFor } from "../../src/service/materialization/run/run_history";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";

const [runs = 2000, entries = 20, loads = 50, commits = 5] = process.argv
   .slice(2)
   .map(Number);

const db = new DuckDBConnection(":memory:");
await db.initialize();
await initializeSchema(db);
await db.run(
   `INSERT INTO environments (id, name, path, created_at, updated_at)
    VALUES ('e', 'env', '/env', now(), now())`,
);
const repo = createDuckDBRepository(db);
const manifest = (n: number) => ({
   strict: false,
   entries: Object.fromEntries(
      Array.from({ length: entries }, (_, i) => [
         `eid-${n}-${i}`,
         { sourceEntityId: `eid-${n}-${i}`, physicalTableName: `t_${n}_${i}` },
      ]),
   ),
});
async function commit(n: number) {
   const run = await repo.createMaterialization("e", "pkg", "PENDING");
   await repo.updateMaterialization(run.id, {
      status: "MANIFEST_FILE_READY",
      manifest: manifest(n) as never,
      completedAt: new Date(),
   });
}
for (let n = 0; n < runs; n++) await commit(n);

let reads = 0;
const all = db.all.bind(db);
db.all = ((sql: string, params?: unknown[]) => {
   if (sql.startsWith("SELECT * FROM materializations WHERE environment_id")) {
      reads++;
   }
   return all(sql, params as never);
}) as typeof db.all;

const resolve = runStoreBindingResolverFor(repo, "e");
const started = performance.now();
for (let c = 0; c < commits; c++) {
   await commit(runs + c);
   for (let l = 0; l < loads; l++) await resolve("pkg", {});
}
const ms = performance.now() - started;
console.log(
   `${runs} runs x ${entries} entries: ${commits} commits x ${loads} loads = ${commits * loads} folds, ${reads} reads of the history (${ms.toFixed(0)} ms)`,
);
await db.close();
