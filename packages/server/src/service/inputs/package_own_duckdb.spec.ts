// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * No check runs on what a package reads through its own DuckDB, and
 * `InputObservations` refuses it: those inputs are the version's own files,
 * which do not change. That holds only while this connection reaches no
 * network. If it ever does, such an input needs checks of its own.
 */

import { afterAll, beforeAll, expect, it } from "bun:test";
import { loadFixture } from "../../test_helpers/conformance/package_runner";

let requests = 0;
let web: ReturnType<typeof Bun.serve>;
beforeAll(() => {
   web = Bun.serve({
      port: 0,
      hostname: "127.0.0.1",
      fetch() {
         requests++;
         return new Response("id\n1\n");
      },
   });
});
afterAll(() => web.stop(true));

/** Load a package whose one source is `source`, beside a file of its own. */
async function load(source: string): Promise<void> {
   const loaded = await loadFixture({
      "m.malloy": `source: s is ${source}\n`,
      "rows.csv": "id\n1\n",
   });
   await loaded.dispose();
}

it("loads a package that reads its own file, and none that reads a remote one", async () => {
   await load("duckdb.table('rows.csv')");
   const http = `http://127.0.0.1:${web.port}/rows.csv`;
   for (const source of [
      `duckdb.table('${http}')`,
      `duckdb.sql("""SELECT * FROM read_csv('${http}')""")`,
      "duckdb.table('s3://no-such-bucket/rows.parquet')",
   ]) {
      await expect(load(source)).rejects.toThrow("Cannot access file");
   }
   expect(requests).toBe(0);
}, 120_000);
