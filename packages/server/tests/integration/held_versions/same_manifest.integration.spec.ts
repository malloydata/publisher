// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A host names the manifest that is bound already, with the same entries, over REST: a
 * manifest of every kind of stored table, on two connections. Nothing is compiled, and
 * the answer and `/status` say what the bind in full said.
 * tests/component/same_manifest_bind.component.spec.ts has when a bind is made in full.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { type Compiles, compilesIn } from "../../harness/compile_goal";
import {
   pollUntil,
   spawnServer,
   tempDir,
   type SpawnedServer,
   writeSourcePackage,
} from "../../harness/spawn_server";

const rowsOf = (table: string) =>
   `CREATE TABLE IF NOT EXISTS ${table} AS SELECT i % 7 AS weekday, 'status ' || (i % 3) AS status, i AS amount FROM range(100) t(i);`;
const connection = (name: string, table: string, more = "") => ({
   name,
   type: "duckdb",
   duckdbConnection: { setupSQL: `${rowsOf(table)}${more}` },
});
/** A stored source, a rollup, a stored view and a stored query over `table`. */
const modelOver = (name: string, table: string) => `
source: ${table} is ${name}.table('${table}') extend {
   #(rollup) grain=["status"]
   measure: ${table}_sum is amount.sum()
   #(materialize)
   view: by_day is { group_by: weekday; aggregate: most is amount.max() }
}
#(materialize)
source: ${table}_daily is ${table} -> { group_by: weekday, status; aggregate: n is count() }
#(materialize)
query: ${table}_top is ${table} -> { group_by: weekday; aggregate: least is amount.min() }
`;

interface Entry {
   sourceName?: string;
   connectionName: string;
   builtAddress?: string;
   physicalTableName: string;
}
type Entries = Record<string, Entry>;
type Answer = Record<string, unknown>;

describe("the same entries, named again over REST", () => {
   const source = writeSourcePackage("pkg", {
      "m.malloy": `${modelOver("warehouse", "orders")}${modelOver("depot", "stock")}`,
   });
   const own = tempDir("same-manifest-");
   const manifest = path.join(own.dir, "manifest.json");
   let server: SpawnedServer;
   let entries: Entries;

   const call = async <T = Answer>(
      method: string,
      route: string,
      body?: unknown,
   ): Promise<T> => {
      const res = await fetch(
         `${server.baseUrl}/api/v0/environments/env${route}`,
         {
            method,
            ...(body !== undefined && {
               headers: { "content-type": "application/json" },
               body: JSON.stringify(body),
            }),
         },
      );
      const text = await res.text();
      if (!res.ok) throw new Error(`${method} ${route}: ${res.status} ${text}`);
      return JSON.parse(text) as T;
   };
   const put = (of: Entries, builtAt: string, version = "1.0.0") => {
      fs.writeFileSync(
         manifest,
         JSON.stringify({ builtAt, strict: false, entries: of }),
      );
      return call("PUT", `/packages/pkg/versions/${version}/manifest`, {
         manifestLocation: manifest,
      });
   };
   /** What both the package's and the server's status say of the version. */
   const status = async () => {
      const own = await call("GET", "/packages/pkg/status?versionId=1.0.0");
      const of = await (await fetch(`${server.baseUrl}/api/v0/status`)).json();
      const { environments, inputFindings } = of as Answer;
      return { own, environments, inputFindings };
   };
   const compiles = async (): Promise<Compiles> =>
      compilesIn(await (await fetch(`${server.baseUrl}/metrics`)).text())!;
   /** Once what the last request left to do is done. */
   const settledCompiles = async (): Promise<Compiles> => {
      let last = await compiles();
      await pollUntil(
         async () => {
            const before = last;
            last = await compiles();
            return JSON.stringify(before) === JSON.stringify(last);
         },
         30_000,
         1_500,
      );
      return last;
   };
   const servedFrom = async (query: string) =>
      (
         await call("POST", "/packages/pkg/models/m.malloy/query", {
            query: `run: ${query}`,
            versionId: "1.0.0",
            compactJson: true,
         })
      ).servedFrom;
   /** The digest is of the bytes, and so is what stands for the whole of what is served. */
   const withoutDigest = (answer: unknown): unknown =>
      JSON.parse(
         JSON.stringify(answer, (key, value) =>
            ["boundManifestDigest", "servedRevision"].includes(key)
               ? undefined
               : value,
         ),
      );

   beforeAll(async () => {
      server = await spawnServer({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: "env",
                  packages: [{ name: "pkg", location: source.dir }],
                  connections: [
                     connection("warehouse", "orders"),
                     connection("depot", "stock"),
                  ],
               },
            ],
         },
      });
      await server.waitUntilServing(200_000);
      const { id } = await call<{ id: string }>(
         "POST",
         "/packages/pkg/materializations",
         { versionId: "1.0.0", forceRefresh: true },
      );
      let run: { status: string; manifest?: { entries: Entries } };
      await pollUntil(async () => {
         run = await call("GET", `/packages/pkg/materializations/${id}`);
         return /FILE_READY|FAILED|CANCELLED/.test(run.status);
      }, 120_000);
      expect(run!.status).toBe("MANIFEST_FILE_READY");
      entries = run!.manifest!.entries;
   }, 400_000);
   afterAll(async () => {
      await server?.stop();
      source.cleanup();
      own.cleanup();
   });

   it("compiles nothing, whatever their order and `builtAt`, for every kind of stored table", async () => {
      // A source, a rollup, a view and a query on each connection.
      const on = Object.values(entries).map((each) => each.connectionName);
      expect(on.toSorted()).toEqual([
         ...Array(4).fill("depot"),
         ...Array(4).fill("warehouse"),
      ]);
      const bound = await put(entries, "2026-12-01T00:00:00Z");
      const before = await settledCompiles();
      const said = withoutDigest(await status());
      const reversed = Object.fromEntries(Object.entries(entries).reverse());
      for (const day of [1, 2, 3, 4, 5]) {
         const again = await put(
            day % 2 ? entries : reversed,
            `2026-12-0${day}T00:00:00Z`,
         );
         expect(withoutDigest(again)).toEqual(withoutDigest(bound));
      }
      expect(await settledCompiles()).toEqual(before);
      expect(withoutDigest(await status())).toEqual(said);
      for (const query of [
         "orders_daily -> { aggregate: t is n.sum() }",
         "orders -> { group_by: status; aggregate: orders_sum }",
         "orders -> by_day",
         "stock_top",
      ]) {
         expect(await servedFrom(query)).toBe("database");
      }
   }, 200_000);
});
