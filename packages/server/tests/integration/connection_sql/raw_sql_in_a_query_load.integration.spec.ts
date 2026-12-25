// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * Raw SQL that is not one expression, in a query or in a given's default, on
 * an ordinary DuckDB connection: the package does not load, at boot or at
 * publish, its query cannot be run, and the connection's tables stay as they
 * were.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   spawnServer,
   type SpawnedServer,
   writeSourcePackage,
} from "../../harness/spawn_server";

const ENV = "e";
const FLAGS = "##! experimental { sql_functions givens }\n";
const SOURCE = "source: s is own.table('kept')\n";

const REFUSED: Record<string, string> = {
   in_query: `${FLAGS}${SOURCE}query: q is s -> { group_by: g is sql_number("1 as g) INSERT INTO other WITH s2 AS (SELECT 1") } -> { select: g }`,
   in_given: `${FLAGS}given: G::number is sql_number("1) as g) INSERT INTO other WITH s2 AS (SELECT (1")
${SOURCE}query: q is s -> { group_by: g is $G } -> { select: g }`,
   in_two_texts: `${FLAGS}${SOURCE}query: q is s -> { group_by: g is concat(sql_string("""'7' -- """), sql_string("""'
) as g) INSERT INTO other WITH s2 AS (SELECT 1 -- '""")) } -> { select: g }`,
};
const NAMES = Object.keys(REFUSED);

describe("raw SQL that is not one expression", () => {
   let server: SpawnedServer;
   const dirs: { cleanup: () => void }[] = [];
   const source = (name: string, model: string) => {
      const pkg = writeSourcePackage(name, { "m.malloy": model });
      dirs.push(pkg);
      return { name, location: pkg.dir };
   };
   const packages = () =>
      `${server.baseUrl}/api/v0/environments/${ENV}/packages`;
   const post = (url: string, body: unknown) =>
      fetch(url, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify(body),
      });
   const run = (name: string, query: string) =>
      post(`${packages()}/${name}/models/m.malloy/query`, {
         query,
         compactJson: true,
      });
   const rowsOfOther = async () => {
      const res = await run("reader", "run: o -> { aggregate: n is count() }");
      expect(res.status).toBe(200);
      return JSON.parse(((await res.json()) as { result: string }).result);
   };

   beforeAll(async () => {
      server = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: [
                     source("reader", "source: o is own.table('other')"),
                     ...NAMES.map((name) => source(name, REFUSED[name])),
                  ],
                  connections: [
                     {
                        name: "own",
                        type: "duckdb",
                        duckdbConnection: {
                           setupSQL:
                              "CREATE TABLE IF NOT EXISTS kept AS SELECT 1 AS n; " +
                              "CREATE TABLE IF NOT EXISTS other (v INTEGER);",
                        },
                     },
                  ],
               },
            ],
         },
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      });
      await server.waitUntilServing();
   }, 180_000);

   afterAll(async () => {
      await server?.stop();
      for (const d of dirs) d.cleanup();
   });

   it("does not load at boot, and its query cannot run", async () => {
      expect(await rowsOfOther()).toEqual([{ n: 0 }]);
      for (const name of NAMES) {
         const res = await run(name, "run: q");
         expect([name, res.ok]).toEqual([name, false]);
      }
      expect(await rowsOfOther()).toEqual([{ n: 0 }]);
      const status = (await (
         await fetch(`${server.baseUrl}/api/v0/status`)
      ).json()) as { loadErrors?: { package?: string; message?: string }[] };
      expect(status.loadErrors?.map((e) => e.package).sort()).toEqual(
         [...NAMES].sort(),
      );
      for (const { message } of status.loadErrors ?? []) {
         expect(message).toContain("must read as one SELECT");
      }
   });

   it("is refused at publish", async () => {
      for (const name of NAMES) {
         const res = await post(packages(), source(`${name}_2`, REFUSED[name]));
         expect([name, res.status]).toEqual([name, 400]);
         expect(await res.text()).toContain("must read as one SELECT");
         expect((await run(`${name}_2`, "run: q")).ok).toBe(false);
      }
      expect(await rowsOfOther()).toEqual([{ n: 0 }]);
   });
});
