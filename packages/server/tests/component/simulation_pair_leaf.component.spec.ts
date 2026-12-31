// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Simulated materialization never predicts a downstream of a pair table (an
 * inlined join_many) served when a run would refuse it: a build over a pair
 * table reads it with its join put back, which relies on the leaf key check
 * the pair table's build records (pair_leaf_gate.ts). The simulation predicts
 * that check from the warehouse; a NULL or repeated leaf key takes the
 * downstream's predicted table out, so its query is answered live, as after a
 * real run that refused it. A unique leaf key keeps it.
 *
 * The drop cascades, in run order, as a run's refusal does: a table built over
 * one the simulation took out is refused as a missing upstream
 * (`upstream_not_built`), so a chain pair -> pe -> pe2 loses pe and pe2 alike.
 *
 * On DuckDB (the package's own sandbox) for a database view over a database
 * pair table, and a chain of `#(materialize)` extensions over it; on a
 * Postgres warehouse (when `PUBLISHER_TEST_POSTGRES_URL` names a server) for
 * a view over a pair table. There, a `#(materialize)` query source over the
 * stored pair table builds over it, so a repeated leaf key takes it out, and
 * the one built over it with it; one that only declares a join to it for its
 * readers, which its build never reads, stays.
 */

import { PostgresConnection } from "@malloydata/db-postgres";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { Package } from "../../src/service/package/package";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { heldModel } from "../../src/test_helpers/spec_environment";

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

/** The items' rows: with `duplicate`, item 102 is held by two orders. */
const itemRows = (duplicate: boolean) =>
   `(100, 1, 3.0), (101, 1, 4.5), (102, 2, 6.0), (${duplicate ? 102 : 103}, 3, 1.5)`;
const ORDER_ROWS = "(1, 'x'), (2, 'x'), (3, 'y'), (4, 'z')";

/**
 * A model over `table(name, rows, columns)`: the pair table, a persisted view
 * over it, and its `#(materialize)` extensions or, with `results`, the
 * `#(materialize)` sources over it.
 */
const model = (
   table: (name: string, rows: string, columns: string) => string,
   duplicate: boolean,
   results: boolean,
) => `##! experimental.persistence
source: items is ${table("sp_items", itemRows(duplicate), "item_id, order_id, price")} extend {
  primary_key: item_id
}

#(materialize) inline=["items"]
source: orders is ${table("sp_orders", ORDER_ROWS, "id, cust")} extend {
  primary_key: id
  join_many: items is items on items.order_id = id
}

source: s is orders extend {
  #(materialize)
  view: by_id is { group_by: id; aggregate: n is count(), price_sum is items.price.sum() }
}
${
   results
      ? `
#(materialize)
source: p is orders -> {
  group_by: id
  aggregate: n is count(), price_avg is items.price.avg()
}

#(materialize)
source: p2 is p -> {
  group_by: many is n > 1
  aggregate: orders_n is count()
}

#(materialize)
source: pj is ${table("sp_orders", ORDER_ROWS, "id, cust")} -> {
  group_by: id, cust
} extend {
  join_one: pp is p on pp.id = id
}
`
      : `
#(materialize)
source: pe is orders extend {
  dimension: cust_up is upper(cust)
}

#(materialize)
source: pe2 is pe extend {
  dimension: cust_low is lower(cust_up)
}
`
}`;

/** What the simulation noted of `sourceName`, by step. */
const notedSteps = (p: Package, sourceName: string) =>
   (p.materialization().simulatedBuild()?.notes ?? [])
      .filter((n) => n.sourceName === sourceName)
      .map((n) => n.step);

const simulated = (p: Package) =>
   [...(p.materialization().simulatedBuild()?.tables.values() ?? [])]
      .map((t) => t.sourceName)
      .sort();

const ask = async (p: Package, query: string) =>
   (await heldModel(p, "model.malloy"))!.runQuery(
      unrecordedAudit(),
      { query },
      QueryPrivileges.of({}),
   );

const VIEW_QUERY =
   "run: s -> by_id -> { select: id, n, price_sum; order_by: id }";

/** Open a watched package in a fresh environment, simulation on. */
async function open(
   files: Record<string, string>,
   connections: unknown[],
): Promise<{ env: Environment; close: () => Promise<void> }> {
   const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "simulation-pair-"));
   const envPath = path.join(rootDir, "env");
   fs.mkdirSync(envPath);
   const sourceDir = path.join(rootDir, "src", "pkg");
   writePackageFiles(sourceDir, files);
   // Mounted in place, as watch mode mounts a package.
   fs.symlinkSync(sourceDir, path.join(envPath, "pkg"), "dir");
   const { restore } = installSettings({
      env: { PUBLISHER_MATERIALIZE_SIMULATE: "true" },
   });
   const env = await Environment.create("e", envPath, connections as never);
   return {
      env,
      close: async () => {
         await env.closeAllConnections().catch(() => undefined);
         restore();
         fs.rmSync(rootDir, { recursive: true, force: true });
      },
   };
}

const duckdbTable = (_name: string, rows: string, columns: string) =>
   `duckdb.sql("""SELECT * FROM (VALUES ${rows}) AS t(${columns})""")`;

for (const duplicate of [true, false]) {
   describe(`simulating a database view over a database pair table whose leaf key is ${duplicate ? "repeated" : "unique"} (DuckDB)`, () => {
      let env: Environment;
      let close: () => Promise<void>;
      beforeAll(async () => {
         ({ env, close } = await open(
            { "model.malloy": model(duckdbTable, duplicate, false) },
            [],
         ));
      });
      afterAll(() => close());

      it(
         duplicate
            ? "predicts the pair table and leaves the view out, so its query is answered live"
            : "predicts the pair table and the view over it",
         async () => {
            const p = await env.getPackage(parsePackageName("pkg"), false);
            expect(p.materialization().materializationSummary()?.mode).toBe(
               "simulated",
            );
            const names = simulated(p);
            expect(names.some((n) => n.startsWith("orders"))).toBe(true);
            expect(names.includes("s__by_id__view")).toBe(!duplicate);
            if (duplicate) {
               const result = await ask(p, VIEW_QUERY);
               expect(result.path?.servedBy.kind).toBe("live");
            }
         },
      );

      it(
         duplicate
            ? "leaves the extension over the pair table out, and the extension over that one with it, so their queries are answered live"
            : "predicts the extension over the pair table and the extension over that one",
         async () => {
            const p = await env.getPackage(parsePackageName("pkg"), false);
            const names = simulated(p);
            expect(names.includes("pe")).toBe(!duplicate);
            expect(names.includes("pe2")).toBe(!duplicate);
            expect(notedSteps(p, "pe")).toEqual(duplicate ? ["pair_leaf"] : []);
            expect(notedSteps(p, "pe2")).toEqual(
               duplicate ? ["upstream_not_built"] : [],
            );
            const kinds: string[] = [];
            for (const query of [
               "run: pe -> { group_by: cust_up; aggregate: n is count(); order_by: cust_up }",
               "run: pe2 -> { group_by: cust_low; aggregate: n is count(); order_by: cust_low }",
            ]) {
               const result = await ask(p, query);
               kinds.push(String(result.path?.servedBy.kind));
            }
            if (duplicate) expect(kinds).toEqual(["live", "live"]);
            else expect(kinds).not.toContain("live");
         },
      );
   });
}

for (const duplicate of POSTGRES_URL ? [true, false] : []) {
   describe(`simulating results over a pair table whose leaf key is ${duplicate ? "repeated" : "unique"} (Postgres)`, () => {
      let env: Environment;
      let close: () => Promise<void>;
      const token = `${process.pid}_${Date.now()}_${duplicate ? "d" : "u"}`;
      const warehouseDb = `simpair_wh_${token}`;
      const parsed = new URL(POSTGRES_URL ?? "postgres://x@localhost/x");
      const pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      const admin = () =>
         new PostgresConnection({
            name: "admin",
            connectionString: POSTGRES_URL,
         });

      beforeAll(async () => {
         const a = admin();
         await a.runSQL(`CREATE DATABASE ${warehouseDb}`);
         await a.close();
         const seed = new PostgresConnection({
            name: "seed",
            connectionString: `${parsed.protocol}//${parsed.username}:${parsed.password}@${parsed.host}/${warehouseDb}`,
         });
         await seed.runSQL(
            `CREATE TABLE public.sp_items AS SELECT * FROM (VALUES ${itemRows(duplicate)}) AS t(item_id, order_id, price)`,
         );
         await seed.runSQL(
            `CREATE TABLE public.sp_orders AS SELECT * FROM (VALUES ${ORDER_ROWS}) AS t(id, cust)`,
         );
         await seed.close();
         const table = (name: string) => `warehouse.table('public.${name}')`;
         ({ env, close } = await open(
            { "model.malloy": model(table, duplicate, true) },
            [
               {
                  name: "warehouse",
                  type: "postgres",
                  postgresConnection: { ...pg, databaseName: warehouseDb },
               },
            ],
         ));
      });
      afterAll(async () => {
         await close?.();
         const a = admin();
         await a
            .runSQL(`DROP DATABASE IF EXISTS ${warehouseDb} WITH (FORCE)`)
            .catch(() => undefined);
         await a.close();
      });

      it(
         duplicate
            ? "predicts the pair table and leaves out the view and the #(materialize) sources built over it, so their queries are answered live"
            : "predicts the pair table, the view over it, and the #(materialize) sources",
         async () => {
            const p = await env.getPackage(parsePackageName("pkg"), false);
            const names = simulated(p);
            expect(names.some((n) => n.startsWith("orders"))).toBe(true);
            expect(names.includes("s__by_id__view")).toBe(!duplicate);
            // p builds over the pair table (its stored parent), so a
            // repeated leaf key takes it out, and p2, built over p, with it.
            // pj only declares a join to p for its readers: its build never
            // reads p, so it stays.
            const expected: Record<string, [boolean, string[]]> = {
               p: duplicate ? [false, ["pair_leaf"]] : [true, []],
               p2: duplicate ? [false, ["upstream_not_built"]] : [true, []],
               pj: [true, []],
            };
            for (const [name, [kept, steps]] of Object.entries(expected)) {
               expect([
                  name,
                  names.includes(name),
                  notedSteps(p, name) as string[],
               ]).toEqual([name, kept, steps]);
            }
            if (duplicate) {
               const result = await ask(p, VIEW_QUERY);
               expect(result.path?.servedBy.kind).toBe("live");
            }
         },
      );
   });
}
