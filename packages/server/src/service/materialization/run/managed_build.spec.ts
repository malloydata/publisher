// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A database-tier build of a source on a managed DuckLake connection: it runs
 * on a session that holds the connection's own catalog read-write, lands in
 * the catalog's `main` (where the managed connection reads it), and is
 * refused before anything is written when its table or its reads leave what
 * the connection reads. The catalog is a DuckDB-file DuckLake every attach is
 * redirected to (test_helpers/extract_lake.ts).
 */

import { Manifest } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { fakeSource } from "../../../test_helpers/materialization_test_fixtures";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import type { BuildInstruction } from "../domain/types";
import { buildSource } from "./source_build";

describe.skipIf(process.platform === "win32")(
   "a build on a managed DuckLake connection",
   () => {
      let lake: FileLake;

      beforeAll(async () => {
         lake = await fileLake("lake");
         await lake.query(
            "CREATE TABLE lake.main.orders AS SELECT * FROM (VALUES (1, 'a', 10), (2, 'a', 5), (3, 'b', 7)) t(id, k, amount)",
            "CREATE VIEW lake.main.orders_v AS SELECT * FROM lake.main.orders",
            "CREATE SCHEMA lake.private",
         );
      }, 60_000);

      afterAll(() => lake?.restore());

      function build(sql: string, physicalTableName: string) {
         const instruction: BuildInstruction = {
            sourceEntityId: "abcdef1234567890",
            materializedTableId: "mt-1",
            physicalTableName,
            realization: "COPY",
         };
         return buildSource({
            persistSource: fakeSource({
               name: "orders_by_k",
               sourceEntityId: "abcdef1234567890",
               sql,
               connectionName: "lake",
               dialectName: "duckdb",
            }) as never,
            instruction,
            // The serve connection: never written through.
            connection: {
               name: "lake",
               dialectName: "duckdb",
               runSQL: () => {
                  throw new Error(
                     "the build wrote through the serve connection",
                  );
               },
            } as never,
            manifest: new Manifest(),
            environment: {
               getApiConnection: () => ({
                  ...lake.destination,
                  managed: true,
               }),
               getStorageDestination: () => {
                  throw new Error("no destination");
               },
               getEnvironmentName: () => "env",
               getEnvironmentPath: () => lake.environmentPath,
               managedStorageScope: async () => [lake.environmentPath],
            },
            builtEntries: {},
         });
      }

      it("writes the table into the catalog's main, read back as built", async () => {
         const entry = await build(
            "SELECT k, sum(amount) AS total FROM orders GROUP BY k",
            "orders_by_k",
         );
         expect(entry.physicalTableName).toBe("orders_by_k");
         expect(entry.connectionName).toBe("lake");
         expect(entry.storageDestinationName).toBeUndefined();
         const rows = await lake.query(
            "SELECT k, total FROM lake.main.orders_by_k ORDER BY k",
         );
         expect(rows.map((r) => [r.k, Number(r.total)])).toEqual([
            ["a", 15],
            ["b", 7],
         ]);
      }, 60_000);

      it("refuses a table in a schema the connection does not read, writing nothing", async () => {
         await expect(
            build("SELECT * FROM orders", "private.orders_copy"),
         ).rejects.toThrow(
            /outside the schemas managed connection 'lake' reads/,
         );
         const rows = await lake.query(
            "SELECT count(*) AS n FROM information_schema.tables WHERE table_catalog = 'lake' AND table_name = 'orders_copy'",
         );
         expect(Number(rows[0].n)).toBe(0);
      }, 60_000);

      it("refuses a build that reads a view of the catalog", async () => {
         await expect(
            build("SELECT * FROM orders_v", "orders_from_view"),
         ).rejects.toThrow(/reads a view/);
      }, 60_000);
   },
);
