// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A bind reads a database-tier table's columns on the connection the table
 * was built on: the managed connection, never a package's extract-bound view
 * of it, whose statements are held to the model's scope and refuse
 * Publisher's own `DESCRIBE` and collation reads. Before 0.26.0 the read went
 * through the bound view, failed `catalog_query_failed`, and the table
 * answered live.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { recordExtractBoundConnection } from "../connection_type";
import { warehouseColumns } from "./binding_lifecycle";
import type { FreshnessManifest } from "./domain/types";

const workingDirectory = fs.mkdtempSync(
   path.join(os.tmpdir(), "bound-catalog-reads-"),
);
let managed: DuckDBConnection;
/** A package's extract-bound view of `managed`: every statement refused, as its scope refuses Publisher's catalog reads. */
let bound: Connection;
const refusedOnBound: string[] = [];

beforeAll(async () => {
   managed = new DuckDBConnection({
      name: "lake",
      databasePath: ":memory:",
      workingDirectory,
   });
   await managed.runSQL(
      "CREATE TABLE orders_built AS SELECT 1 AS id, 'a' AS label",
   );
   bound = recordExtractBoundConnection(
      {
         name: "lake",
         dialectName: managed.dialectName,
         runSQL: async (sql: string) => {
            refusedOnBound.push(sql);
            throw new Error(
               "A statement on lake names a table outside what it may read",
            );
         },
      } as unknown as Connection,
      managed,
      () => undefined,
   );
});

afterAll(async () => {
   await managed.close();
   fs.rmSync(workingDirectory, { recursive: true, force: true });
});

describe("a bind's read of a bound table on an extract-bound connection", () => {
   it("reads it on the managed connection, and the table binds", async () => {
      const source = warehouseColumns({
         plan: { buildPlan: undefined } as never,
         connection: async () => bound,
      });
      const observed = await source.readDatabase(
         {
            built: { tableName: "orders_built", connectionName: "lake" },
         } as unknown as FreshnessManifest,
         "bind",
      );
      const read = observed.get("built");
      expect(read && "unread" in read ? read : undefined).toBeUndefined();
      expect(
         read && "columns" in read ? read.columns.map((c) => c.name) : [],
      ).toEqual(["id", "label"]);
      expect(refusedOnBound).toEqual([]);
   });
});
