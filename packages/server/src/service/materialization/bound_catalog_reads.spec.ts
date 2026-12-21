// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A bind reads a database-tier table's columns on the connection the table
 * was built on: the managed connection, never a package's extract-bound view
 * of it, whose statements are held to the model's scope and refuse
 * Publisher's own `DESCRIBE` and collation reads. Before 0.26.0 the read went
 * through the bound view, failed `catalog_query_failed`, and the table
 * answered live.
 *
 * The served copy then reads the table through that view, on the storage
 * destination's session, which admits only names in full: the bind places
 * each table at the destination's name for it (`servedAt`), from its
 * manifest entry and the view's own scope, and the view's gate is not
 * widened: a bare name, another schema, or another package's extract is
 * still refused.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   type BoundCatalogScope,
   recordExtractBoundConnection,
} from "../connections/connection_type";
import { boundCatalogReads } from "../connections/managed_catalog_scope";
import { warehouseColumns } from "./binding_lifecycle";
import type { FreshnessManifest } from "./domain/types";

const workingDirectory = fs.mkdtempSync(
   path.join(os.tmpdir(), "bound-catalog-reads-"),
);
let managed: DuckDBConnection;
/** A package's extract-bound view of `managed`: every statement refused, as its scope refuses Publisher's catalog reads. */
let bound: Connection;
const refusedOnBound: string[] = [];

/**
 * The service's shape: a destination named apart from the managed
 * connection, which also reads a `materialized` schema its builds write into.
 */
const SCOPE: BoundCatalogScope = {
   catalog: "store",
   schemas: new Set(["main", "materialized"]),
   extractSchema: "extracts",
   extracts: new Set(["mine__g1"]),
};
/** The same view of `managed`, with a storage destination. */
let destined: Connection;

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
   await managed.runSQL("CREATE SCHEMA materialized");
   await managed.runSQL(
      "CREATE TABLE materialized.kept_built AS SELECT 2 AS id",
   );
   destined = recordExtractBoundConnection(
      {
         name: "lake",
         dialectName: managed.dialectName,
         runSQL: async () => {
            throw new Error("never run: the bind reads on the managed one");
         },
      } as unknown as Connection,
      managed,
      () => SCOPE,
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

describe("a bound table a package's extract-bound view serves, with a storage destination", () => {
   const read = (entries: Record<string, string>) =>
      warehouseColumns({
         plan: { buildPlan: undefined } as never,
         connection: async () => destined,
      }).readDatabase(
         Object.fromEntries(
            Object.entries(entries).map(([id, tableName]) => [
               id,
               { tableName, connectionName: "lake" },
            ]),
         ) as unknown as FreshnessManifest,
         "bind",
      );

   it("is served at the destination's name for it, a bare name in main and a qualified one in its schema", async () => {
      const observed = await read({
         bare: "orders_built",
         qualified: "materialized.kept_built",
         // As a build's manifest entry may write it.
         quoted: '"orders_built"',
      });
      expect(
         [...observed].map(([id, o]) => [
            id,
            "columns" in o ? o.columns.map((c) => c.name) : o.unread,
            o.servedAt,
         ]),
      ).toEqual([
         ["bare", ["id", "label"], '"store"."main"."orders_built"'],
         ["qualified", ["id"], '"store"."materialized"."kept_built"'],
         ["quoted", ["id", "label"], '"store"."main"."orders_built"'],
      ]);
      // The view's gate admits each as it is: no gate is widened for it.
      for (const [, o] of observed) {
         expect(
            await boundCatalogReads(`SELECT * FROM ${o.servedAt}`, SCOPE),
         ).not.toHaveProperty("refused");
      }
   });

   it("is unread, and answers live, where the destination has no name for it", async () => {
      const observed = await read({ elsewhere: "private.t" });
      expect(observed.get("elsewhere")).toMatchObject({
         unread: "unparseable",
      });
      expect(observed.get("elsewhere")).not.toHaveProperty("servedAt");
   });

   it("is unread, and answers live, when a quoted part of its name holds a dot", async () => {
      // One table named `main.secret`, beside a `secret` in `main`: placing
      // the one at the other's name would check the contract against a
      // table other than the one served.
      await managed.runSQL('CREATE TABLE "main.secret" AS SELECT 3 AS id');
      await managed.runSQL("CREATE TABLE main.secret AS SELECT 4 AS other");
      const observed = await read({ dotted: '"main.secret"' });
      expect(observed.get("dotted")).toMatchObject({ unread: "unparseable" });
      expect(observed.get("dotted")).not.toHaveProperty("servedAt");
   });

   it("still refuses model SQL a bare name, another schema, or another package's extract", async () => {
      for (const [sql, outOfScope] of [
         // As the managed connection names it: the destination's session
         // would read the bare name in its own default catalog.
         ["SELECT * FROM orders_built", false],
         ["SELECT * FROM materialized.kept_built", false],
         ["SELECT * FROM lake.materialized.kept_built", false],
         // A schema the managed connection does not read.
         ["SELECT * FROM store.private.t", false],
         // Another package's extract, or this one's by another name.
         ["SELECT * FROM store.extracts.theirs__g1", true],
      ] as const) {
         const read = await boundCatalogReads(sql, SCOPE);
         expect([sql, read]).toEqual([
            sql,
            {
               refused: expect.any(String),
               ...(outOfScope ? { outOfScope: true } : {}),
            },
         ]);
      }
   });
});
