// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import type { components } from "../api";
import { logger } from "../logger";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { createSchemas } from "./materialization/run/storage_admin";
import { createSyncSchemas, landingSchemas } from "./sync_schemas";

type ApiConnection = components["schemas"]["Connection"];

const catalog = {
   catalog: {
      postgresConnection: { host: "pg.internal", databaseName: "lake" },
      metadataSchema: "shared",
   },
   storage: { bucketUrl: "gs://bucket/lake" },
};

const managed = (name: string, readableSchemas: string[], over = catalog) =>
   ({
      name,
      type: "ducklake",
      managed: true,
      ducklakeConnection: { ...over, readableSchemas },
   }) as ApiConnection;

const destination = (name: string, over = catalog) =>
   ({
      name,
      type: "ducklake",
      ducklakeConnection: { ...over, destinationSchema: "materialized" },
   }) as ApiConnection;

const elsewhere = {
   ...catalog,
   catalog: { ...catalog.catalog, metadataSchema: "other" },
};

describe("the catalogs a sync's schema belongs in", () => {
   it("is each destination that writes the catalog of a managed connection listing the sync", () => {
      const landing = landingSchemas(
         [managed("lake", ["shop", "stripe"])],
         [destination("dest")],
         ["shop", "stripe", "unlisted"],
      );
      expect(landing.map((l) => [l.destination.name, l.schemas])).toEqual([
         ["dest", ["shop", "stripe"]],
      ]);
   });

   it("names a schema once however many connections list it, and each destination of the catalog", () => {
      const landing = landingSchemas(
         [managed("a", ["shop"]), managed("b", ["shop", "crm"])],
         [destination("w1"), destination("w2")],
         ["shop", "crm"],
      );
      expect(landing.map((l) => [l.destination.name, l.schemas])).toEqual([
         ["w1", ["crm", "shop"]],
         ["w2", ["crm", "shop"]],
      ]);
   });

   it("is nothing when no destination writes the catalog, the connection is not managed, or it lists no sync", () => {
      expect(
         landingSchemas(
            [managed("lake", ["shop"], elsewhere)],
            [destination("dest")],
            ["shop"],
         ),
      ).toEqual([]);
      expect(
         landingSchemas(
            [{ ...managed("lake", ["shop"]), managed: false } as ApiConnection],
            [destination("dest")],
            ["shop"],
         ),
      ).toEqual([]);
      expect(
         landingSchemas(
            [managed("lake", ["other"])],
            [destination("dest")],
            ["shop"],
         ),
      ).toEqual([]);
      expect(landingSchemas([managed("lake", ["shop"])], [], ["shop"])).toEqual(
         [],
      );
   });

   it("leaves `main` to the catalog, which every managed connection reads", () => {
      expect(
         landingSchemas([managed("lake", [])], [destination("dest")], ["main"]),
      ).toEqual([]);
   });
});

describe("creating a sync's schemas", () => {
   const conflict =
      "Transaction conflict - attempting to create schema with name shop - but another transaction has created a schema with this name already";

   /** A session over a catalog already holding `existing`; the DDL it is sent is in `ran`. */
   function session(
      fail?: (sql: string) => Error | undefined,
      existing: string[] = [],
   ) {
      const ran: string[] = [];
      return {
         ran,
         runSQL: async (sql: string) => {
            if (sql.startsWith("SELECT")) {
               return {
                  rows: existing
                     .filter((name) => sql.includes(`schema_name = '${name}'`))
                     .map(() => ({ "1": 1 })),
               };
            }
            ran.push(sql);
            const error = fail?.(sql);
            if (error) throw error;
            return { rows: [] };
         },
      } as never as { ran: string[] } & DuckDBConnection;
   }

   it("creates each schema if absent, qualified by the catalog, and says which were absent", async () => {
      const s = session(undefined, ["shop"]);
      expect(await createSchemas(s, "dest", ["crm", "shop"])).toEqual(["crm"]);
      expect(s.ran).toEqual([
         'CREATE SCHEMA IF NOT EXISTS "dest"."crm"',
         'CREATE SCHEMA IF NOT EXISTS "dest"."shop"',
      ]);
   });

   it("counts a create another replica won as made, and goes on to the rest", async () => {
      for (const message of [
         conflict,
         'Catalog Error: Schema with name "shop" already exists!',
      ]) {
         const s = session((sql) =>
            sql.includes('"shop"') ? new Error(message) : undefined,
         );
         expect(await createSchemas(s, "dest", ["shop", "stripe"])).toEqual([
            "shop",
            "stripe",
         ]);
         expect(s.ran).toHaveLength(2);
      }
   });

   it("refuses any other failure, and creates nothing after it", async () => {
      const s = session((sql) =>
         sql.includes('"shop"')
            ? new Error("IO Error: permission denied for schema ducklake")
            : undefined,
      );
      await expect(
         createSchemas(s, "dest", ["shop", "stripe"]),
      ).rejects.toThrow("permission denied");
      expect(s.ran).toHaveLength(1);
   });

   it("logs a destination it cannot reach and leaves its entry out, so a later call tries again", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(
         (() => logger) as never,
      );
      try {
         const made = await createSyncSchemas(
            [
               {
                  // A destination that is not a DuckLake one is refused before anything attaches.
                  destination: {
                     name: "dest",
                     type: "bigquery",
                  } as ApiConnection,
                  schemas: ["shop"],
               },
            ],
            { name: "env", path: "/nonexistent" },
         );
         expect(made).toEqual([]);
         expect(warn).toHaveBeenCalledTimes(1);
         expect(String(warn.mock.calls[0][0])).toContain(
            "sync's schema could not be created",
         );
      } finally {
         warn.mockRestore();
      }
   });
});
