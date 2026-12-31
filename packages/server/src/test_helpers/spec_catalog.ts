// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A migrated, empty catalog for a storage spec, on the backend the run names:
 * the embedded DuckDB (in memory) by default, or a fresh schema on a Postgres
 * server with `PUBLISHER_TEST_CATALOG=postgres` and
 * `PUBLISHER_TEST_POSTGRES_URL`. CI runs the specs that use it once on each
 * (docs/publisher-v1.md, step 3: "every storage test ... against both
 * backends"). A spec of the embedded file itself (its WAL, its damage, its
 * upgrade from a release's publisher.db) opens a DuckDBConnection instead.
 */

import { Client } from "pg";
import type { CatalogDriver } from "../storage/catalog_driver";
import { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import { initializeSchema } from "../storage/duckdb/schema";
import { PostgresCatalogDriver } from "../storage/postgres/PostgresCatalogDriver";

type SpecBackend = "duckdb" | "postgres";

/** The backend this run's storage specs use. */
export const SPEC_BACKEND: SpecBackend =
   process.env.PUBLISHER_TEST_CATALOG === "postgres" ? "postgres" : "duckdb";

let opened = 0;

/**
 * `url`, whose sessions are as on a server that is not in UTC, half an hour off
 * the hour, unless the driver sets the zone itself: every storage spec then
 * reads a time that is written in the session's zone as another one (#2847).
 */
export function notInUtc(url: string): string {
   const away = new URL(url);
   const options = away.searchParams.get("options");
   away.searchParams.set(
      "options",
      [options, "-c TimeZone=America/St_Johns"].filter(Boolean).join(" "),
   );
   return away.href;
}

async function onServer(url: string, statement: string): Promise<void> {
   const client = new Client({ connectionString: url });
   await client.connect();
   try {
      await client.query(statement);
   } finally {
      await client.end();
   }
}

/**
 * An empty catalog on this run's backend, unmigrated, and the function that
 * closes it and drops what it made.
 */
export async function openSpecDriver(): Promise<{
   db: CatalogDriver;
   close: () => Promise<void>;
}> {
   if (SPEC_BACKEND === "duckdb") {
      const db = new DuckDBConnection(":memory:");
      await db.initialize();
      return { db, close: () => db.close() };
   }
   const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
   if (!url) {
      throw new Error(
         "PUBLISHER_TEST_CATALOG=postgres needs PUBLISHER_TEST_POSTGRES_URL",
      );
   }
   const schema = `spec_${process.pid}_${Date.now()}_${opened++}`;
   await onServer(url, `CREATE SCHEMA "${schema}"`);
   const db = new PostgresCatalogDriver(notInUtc(url), {
      maxConnections: 1,
      searchPath: schema,
   });
   return {
      db,
      close: async () => {
         await db.close();
         await onServer(url, `DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
      },
   };
}

/** {@link openSpecDriver}, migrated to this release's schema. */
export async function openSpecCatalog(): Promise<{
   db: CatalogDriver;
   close: () => Promise<void>;
}> {
   const opened = await openSpecDriver();
   try {
      await initializeSchema(opened.db);
   } catch (error) {
      await opened.close();
      throw error;
   }
   return opened;
}
