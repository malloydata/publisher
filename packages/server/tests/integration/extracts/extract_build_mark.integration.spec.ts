// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The id a build writes in its commit, over DuckLake catalogs kept in
 * Postgres: a copy of the catalog's database, and another database with the
 * same names. The cases are extract_build_mark.spec.ts's; here the server's
 * own attach opens each catalog. And the drop of an extract's head table
 * (orphan_head_cases.ts) there, where a build can commit during the drop.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres server the test may
 * create and drop databases on.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import { describe, setDefaultTimeout } from "bun:test";
import type { components } from "../../../src/api";
import { attachDuckLakeReadWrite } from "../../../src/service/connections/connection";
import { buildMarkCases } from "../../../src/test_helpers/extract_build_mark_cases";
import { orphanHeadCases } from "../../../src/test_helpers/orphan_head_cases";
import {
   FIRST_CATALOG,
   type MovableLake,
} from "../../../src/test_helpers/extract_lake";
import { tempDir } from "../../harness/spawn_server";

setDefaultTimeout(180_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;

async function postgresLake(): Promise<MovableLake> {
   const token = Math.random().toString(36).slice(2, 8);
   const databaseOf = (catalog: string) =>
      `build_mark_${catalog.replaceAll("-", "_")}_${token}`;
   const server = new URL(url!);
   const admin = new PostgresConnection({
      name: "admin",
      connectionString: url!,
   });
   const made = new Set<string>();
   const make = async (database: string, from = "") => {
      await admin.runSQL(`CREATE DATABASE ${database}${from}`);
      made.add(database);
   };
   const data = tempDir("build-mark-data-");
   const root = tempDir("build-mark-env-");
   let served = "";
   const ducklakeConnection = () => ({
      catalog: {
         postgresConnection: {
            host: server.hostname,
            port: Number(server.port || 5432),
            userName: decodeURIComponent(server.username),
            password: decodeURIComponent(server.password),
            databaseName: served,
         },
      },
      storage: { bucketUrl: `${data.dir}/` },
   });
   const lake: MovableLake = {
      get destination() {
         return {
            name: "lake",
            type: "ducklake",
            ducklakeConnection: ducklakeConnection(),
         } as components["schemas"]["Connection"];
      },
      environmentPath: root.dir,
      query: async (...statements) => {
         const session = new DuckDBConnection("build_mark_query", ":memory:");
         try {
            await attachDuckLakeReadWrite(
               session,
               "lake",
               ducklakeConnection(),
            );
            let rows: Record<string, unknown>[] = [];
            for (const sql of statements) {
               rows = (await session.runSQL(sql, { rowLimit: 1_000_000 }))
                  .rows as Record<string, unknown>[];
            }
            return rows;
         } finally {
            await session.runSQL('DETACH "lake"').catch(() => undefined);
            await session.close();
         }
      },
      copyCatalog: (to) => make(databaseOf(to), ` TEMPLATE ${served}`),
      serveCatalog: async (catalog) => {
         served = databaseOf(catalog);
         if (made.has(served)) return;
         await make(served);
         // A build opens a catalog and makes none.
         await lake.query("SELECT 1");
      },
      restore: async () => {
         for (const database of made) {
            await admin.runSQL(
               `DROP DATABASE IF EXISTS ${database} WITH (FORCE)`,
            );
         }
         await admin.close();
         data.cleanup();
         root.cleanup();
      },
   };
   await lake.serveCatalog(FIRST_CATALOG);
   return lake;
}

describe.skipIf(!url)(
   "the id a build writes in its commit, on Postgres",
   () => {
      buildMarkCases(postgresLake);
   },
);

describe.skipIf(!url)(
   "the drop of an extract's head table, on Postgres",
   () => {
      orphanHeadCases(postgresLake, true);
   },
);
