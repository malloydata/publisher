// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Against a real Postgres: a federated source whose connection shares its name
// with the DuckLake destination attached in the same session leaves that
// destination attached, whichever mode it was attached in, and reads its own
// warehouse through its handle.
//
// A source attached under its connection's name contended with the
// destination for one name in the session; the private alias removes the
// contention in every attach mode.
//
// Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a server the test may create and
// drop databases on.
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { Client } from "pg";
import type { components } from "../../../api";
import {
   attachDuckLakeReadOnly,
   attachDuckLakeReadWrite,
} from "../../connections/connection";
import { federateSourceForPassthrough } from "../../connections/types";
import { runInternalSQL } from "../../duckdb/duckdb_lockdown";
import {
   createIsolatedBuildSession,
   wrapPassthrough,
} from "./materialization_build_session";

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const SHARED = "lake";

function rowsOf(result: unknown): Record<string, unknown>[] {
   if (Array.isArray(result)) return result as Record<string, unknown>[];
   const rows = (result as { rows?: unknown }).rows;
   return Array.isArray(rows) ? (rows as Record<string, unknown>[]) : [];
}

describe.skipIf(!PG_URL)(
   "a federated source named like the session's destination",
   () => {
      const token = Math.random().toString(36).slice(2, 8);
      const warehouse = `fedalias_src_${token}`;
      const catalog = `fedalias_cat_${token}`;
      let admin: Client;
      let dataDir: string;
      let destination: components["schemas"]["DucklakeConnection"];
      let source: components["schemas"]["PostgresConnection"];

      beforeAll(async () => {
         admin = new Client({ connectionString: PG_URL });
         await admin.connect();
         await admin.query(`CREATE DATABASE ${warehouse}`);
         await admin.query(`CREATE DATABASE ${catalog}`);
         const at = (db: string) => {
            const url = new URL(PG_URL!);
            url.pathname = `/${db}`;
            return url.toString();
         };
         const seed = new Client({ connectionString: at(warehouse) });
         await seed.connect();
         await seed.query(
            "CREATE TABLE public.orders AS SELECT 'warehouse' AS who",
         );
         await seed.end();
         dataDir = mkdtempSync(join(tmpdir(), "fedalias-"));
         destination = {
            storage: { bucketUrl: dataDir },
            catalog: { postgresConnection: { connectionString: at(catalog) } },
         } as components["schemas"]["DucklakeConnection"];
         source = { connectionString: at(warehouse) };
         const { session, dispose } =
            createIsolatedBuildSession("fedalias_seed");
         try {
            await attachDuckLakeReadWrite(session, SHARED, destination);
            await session.runSQL(
               `CREATE TABLE ${SHARED}.main.marker AS SELECT 'lake' AS who`,
            );
         } finally {
            await dispose();
         }
      });

      afterAll(async () => {
         for (const db of [warehouse, catalog]) {
            await admin
               ?.query(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
               .catch(() => undefined);
         }
         await admin?.end().catch(() => undefined);
         if (dataDir) rmSync(dataDir, { recursive: true, force: true });
      });

      for (const mode of ["read-only", "read-write"] as const) {
         it(`keeps a ${mode} destination attached and reads the source through its handle`, async () => {
            const { session, dispose } = createIsolatedBuildSession(
               `fedalias_${mode}`,
            );
            // What the federation holds outside the session (its session
            // reservation), released as a build's session releases it.
            let close: (() => Promise<void>) | undefined;
            try {
               await (
                  mode === "read-only"
                     ? attachDuckLakeReadOnly
                     : attachDuckLakeReadWrite
               )(session, SHARED, destination);
               const federated = await federateSourceForPassthrough(
                  session,
                  "postgres",
                  { name: SHARED, postgresConnection: source },
               );
               close = federated.close;
               const attached = rowsOf(
                  await runInternalSQL(
                     session,
                     "SELECT database_name, type FROM duckdb_databases() WHERE NOT internal ORDER BY database_name",
                  ),
               ).map((r) => [r.database_name, r.type]);
               // The destination first, so a replaced one is what fails.
               expect(attached).toContainEqual([SHARED, "ducklake"]);
               expect(federated.handle.toLowerCase()).not.toBe(SHARED);
               expect(attached).toContainEqual([federated.handle, "postgres"]);
               expect(
                  rowsOf(
                     await session.runSQL(
                        `SELECT who FROM ${SHARED}.main.marker`,
                     ),
                  ),
               ).toEqual([{ who: "lake" }]);
               expect(
                  rowsOf(
                     await session.runSQL(
                        wrapPassthrough(
                           "postgres",
                           federated.handle,
                           "SELECT who FROM public.orders",
                        ),
                     ),
                  ),
               ).toEqual([{ who: "warehouse" }]);
            } finally {
               await close?.();
               await dispose();
            }
         });
      }
   },
);
