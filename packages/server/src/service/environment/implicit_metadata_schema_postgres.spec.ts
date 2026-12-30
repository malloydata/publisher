// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckLake connection that leaves `metadataSchema` unset keeps its catalog
 * in `public`, whatever its catalog role's `search_path` names, so the
 * overlap refusals compare it as `public` (0.26.0): a destination naming
 * `public` that builds into main fails the load beside a managed connection
 * with none, and one naming the role's own default schema does not.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres the test may create
 * a role and a schema in.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { Client } from "pg";
import type { components } from "../../api";
import { DEFAULT_METADATA_SCHEMA } from "../connections/types/ducklake_inlining";
import { Environment } from "./environment";

type ApiConnection = components["schemas"]["Connection"];

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!PG_URL)(
   "an unset metadataSchema against a real DuckLake catalog (0.26.0)",
   () => {
      const role = `implicit_${process.pid}`;
      const schema = `lake_${process.pid}`;
      const root = mkdtempSync(join(tmpdir(), "implicit-metadata-"));
      const envPath = join(root, "env");
      let admin: Client;
      let target: { host: string; port: number; databaseName: string };

      beforeAll(async () => {
         mkdirSync(envPath);
         const u = new URL(PG_URL!);
         target = {
            host: u.hostname,
            port: Number(u.port || 5432),
            databaseName: u.pathname.slice(1),
         };
         admin = new Client({ connectionString: PG_URL });
         await admin.connect();
         await admin.query(`CREATE ROLE "${role}" LOGIN PASSWORD 'pw'`);
         await admin.query(`GRANT CREATE, USAGE ON SCHEMA public TO "${role}"`);
         await admin.query(`CREATE SCHEMA "${schema}" AUTHORIZATION "${role}"`);
         // The role's default schema is its own, not public.
         await admin.query(
            `ALTER ROLE "${role}" SET search_path = "${schema}"`,
         );
      });

      afterAll(async () => {
         await admin
            .query(
               "DROP TABLE IF EXISTS " +
                  (
                     await admin.query(
                        "SELECT string_agg(format('%I.%I', schemaname, tablename), ', ') AS t FROM pg_tables WHERE tablename LIKE 'ducklake_%'",
                     )
                  ).rows[0].t,
            )
            .catch(() => undefined);
         await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
         await admin.query(`REVOKE ALL ON SCHEMA public FROM "${role}"`);
         await admin.query(`DROP ROLE IF EXISTS "${role}"`);
         await admin.end();
         rmSync(root, { recursive: true, force: true });
      });

      it("keeps an unnamed catalog's metadata in public, not in the role's default schema", async () => {
         const instance = await DuckDBInstance.create(":memory:");
         const c = await instance.connect();
         try {
            await c.run(
               "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
            );
            mkdirSync(join(root, "data"));
            await c.run(
               `ATTACH 'ducklake:postgres:host=${target.host} port=${target.port} dbname=${target.databaseName} user=${role} password=pw sslmode=disable' AS l (DATA_PATH '${join(root, "data")}/')`,
            );
            await c.run("CREATE TABLE l.t AS SELECT 1 AS x");
         } finally {
            c.closeSync();
            instance.closeSync();
         }
         const found = await admin.query(
            "SELECT table_schema FROM information_schema.tables WHERE table_name = 'ducklake_metadata'",
         );
         expect(found.rows.map((r) => r.table_schema)).toEqual([
            DEFAULT_METADATA_SCHEMA,
         ]);
      });

      /** A managed connection on the catalog database, as `role`, with no metadataSchema. */
      const managed = (): ApiConnection =>
         ({
            name: "models",
            type: "ducklake",
            managed: true,
            ducklakeConnection: {
               catalog: {
                  postgresConnection: {
                     ...target,
                     userName: role,
                     password: "pw",
                     sslmode: "disable",
                  },
               },
               storage: { bucketUrl: "gs://implicit-metadata/models" },
            },
         }) as ApiConnection;
      /** A destination on the same database naming `metadataSchema`. */
      const destination = (
         metadataSchema: string,
         destinationSchema?: string,
      ): ApiConnection =>
         ({
            name: "dest",
            type: "ducklake",
            ducklakeConnection: {
               catalog: {
                  postgresConnection: { ...target, sslmode: "disable" },
                  metadataSchema,
               },
               storage: { bucketUrl: "gs://implicit-metadata/dest" },
               ...(destinationSchema ? { destinationSchema } : {}),
            },
         }) as ApiConnection;
      const load = (destinations: ApiConnection[]) =>
         Environment.create("implicit", envPath, [managed()], destinations);

      it("fails the load for a destination naming public that builds into main", async () => {
         await expect(load([destination("public")])).rejects.toThrow(
            /Storage destination "dest" builds into main, the schema managed connection "models" reads/,
         );
      });

      it("loads a destination naming the role's default schema, or building into a schema of its own", async () => {
         const other = await load([destination(schema)]);
         expect(other.listStorageDestinations().map((d) => d.name)).toEqual([
            "dest",
         ]);
         const own = await load([destination("public", "materialized")]);
         expect(own.listStorageDestinations().map((d) => d.name)).toEqual([
            "dest",
         ]);
      });
   },
);
