// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A managed DuckLake connection that leaves `metadataSchema` unset keeps its
 * catalog in its role's default schema. An environment's load reads that
 * default (one catalog read, in the session broker's metadata lane) and
 * applies the overlap refusals to it, so a destination on that schema that
 * builds into main fails the load as one naming the schema does (0.26.0).
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres the test may create
 * a role and a schema in.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { Client } from "pg";
import type { components } from "../api";
import { readCatalogDefaultSchema } from "./catalog_default_schema";
import { Environment } from "./environment";

type ApiConnection = components["schemas"]["Connection"];

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!PG_URL)(
   "an implicit metadataSchema at environment load (0.26.0)",
   () => {
      const role = `implicit_${process.pid}`;
      const schema = `lake_${process.pid}`;
      const root = mkdtempSync(join(tmpdir(), "implicit-metadata-"));
      let admin: Client;
      let target: { host: string; port: number; databaseName: string };

      beforeAll(async () => {
         const u = new URL(PG_URL!);
         target = {
            host: u.hostname,
            port: Number(u.port || 5432),
            databaseName: u.pathname.slice(1),
         };
         admin = new Client({ connectionString: PG_URL });
         await admin.connect();
         await admin.query(`CREATE ROLE "${role}" LOGIN PASSWORD 'pw'`);
         await admin.query(`CREATE SCHEMA "${schema}" AUTHORIZATION "${role}"`);
         // The role's default schema: where DuckLake keeps an unnamed metadata schema.
         await admin.query(
            `ALTER ROLE "${role}" SET search_path = "${schema}"`,
         );
      });

      afterAll(async () => {
         await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
         await admin.query(`DROP ROLE IF EXISTS "${role}"`);
         await admin.end();
         rmSync(root, { recursive: true, force: true });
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
      ): ApiConnection => {
         const u = new URL(PG_URL!);
         return {
            name: "dest",
            type: "ducklake",
            ducklakeConnection: {
               catalog: {
                  postgresConnection: {
                     ...target,
                     userName: decodeURIComponent(u.username),
                     password: decodeURIComponent(u.password),
                     sslmode: "disable",
                  },
                  metadataSchema,
               },
               storage: { bucketUrl: "gs://implicit-metadata/dest" },
               ...(destinationSchema ? { destinationSchema } : {}),
            },
         } as ApiConnection;
      };
      const load = (destinations: ApiConnection[]) =>
         Environment.create("implicit", root, [managed()], destinations);

      it("reads the role's default schema", async () => {
         expect(await readCatalogDefaultSchema(managed())).toBe(schema);
      });

      it("fails the load when the role's default is the destination's metadata schema and it builds into main", async () => {
         await expect(load([destination(schema)])).rejects.toThrow(
            /Storage destination "dest" builds into main, the schema managed connection "models" reads/,
         );
      });

      it("loads when the default is another schema, or the destination builds into a schema of its own", async () => {
         const other = await load([destination("public")]);
         expect(other.listStorageDestinations().map((d) => d.name)).toEqual([
            "dest",
         ]);
         const own = await load([destination(schema, "materialized")]);
         expect(own.listStorageDestinations().map((d) => d.name)).toEqual([
            "dest",
         ]);
      });
   },
);
