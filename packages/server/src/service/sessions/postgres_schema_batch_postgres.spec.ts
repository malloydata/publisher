/**
 * A Postgres connection reads a request's tables one catalog statement per
 * schema, in the `metadata` lane (the @malloydata/db-postgres 0.0.442 patch,
 * until a Malloy release ships it), rather than one statement per table.
 * Fewer catalog statements mean less time queued behind the lane's limit of
 * concurrent catalog reads on a database.
 */
// Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a server the test may create and
// drop a database on.
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { Client } from "pg";
import { EnvironmentPooledPostgresConnection } from "../connection";
import { currentSessionScope } from "./scope";

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!PG_URL)("a Postgres connection's table schema reads", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const warehouse = `schemabatch_${token}`;
   let admin: Client;
   let at: string;

   beforeAll(async () => {
      admin = new Client({ connectionString: PG_URL });
      await admin.connect();
      await admin.query(`CREATE DATABASE ${warehouse}`);
      const url = new URL(PG_URL!);
      url.pathname = `/${warehouse}`;
      at = url.toString();
      const seed = new Client({ connectionString: at });
      await seed.connect();
      await seed.query(`CREATE SCHEMA sales`);
      await seed.query(`CREATE SCHEMA other`);
      await seed.query(`CREATE TABLE sales.orders (id integer, tags text[])`);
      await seed.query(`CREATE TABLE sales.customers (id integer, name text)`);
      await seed.query(`CREATE TABLE sales."Regions" (code text)`);
      await seed.query(`CREATE TABLE other.solo (flag boolean)`);
      await seed.end();
   });

   afterAll(async () => {
      const failures: unknown[] = [];
      await admin
         ?.query(`DROP DATABASE IF EXISTS ${warehouse} WITH (FORCE)`)
         .catch((error: unknown) => failures.push(error));
      await admin?.end().catch((error: unknown) => failures.push(error));
      if (failures.length > 0) {
         throw new AggregateError(
            failures,
            "the test database was not dropped",
         );
      }
   });

   /** The lane of each catalog statement the connection runs, in order. */
   function catalogLanes(
      connection: EnvironmentPooledPostgresConnection,
   ): (string | undefined)[] {
      const lanes: (string | undefined)[] = [];
      const target = connection as unknown as {
         runPostgresQuery: (
            sql: string,
            ...rest: unknown[]
         ) => Promise<unknown>;
      };
      const original = target.runPostgresQuery.bind(connection);
      spyOn(target, "runPostgresQuery").mockImplementation(
         async (sql: string, ...rest: unknown[]) => {
            if (sql.includes("information_schema.columns")) {
               lanes.push(currentSessionScope()?.lane);
            }
            return original(sql, ...rest);
         },
      );
      return lanes;
   }

   it("reads a schema's tables with one catalog statement, in the metadata lane", async () => {
      const connection = new EnvironmentPooledPostgresConnection({
         name: "pg_batch",
         connectionString: at,
      });
      try {
         const lanes = catalogLanes(connection);
         const { schemas, errors } = await connection.fetchSchemaForTables(
            {
               orders: "sales.orders",
               customers: "sales.customers",
               regions: 'sales."Regions"',
            },
            {},
         );
         expect(errors).toEqual({});
         expect(Object.keys(schemas).sort()).toEqual([
            "customers",
            "orders",
            "regions",
         ]);
         expect(schemas.orders.fields.map((field) => field.name)).toEqual([
            "id",
            "tags",
         ]);
         expect(schemas.orders.fields[1].type).toBe("array");
         expect(lanes).toEqual(["metadata"]);
      } finally {
         await connection.close();
      }
   });

   it("answers a table missing from a schema's read as a per-table read does", async () => {
      const connection = new EnvironmentPooledPostgresConnection({
         name: "pg_batch_missing",
         connectionString: at,
      });
      try {
         const { schemas, errors } = await connection.fetchSchemaForTables(
            { orders: "sales.orders", gone: "sales.gone" },
            {},
         );
         expect(schemas.orders).toBeDefined();
         expect(errors.gone).toBe(
            "Error fetching schema for sales.gone: Unable to read schema.",
         );
      } finally {
         await connection.close();
      }
   });

   it("reads a schema with one table in the request with a statement of its own", async () => {
      const connection = new EnvironmentPooledPostgresConnection({
         name: "pg_batch_solo",
         connectionString: at,
      });
      try {
         const lanes = catalogLanes(connection);
         const { errors } = await connection.fetchSchemaForTables(
            {
               orders: "sales.orders",
               customers: "sales.customers",
               solo: "other.solo",
            },
            {},
         );
         expect(errors).toEqual({});
         expect(lanes).toEqual(["metadata", "metadata"]);
      } finally {
         await connection.close();
      }
   });
});
