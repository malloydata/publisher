// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A login that may select from a table and may not read the catalog that types
// it, over a real Postgres. Postgres lists in `information_schema` every table
// a role may read, so the state is made in `pg_attribute`, which Publisher
// asks for the native types: its right, which everybody has, is revoked.
// Malloy's own read goes through `information_schema`, whose views read the
// catalog with their owner's rights, and still answers.
//
// Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres whose login may
// create databases and roles.
import { modelColumns } from "../../test_helpers/model_columns";
import { Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { Client } from "pg";
import { SourceRefusedError } from "../../errors";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import {
   buildEnvironmentMalloyConfig,
   EnvironmentPooledPostgresConnection,
} from "../connections/connection";
import { describeOutputTypes } from "../extracts/describe_extract";
import { unrecordedAudit } from "../governance/access_record";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import type { Package } from "../package/package";
import { setInputCheckModeForTests } from "./binding_check";
import { Capture } from "./capture";
import type { InputContract, PackageLoadInputs } from "./contract";
import { judge as judgeBy, neededColumns } from "./judge";
import { foundBy, InputObservations } from "./observations";
import { nativeTypes, readInputs } from "./read_inputs";

/** Over a contract that this release captured. */
const judge = (
   ...args: [
      Parameters<typeof judgeBy>[0],
      Parameters<typeof judgeBy>[1],
      Parameters<typeof judgeBy>[2],
   ]
) => judgeBy(...args, { publisher: "0.31.0" });

usePackageLoadPool();

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!PG_URL)("a login that may not read Postgres's catalog", () => {
   const name = `refused_catalog_${process.pid}`;
   let server: Client;
   let admin: Client;
   let login: EnvironmentPooledPostgresConnection;

   beforeAll(async () => {
      server = new Client({ connectionString: PG_URL });
      await server.connect();
      await server.query(`CREATE DATABASE ${name}`);
      await server.query(`CREATE ROLE ${name} LOGIN PASSWORD '${name}'`);
      const url = new URL(PG_URL!);
      url.pathname = `/${name}`;
      admin = new Client({ connectionString: url.href });
      await admin.connect();
      await admin.query(`
         CREATE TYPE mood AS ENUM ('good', 'bad');
         CREATE TABLE orders (id INTEGER, paid NUMERIC(9,2), mood mood);
         CREATE TABLE hidden (id INTEGER);
         INSERT INTO orders VALUES (1, 2.5, 'good');
         GRANT SELECT ON orders TO ${name};
         REVOKE SELECT ON pg_attribute FROM PUBLIC;`);
      login = new EnvironmentPooledPostgresConnection({
         name: "pg",
         host: url.hostname,
         port: Number(url.port || 5432),
         databaseName: name,
         username: name,
         password: name,
      });
   });
   afterAll(async () => {
      await login?.close();
      await admin?.end();
      await server?.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
      await server?.query(`DROP ROLE IF EXISTS ${name}`);
      await server?.end();
   });

   const types = nativeTypes(async () => login, describeOutputTypes);
   const readingOf = async (table: string, input?: InputContract) =>
      (
         await readInputs(types, [
            {
               connectionName: "pg",
               kind: "table",
               asked: table,
               ...(input
                  ? { columns: neededColumns(input, { publisher: "0.31.0" }) }
                  : {}),
            },
         ])
      )[0];

   async function capture(table: string) {
      const captured = new Capture(async () => login);
      const model = await new Runtime({
         urlReader: { readURL: async () => "" },
         connections: captured.source.connections,
      })
         .loadModel(`source: t is pg.table('${table}')`)
         .getModel()
         .catch(() => undefined);
      return captured.finish(
         await modelColumns(model ? [model._modelDef] : []),
         types,
      );
   }

   /** How `input` stands after a check now, as the first under its login. */
   async function verdictOf(input: InputContract) {
      const reading = await readingOf("public.orders", input);
      if (!("columns" in reading)) throw new Error(JSON.stringify(reading));
      const seen = {
         connectionIdentity: "a",
         readerVersion: 1,
         checkedAt: new Date(0),
         ...foundBy(reading),
         ...(reading.refused !== undefined ? { before: {} } : {}),
      };
      const now = { identity: "a", dialect: "postgres", readerVersion: 1 };
      return judge(input, seen, now);
   }
   const BY_MALLOY = { state: "bound", widened: [], unread: true };
   let byMalloy: InputContract;

   it("captures and checks the table by Malloy's types", async () => {
      expect(
         (
            await login.runSQL(
               "SELECT json_build_object('id', id) AS row FROM orders",
            )
         ).rows,
      ).toEqual([{ id: 1 }]);
      const table = { connectionName: "pg", table: "public.orders" };
      expect(Object.values(await types.tables([table]))).toMatchObject([
         { unread: "catalog_query_failed", refused: true },
      ]);

      const { inputs, missing } = await capture("public.orders");
      expect(missing).toEqual([]);
      expect(inputs[0].columns).toEqual([
         { name: "id", type: "number", numberKind: "integer" },
         { name: "paid", type: "number", numberKind: "float" },
         { name: "mood", type: "sql native" },
      ]);
      byMalloy = inputs[0];

      expect(await readingOf("public.orders")).toHaveProperty(
         "refused",
         expect.stringContaining("permission denied"),
      );
      expect(await verdictOf(byMalloy)).toEqual(BY_MALLOY as never);
   });

   it("names the table and the grant when Malloy's read fails too", async () => {
      expect((await capture("public.hidden")).missing).toEqual([
         {
            connectionName: "pg",
            kind: "table",
            asked: "public.hidden",
            lacks: "schema",
            reason: "table_unreadable",
            detail: expect.stringMatching(
               /Unable to read schema.* grant the connection's login SELECT on public\.hidden\.$/,
            ),
         },
      ]);
   });

   it("reads the database's own types once the login may", async () => {
      await admin.query(`GRANT SELECT ON pg_attribute TO ${name}`);
      expect(await readingOf("public.orders")).toEqual({
         columns: [
            { name: "id", nativeType: "integer" },
            { name: "paid", nativeType: "numeric(9,2)" },
            { name: "mood", nativeType: "mood" },
         ],
      });
      // Nor is what was captured without them broken by them.
      expect(await verdictOf(byMalloy)).toEqual({
         state: "bound",
         widened: [],
      });
   });

   it("serves a contract with the database's types after its login lost the catalog", async () => {
      const [native] = (await capture("public.orders")).inputs;
      expect(native.columns.map((c) => c.nativeType)).toEqual([
         "integer",
         "numeric(9,2)",
         "mood",
      ]);
      await admin.query(`REVOKE SELECT ON pg_attribute FROM ${name}`);
      expect(await verdictOf(native)).toEqual(BY_MALLOY as never);
   });

   it("refuses what the catalog stops listing, and nothing when it does not answer", async () => {
      await admin.query(`GRANT SELECT ON pg_attribute TO ${name}`);
      const [native] = (await capture("public.orders")).inputs;
      /** The login's own answers, but for the columns that the catalog hides. */
      const hiding = (hidden: readonly string[]) => {
         const listing = Object.create(login) as typeof login;
         listing.runSQL = async (sql, options) => {
            const answer = await login.runSQL(sql, options);
            if (!sql.includes("pg_attribute")) return answer;
            const rows = answer.rows.filter((row) => {
               const text = JSON.stringify(row);
               return !hidden.some((column) => text.includes(`"${column}"`));
            });
            return { ...answer, rows };
         };
         return listing;
      };
      const observations = InputObservations.ofOneVersion();
      let minute = 0;
      const standsAfter = async (hidden: readonly string[]) => {
         const input = {
            connectionName: "pg",
            kind: "table",
            asked: "public.orders",
            columns: neededColumns(native, { publisher: "0.31.0" }),
         } as const;
         const db = hiding(hidden);
         const [reading] = await readInputs(
            nativeTypes(async () => db, describeOutputTypes),
            [input],
         );
         const check = {
            startedAt: new Date(minute++),
            identity: { value: "a", lasting: false },
            readerVersion: 1,
         };
         await observations.record("e", "pg", check, [{ input, reading }]);
         return judge(native, observations.seen("e", "pg", input), {
            identity: "a",
            dialect: "postgres",
            readerVersion: 1,
         });
      };
      const bound = { state: "bound", widened: [] as string[] } as const;
      const unlisted = (...columns: [string, string][]) => ({
         state: "broken",
         finding: {
            kind: "columns",
            columns: columns.map(([column, expected]) => ({
               name: column,
               expected,
               unlisted: true,
            })),
         },
      });
      const PAID = ["paid", "numeric(9,2)"] as [string, string];
      const all = ["id", "paid", "mood"];
      expect(await standsAfter([])).toEqual(bound);

      // The catalog answers, and the login may still query the table.
      expect(await standsAfter(["paid"])).toEqual(unlisted(PAID) as never);
      expect(await standsAfter(all)).toEqual(
         unlisted(["id", "integer"], PAID, ["mood", "mood"]) as never,
      );
      expect(await standsAfter([])).toEqual(bound);

      // The catalog does not answer this login at all.
      await admin.query(`REVOKE SELECT ON pg_attribute FROM ${name}`);
      expect(await standsAfter([])).toEqual(bound);

      // Nor does that lift a refusal.
      await admin.query(`GRANT SELECT ON pg_attribute TO ${name}`);
      await standsAfter(["paid"]);
      await admin.query(`REVOKE SELECT ON pg_attribute FROM ${name}`);
      expect(await standsAfter([])).toEqual(unlisted(PAID) as never);
   });

   it("runs no .sql() text for its schema", async () => {
      await admin.query(
         `CREATE SEQUENCE runs; GRANT ALL ON SEQUENCE runs TO ${name}`,
      );
      const [reading] = await readInputs(types, [
         {
            connectionName: "pg",
            kind: "sql",
            asked: "SELECT nextval('runs') AS n",
            columns: [{ name: "n" }],
         },
      ]);
      expect(reading).toMatchObject({
         columns: [{ name: "n", type: "number", nativeType: "bigint" }],
      });
      const { rows } = await admin.query("SELECT is_called FROM runs");
      expect(rows).toEqual([{ is_called: false }]);
   });
});

describe.skipIf(!PG_URL)("a login that may not read all of a table", () => {
   const name = `partly_granted_${process.pid}`;
   let server: Client;
   let admin: Client;
   let login: EnvironmentPooledPostgresConnection;

   beforeAll(async () => {
      server = new Client({ connectionString: PG_URL });
      await server.connect();
      await server.query(`CREATE DATABASE ${name}`);
      await server.query(`CREATE ROLE ${name} LOGIN PASSWORD '${name}'`);
      const url = new URL(PG_URL!);
      url.pathname = `/${name}`;
      admin = new Client({ connectionString: url.href });
      await admin.connect();
      await admin.query(`
         CREATE TABLE orders (id INTEGER, paid NUMERIC(9,2));
         CREATE VIEW seen AS SELECT * FROM orders;
         GRANT SELECT (id) ON orders TO ${name};
         GRANT SELECT ON seen TO ${name};
         CREATE TABLE hidden (id INTEGER);`);
      login = new EnvironmentPooledPostgresConnection({
         name: "pg",
         host: url.hostname,
         port: Number(url.port || 5432),
         databaseName: name,
         username: name,
         password: name,
      });
   });
   afterAll(async () => {
      await login?.close();
      await admin?.end();
      await server?.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
      await server?.query(`DROP ROLE IF EXISTS ${name}`);
      await server?.end();
   });

   it("reads the columns that it may query, in one statement", async () => {
      const statements = spyOn(login, "runSQL");
      const read = await nativeTypes(
         async () => login,
         describeOutputTypes,
      ).tables(
         ["orders", "seen", "hidden"].map((table) => ({
            connectionName: "pg",
            table: `public.${table}`,
         })),
      );
      expect(statements).toHaveBeenCalledTimes(1);
      statements.mockRestore();
      const columns = (table: string) => {
         const one = Object.entries(read).find(([key]) => key.includes(table));
         return one && "columns" in one[1]
            ? one[1].columns.map((c) => c.name)
            : (one?.[1] as { unread: string }).unread;
      };
      expect(columns("orders")).toEqual(["id"]);
      expect(columns("seen")).toEqual(["id", "paid"]);
      expect(columns("hidden")).toBe("not_found");
   });
});

// Postgres calls every expression without `AS` `?column?`.
describe.skipIf(!PG_URL)("two output columns of one name", () => {
   const a = `same_name_a_${process.pid}`;
   const b = `same_name_b_${process.pid}`;
   const sql = `SELECT ${a}.*, ${b}.* FROM public.${a} JOIN public.${b} ON true`;
   let admin: Client;
   let pg: EnvironmentPooledPostgresConnection;
   const types = nativeTypes(async () => pg, describeOutputTypes);

   beforeAll(async () => {
      const url = new URL(PG_URL!);
      admin = new Client({ connectionString: PG_URL });
      await admin.connect();
      pg = new EnvironmentPooledPostgresConnection({
         name: "pg",
         host: url.hostname,
         port: Number(url.port || 5432),
         databaseName: url.pathname.slice(1),
         username: decodeURIComponent(url.username),
         password: decodeURIComponent(url.password),
      });
   });
   afterAll(async () => {
      await pg?.close();
      await admin?.query(`DROP TABLE IF EXISTS ${a}, ${b}`);
      await admin?.end();
   });

   /** A new version over the two tables, their `id` of these types. */
   async function publish(typeOfA: string, typeOfB: string, needsTypes = true) {
      await admin.query(`
         DROP TABLE IF EXISTS ${a}, ${b};
         CREATE TABLE ${a} (k INTEGER, id ${typeOfA});
         CREATE TABLE ${b} (id ${typeOfB});
         INSERT INTO ${a} VALUES (1, NULL);
         INSERT INTO ${b} VALUES (NULL);`);
      const captured = new Capture(async () => pg);
      const over = (connections: typeof captured.source.connections) =>
         new Runtime({
            urlReader: { readURL: async () => "" },
            connections,
         }).loadModel(
            `source: q is pg.sql("""${sql}""") extend { dimension: n is k }`,
         );
      const { _modelDef } = await over(captured.source.connections).getModel();
      const model = over({ lookupConnection: async () => pg });
      const found = await captured.finish(
         await modelColumns([_modelDef]),
         types,
         [],
         needsTypes,
      );
      const run = async (field: string) =>
         (await model.loadQuery(`run: q -> { select: ${field} }`).run()).data
            .value as unknown;
      return { ...found, run };
   }

   /** The state of `input` as a check of the tables of now has it. */
   async function stateOf(input: InputContract) {
      const [reading] = await readInputs(types, [
         {
            connectionName: "pg",
            kind: "sql",
            asked: sql,
            columns: neededColumns(input, { publisher: "0.31.0" }),
         },
      ]);
      if (!("columns" in reading)) throw new Error(JSON.stringify(reading));
      const seen = {
         connectionIdentity: "a",
         readerVersion: 1,
         checkedAt: new Date(0),
         ...foundBy(reading),
      };
      const now = { identity: "a", dialect: "postgres", readerVersion: 1 };
      return judge(input, seen, now).state;
   }

   it("publishes, answers by its other columns, and lets no query read either", async () => {
      const { inputs, missing, run } = await publish("INTEGER", "DATE");
      expect(missing).toEqual([]);
      expect(await run("n")).toEqual([{ n: 1 }]);
      await expect(run("id")).rejects.toThrow();
      // The database's types are found by name, so both have the first one's.
      expect(inputs[0].columns.map((c) => [c.name, c.nativeType])).toEqual([
         ["k", "integer"],
         ["id", "integer"],
         ["id", "integer"],
      ]);
      expect(await stateOf(inputs[0])).toBe("bound");
      // Neither change matters: nothing reads them.
      await admin.query(`
         ALTER TABLE ${a} ALTER id TYPE TEXT;
         ALTER TABLE ${b} ALTER id TYPE TIMESTAMP`);
      expect(await stateOf(inputs[0])).toBe("bound");
      await expect(run("id")).rejects.toThrow();
   });

   const OTHERS = ["INTEGER", "BIGINT", "TEXT", "DATE", "TIMESTAMP"] as const;
   it.each(OTHERS.flatMap((x) => OTHERS.map((y) => [x, y] as const)))(
      "is broken once one of two, %s and %s, is gone, and bound when it is back",
      async (x, y) => {
         const { inputs } = await publish(x, y);
         expect(await stateOf(inputs[0])).toBe("bound");
         await admin.query(`ALTER TABLE ${b} DROP COLUMN id`);
         expect(await stateOf(inputs[0])).toBe("broken");
         await admin.query(`ALTER TABLE ${b} ADD COLUMN id ${y}`);
         expect(await stateOf(inputs[0])).toBe("bound");
         await admin.query(`ALTER TABLE ${a} DROP COLUMN id`);
         expect(await stateOf(inputs[0])).toBe("broken");
      },
   );

   it("is judged so by a contract captured for a version from before 0.31.0", async () => {
      const { inputs } = await publish("INTEGER", "DATE", false);
      expect(await stateOf(inputs[0])).toBe("bound");
      await admin.query(`ALTER TABLE ${b} DROP COLUMN id`);
      expect(await stateOf(inputs[0])).toBe("broken");
   });

   it("refuses the query of a loaded version, with the cause and never a value", async () => {
      await publish("INTEGER", "DATE");
      const temp = writeTempPackage(
         {
            "m.malloy": `source: q is pg.sql("""${sql}""") extend { dimension: n is k }`,
         },
         { name: "shop" },
      );
      const loaded: Package[] = [];
      const load = async (inputs?: PackageLoadInputs) => {
         const url = new URL(PG_URL!);
         const { malloyConfig } = buildEnvironmentMalloyConfig(
            [
               {
                  name: "pg",
                  type: "postgres",
                  postgresConnection: {
                     host: url.hostname,
                     port: Number(url.port || 5432),
                     databaseName: url.pathname.slice(1),
                     userName: decodeURIComponent(url.username),
                     password: decodeURIComponent(url.password),
                  },
               },
            ],
            temp.dir,
            false,
         );
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "shop",
            packagePath: temp.dir,
            connections: malloyConfig,
            versionId: "1.0.0",
            contract: inputs?.contract,
            ...(inputs?.check === "later" && { isUnchecked: true }),
         });
         loaded.push(pkg);
         return pkg;
      };
      const answer = (pkg: Package, field: string) =>
         pkg
            .getModel("m.malloy")!
            .runQuery(unrecordedAudit(), {
               query: `run: q -> { select: ${field} }`,
               responseShape: "compact",
            })
            .then(
               (r) => JSON.stringify(r),
               (e: unknown) => e,
            );
      setInputCheckModeForTests("enforce");
      try {
         const contract = (await load()).getInputContract()!;
         expect(await answer(await load({ contract }), "n")).toBeString();
         await admin.query(`ALTER TABLE ${b} DROP COLUMN id`);
         const pkg = await load({ contract });
         for (const field of ["id", "n"]) {
            const error = await answer(pkg, field);
            expect(error).toBeInstanceOf(SourceRefusedError);
            const { finding } = error as SourceRefusedError;
            expect(finding.code).toBe("load-type-field-missing");
            expect(finding.why).toContain(
               "gave several columns this name, and gives fewer now",
            );
         }
         expect(pkg.getInputFindings().map((f) => f.why)).toContainEqual(
            expect.stringContaining("`AS <name>` in the SQL text"),
         );
      } finally {
         setInputCheckModeForTests(undefined);
         for (const pkg of loaded) await pkg.releaseConnections();
         temp.cleanup();
      }
   });
});
