// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import {
   type Connection,
   type ModelDef,
   Runtime,
   SingleConnectionRuntime,
} from "@malloydata/malloy";
import { EnvironmentPooledPostgresConnection } from "../../connection";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { heldCatalogIO, type HeldSessionSource } from "./collation/catalog_io";
import { installSettings } from "../../../test_helpers/settings_env";
import {
   CapabilityReadRound,
   fieldKey,
   irProjects,
   irSql,
   MAX_JOIN_DEPTH,
   readStringCapabilities,
   stringLeaves,
} from "./source_capability";

/** A model over `connection`, and what reading its capabilities needs. */
async function modelOver(connection: Connection, text: string) {
   const materializer = new SingleConnectionRuntime({ connection }).loadModel(
      text,
   );
   const modelDef = (await materializer.getModel())._modelDef as ModelDef;
   return {
      modelDef,
      load: (q: string) => materializer.loadQuery(q),
      connection: async () => connection,
   };
}

describe("the SQL a compiled query holds", () => {
   // A field's own source text (`code`) and its name are Malloy, not SQL:
   // read as SQL, `params.tags.each` named a project `params`, which no
   // catalog read, and a BigQuery author-SQL source answered live.
   const node = {
      type: "sql_select",
      selectStr: "SELECT * FROM my-proj.ds.t",
      fields: [{ name: "tags", code: "params.tags.each" }],
      pipeline: [
         {
            filterList: [
               { e: { node: "stringLiteral", literal: "a COLLATE b" } },
               {
                  e: {
                     node: "stringLiteral",
                     literal: "privaterelay.appleid.com",
                  },
               },
               { e: { node: "genericSQLExpr", src: ["UPPER(", ")"] } },
            ],
         },
      ],
      segments: [{ sql: "SELECT 1 FROM other-project.ds.u" }],
   };

   it("reads author SQL, raw SQL and literals, not a field's code or name", () => {
      const sql = irSql(node);
      expect(sql).toEqual(
         expect.arrayContaining([
            "SELECT * FROM my-proj.ds.t",
            "a COLLATE b",
            "UPPER(",
            "SELECT 1 FROM other-project.ds.u",
         ]),
      );
      expect(sql).not.toContain("params.tags.each");
   });

   it("names the projects its SQL may read, and none a literal names", () => {
      expect(irProjects(node)).toEqual(new Set(["my-proj", "other-project"]));
   });

   it("names the projects a dry run answered for its author SQL in place of those its text names", () => {
      const answered = new Map([
         ["SELECT * FROM my-proj.ds.t", { projects: ["base-proj"] }],
      ]);
      expect(irProjects(node, answered)).toEqual(
         new Set(["base-proj", "other-project"]),
      );
      // Its segments are its SQL in parts: covered by the same answer.
      expect(
         irProjects(
            {
               ...node,
               selectSegments: [{ sql: "SELECT * FROM my-proj.ds.t" }],
            },
            answered,
         ),
      ).toEqual(new Set(["base-proj", "other-project"]));
      expect(
         irProjects(
            node,
            new Map([["SELECT * FROM my-proj.ds.t", { collated: true }]]),
         ),
      ).toBe("collated");
   });

   it("reads raw SQL piece by piece, outside its literals", () => {
      expect(
         irProjects({
            node: "genericSQLExpr",
            src: ["CONCAT(", ", 'x-domain.example.com', y.proj.z)"],
         }),
      ).toEqual(new Set()); // `y` is too short to be a project
      expect(
         irProjects({
            node: "genericSQLExpr",
            src: ["(SELECT MAX(a) FROM `sub-proj.ds.t` WHERE b = '", "')"],
         }),
      ).toEqual(new Set(["sub-proj"]));
   });
});

describe("a source's string fields", () => {
   it("are read through its joins to the join bound, and a measure is not selectable", () => {
      const join = (depth: number): Record<string, unknown> => ({
         name: `j${depth}`,
         join: "one",
         type: "table",
         fields: [
            { name: "s", type: "string" },
            ...(depth < MAX_JOIN_DEPTH + 2 ? [join(depth + 1)] : []),
         ],
      });
      const leaves = stringLeaves({
         fields: [
            { name: "a", type: "string" },
            { name: "n", type: "number" },
            { name: "m", type: "string", expressionType: "aggregate" },
            join(1),
         ],
      });
      expect(leaves.map((l) => l.path.join("."))).toEqual([
         "a",
         "m",
         "j1.s",
         "j1.j2.s",
         "j1.j2.j3.s",
         "j1.j2.j3.j4.s",
      ]);
      expect(leaves.find((l) => l.path[0] === "m")?.selectable).toBe(false);
   });
});

describe("a DuckDB connection's capability", () => {
   it("records the instance's default collation and its COLLATE definitions", async () => {
      const db = new DuckDBConnection("duckdb", ":memory:");
      try {
         const m = await modelOver(
            db as unknown as Connection,
            "source: t is duckdb.sql(\"SELECT 'a' AS r\")",
         );
         const before = await readStringCapabilities(m);
         expect(before.connections.get("duckdb")).toEqual({
            dialect: "duckdb",
            noDefaultCollation: true,
            noCollateDefinitions: true,
         });
         await db.runSQL("CREATE TABLE cap_ci (r VARCHAR COLLATE NOCASE)");
         const after = await readStringCapabilities(m);
         expect(after.connections.get("duckdb")?.noCollateDefinitions).toBe(
            false,
         );
         expect(after.sources.get("t")?.connectionName).toBe("duckdb");
      } finally {
         await db.runSQL("DROP TABLE IF EXISTS cap_ci").catch(() => {});
         await db.close();
      }
   });
});

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!url)("a Postgres source's capability", () => {
   let pg: PostgresConnection;

   beforeAll(async () => {
      pg = new PostgresConnection(
         "pg",
         () => ({}),
         async () => ({ connectionString: url }),
      );
      await pg.runSQL(
         `DO $$ BEGIN CREATE COLLATION IF NOT EXISTS cap_ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false); EXCEPTION WHEN others THEN NULL; END $$`,
      );
      await pg.runSQL("DROP TABLE IF EXISTS cap_t");
      await pg.runSQL(
         `CREATE TABLE cap_t (id int, c_bin text COLLATE "C", c_def text, c_ci text COLLATE cap_ci)`,
      );
   });
   afterAll(async () => {
      await pg.runSQL("DROP TABLE IF EXISTS cap_t").catch(() => {});
      await pg.close();
   });

   const MODEL = `source: t is pg.table('public.cap_t') extend {
  primary_key: id
  dimension: up_ci is upper(c_ci)
  measure: top_bin is max(c_bin)
  join_one: o is pg.table('public.cap_t') on id = o.id
}`;

   it("judges and identifies each string field, through a join and a computed dimension, from one compile", async () => {
      const caps = await readStringCapabilities(
         await modelOver(pg as unknown as Connection, MODEL),
      );
      const fields = caps.sources.get("t")!.fields;
      const of = (...path: string[]) => fields.get(fieldKey(path));
      expect(of("c_bin")?.collation).toBe("binary");
      expect(of("c_def")?.collation).toBe("deterministic");
      expect(of("c_ci")?.collation).toBe("unknown");
      expect(of("up_ci")?.identity).toBe(of("c_ci")?.identity);
      expect(of("o", "c_bin")?.identity).toBe(of("c_bin")?.identity);
      expect(of("c_def")?.identity).not.toBe(of("c_bin")?.identity);
      // A measure has no collation of a row to read: unknown.
      expect(of("top_bin")).toBeUndefined();
      const conn = caps.connections.get("pg");
      expect(conn?.defaultCollation).toBe("deterministic");
      expect(conn?.defaultIdentity).toBe(of("c_def")?.identity);
   });

   // Malloy reads a `bytea` and an `interval` as strings, but Postgres
   // collates neither, and `pg_collation_for` of one fails the statement it
   // is in: read alone, every other field of the source is still judged.
   it("judges every other field when one string field's type takes no collation", async () => {
      await pg.runSQL("DROP TABLE IF EXISTS cap_nc");
      await pg.runSQL(
         `CREATE TABLE cap_nc (id int, g text COLLATE "C", bin bytea, iv interval)`,
      );
      try {
         const caps = await readStringCapabilities(
            await modelOver(
               pg as unknown as Connection,
               "source: nc is pg.table('public.cap_nc') extend { primary_key: id }",
            ),
         );
         const fields = caps.sources.get("nc")!.fields;
         expect(fields.get(fieldKey(["g"]))?.collation).toBe("binary");
         expect(fields.get(fieldKey(["bin"]))?.collation).toBe("unknown");
         expect(fields.get(fieldKey(["iv"]))?.collation).toBe("unknown");
      } finally {
         await pg.runSQL("DROP TABLE IF EXISTS cap_nc").catch(() => {});
      }
   });

   it("reads the catalog again on every read, so an ALTER is seen at the next bind", async () => {
      const m = await modelOver(pg as unknown as Connection, MODEL);
      expect(
         (await readStringCapabilities(m)).sources
            .get("t")!
            .fields.get(fieldKey(["c_def"]))?.collation,
      ).toBe("deterministic");
      await pg.runSQL(
         `ALTER TABLE cap_t ALTER COLUMN c_def TYPE text COLLATE "C"`,
      );
      try {
         expect(
            (await readStringCapabilities(m)).sources
               .get("t")!
               .fields.get(fieldKey(["c_def"]))?.collation,
         ).toBe("binary");
      } finally {
         await pg.runSQL(
            `ALTER TABLE cap_t ALTER COLUMN c_def TYPE text COLLATE "default"`,
         );
      }
   });

   /**
    * A package whose `count` models each import the same five sources over
    * one table with a `bytea` column, as a load reads them: every model at
    * once, on Publisher's own pooled connection (one session per query).
    */
   async function packageOver(connection: Connection, count: number) {
      await connection.runSQL("DROP TABLE IF EXISTS cap_pkg");
      await connection.runSQL(
         'CREATE TABLE cap_pkg (id int, a text COLLATE "C", b text, bin bytea)',
      );
      const files: Record<string, string> = {
         "base.malloy": [1, 2, 3, 4, 5]
            .map(
               (i) =>
                  `source: s${i} is pg.table('public.cap_pkg') extend { primary_key: id dimension: d${i} is concat(a, '${i}') }`,
            )
            .join("\n"),
      };
      const names = Array.from({ length: count }, (_, m) => `m${m}.malloy`);
      for (const n of names) {
         files[n] =
            `import "base.malloy"\nsource: x is s1 extend { dimension: e is upper(b) }`;
      }
      const runtime = new Runtime({
         urlReader: {
            readURL: async (u: URL) => files[u.pathname.split("/").pop()!],
         },
         connection,
      });
      return Promise.all(
         names.map(async (n) => {
            const m = runtime.loadModel(new URL(testFileURL("pkg", n)));
            return {
               modelDef: (await m.getModel())._modelDef as ModelDef,
               load: (q: string) => m.loadQuery(q),
            };
         }),
      );
   }

   /**
    * `pooled`'s pool, counting the sessions it opens and the collation
    * statements sent over them.
    */
   async function countedPool(pooled: EnvironmentPooledPostgresConnection) {
      type Client = { query: (...a: unknown[]) => unknown };
      const pool = await (
         pooled as unknown as {
            getPool(): Promise<{
               on(e: string, f: (client: Client) => void): void;
               totalCount: number;
            }>;
         }
      ).getPool();
      const sessions = { count: 0 };
      const probes = { count: 0 };
      pool.on("connect", () => sessions.count++);
      pool.on("acquire", (client) => {
         const query = client.query.bind(client);
         client.query = (...a: unknown[]) => {
            if (typeof a[0] === "string" && a[0].includes("pg_collation")) {
               probes.count++;
            }
            return query(...a);
         };
      });
      return { pool, sessions, probes };
   }

   it("reads a load's models over one session, each statement once", async () => {
      const pooled = new EnvironmentPooledPostgresConnection({
         name: "pg",
         connectionString: url!,
      });
      try {
         const conn = pooled as unknown as Connection;
         const models = await packageOver(conn, 4);
         const { sessions, probes } = await countedPool(pooled);
         // One model alone: the statements every model of the package sends.
         const alone = new CapabilityReadRound();
         await readStringCapabilities({
            ...models[0],
            connection: async () => conn,
            round: alone,
         });
         alone.end();
         const oneModel = probes.count;
         expect(oneModel).toBeGreaterThan(0);
         sessions.count = 0;
         probes.count = 0;
         const round = new CapabilityReadRound();
         const caps = await Promise.all(
            models.map((m) =>
               readStringCapabilities({
                  ...m,
                  connection: async () => conn,
                  round,
               }),
            ),
         );
         // A `bytea` is read alone after its batch fails: expected, not reported.
         expect(round.end()).toEqual([]);
         // Unshared, these four models opened 156 sessions.
         expect(sessions.count).toBe(1);
         // Four models send what one does: each source is probed once.
         expect(probes.count).toBe(oneModel);
         for (const c of caps) {
            const f = c.sources.get("s1")!.fields;
            expect(f.get(fieldKey(["a"]))?.collation).toBe("binary");
            expect(f.get(fieldKey(["b"]))?.collation).toBe("deterministic");
            expect(f.get(fieldKey(["bin"]))?.collation).toBe("unknown");
            expect(
               c.sources.get("x")!.fields.get(fieldKey(["e"]))?.collation,
            ).toBe("deterministic");
            expect(c.connections.get("pg")?.defaultCollation).toBe(
               "deterministic",
            );
         }
      } finally {
         await pooled.runSQL("DROP TABLE IF EXISTS cap_pkg").catch(() => {});
         await pooled.close();
      }
   });

   /**
    * `pg`, but every statement the reads send fails with `code`, counted:
    * the database refusing, without a database to refuse.
    */
   function failingWith(code: string) {
      const sent: string[] = [];
      const connection = {
         dialectName: "postgres",
         runSQL: async (sql: string) => {
            sent.push(sql);
            throw Object.assign(new Error("refused"), { code });
         },
      } as unknown as Connection;
      return { connection, sent };
   }

   it("reads a batch again column by column only on an error one column causes", async () => {
      const [m] = await packageOver(pg as unknown as Connection, 1);
      // Too many clients: one statement per source, and the two defaults.
      const busy = failingWith("53300");
      const round = new CapabilityReadRound();
      const caps = await readStringCapabilities({
         ...m,
         connection: async () => busy.connection,
         round,
      });
      const sources = caps.sources.size;
      expect(busy.sent).toHaveLength(sources + 2);
      expect(round.end()).toEqual([
         {
            connection: "pg",
            statements: sources + 2,
            failed: sources + 2,
            codes: { "53300": sources + 2 },
         },
      ]);
      expect(
         caps.sources.get("s1")!.fields.get(fieldKey(["a"]))?.collation,
      ).toBe("unknown");
      // A type that takes no collation: each multi-column batch read again alone.
      const uncollatable = failingWith("42804");
      await readStringCapabilities({
         ...m,
         connection: async () => uncollatable.connection,
      });
      expect(uncollatable.sent.length).toBeGreaterThan(sources + 2);
      // A value one column cannot read (division by zero): the same.
      const dataError = failingWith("22012");
      await readStringCapabilities({
         ...m,
         connection: async () => dataError.connection,
      });
      expect(dataError.sent).toHaveLength(uncollatable.sent.length);
      // Not a column's: the source's SQL refused by the read-only
      // transaction (25006), a lock timeout (55P03), a missing table
      // (42P01), a refused login (28P01), a statement timeout (57014), and a
      // pool with no free session (no SQLSTATE). Every single-column
      // statement would fail the same way, so nothing is read again.
      for (const code of [
         "25006",
         "55P03",
         "42P01",
         "28P01",
         "57014",
         undefined,
      ]) {
         const failing = failingWith(code as string);
         await readStringCapabilities({
            ...m,
            connection: async () => failing.connection,
         });
         expect(failing.sent).toHaveLength(sources + 2);
      }
      await pg.runSQL("DROP TABLE IF EXISTS cap_pkg").catch(() => {});
   });

   // A source's SQL is the author's, and runs on the session the round
   // holds. One that changes the session (`set_config(..., false)` of the
   // search path) must not change what a later source's unqualified table
   // names: there, a collation `C` table instead of the nondeterministic one.
   it("keeps one source's SQL from changing the session a later source is read in", async () => {
      const pooled = new EnvironmentPooledPostgresConnection({
         name: "pg",
         connectionString: url!,
      });
      const conn = pooled as unknown as Connection;
      try {
         await pg.runSQL("DROP SCHEMA IF EXISTS cap_other CASCADE");
         await pg.runSQL("CREATE SCHEMA cap_other");
         await pg.runSQL("DROP TABLE IF EXISTS public.cap_sp");
         await pg.runSQL(
            "CREATE TABLE public.cap_sp (id int, v text COLLATE cap_ci)",
         );
         await pg.runSQL(
            `CREATE TABLE cap_other.cap_sp (id int, v text COLLATE "C")`,
         );
         await pg.runSQL("INSERT INTO public.cap_sp VALUES (1, 'x')");
         await pg.runSQL("INSERT INTO cap_other.cap_sp VALUES (1, 'x')");
         const m = await modelOver(
            conn,
            `source: a is pg.sql("""SELECT id, set_config('search_path', 'cap_other', false) AS sp FROM public.cap_sp""")
source: b is pg.sql("SELECT id, v FROM cap_sp")`,
         );
         const round = new CapabilityReadRound();
         const caps = await readStringCapabilities({
            ...m,
            connection: async () => conn,
            round,
         });
         round.end();
         expect(
            caps.sources.get("b")!.fields.get(fieldKey(["v"]))?.collation,
         ).toBe("unknown");
      } finally {
         await pg.runSQL("DROP TABLE IF EXISTS public.cap_sp").catch(() => {});
         await pg
            .runSQL("DROP SCHEMA IF EXISTS cap_other CASCADE")
            .catch(() => {});
         await pooled.close();
      }
   });

   it("counts each statement a round sends once, however many models ask for it", async () => {
      const models = await packageOver(pg as unknown as Connection, 4);
      const busy = failingWith("53300");
      const alone = new CapabilityReadRound();
      await readStringCapabilities({
         ...models[0],
         connection: async () => busy.connection,
         round: alone,
      });
      const [one] = alone.end();
      const round = new CapabilityReadRound();
      await Promise.all(
         models.map((m) =>
            readStringCapabilities({
               ...m,
               connection: async () => busy.connection,
               round,
            }),
         ),
      );
      // Four models ask what one does; a repeat answers from the first send.
      expect(round.end()).toEqual([one]);
      await pg.runSQL("DROP TABLE IF EXISTS cap_pkg").catch(() => {});
   });

   it("sends nothing once its round is stopped", async () => {
      const [m] = await packageOver(pg as unknown as Connection, 1);
      const refused = failingWith("53300");
      const round = new CapabilityReadRound();
      round.stop();
      const caps = await readStringCapabilities({
         ...m,
         connection: async () => refused.connection,
         round,
      });
      expect(refused.sent).toHaveLength(0);
      expect(caps.sources.get("s1")!.fields.size).toBe(0);
      expect(round.end()).toEqual([]);
      await pg.runSQL("DROP TABLE IF EXISTS cap_pkg").catch(() => {});
   });

   it("survives the database ending its held session, and fails the rest", async () => {
      const pooled = new EnvironmentPooledPostgresConnection({
         name: "pg",
         connectionString: url!,
      });
      const uncaught: unknown[] = [];
      const listen = (err: unknown) => uncaught.push(err);
      process.on("uncaughtException", listen);
      try {
         const { pool } = await countedPool(pooled);
         const io = heldCatalogIO(pooled as unknown as Connection, true);
         const [held] = await io.rows(
            "SELECT row_to_json(t) AS row FROM (SELECT pg_backend_pid() AS pid) t",
         );
         // Idle between statements, as while a model compiles, when ended.
         await pg.runSQL(
            `SELECT row_to_json(t) AS row FROM (SELECT pg_terminate_backend(${Number(held.pid)}) AS k) t`,
         );
         await new Promise((r) => setTimeout(r, 300));
         expect(uncaught).toEqual([]);
         // Not reconnected: the rest of the round fails at once.
         const next = await io
            .rows("SELECT row_to_json(t) AS row FROM (SELECT 2 AS x) t")
            .catch((err: { code?: string }) => err);
         expect((next as { code?: string }).code).toBe("57P01");
         // Its slot is back in the pool before the round ends.
         expect(pool.totalCount).toBe(0);
         io.release();
      } finally {
         process.off("uncaughtException", listen);
         await pooled.close();
      }
   });

   it("gives its session back once idle, and opens one for the next statement", async () => {
      const pooled = new EnvironmentPooledPostgresConnection({
         name: "pg",
         connectionString: url!,
      });
      try {
         const { pool, sessions } = await countedPool(pooled);
         const io = heldCatalogIO(pooled as unknown as Connection, true);
         const one = "SELECT row_to_json(t) AS row FROM (SELECT 1 AS x) t";
         await io.rows(one);
         expect(pool.totalCount).toBe(1);
         await new Promise((r) => setTimeout(r, 1_300));
         expect(pool.totalCount).toBe(0);
         const [row] = await io.rows(
            "SELECT row_to_json(t) AS row FROM (SELECT 2 AS x) t",
         );
         expect(row.x).toBe(2);
         expect(sessions.count).toBe(2);
         io.release();
      } finally {
         await pooled.close();
      }
   });

   // A held session takes one of the pool's few slots. A query waiting for
   // a slot gets it once the session has been held for its slice: when the
   // slice ends if the session is idle, as here, or at the next statement
   // boundary after that.
   it("gives its session to a waiting query once its slice is held, not a second later when idle", async () => {
      const { restore } = installSettings({
         env: { PUBLISHER_POSTGRES_POOL_MAX: "1" },
      });
      const pooled = new EnvironmentPooledPostgresConnection({
         name: "pg",
         connectionString: url!,
      });
      try {
         // Publisher's pooled connection lends a session as the reads ask.
         const lends: HeldSessionSource = pooled;
         expect(typeof lends.heldSession).toBe("function");
         const io = heldCatalogIO(pooled as unknown as Connection, true);
         const opened = Date.now();
         await io.rows("SELECT row_to_json(t) AS row FROM (SELECT 1 AS x) t");
         // The pool's one slot is held: this query waits for it.
         let answeredAt = 0;
         const query = pooled.runSQL("SELECT 1 AS y").then(() => {
            answeredAt = Date.now();
         });
         await new Promise((r) => setTimeout(r, 100));
         expect(answeredAt).toBe(0);
         await io.rows("SELECT row_to_json(t) AS row FROM (SELECT 2 AS x) t");
         await query;
         // When the session's quarter-second slice ends (idle by then), plus
         // a statement; not after the 1 s idle give-back.
         expect(answeredAt - opened).toBeLessThan(600);
         io.release();
      } finally {
         await pooled.close();
         restore();
      }
   });

   // A round that keeps sending statements past its slice, with a query
   // waiting: the session goes to the query at the first statement boundary
   // after the slice, not when the round ends.
   it("gives its session to a waiting query at a statement boundary once its slice is used", async () => {
      const { restore } = installSettings({
         env: { PUBLISHER_POSTGRES_POOL_MAX: "1" },
      });
      const pooled = new EnvironmentPooledPostgresConnection({
         name: "pg",
         connectionString: url!,
      });
      try {
         const io = heldCatalogIO(pooled as unknown as Connection, true);
         const slow = (i: number) =>
            `SELECT row_to_json(t) AS row FROM (SELECT ${i} AS x, pg_sleep(0.05) AS s) t`;
         await io.rows(slow(0));
         let answeredAt = 0;
         const query = pooled.runSQL("SELECT 1 AS y").then(() => {
            answeredAt = Date.now();
         });
         // About 0.6 s of statements, back to back: never idle.
         for (let i = 1; i <= 12; i++) await io.rows(slow(i));
         const roundEnded = Date.now();
         await query;
         io.release();
         // Answered mid-round, once the quarter-second slice was used up.
         expect(answeredAt).toBeGreaterThan(0);
         expect(answeredAt).toBeLessThan(roundEnded);
      } finally {
         await pooled.close();
         restore();
      }
   });

   // Two rounds on a pool of one, each the other's waiter (three packages
   // loading at once on one connection). Handing the session to a waiter
   // after every statement made each round reopen it for the next one: a
   // session per statement again, what holding one was for.
   it("keeps one session per round while two rounds wait on each other", async () => {
      const { restore } = installSettings({
         env: { PUBLISHER_POSTGRES_POOL_MAX: "1" },
      });
      const pooled = new EnvironmentPooledPostgresConnection({
         name: "pg",
         connectionString: url!,
      });
      try {
         const { sessions } = await countedPool(pooled);
         const statements = 20;
         const round = async (tag: string) => {
            const io = heldCatalogIO(pooled as unknown as Connection, true);
            for (let i = 0; i < statements; i++) {
               await io.rows(
                  `SELECT row_to_json(t) AS row FROM (SELECT '${tag}${i}' AS x) t`,
               );
            }
            io.release();
         };
         await Promise.all([round("a"), round("b")]);
         // Per round about one, never one per statement (40 before).
         expect(sessions.count).toBeLessThanOrEqual(4);
      } finally {
         await pooled.close();
         restore();
      }
   });
});
