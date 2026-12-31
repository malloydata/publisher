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
import { EnvironmentPooledPostgresConnection } from "../../connections/connection";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { Client as PgClient } from "pg";
import { sharedCatalogIO } from "./collation/catalog_io";
import { DUCKDB_COLLATIONS_HELD } from "../domain/collation";
import { inMetadataLane } from "../../sessions/scope";
import { installSettings } from "../../../test_helpers/settings_env";
import { recordExtractBoundConnection } from "../../connections/connection_type";
import {
   CapabilityReadRound,
   fieldKey,
   irSql,
   readStringCapabilities,
} from "./source_capability";
import { MAX_JOIN_DEPTH, stringLeaves } from "../reads/string_leaves";
import { sessionTotals } from "../../../test_helpers/session_totals";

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
   // A field's own source text (`code`) and its name are Malloy, not SQL,
   // so a query's own COLLATE check never reads them.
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
            // Of the tables that a version's file names, and this model has no file.
            realTables: new Map(),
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

describe("an extract-bound connection's capability", () => {
   /**
    * A model over `credible`, read through a view of it that refuses every
    * statement; `session` is what the read of its session's default
    * collation answers, when it has one.
    */
   async function boundOver(
      db: DuckDBConnection,
      session?: () => Promise<string>,
   ) {
      const m = await modelOver(
         db as unknown as Connection,
         "source: t is credible.sql(\"SELECT 'a' AS r\")",
      );
      const onView: string[] = [];
      const onManaged: string[] = [];
      const managed = Object.assign(Object.create(db), {
         runSQL: async (sql: string, options?: unknown) => {
            onManaged.push(sql);
            return db.runSQL(sql, options as never);
         },
      });
      const bound = Object.assign(Object.create(db), {
         runSQL: async (sql: string) => {
            onView.push(sql);
            throw new Error("refused");
         },
         ...(session && { sessionCollation: session }),
      });
      recordExtractBoundConnection(bound, managed, () => undefined);
      const read = async () => {
         const round = new CapabilityReadRound();
         const caps = await readStringCapabilities({
            ...m,
            round,
            connection: async () => bound as Connection,
         });
         round.end();
         return caps.connections.get("credible");
      };
      return { read, onView, onManaged };
   }

   it("is read by Publisher's own statements, none through the view: the definitions on its managed connection, the default collation on its session", async () => {
      const db = new DuckDBConnection("credible", ":memory:");
      try {
         let asked = 0;
         const { read, onView, onManaged } = await boundOver(db, async () => {
            asked++;
            return "";
         });
         expect(await read()).toEqual({
            dialect: "duckdb",
            noDefaultCollation: true,
            noCollateDefinitions: true,
         });
         expect(onView).toEqual([]);
         expect(onManaged).toEqual([DUCKDB_COLLATIONS_HELD]);
         expect(asked).toBe(1);
      } finally {
         await db.close();
      }
   });

   it("says that its database may collate once a view, a macro, or a view over a macro names COLLATE", async () => {
      for (const [what, statements] of [
         ["a view", ["CREATE VIEW v AS SELECT 'a' COLLATE NOCASE AS s"]],
         ["a macro", ["CREATE MACRO ci(x) AS x::VARCHAR COLLATE NOCASE"]],
         [
            "a view over a macro",
            [
               "CREATE MACRO ci(x) AS x::VARCHAR COLLATE NOCASE",
               "CREATE VIEW v AS SELECT ci('a') AS s",
            ],
         ],
      ] as const) {
         const db = new DuckDBConnection("credible", ":memory:");
         try {
            const { read, onView } = await boundOver(db, async () => "");
            expect((await read())?.noCollateDefinitions, what).toBe(true);
            for (const sql of statements) await db.runSQL(sql);
            expect(await read(), what).toEqual({
               dialect: "duckdb",
               noDefaultCollation: true,
               noCollateDefinitions: false,
            });
            expect(onView).toEqual([]);
         } finally {
            await db.close();
         }
      }
   });

   it("says that its session may collate where the session sets a default collation", async () => {
      const db = new DuckDBConnection("credible", ":memory:");
      try {
         const { read } = await boundOver(db, async () => "nocase");
         expect(await read()).toEqual({
            dialect: "duckdb",
            noDefaultCollation: false,
            noCollateDefinitions: true,
         });
      } finally {
         await db.close();
      }
   });

   it("records a read that fails as not read, each on its own", async () => {
      const db = new DuckDBConnection("credible", ":memory:");
      try {
         // The session does not answer.
         const lost = await boundOver(db, async () => {
            throw new Error("connect ECONNREFUSED");
         });
         expect(await lost.read()).toEqual({
            dialect: "duckdb",
            noDefaultCollation: false,
            noCollateDefinitions: true,
         });
         // No read of the session is recorded for it.
         const none = await boundOver(db);
         expect(await none.read()).toEqual({
            dialect: "duckdb",
            noDefaultCollation: false,
            noCollateDefinitions: true,
         });
      } finally {
         await db.close();
      }
      // The managed connection does not answer: its database is closed.
      const away = new DuckDBConnection("credible", ":memory:");
      const { read, onView } = await boundOver(away, async () => "");
      await away.close();
      expect(await read()).toEqual({
         dialect: "duckdb",
         noDefaultCollation: true,
         noCollateDefinitions: false,
      });
      expect(onView).toEqual([]);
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
         // Judged, not unread: a later failed read never restores over it.
         expect(fields.get(fieldKey(["bin"]))?.unread).toBeUndefined();
         expect(fields.get(fieldKey(["g"]))?.unread).toBeUndefined();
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
    * The sessions `pg` logs in (every one Publisher's broker opens is a
    * `pg.Client`), and the collation statements sent over them, until
    * `restore()`.
    */
   function countedPool(_pooled: EnvironmentPooledPostgresConnection) {
      const sessions = { count: 0 };
      const probes = { count: 0 };
      const proto = PgClient.prototype as unknown as {
         connect: (...a: unknown[]) => unknown;
         query: (...a: unknown[]) => unknown;
      };
      const connect = proto.connect;
      const query = proto.query;
      proto.connect = function (this: unknown, ...a: unknown[]) {
         sessions.count++;
         return connect.apply(this, a);
      };
      proto.query = function (this: unknown, ...a: unknown[]) {
         if (typeof a[0] === "string" && a[0].includes("pg_collation")) {
            probes.count++;
         }
         return query.apply(this, a);
      };
      const restore = () => {
         proto.connect = connect;
         proto.query = query;
      };
      return { sessions, probes, restore };
   }

   /** Sessions the broker holds open on the spec's database now. */
   const openOn = (name: string) =>
      sessionTotals().find((d) =>
         d.connections.some((c) => c.connection === name),
      )?.open ?? 0;

   it("reads a load's models over one session, each statement once", async () => {
      const pooled = new EnvironmentPooledPostgresConnection({
         name: "pg",
         connectionString: url!,
      });
      let restoreCount = () => {};
      try {
         const conn = pooled as unknown as Connection;
         const models = await packageOver(conn, 4);
         const counted = countedPool(pooled);
         restoreCount = counted.restore;
         const { sessions, probes } = counted;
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
         // Unshared, these four models opened 156 sessions. The broker
         // reuses the session the one model's round opened: at most one more.
         expect(sessions.count).toBeLessThanOrEqual(1);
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
         restoreCount();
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
      // Too many clients: one statement per source, the two defaults, and one for its table.
      const busy = failingWith("53300");
      const round = new CapabilityReadRound();
      const caps = await readStringCapabilities({
         ...m,
         connection: async () => busy.connection,
         round,
      });
      const sources = caps.sources.size;
      expect(busy.sent).toHaveLength(sources + 3);
      expect(round.end()).toEqual([
         {
            connection: "pg",
            statements: sources + 3,
            failed: sources + 3,
            codes: { "53300": sources + 3 },
         },
      ]);
      expect(
         caps.sources.get("s1")!.fields.get(fieldKey(["a"]))?.collation,
      ).toBe("unknown");
      // Not read: a later read of the same model keeps what an earlier one
      // found for it (keepingLastRead).
      expect(caps.sources.get("s1")!.fields.get(fieldKey(["a"]))?.unread).toBe(
         true,
      );
      // A type that takes no collation: each multi-column batch read again alone.
      const uncollatable = failingWith("42804");
      await readStringCapabilities({
         ...m,
         connection: async () => uncollatable.connection,
      });
      expect(uncollatable.sent.length).toBeGreaterThan(sources + 3);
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
         expect(failing.sent).toHaveLength(sources + 3);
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

   it("survives the database ending a session between statements", async () => {
      const pooled = new EnvironmentPooledPostgresConnection({
         name: "pg_ended",
         connectionString: url!,
      });
      const uncaught: unknown[] = [];
      const listen = (err: unknown) => uncaught.push(err);
      process.on("uncaughtException", listen);
      try {
         const io = sharedCatalogIO(pooled as unknown as Connection);
         const [held] = await io.rows(
            "SELECT row_to_json(t) AS row FROM (SELECT pg_backend_pid() AS pid) t",
         );
         // Idle in the pool, as while a model compiles, when ended.
         await pg.runSQL(
            `SELECT row_to_json(t) AS row FROM (SELECT pg_terminate_backend(${Number(held.pid)}) AS k) t`,
         );
         await new Promise((r) => setTimeout(r, 300));
         expect(uncaught).toEqual([]);
         // The ended session is never lent again: the next statement gets
         // another.
         const [next] = await io.rows(
            "SELECT row_to_json(t) AS row FROM (SELECT pg_backend_pid() AS pid, 2 AS again) t",
         );
         expect(Number(next.pid)).not.toBe(Number(held.pid));
         io.release();
      } finally {
         process.off("uncaughtException", listen);
         await pooled.close();
      }
   });

   it("reuses one session across a round's statements, and closes it once idle", async () => {
      const { restore: restoreSettings } = installSettings({
         env: { PUBLISHER_SESSIONS_IDLE_MS: "300" },
      });
      // Another setup makes another group: no session an earlier case left
      // idle serves it.
      const pooled = new EnvironmentPooledPostgresConnection({
         name: "pg_idle",
         connectionString: url!,
         setupSQL: "SET search_path = public",
      });
      const { sessions, restore } = countedPool(pooled);
      const io = sharedCatalogIO(pooled as unknown as Connection);
      try {
         for (let i = 0; i < 5; i++) {
            await io.rows(
               `SELECT row_to_json(t) AS row FROM (SELECT ${i} AS x) t`,
            );
         }
         expect(sessions.count).toBe(1);
         expect(openOn("pg_idle")).toBe(1);
         // Closed once idle: polled, since the idle timer starts only after
         // the session's reset, however long that takes.
         const until = Date.now() + 5_000;
         while (openOn("pg_idle") !== 0 && Date.now() < until) {
            await new Promise((r) => setTimeout(r, 50));
         }
         expect(openOn("pg_idle")).toBe(0);
      } finally {
         io.release();
         restore();
         await pooled.close();
         restoreSettings();
      }
   });

   it("leaves no session state from one statement to the next", async () => {
      const pooled = new EnvironmentPooledPostgresConnection({
         name: "pg_state",
         connectionString: url!,
      });
      try {
         const io = sharedCatalogIO(pooled as unknown as Connection);
         await io.rows(
            "SELECT row_to_json(t) AS row FROM (SELECT set_config('search_path', 'nowhere', false) AS s) t",
         );
         const [after] = await io.rows(
            "SELECT row_to_json(t) AS row FROM (SELECT current_setting('search_path') AS s, current_setting('transaction_read_only') AS ro, current_setting('application_name') AS app) t",
         );
         expect(after.s).not.toBe("nowhere");
         // A catalog read's session is read-only, and names its lane and path.
         expect(after.ro).toBe("on");
         expect(after.app).toBe("malloy-publisher/catalog/collation");
         io.release();
      } finally {
         await pooled.close();
      }
   });

   // At a catalog pool of one, another catalog read waiting for its one
   // session gets it between a round's statements: no round holds a session
   // across them.
   it("lets a waiting catalog read in between a round's statements at a pool of one", async () => {
      const { restore } = installSettings({
         env: { PUBLISHER_SESSIONS_QUERY_POOL_SIZE: "1" },
      });
      const pooled = new EnvironmentPooledPostgresConnection({
         name: "pg_one",
         connectionString: url!,
      });
      try {
         const io = sharedCatalogIO(pooled as unknown as Connection);
         const slow = (i: number) =>
            `SELECT row_to_json(t) AS row FROM (SELECT ${i} AS x, pg_sleep(0.05) AS s) t`;
         await io.rows(slow(0));
         let answeredAt = 0;
         // A catalog read, so it waits on the round's own pool.
         const query = inMetadataLane("schema", () =>
            pooled.runSQL("SELECT 1 AS y"),
         ).then(() => {
            answeredAt = Date.now();
         });
         for (let i = 1; i <= 12; i++) await io.rows(slow(i));
         const roundEnded = Date.now();
         await query;
         io.release();
         expect(answeredAt).toBeGreaterThan(0);
         expect(answeredAt).toBeLessThan(roundEnded);
      } finally {
         await pooled.close();
         restore();
      }
   });

   // Two rounds on a cap of one: each statement takes the one session in
   // turn, and the broker reuses it, so the two log in once between them.
   it("keeps two rounds at a cap of one on one session", async () => {
      const { restore: restoreSettings } = installSettings({
         env: { PUBLISHER_SESSIONS_QUERY_POOL_SIZE: "1" },
      });
      const pooled = new EnvironmentPooledPostgresConnection({
         name: "pg_rounds",
         connectionString: url!,
      });
      const { sessions, restore } = countedPool(pooled);
      try {
         const statements = 20;
         const round = async (tag: string) => {
            const io = sharedCatalogIO(pooled as unknown as Connection);
            for (let i = 0; i < statements; i++) {
               await io.rows(
                  `SELECT row_to_json(t) AS row FROM (SELECT '${tag}${i}' AS x) t`,
               );
            }
            io.release();
         };
         await Promise.all([round("a"), round("b")]);
         expect(sessions.count).toBeLessThanOrEqual(1);
      } finally {
         restore();
         await pooled.close();
         restoreSettings();
      }
   });
});
