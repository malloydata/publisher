// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { ModelFacts } from "../../../model/version_facts";
import { runInternalSQL } from "../../../duckdb/duckdb_lockdown";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import { type Connection, SingleConnectionRuntime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { gateReadsOfQuery } from "../../reads/gate_reads";
import { equalityOnlyExpr } from "../../reads/string_uses";
import { resultReadsOfQuery } from "../../reads/result_reads";
import { catalogIO } from "./catalog_io";
import { lookupStoredRefusal } from "../admission_lookup";
import {
   readStringCapabilities,
   recordStringCapabilities,
} from "../source_capability";
import { captureDatabaseContract } from "../../run/column_contract_capture";
import { type Binding, makeSnapshot } from "../../domain/binding";
import { DUCKDB_COLLATION } from "./duckdb";
import { POSTGRES_COLLATION } from "./postgres";
import { unfinalizedPostgresSQL } from "../../domain/collation";

/** The reads over a connection, through the I/O `collation/catalog_io.ts` builds. */
const duckdbCollation = (c: Connection, sql: string) =>
   DUCKDB_COLLATION.sourceColumns(catalogIO(c), sql);
const duckdbTableCollation = (c: Connection, path: string) =>
   DUCKDB_COLLATION.storedTable(catalogIO(c), path);
const postgresCollation = (c: Connection, sql: string) =>
   POSTGRES_COLLATION.sourceColumns(catalogIO(c), sql);
const postgresTableCollation = (c: Connection, path: string) =>
   POSTGRES_COLLATION.storedTable(catalogIO(c), path);

describe("a DuckDB source's string comparison", () => {
   it("is binary with no collation set or written, and unknown with one", async () => {
      const db = new DuckDBConnection("duckdb", ":memory:");
      try {
         const c = db as unknown as Connection;
         expect(await duckdbCollation(c, "SELECT 'a' AS probe_value")).toBe(
            "binary",
         );
         // A COLLATE in the source's own SQL.
         expect(
            await duckdbCollation(
               c,
               "SELECT 'a' COLLATE NOCASE AS probe_value",
            ),
         ).toBe("unknown");
         // A COLLATE in any table the instance holds.
         await db.runSQL("CREATE TABLE ci_t (r VARCHAR COLLATE NOCASE)");
         expect(await duckdbCollation(c, "SELECT 'a' AS probe_value")).toBe(
            "unknown",
         );
      } finally {
         // In-memory DuckDB instances can be shared within a process.
         await db.runSQL("SET default_collation = ''").catch(() => {});
         await db
            .runSQL(
               "DROP TABLE IF EXISTS ci_t; DROP TABLE IF EXISTS t_plain; DROP TABLE IF EXISTS t_alter",
            )
            .catch(() => {});
         await db.close();
      }
   });

   it("is unknown when a macro returns a collated value", async () => {
      const db = new DuckDBConnection("duckdb", ":memory:");
      try {
         await db.runSQL(
            "CREATE MACRO gate_ci(x) AS CAST(x AS VARCHAR) COLLATE NOCASE",
         );
         expect(
            await duckdbCollation(
               db as unknown as Connection,
               "SELECT gate_ci('a') AS probe_value",
            ),
         ).toBe("unknown");
      } finally {
         await db.runSQL("DROP MACRO IF EXISTS gate_ci").catch(() => {});
         await db.close();
      }
   });

   it("reads a default_collation set before the instance's configuration was locked", async () => {
      // As the lockdown leaves an operator's connection: its setupSQL ran,
      // then the configuration was locked. Reading the setting still works;
      // only a SET is refused.
      const db = new DuckDBConnection({
         name: "duckdb",
         databasePath: ":memory:",
         setupSQL: "SET default_collation = 'nocase'",
         lockConfiguration: true,
      } as never);
      try {
         await expect(db.runSQL("SET default_collation = ''")).rejects.toThrow(
            /locked/,
         );
         const [row] = (
            await runInternalSQL(
               db,
               "SELECT current_setting('default_collation') AS c",
            )
         ).rows;
         expect(row.c).toBe("nocase");
         expect(
            await duckdbCollation(
               db as unknown as Connection,
               "SELECT 'a' AS probe_value",
            ),
         ).toBe("unknown");
         expect(
            await duckdbTableCollation(
               db as unknown as Connection,
               "t_missing",
            ),
         ).toBe("unknown");
      } finally {
         await db.close();
      }
   });

   it("is unknown under an instance default_collation", async () => {
      const db = new DuckDBConnection("duckdb", ":memory:");
      try {
         await db.runSQL("SET default_collation = 'nocase'");
         expect(
            await duckdbCollation(
               db as unknown as Connection,
               "SELECT 'a' AS probe_value",
            ),
         ).toBe("unknown");
      } finally {
         // In-memory DuckDB instances can be shared within a process.
         await db.runSQL("SET default_collation = ''").catch(() => {});
         await db
            .runSQL(
               "DROP TABLE IF EXISTS ci_t; DROP TABLE IF EXISTS t_plain; DROP TABLE IF EXISTS t_alter",
            )
            .catch(() => {});
         await db.close();
      }
   });
});

describe("a stored table's own collation", () => {
   it("is binary for a plain DuckDB table, and unknown once a column is altered to NOCASE, under a default_collation, or for a table the catalog does not list", async () => {
      const db = new DuckDBConnection("duckdb", ":memory:");
      try {
         const c = db as unknown as Connection;
         await db.runSQL("CREATE TABLE t_plain (r VARCHAR)");
         await db.runSQL("CREATE TABLE t_alter (r VARCHAR)");
         expect(await duckdbTableCollation(c, '"main"."t_plain"')).toBe(
            "binary",
         );
         await db.runSQL(
            "ALTER TABLE t_alter ALTER COLUMN r SET DATA TYPE VARCHAR COLLATE NOCASE",
         );
         expect(await duckdbTableCollation(c, "t_alter")).toBe("unknown");
         expect(await duckdbTableCollation(c, "t_missing")).toBe("unknown");
         await db.runSQL("SET default_collation = 'nocase'");
         expect(await duckdbTableCollation(c, "t_plain")).toBe("unknown");
      } finally {
         // In-memory DuckDB instances can be shared within a process.
         await db.runSQL("SET default_collation = ''").catch(() => {});
         await db
            .runSQL(
               "DROP TABLE IF EXISTS ci_t; DROP TABLE IF EXISTS t_plain; DROP TABLE IF EXISTS t_alter",
            )
            .catch(() => {});
         await db.close();
      }
   });
});

describe("an equality-only comparison", () => {
   it("is =, !=, in and is null over fields, givens and literals, and nothing else", () => {
      const f = { node: "field", path: ["r"] };
      const g = { node: "given", id: "X" };
      const eq = (node: string, r: unknown = g) => ({
         node,
         kids: { left: f, right: r },
      });
      expect(equalityOnlyExpr(eq("="))).toBe(true);
      expect(equalityOnlyExpr(eq("!="))).toBe(true);
      expect(
         equalityOnlyExpr({
            node: "and",
            kids: { left: eq("="), right: { node: "is-not-null", e: f } },
         }),
      ).toBe(true);
      expect(equalityOnlyExpr(eq("<"))).toBe(false);
      expect(equalityOnlyExpr(eq("like", { node: "stringLiteral" }))).toBe(
         false,
      );
      expect(
         equalityOnlyExpr({
            node: "=",
            kids: { left: { node: "function_call", kids: {} }, right: g },
         }),
      ).toBe(false);
   });
});

describe("a Postgres probe's SQL", () => {
   it("reads the stage Malloy's final stage wraps, and leaves other SQL alone", () => {
      const stage = `WITH __stage0 AS (\n  SELECT \n     (base."c") as "probe_value"\n  FROM t as base\n  LIMIT 1\n)\n`;
      expect(
         unfinalizedPostgresSQL(
            `${stage}SELECT row_to_json(finalStage) as row FROM __stage0 AS finalStage`,
         ),
      ).toBe(`${stage}SELECT * FROM __stage0`);
      const plain = "SELECT c AS probe_value FROM t";
      expect(unfinalizedPostgresSQL(plain)).toBe(plain);
   });
});

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!url)("a Postgres column's collation", () => {
   let pg: PostgresConnection;
   beforeAll(async () => {
      pg = new PostgresConnection(
         "pg",
         () => ({}),
         async () => ({
            connectionString: url,
         }),
      );
      await pg.runSQL(`DROP TABLE IF EXISTS gate_coll_t`);
      await pg.runSQL(
         `DO $$ BEGIN CREATE COLLATION IF NOT EXISTS gate_ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false); EXCEPTION WHEN others THEN NULL; END $$`,
      );
      await pg.runSQL(
         `CREATE TABLE gate_coll_t (c_bin text COLLATE "C", c_def text, c_ci text COLLATE gate_ci)`,
      );
      await pg.runSQL(`INSERT INTO gate_coll_t VALUES ('a', 'a', 'a')`);
   });
   afterAll(async () => {
      await pg.runSQL(`DROP TABLE IF EXISTS gate_coll_t`);
      await pg.close();
   });

   const of = (col: string) =>
      postgresCollation(
         pg as unknown as Connection,
         `SELECT ${col} AS probe_value FROM gate_coll_t`,
      );

   it("is binary under C, deterministic under the default, and unknown under a nondeterministic collation", async () => {
      expect(await of("c_bin")).toBe("binary");
      expect(["deterministic", "binary"]).toContain(await of("c_def"));
      expect(await of("c_ci")).toBe("unknown");
   });

   it("reads a table's columns: unknown once one is nondeterministic", async () => {
      await pg.runSQL(`DROP TABLE IF EXISTS gate_coll_c`);
      await pg.runSQL(
         `CREATE TABLE gate_coll_c (c_bin text COLLATE "C", n int)`,
      );
      expect(
         await postgresTableCollation(
            pg as unknown as Connection,
            "gate_coll_c",
         ),
      ).toBe("binary");
      await pg.runSQL(
         `ALTER TABLE gate_coll_c ALTER COLUMN c_bin TYPE text COLLATE gate_ci`,
      );
      expect(
         await postgresTableCollation(
            pg as unknown as Connection,
            "gate_coll_c",
         ),
      ).toBe("unknown");
      await pg.runSQL(`DROP TABLE gate_coll_c`);
   });

   it("judges a database created with an ICU default deterministic, never binary", async () => {
      const icu = new PostgresConnection(
         "pg_icu",
         () => ({}),
         async () => ({
            connectionString: url!.replace(/\/[^/]*$/, "/gate_icu"),
         }),
      );
      await pg
         .runSQL(
            `CREATE DATABASE gate_icu LOCALE_PROVIDER icu ICU_LOCALE 'und' LOCALE 'C' TEMPLATE template0`,
         )
         .catch(() => {});
      try {
         await icu.runSQL(`DROP TABLE IF EXISTS t_icu`);
         await icu.runSQL(`CREATE TABLE t_icu (c text)`);
         expect(
            await postgresCollation(
               icu as unknown as Connection,
               `SELECT c AS probe_value FROM t_icu`,
            ),
         ).toBe("deterministic");
         expect(
            await postgresTableCollation(icu as unknown as Connection, "t_icu"),
         ).toBe("deterministic");
      } finally {
         await icu.close();
      }
   });

   it("reads a column through a query Malloy compiled, as the probe sends it", async () => {
      const { sql } = await new SingleConnectionRuntime({ connection: pg })
         .loadModel(`source: s is pg.table('public.gate_coll_t')`)
         .loadQuery("run: s -> { select: probe_value is c_bin; limit: 1 }")
         .getPreparedResult();
      // Malloy wraps a Postgres query's rows as one JSON column, which has
      // no `probe_value` to read: the reader takes the stage off itself, so
      // the query as compiled and with its stage off read alike.
      expect(await postgresCollation(pg as unknown as Connection, sql)).toBe(
         "binary",
      );
      expect(unfinalizedPostgresSQL(sql)).not.toBe(sql);
      expect(
         await postgresCollation(
            pg as unknown as Connection,
            unfinalizedPostgresSQL(sql),
         ),
      ).toBe("binary");
   });

   it("reads a column without running the source", async () => {
      // The WHERE raises only if the source runs (c_bin holds 'a').
      const failing = (col: string) =>
         `SELECT ${col} AS probe_value FROM gate_coll_t WHERE c_bin::int = 1`;
      const conn = pg as unknown as Connection;
      await expect(pg.runSQL(failing("c_bin"))).rejects.toThrow();
      expect(await postgresCollation(conn, failing("c_bin"))).toBe("binary");
      expect(["deterministic", "binary"]).toContain(
         await postgresCollation(conn, failing("c_def")),
      );
      expect(await postgresCollation(conn, failing("c_ci"))).toBe("unknown");
      expect(
         typeof (await POSTGRES_COLLATION.collationIdentity(
            catalogIO(conn),
            failing("c_bin"),
         )),
      ).toBe("string");
   });

   it("reads an empty source's column too", async () => {
      expect(
         await postgresCollation(
            pg as unknown as Connection,
            `SELECT c_bin AS probe_value FROM gate_coll_t WHERE false`,
         ),
      ).toBe("binary");
   });
});

/**
 * A gate over a dimension computed from a string column compares that
 * column, so the bind records the column's collation for the dimension
 * (`postgresFields`), though the gate names only the dimension: through a
 * rename of it, a nested dimension, and a join. A database table built in
 * the source's warehouse keeps that collation, so it is kept while it holds
 * the column under the source's own collation, and refused once the column
 * is altered to another; under the database's default and under a C one.
 */
describe.skipIf(!url)(
   "a Postgres gate over a dimension computed from a string, over a database table",
   () => {
      const MODEL = (
         table: string,
      ) => `##! experimental { givens access_modifiers composite_sources }
given: FLAG :: boolean
source: rows is pg.table('public.${table}') extend {
  primary_key: id
  dimension:
    late is region > 'M'
    is_n is region = 'n'
    is_n2 is is_n
}
#(access_filter) late = $FLAG
source: g_late is rows extend {}
#(access_filter) is_n = $FLAG
source: g_is_n is rows extend {}
#(access_filter) is_n2 = $FLAG
source: g_nested is rows extend {}
#(access_filter) r.is_n = $FLAG
source: g_join is pg.table('public.${table}') extend {
  primary_key: id
  join_one: r is rows on id = r.id
}
source: comp is compose(rows, rows extend { except: id })
source: c_late is comp extend { where: late }
source: c_is_n is comp extend { where: is_n }
source: c_nested is comp extend {
  dimension: l2 is late and id > 0
  where: l2
}
`;
      const TABLES = [
         "gate_der_ci",
         "gate_der_c",
         "gate_der_ci_st",
         "gate_der_ci_alt",
         "gate_der_ci_join",
         "gate_der_ci_join_alt",
      ];
      const conns: PostgresConnection[] = [];
      const connect = (db: string | undefined) => {
         const c = new PostgresConnection(
            "pg",
            () => ({}),
            async () => ({
               connectionString:
                  db === undefined ? url : url!.replace(/\/[^/]*$/, `/${db}`),
            }),
         );
         conns.push(c);
         return c;
      };
      let def: PostgresConnection;
      let cdb: PostgresConnection;

      beforeAll(async () => {
         def = connect(undefined);
         await def
            .runSQL(
               `CREATE DATABASE gate_cdef LOCALE 'C' ENCODING 'UTF8' TEMPLATE template0`,
            )
            .catch(() => {});
         cdb = connect("gate_cdef");
         for (const pg of [def, cdb]) {
            await pg.runSQL(
               `DO $$ BEGIN CREATE COLLATION IF NOT EXISTS gate_ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false); EXCEPTION WHEN others THEN NULL; END $$`,
            );
            for (const t of TABLES)
               await pg.runSQL(`DROP TABLE IF EXISTS ${t}`);
            for (const [t, collate] of [
               ["gate_der_ci", "gate_ci"],
               ["gate_der_c", '"C"'],
            ]) {
               await pg.runSQL(
                  `CREATE TABLE ${t} (id int, region text COLLATE ${collate})`,
               );
               await pg.runSQL(
                  `INSERT INTO ${t} VALUES (1,'a'),(2,'B'),(3,'m'),(4,'N'),(5,'z')`,
               );
            }
            // As a build writes them: CREATE TABLE AS keeps each column's
            // collation, and a join's column is flattened under its path.
            await pg.runSQL(
               `CREATE TABLE gate_der_ci_st AS SELECT * FROM gate_der_ci`,
            );
            await pg.runSQL(
               `CREATE TABLE gate_der_ci_join AS SELECT g.id, r.region AS r__region FROM gate_der_ci g JOIN gate_der_ci r ON r.id = g.id`,
            );
            // Altered after the build to another collation.
            await pg.runSQL(
               `CREATE TABLE gate_der_ci_alt AS SELECT * FROM gate_der_ci`,
            );
            await pg.runSQL(
               `ALTER TABLE gate_der_ci_alt ALTER COLUMN region TYPE text COLLATE "C"`,
            );
            await pg.runSQL(
               `CREATE TABLE gate_der_ci_join_alt AS SELECT * FROM gate_der_ci_join`,
            );
            await pg.runSQL(
               `ALTER TABLE gate_der_ci_join_alt ALTER COLUMN r__region TYPE text COLLATE "C"`,
            );
         }
      });
      afterAll(async () => {
         for (const c of conns) {
            for (const t of TABLES) {
               await c.runSQL(`DROP TABLE IF EXISTS ${t}`).catch(() => {});
            }
            await c.close();
         }
      });

      /** The stored side's refusal of `stored`, a database table of `source`. */
      const refusal = async (
         pg: PostgresConnection,
         source: string,
         stored: string,
      ) => {
         const runtime = new SingleConnectionRuntime({ connection: pg });
         const materializer = runtime.loadModel(MODEL("gate_der_ci"));
         const q = materializer.loadQuery(
            `run: ${source} -> { group_by: id; order_by: id }`,
         );
         const reads = await gateReadsOfQuery(q as never);
         // Looked up over what a bind records of the model, and the contract
         // a build captures of the table.
         const kept = new ModelFacts();
         recordStringCapabilities(
            kept,
            await readStringCapabilities({
               modelDef: (await materializer.getModel())._modelDef,
               load: (text) => materializer.loadQuery(text),
               connection: async () => pg,
               givens: { FLAG: true },
            }),
         );
         const contract = await captureDatabaseContract({
            connection: pg,
            tableName: stored,
            physicalTableName: stored,
         });
         return lookupStoredRefusal({
            tables: [
               { tier: "database", tablePath: stored, virtualHandle: "t" },
            ],
            authorRunnable: q as never,
            kept,
            reads,
            bind: makeSnapshot([], {}, undefined, new Map([["t", contract]])),
         });
      };

      it("keeps a table holding the column under the source's own nondeterministic collation, through each dimension", async () => {
         for (const pg of [def, cdb]) {
            for (const s of ["g_late", "g_is_n", "g_nested"]) {
               expect(
                  await refusal(pg, s, "gate_der_ci_st"),
                  s,
               ).toBeUndefined();
            }
            expect(
               await refusal(pg, "g_join", "gate_der_ci_join"),
            ).toBeUndefined();
         }
      });

      it("refuses a table whose column was altered to another collation, through each dimension", async () => {
         for (const pg of [def, cdb]) {
            for (const s of ["g_late", "g_is_n", "g_nested"]) {
               expect(await refusal(pg, s, "gate_der_ci_alt"), s).toBeDefined();
            }
            expect(
               await refusal(pg, "g_join", "gate_der_ci_join_alt"),
            ).toBeDefined();
         }
      });

      it("refuses a scope through a composite's dimension, which names no column a bind could read", async () => {
         // A composite's field is resolved per member when the query
         // compiles, so its expression names no column a probe could read.
         for (const pg of [def, cdb]) {
            for (const s of ["c_late", "c_is_n", "c_nested"]) {
               expect(await refusal(pg, s, "gate_der_ci_st"), s).toBeDefined();
            }
         }
      });
   },
);

/**
 * A database table in Postgres sits in its source's own warehouse: a scope
 * the absolute rule declines (an ordering under a non-C collation) is still
 * kept when every stored column it reads has its source's own collation, by
 * every name the column goes by, and the table's connection has the
 * source's default. A column altered after the build, or a connection to
 * another database whose same-named collation is defined otherwise, refuses.
 */
describe.skipIf(!url)(
   "a Postgres database table under its source's own collation",
   () => {
      const MODEL = `
source: s is pg.table('public.dsc_src') extend { where: region > 'M' }
source: s_eq is pg.table('public.dsc_src') extend { where: region = 'n' }
source: s_ren is pg.table('public.dsc_src') extend {
  rename: reg is region
  where: reg > 'M'
}
source: s_join is pg.table('public.dsc_base') extend {
  join_one: u is pg.table('public.dsc_src') on u.id = id
  where: u.region > 'M'
}
`;
      const conns: PostgresConnection[] = [];
      const connect = (db?: string) => {
         const c = new PostgresConnection(
            "pg",
            () => ({}),
            async () => ({
               connectionString:
                  db === undefined ? url : url!.replace(/\/[^/]*$/, `/${db}`),
            }),
         );
         conns.push(c);
         return c;
      };
      let pg: PostgresConnection;
      let other: PostgresConnection;
      const ci = (name: string, deterministic: boolean, locale: string) =>
         `DO $$ BEGIN CREATE COLLATION IF NOT EXISTS ${name} (provider = icu, locale = '${locale}', deterministic = ${deterministic}); EXCEPTION WHEN others THEN NULL; END $$`;

      beforeAll(async () => {
         pg = connect();
         await pg.runSQL(`CREATE DATABASE dsc_other`).catch(() => {});
         other = connect("dsc_other");
         await pg.runSQL(ci("gate_ci", false, "und-u-ks-level2"));
         // The same name in another database, defined otherwise.
         await other.runSQL(ci("gate_ci", true, "und"));
         for (const c of [pg, other]) {
            for (const t of [
               "dsc_src",
               "dsc_base",
               "dsc_st",
               "dsc_alt",
               "dsc_join",
               "dsc_none",
            ]) {
               await c.runSQL(`DROP TABLE IF EXISTS ${t}`);
            }
         }
         await pg.runSQL(
            `CREATE TABLE dsc_src (id int, region text COLLATE gate_ci)`,
         );
         await pg.runSQL(
            `INSERT INTO dsc_src VALUES (1,'a'),(2,'B'),(3,'m'),(4,'N'),(5,'z')`,
         );
         await pg.runSQL(`CREATE TABLE dsc_base AS SELECT id FROM dsc_src`);
         await pg.runSQL(`CREATE TABLE dsc_none (id int, other text)`);
         // As a build writes them: CREATE TABLE AS keeps each column's collation.
         await pg.runSQL(`CREATE TABLE dsc_st AS SELECT * FROM dsc_src`);
         await pg.runSQL(`CREATE TABLE dsc_alt AS SELECT * FROM dsc_src`);
         await pg.runSQL(
            `ALTER TABLE dsc_alt ALTER COLUMN region TYPE text COLLATE "C"`,
         );
         await pg.runSQL(
            `CREATE TABLE dsc_join AS SELECT b.id, u.region AS u__region FROM dsc_base b JOIN dsc_src u ON u.id = b.id`,
         );
         await other.runSQL(
            `CREATE TABLE dsc_st (id int, region text COLLATE gate_ci)`,
         );
      });
      afterAll(async () => {
         for (const t of [
            "dsc_src",
            "dsc_base",
            "dsc_st",
            "dsc_alt",
            "dsc_join",
            "dsc_none",
         ]) {
            await pg.runSQL(`DROP TABLE IF EXISTS ${t}`).catch(() => {});
         }
         for (const c of conns) await c.close();
         const admin = connect();
         await admin
            .runSQL(`DROP DATABASE IF EXISTS dsc_other WITH (FORCE)`)
            .catch(() => {});
         await admin.close();
      });

      const refusal = async (
         source: string,
         tablePaths: string | readonly string[],
         connectionName?: string,
         kind?: string,
      ) => {
         const paths =
            typeof tablePaths === "string" ? [tablePaths] : tablePaths;
         const runtime = new SingleConnectionRuntime({ connection: pg });
         const materializer = runtime.loadModel(MODEL);
         const author = materializer.loadQuery(
            `run: ${source} -> { group_by: id }`,
         );
         const reads = await gateReadsOfQuery(author as never);
         // Looked up over the contract a build captures of the table and
         // what a bind records of the source.
         const kept = new ModelFacts();
         recordStringCapabilities(
            kept,
            await readStringCapabilities({
               modelDef: (await materializer.getModel())._modelDef,
               load: (q) => materializer.loadQuery(q),
               connection: async (name) => (name === "other" ? other : pg),
            }),
         );
         const contracts = new Map<
            string,
            Awaited<ReturnType<typeof captureDatabaseContract>>
         >();
         for (const [i, p] of paths.entries()) {
            const contract = await captureDatabaseContract({
               connection: connectionName === "other" ? other : pg,
               tableName: p,
               physicalTableName: p,
            }).catch(() => undefined);
            if (contract) contracts.set(`t${i}`, contract);
         }
         return lookupStoredRefusal({
            tables: paths.map((p, i) => ({
               tier: "database" as const,
               tablePath: p,
               virtualHandle: `t${i}`,
               ...(connectionName ? { connectionName } : {}),
               ...(kind ? { kind } : {}),
            })),
            authorRunnable: author as never,
            kept,
            reads,
            bind: makeSnapshot(
               [],
               {},
               undefined,
               contracts.size > 0 ? contracts : undefined,
            ),
         });
      };

      it("keeps an ordering and an equality over a column built under the source's own collation", async () => {
         expect(await refusal("s", "dsc_st")).toBeUndefined();
         expect(await refusal("s_eq", "dsc_st")).toBeUndefined();
      });

      it("maps a renamed column and a flattened join column to the stored ones", async () => {
         expect(await refusal("s_ren", "dsc_st")).toBeUndefined();
         expect(await refusal("s_join", "dsc_join")).toBeUndefined();
      });

      it("refuses a column altered to another collation after the build", async () => {
         expect(await refusal("s", "dsc_alt")).toBeDefined();
         expect(await refusal("s_ren", "dsc_alt")).toBeDefined();
      });

      // A read names its column, not the table that holds it: when two
      // tables an answer reads hold `region` under different collations,
      // the one read may be either, so both are compared. Matching by name
      // alone kept whichever table came last, and admitted `dsc_alt`'s
      // `C` column as the source's own whenever `dsc_st` followed it.
      it("refuses a column two tables read hold under different collations, in either order", async () => {
         expect(await refusal("s", ["dsc_alt", "dsc_st"])).toBeDefined();
         expect(await refusal("s", ["dsc_st", "dsc_alt"])).toBeDefined();
         expect(await refusal("s", ["dsc_st", "dsc_st"])).toBeUndefined();
      });

      it("refuses a table on another database whose same-named collation differs", async () => {
         expect(await refusal("s", "dsc_st", "other")).toBeDefined();
      });

      it("refuses a table that does not hold a column the scope reads", async () => {
         expect(await refusal("s_join", "dsc_none")).toBeDefined();
         expect(await refusal("s", "dsc_none")).toBeDefined();
      });

      it("passes over a rollup's base's own where: column, which its build applied", async () => {
         // `s`'s own `where: region > 'M'`: a rollup of `s` is built with it
         // applied, so its table holds no `region`.
         expect(
            await refusal("s", "dsc_none", undefined, "rollup"),
         ).toBeUndefined();
      });

      it("judges an inline extend that adds no where: or gate as the source it extends", async () => {
         expect(
            await refusal("s extend { dimension: z is 1 }", "dsc_st"),
         ).toBeUndefined();
         expect(
            await refusal("s extend { dimension: z is 1 }", "dsc_alt"),
         ).toBeDefined();
         // A `where:` of its own: no named source reads its rows.
         expect(
            await refusal("s extend { where: id > 0 }", "dsc_st"),
         ).toBeDefined();
      });
   },
);

/**
 * A database rollup over a query-shaped base reads the base's columns
 * through the base's own pipeline, with no path from the entry point. Such a
 * column is judged by the contract of the stored upstream it passes through,
 * as an entry path is by its source's recorded field, when it is a plain read
 * of that upstream's column, the upstream's table is on the source's own
 * connection with a contract, and the rollup's entry records its build read
 * that table (`builtFrom`). Anything else still refuses.
 */
describe.skipIf(!url)(
   "a Postgres database rollup reading a column through a query-shaped base",
   () => {
      const MODEL = `
source: up is pg.table('public.ew_src')
source: ids is pg.table('public.ew_ids')
source: shadow is pg.table('public.ew_shadow')
source: base is up -> { group_by: region, id }
source: base_upper is up -> { group_by: region_u is upper(region), id }
source: base_join is ids extend { join_one: u is up on u.id = id } -> {
  group_by: u.region, id
}
`;
      let pg: PostgresConnection;
      const TABLES = [
         "ew_src",
         "ew_ids",
         "ew_up",
         "ew_roll",
         "ew_roll_alt",
         "ew_roll_upper",
         "ew_shadow",
      ];

      beforeAll(async () => {
         pg = new PostgresConnection(
            "pg",
            () => ({}),
            async () => ({ connectionString: url }),
         );
         await pg.runSQL(
            `DO $$ BEGIN CREATE COLLATION IF NOT EXISTS gate_ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false); EXCEPTION WHEN others THEN NULL; END $$`,
         );
         for (const t of TABLES) await pg.runSQL(`DROP TABLE IF EXISTS ${t}`);
         await pg.runSQL(
            `CREATE TABLE ew_src (id int, region text COLLATE gate_ci)`,
         );
         await pg.runSQL(
            `INSERT INTO ew_src VALUES (1,'a'),(2,'A'),(3,'b'),(4,'B')`,
         );
         await pg.runSQL(`CREATE TABLE ew_ids AS SELECT id FROM ew_src`);
         // Another source with a same-named column, which no drift reaches.
         await pg.runSQL(`CREATE TABLE ew_shadow AS SELECT * FROM ew_src`);
         // As builds write them: CREATE TABLE AS keeps each column's
         // collation, the upstream's table from its source and the rollup's
         // from the upstream's table.
         await pg.runSQL(`CREATE TABLE ew_up AS SELECT * FROM ew_src`);
         await pg.runSQL(
            `CREATE TABLE ew_roll AS SELECT region, count(*) AS n FROM ew_up GROUP BY region`,
         );
         await pg.runSQL(`CREATE TABLE ew_roll_alt AS SELECT * FROM ew_roll`);
         await pg.runSQL(
            `ALTER TABLE ew_roll_alt ALTER COLUMN region TYPE text COLLATE "C"`,
         );
         await pg.runSQL(
            `CREATE TABLE ew_roll_upper AS SELECT upper(region) AS region_u, count(*) AS n FROM ew_up GROUP BY 1`,
         );
      });
      afterAll(async () => {
         for (const t of TABLES) {
            await pg.runSQL(`DROP TABLE IF EXISTS ${t}`).catch(() => {});
         }
         await pg.close();
      });

      const refusal = async (
         query: string,
         options: {
            rollup?: string;
            builtFrom?: boolean;
            upstreamContract?: boolean;
            upstreamConnection?: string;
            resolveUpstream?: boolean;
            /** Runs before the bind's reads of the source: a change since the builds. */
            beforeBind?: () => Promise<void>;
            /** The upstream binding's name, when it is not `up`'s. */
            bindName?: string;
         } = {},
      ) => {
         const runtime = new SingleConnectionRuntime({ connection: pg });
         const materializer = runtime.loadModel(MODEL);
         const modelDef = (await materializer.getModel())._modelDef as {
            contents: Record<string, { sourceID?: string }>;
         };
         const upID = modelDef.contents.up.sourceID!;
         const author = materializer.loadQuery(query);
         const reads = await resultReadsOfQuery(
            author as never,
            new Set(["the_rollup@m"]),
            {
               fromStage: 0,
               ...(options.resolveUpstream === false
                  ? {}
                  : { upstreams: new Set([upID]) }),
            },
         );
         await options.beforeBind?.();
         const kept = new ModelFacts();
         recordStringCapabilities(
            kept,
            await readStringCapabilities({
               modelDef: modelDef as never,
               load: (q) => materializer.loadQuery(q),
               connection: async () => pg,
            }),
         );
         const contract = (table: string) =>
            captureDatabaseContract({
               connection: pg,
               tableName: table,
               physicalTableName: table,
            });
         const rollup = options.rollup ?? "ew_roll";
         const contracts = new Map([["r", await contract(rollup)]]);
         if (options.upstreamContract !== false) {
            contracts.set("u", await contract("ew_up"));
         }
         const upstream: Binding = {
            kind: "persist",
            tier: "database",
            sourceName: options.bindName ?? "up",
            sourceIDs: [upID],
            connectionName: options.upstreamConnection ?? "pg",
            virtualHandle: "u",
            tablePath: "ew_up",
            schema: [],
         };
         return lookupStoredRefusal({
            tables: [
               {
                  tier: "database",
                  tablePath: rollup,
                  virtualHandle: "r",
                  kind: "rollup",
               } as never,
            ],
            authorRunnable: author as never,
            kept,
            reads: reads?.grouped,
            bind: makeSnapshot(
               [upstream],
               {
                  r: {
                     tableName: rollup,
                     ...(options.builtFrom === false
                        ? {}
                        : {
                             builtFrom: [
                                {
                                   sourceEntityId: "u",
                                   physicalTableName: "ew_up",
                                   builtAt: "2026-01-01T00:00:00.000Z",
                                },
                             ],
                          }),
                  },
                  u: { tableName: "ew_up" },
               },
               undefined,
               contracts,
            ),
         });
      };

      it("keeps a plain read of the upstream's column, held under the upstream's recorded collation", async () => {
         expect(
            await refusal("run: base -> { group_by: region }"),
         ).toBeUndefined();
      });

      it("refuses a rollup whose column moved to another collation than the upstream records", async () => {
         expect(
            await refusal("run: base -> { group_by: region }", {
               rollup: "ew_roll_alt",
            }),
         ).toBeDefined();
      });

      it("refuses when a record is missing: no builtFrom, or no upstream contract", async () => {
         expect(
            await refusal("run: base -> { group_by: region }", {
               builtFrom: false,
            }),
         ).toBeDefined();
         expect(
            await refusal("run: base -> { group_by: region }", {
               upstreamContract: false,
            }),
         ).toBeDefined();
      });

      it("refuses an upstream on another connection, and one it cannot resolve", async () => {
         expect(
            await refusal("run: base -> { group_by: region }", {
               upstreamConnection: "other",
            }),
         ).toBeDefined();
         expect(
            await refusal("run: base -> { group_by: region }", {
               resolveUpstream: false,
            }),
         ).toBeDefined();
      });

      // The stored contracts agree with each other, but live now compares
      // the source's column under another collation: the rollup's order is
      // no longer live's.
      it("refuses once the upstream's source column is re-collated after the builds", async () => {
         try {
            expect(
               await refusal("run: base -> { group_by: region }", {
                  beforeBind: () =>
                     pg.runSQL(
                        `ALTER TABLE ew_src ALTER COLUMN region TYPE text COLLATE "C"`,
                     ) as Promise<never>,
               }),
            ).toBeDefined();
         } finally {
            await pg.runSQL(
               `ALTER TABLE ew_src ALTER COLUMN region TYPE text COLLATE gate_ci`,
            );
         }
         expect(
            await refusal("run: base -> { group_by: region }"),
         ).toBeUndefined();
      });

      // The live field is the one the column resolved to (by its sourceID),
      // whatever source the binding's name names.
      it("judges the upstream by its sourceID, not by the binding's name", async () => {
         try {
            expect(
               await refusal("run: base -> { group_by: region }", {
                  bindName: "shadow",
                  beforeBind: () =>
                     pg.runSQL(
                        `ALTER TABLE ew_src ALTER COLUMN region TYPE text COLLATE "C"`,
                     ) as Promise<never>,
               }),
            ).toBeDefined();
         } finally {
            await pg.runSQL(
               `ALTER TABLE ew_src ALTER COLUMN region TYPE text COLLATE gate_ci`,
            );
         }
         expect(
            await refusal("run: base -> { group_by: region }", {
               bindName: "nope",
            }),
         ).toBeUndefined();
      });

      it("refuses a column an expression computes, and one a join reaches", async () => {
         expect(
            await refusal("run: base_upper -> { group_by: region_u }", {
               rollup: "ew_roll_upper",
            }),
         ).toBeDefined();
         expect(
            await refusal("run: base_join -> { group_by: region }"),
         ).toBeDefined();
      });
   },
);
