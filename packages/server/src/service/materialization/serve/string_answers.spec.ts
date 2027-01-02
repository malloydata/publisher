// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How a version's sources compare strings, asked when it is bound: what is asked,
 * what holds of an earlier answer, and that a database computes no row of the queries.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import {
   type Connection,
   isSourceDef,
   type ModelDef,
   SingleConnectionRuntime,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { recordExtractBoundConnection } from "../../connections/connection_type";
import { unrecordedAudit } from "../../governance/access_record";
import type { Model } from "../../package/model";
import { answerTo } from "../../../test_helpers/every_query";
import {
   makeVersion,
   servedVersion,
} from "../../../test_helpers/saved_version";
import type { StringReads } from "../domain/string_reads";
import { stringReadsOf } from "../plan/string_reads";
import { DRY_RUN_CANARY_SQL } from "./collation/bigquery";
import {
   type ConnectionCapability,
   fieldKey,
   readStringCapabilities,
   recordStringCapabilities,
} from "./source_capability";
import {
   askStrings,
   type AskedStrings,
   type StringAnswer,
   keepingLastStrings,
   type StringQuestion,
   stringCapabilitiesFrom,
   stringQuestions,
   stringsAreRead,
} from "./string_answers";

const READS: StringReads[] = [
   {
      sourceID: "orders@a",
      connection: "pg",
      dialect: "postgres",
      reached: ["daily@a"],
      probes: [{ sql: "SELECT 1", fields: [["region"], ["customer", "name"]] }],
      unprobed: [["m"]],
   },
   {
      sourceID: "events@a",
      connection: "lake",
      dialect: "duckdb",
      reached: ["hourly@a"],
   },
];
const everyOne = new Set(["daily@a", "hourly@a"]);
const ask = (bound: ReadonlySet<string>, identity = "here") =>
   stringQuestions(READS, bound, () => identity);

const connectionOf = (runSQL: (sql: string) => Promise<{ rows: object[] }>) =>
   ({
      name: "pg",
      dialectName: "postgres",
      runSQL,
   }) as unknown as Connection;
const field = (identity: string) =>
   ({ collation: "deterministic", identity }) as const;
const unread = { collation: "unknown", unread: true } as const;
type Field = ReturnType<typeof field> | typeof unread;
/** What a bind learns: each connection's own, and `fields` of `orders`. */
const answered = (
   questions: StringQuestion[],
   fields?: Record<string, Field>,
): AskedStrings => ({
   questions,
   answers: new Map(
      questions.flatMap(
         ({ key, dialect, connection, sourceID }): [string, StringAnswer][] => {
            if (sourceID === undefined) {
               return [[key, { of: "connection", said: { dialect } }]];
            }
            const said = {
               connectionName: connection,
               fields: new Map(Object.entries(fields ?? {})),
            };
            return fields ? [[key, { of: "source", said }]] : [];
         },
      ),
   ),
});

describe("what a bind asks", () => {
   it("is only of a source that reaches a table that is bound", () => {
      const asked = (bound: Set<string>) =>
         ask(bound).map(({ connection, sourceID }) => [connection, sourceID]);
      expect(asked(new Set())).toEqual([]);
      expect(asked(new Set(["hourly@a"]))).toEqual([["lake", undefined]]);
      expect(asked(everyOne)).toEqual([
         ["pg", undefined],
         ["pg", "orders@a"],
         ["lake", undefined],
      ]);
      // Which database the connection is, is not known now.
      expect(stringQuestions(READS, everyOne, () => undefined)).toEqual([]);
   });

   it("has another key for another database, connection or probe", () => {
      const [reads] = READS;
      const keyOf = (changed: Partial<StringReads>, identity = "here") =>
         stringQuestions(
            [{ ...reads!, ...changed }],
            everyOne,
            () => identity,
         ).find(({ sourceID }) => sourceID !== undefined)!.key;
      const keys = [
         keyOf({}),
         keyOf({}, "there"),
         keyOf({ connection: "other" }),
         keyOf({ probes: [{ sql: "SELECT 2", fields: [["region"]] }] }),
      ];
      expect(new Set(keys).size).toBe(4);
      // What is asked is the same, whichever source asks and whatever it reaches.
      expect(keyOf({ sourceID: "b", reached: ["hourly@a"] })).toBe(keys[0]!);
   });
});

describe("an answer", () => {
   it("stands while the database does not say another, and never for another database", () => {
      const first = answered(ask(everyOne), { region: field("one") });
      const regionOf = (asked: AskedStrings) => {
         const answers = [...asked.answers.values()];
         const [source] = answers.flatMap((a) =>
            a.of === "source" ? a.said : [],
         );
         return source?.fields.get("region")?.identity;
      };
      const next = (identity: string, fields?: Record<string, Field>) =>
         keepingLastStrings(first, answered(ask(everyOne, identity), fields));
      expect(regionOf(next("here"))).toBe("one");
      expect(regionOf(next("here", { region: unread }))).toBe("one");
      expect(regionOf(next("here", { region: field("two") }))).toBe("two");
      expect(regionOf(next("there"))).toBeUndefined();
      expect(regionOf(next("there", { region: unread }))).toBeUndefined();
      // One that a read could not judge is judged, so nothing is kept for it.
      expect(regionOf(next("here", {}))).toBeUndefined();
   });

   it("is whole once every question has one with no field unread", () => {
      const questions = ask(everyOne);
      const isWhole = (fields?: Record<string, Field>) =>
         stringsAreRead(answered(questions, fields));
      expect(isWhole({ region: field("one") })).toBe(true);
      expect(isWhole({ region: unread })).toBe(false);
      expect(isWhole()).toBe(false);
      expect(stringsAreRead({ questions: [], answers: new Map() })).toBe(true);
   });

   it("is found by the name a source has in a model, and says nothing of a field that it lacks", () => {
      const modelDef = {
         contents: { mine: { sourceID: "orders@a" }, other: { sourceID: "x" } },
      } as unknown as ModelDef;
      const { sources, connections } = stringCapabilitiesFrom(
         modelDef,
         answered(ask(everyOne), { region: field("one") }),
      );
      expect([...sources.keys()]).toEqual(["mine"]);
      const { fields } = sources.get("mine")!;
      expect(fields.get("region")).toEqual(field("one"));
      // In no probe, whether the version's file lists it or not.
      expect([fields.get("m"), fields.get("too_deep")]).toEqual([
         undefined,
         undefined,
      ]);
      expect([...connections.keys()]).toEqual(["pg", "lake"]);
      const none = stringCapabilitiesFrom(modelDef, answered(ask(everyOne)));
      expect(none.sources.size).toBe(0);
   });
});

describe("the asking", () => {
   const onPostgres = ask(new Set(["daily@a"]));

   it("ends at its signal, and what a database says later is not in it", async () => {
      let answer = (_: { rows: object[] }) => {};
      const slow = connectionOf(() => new Promise((r) => (answer = r)));
      const ends = new AbortController();
      const asking = askStrings(onPostgres, slow, { signal: ends.signal });
      await Bun.sleep(5);
      ends.abort();
      const found = await asking;
      answer({ rows: [] });
      await Bun.sleep(5);
      expect([...found.values()]).toEqual([
         { of: "connection", said: { dialect: "postgres" }, unread: true },
      ]);

      let sent = 0;
      const counted = connectionOf(async () => ({ rows: [{ n: ++sent }] }));
      await askStrings(onPostgres, counted, { signal: AbortSignal.abort() });
      expect(sent).toBe(0);
   });

   it("sends eight sources' dry runs at once, and says when a connection has no digest", async () => {
      const many = Array.from(
         { length: 20 },
         (_, i): StringReads => ({
            ...READS[0]!,
            sourceID: `s${i}`,
            dialect: "standardsql",
            probes: [{ sql: `SELECT ${i}`, fields: [["region"]] }],
         }),
      );
      const questions = stringQuestions(many, everyOne, () => "here");
      let [now, most] = [0, 0];
      const bigquery = {
         ...connectionOf(async () => ({ rows: [] })),
         dialectName: "standardsql",
         getDigest: () => {
            throw new Error("no");
         },
         dryRunSQLQuery: async (sql: string) => {
            if (sql === DRY_RUN_CANARY_SQL) {
               const fields = [
                  { name: "c", type: "STRING", collation: "und:ci" },
                  { name: "b", type: "STRING" },
               ];
               return {
                  metadata: { statistics: { query: { schema: { fields } } } },
               };
            }
            most = Math.max(most, ++now);
            await Bun.sleep(5);
            now--;
            throw new Error("no");
         },
      } as unknown as Connection;
      const answers = await askStrings(questions, bigquery, {
         signal: AbortSignal.timeout(5_000),
      });
      expect(answers.size).toBe(21);
      expect(answers.get(questions[0]!.key)).toMatchObject({ unread: true });
      expect(most).toBe(8);
   });

   it("asks an extract-bound connection nothing through its view: its managed connection and its own session answer, and one that does not is asked again", async () => {
      const db = new DuckDBConnection("credible", ":memory:");
      try {
         const question = {
            key: "k",
            connection: "credible",
            dialect: "duckdb",
            tables: [],
         };
         const onView: string[] = [];
         const viewOf = (session: () => Promise<string>) =>
            recordExtractBoundConnection(
               Object.assign(Object.create(db), {
                  runSQL: async (sql: string) => {
                     onView.push(sql);
                     throw new Error("refused");
                  },
                  sessionCollation: session,
               }) as Connection,
               db,
               () => undefined,
            );
         const told: unknown[] = [];
         const asked = async (session: () => Promise<string>) =>
            (
               await askStrings([question], viewOf(session), {
                  signal: AbortSignal.timeout(5_000),
                  onUnplanned: (unplanned) => told.push(unplanned),
               })
            ).get("k");
         const clean = {
            dialect: "duckdb",
            noDefaultCollation: true,
            noCollateDefinitions: true,
         };
         expect(await asked(async () => "")).toEqual({
            of: "connection",
            said: clean,
         });
         expect(await asked(async () => "nocase")).toEqual({
            of: "connection",
            said: { ...clean, noDefaultCollation: false },
         });
         expect(
            await asked(async () => {
               throw new Error("connect ECONNREFUSED");
            }),
         ).toEqual({
            of: "connection",
            said: { ...clean, noDefaultCollation: false },
            unread: true,
         });
         await db.runSQL("CREATE VIEW v AS SELECT 'a' COLLATE NOCASE AS s");
         expect(await asked(async () => "")).toEqual({
            of: "connection",
            said: { ...clean, noCollateDefinitions: false },
         });
         expect(onView).toEqual([]);
         expect(told).toEqual([]);
      } finally {
         await db.close();
      }
   });

   it("says of a connection that refuses every read, or does not answer in time, that it is not known", async () => {
      const last = answered(onPostgres, { region: field("one") });
      const refuses = connectionOf(() => Promise.reject(new Error("no")));
      const hangs = connectionOf(() => new Promise(() => {}));
      for (const [connection, ms] of [
         [refuses, 5_000],
         [hangs, 20],
      ] as const) {
         const answers = await askStrings(onPostgres, connection, {
            signal: AbortSignal.timeout(ms),
         });
         const now = keepingLastStrings(last, {
            questions: onPostgres,
            answers,
         });
         expect(stringsAreRead(now)).toBe(false);
         const [own, source] = onPostgres.map(({ key }) =>
            now.answers.get(key),
         );
         expect(own).toMatchObject({ of: "connection", unread: true });
         expect((own!.said as ConnectionCapability).defaultCollation).not.toBe(
            "deterministic",
         );
         expect(source).toMatchObject({ of: "source" });
      }
   });
});

describe("a comparison of strings", () => {
   it("is served as before while how it compares is not known, and from the table once it is", async () => {
      const root = mkdtempSync(join(tmpdir(), "strings-"));
      const duckdb = new DuckDBConnection("duckdb", join(root, "d.duckdb"));
      const real = duckdb.runSQL.bind(duckdb);
      try {
         await real("CREATE TABLE raw AS SELECT 'a' AS category, 1 AS amount");
         const made = await makeVersion(
            { folder: join(root, "one"), directory: join(root, "saves") },
            {
               "m.malloy": `source: raw is duckdb.table("raw")
#(materialize)
source: mat is raw extend { measure: n is count() }`,
            },
            duckdb,
         );
         // Other rows than the source's say where an answer is from.
         const served = await servedVersion(made, {
            mat: "SELECT 'b' AS category, 1 AS amount",
         });
         const questions = stringQuestions(
            made.storedTables.strings ?? [],
            served.bound.boundSources,
            () => "here",
         );
         expect(questions).not.toEqual([]);
         const model = await served.model("m.malloy");
         const compare = () =>
            answerTo(
               model,
               "run: mat -> { group_by: category; aggregate: n; where: category > 'A' }",
            );
         const from = (rows: object[], servedFrom: string | null) => ({
            rows: rows.map((row) => JSON.stringify(row)),
            servedFrom,
         });
         const table = from([{ category: "b", n: 1 }], "database");
         const live = from([{ category: "a", n: 1 }], null);
         expect(await compare()).toMatchObject(table);

         const learn = async (answers: AskedStrings["answers"]) =>
            recordStringCapabilities(
               model.versionFacts()!,
               stringCapabilitiesFrom(model.getModelDef()!, {
                  questions,
                  answers,
               }),
            );
         const asked = () =>
            askStrings(questions, duckdb, {
               signal: AbortSignal.timeout(5_000),
            });
         duckdb.runSQL = (sql, options) =>
            /collat/i.test(sql)
               ? Promise.reject(new Error("no"))
               : real(sql, options);
         await model.refreshStringCapabilities();
         const before = await compare();
         expect(before).toMatchObject(live);
         // A read that fails at the bind, and a start before any read.
         for (const answers of [await asked(), new Map()]) {
            await learn(answers);
            expect(await compare()).toEqual(before);
         }
         // One that failed after an earlier one was read: it may have been altered.
         const failed = { questions, answers: await asked() };
         duckdb.runSQL = real;
         const known = { questions, answers: await asked() };
         const notAsked = { questions, answers: new Map() };
         for (const later of [failed, notAsked]) {
            await learn(keepingLastStrings(known, later).answers);
            expect(await compare()).toEqual(before);
         }
         await learn(known.answers);
         expect(await compare()).toMatchObject(table);
      } finally {
         await duckdb.close();
         rmSync(root, { recursive: true, force: true });
      }
   });
});

describe("a comparison of strings over a DuckDB database", () => {
   /** Each query's rows from the table, and where the source's column ignores case. */
   const TEXT = {
      "run: mat -> { where: region != 'a'; aggregate: total }": {
         table: [{ total: 6 }],
         ignoringCase: [{ total: 4 }],
      },
      "run: mat -> { group_by: region; aggregate: total; order_by: total }": {
         table: [
            { region: "a", total: 1 },
            { region: "A", total: 2 },
            { region: "b", total: 4 },
         ],
         ignoringCase: [
            { region: "a", total: 3 },
            { region: "b", total: 4 },
         ],
      },
      "run: mat -> { group_by: is_a is region = 'a'; aggregate: total; order_by: total }":
         {
            table: [
               { is_a: true, total: 1 },
               { is_a: false, total: 6 },
            ],
            ignoringCase: [
               { is_a: true, total: 3 },
               { is_a: false, total: 4 },
            ],
         },
   };
   const NO_TEXT = "run: mat -> { aggregate: total }";
   const IGNORES_CASE =
      "ALTER TABLE raw ALTER region TYPE VARCHAR COLLATE NOCASE";

   /** Asks a table built from `raw`, where `change` ran after its build. */
   async function afterBuild(
      change: string,
      ask: (model: Model) => Promise<void>,
      {
         fallback = "live",
         failing,
      }: { fallback?: string; failing?: RegExp } = {},
   ) {
      const root = mkdtempSync(join(tmpdir(), "strings-"));
      const duckdb = new DuckDBConnection("duckdb", join(root, "d.duckdb"));
      try {
         await duckdb.runSQL(
            "CREATE TABLE raw AS SELECT * FROM (VALUES ('a', 1), ('A', 2), ('b', 4)) t(region, n)",
         );
         const made = await makeVersion(
            { folder: join(root, "one"), directory: join(root, "saves") },
            {
               "m.malloy": `source: raw is duckdb.table("raw")
#(materialize) freshness.window="1d" freshness.fallback="${fallback}"
source: mat is raw extend { measure: total is n.sum() }`,
            },
            duckdb,
         );
         await duckdb.runSQL("CREATE TABLE built AS SELECT * FROM raw");
         await duckdb.runSQL(change);
         if (failing) {
            const real = duckdb.runSQL.bind(duckdb);
            duckdb.runSQL = (sql, options) =>
               failing.test(sql)
                  ? Promise.reject(new Error("no"))
                  : real(sql, options);
         }
         const served = await servedVersion(
            made,
            { mat: "SELECT * FROM built" },
            { entries: { mat: { dataAsOf: new Date().toISOString() } } },
         );
         await ask(await served.model("m.malloy"));
      } finally {
         await duckdb.close();
         rmSync(root, { recursive: true, force: true });
      }
   }
   const ran = async (model: Model, query: string) => {
      const { compactResult, servedFrom, path } = await model.runQuery(
         unrecordedAudit(),
         { query },
      );
      return { rows: compactResult as unknown, servedFrom, path };
   };

   it("is the source's once its column ignores case, and the path says why", async () => {
      await afterBuild(IGNORES_CASE, async (model) => {
         for (const [query, { ignoringCase }] of Object.entries(TEXT)) {
            const { rows, servedFrom, path } = await ran(model, query);
            expect({ query, rows, servedFrom }).toEqual({
               query,
               rows: ignoringCase,
               servedFrom: null,
            });
            expect(path?.considered.map((c) => c.reason)).toEqual([
               "COMPARISON_SEMANTICS",
            ]);
         }
         expect(await ran(model, NO_TEXT)).toMatchObject({
            rows: [{ total: 7 }],
            servedFrom: "database",
         });
      });
   });

   it("is the table's where no definition has a COLLATE, also with a column named like it", async () => {
      await afterBuild(
         "CREATE TABLE other AS SELECT 1 AS collated_at, 'x' AS uncollate",
         async (model) => {
            for (const [query, { table }] of Object.entries(TEXT)) {
               const { rows, servedFrom } = await ran(model, query);
               expect({ query, rows, servedFrom }).toEqual({
                  query,
                  rows: table,
                  servedFrom: "database",
               });
            }
         },
      );
   });

   for (const [what, change] of Object.entries({
      table: "CREATE TABLE other (x VARCHAR COLLATE NOCASE)",
      view: "CREATE VIEW other AS SELECT region COLLATE NOCASE AS x FROM raw",
      macro: "CREATE MACRO other(x) AS CAST(x AS VARCHAR) COLLATE NOCASE",
   })) {
      it(`is live once any ${what} is defined with a COLLATE`, async () => {
         await afterBuild(change, async (model) => {
            for (const [query, { table }] of Object.entries(TEXT)) {
               const { rows, servedFrom } = await ran(model, query);
               expect({ query, rows, servedFrom }).toEqual({
                  query,
                  rows: table,
                  servedFrom: null,
               });
            }
         });
      });
   }

   it("is live where the definitions cannot be read", async () => {
      await afterBuild(
         "SELECT 1",
         async (model) => {
            for (const query of Object.keys(TEXT)) {
               expect((await ran(model, query)).servedFrom).toBeNull();
            }
            expect((await ran(model, NO_TEXT)).servedFrom).toBe("database");
         },
         { failing: /duckdb_functions/ },
      );
   });

   it("is the source's under freshness.fallback=refuse too, whose table is there and fresh", async () => {
      await afterBuild(
         IGNORES_CASE,
         async (model) => {
            for (const [query, { ignoringCase }] of Object.entries(TEXT)) {
               const { rows, servedFrom } = await ran(model, query);
               expect({ query, rows, servedFrom }).toEqual({
                  query,
                  rows: ignoringCase,
                  servedFrom: null,
               });
            }
            expect((await ran(model, NO_TEXT)).servedFrom).toBe("database");
         },
         { fallback: "refuse" },
      );
   });
});

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!url)("on Postgres", () => {
   let pg: PostgresConnection;
   const drop = async () => {
      await pg.runSQL("DROP VIEW IF EXISTS str_v");
      await pg.runSQL("DROP TABLE IF EXISTS str_t, str_empty, str_touched");
      await pg.runSQL("DROP FUNCTION IF EXISTS str_touch()");
      await pg.runSQL("DROP DOMAIN IF EXISTS str_code");
   };
   beforeAll(async () => {
      pg = new PostgresConnection("pg", undefined, async () => ({
         connectionString: url,
      }));
      await drop();
      for (const sql of [
         `CREATE DOMAIN str_code AS text COLLATE "C"`,
         `CREATE TABLE str_t (n int, a text, b text COLLATE "C", c str_code)`,
         `INSERT INTO str_t VALUES (0, 'x', 'y', 'z'), (1, 'x', 'y', 'z')`,
         `CREATE TABLE str_empty (a text, b text COLLATE "C")`,
         `CREATE VIEW str_v AS SELECT * FROM str_t`,
         `CREATE TABLE str_touched (n int)`,
         `CREATE FUNCTION str_touch() RETURNS text LANGUAGE sql VOLATILE AS $$ INSERT INTO str_touched VALUES (1) RETURNING 'x'::text $$`,
      ]) {
         await pg.runSQL(sql);
      }
   });
   afterAll(async () => {
      await drop();
      await pg.close();
   });

   /** `source`'s fields, as a load read them (one row), and as a bind asks (none). */
   async function bothOf(source: string) {
      const materializer = new SingleConnectionRuntime({
         connection: pg,
      }).loadModel(`source: s is ${source}`);
      const { _modelDef: modelDef } = await materializer.getModel();
      const load = (query: string) => materializer.loadQuery(query);
      const s = modelDef.contents.s!;
      if (!isSourceDef(s)) throw new Error("no source");
      const strings = await stringReadsOf(
         {
            modelPath: "m",
            name: "s",
            source: s,
            modelDef,
            reached: new Set(["t"]),
         },
         { load, givens: {} },
      );
      const asked = stringQuestions([strings!], new Set(["t"]), () => "here");
      return {
         refused: async () => {
            const refuses = connectionOf(() => Promise.reject(new Error("no")));
            const answers = await askStrings(asked, refuses, {
               signal: AbortSignal.timeout(30_000),
            });
            return [
               stringCapabilitiesFrom(modelDef, { questions: asked, answers }),
               await readStringCapabilities({
                  modelDef,
                  load,
                  connection: async () => refuses,
               }),
            ];
         },
         oneRow: async () =>
            (
               await readStringCapabilities({
                  modelDef,
                  load,
                  connection: async () => pg,
               })
            ).sources.get("s")!.fields,
         noRow: async () => {
            const answers = await askStrings(asked, pg, {
               signal: AbortSignal.timeout(30_000),
            });
            const all = { questions: asked, answers };
            const said = stringCapabilitiesFrom(modelDef, all);
            return {
               isWhole: stringsAreRead(all),
               fields: said.sources.get("s")!.fields,
               connection: said.connections.get("pg")!,
            };
         },
      };
   }

   it("tells of a table, a view, a domain, an expression and an empty result what one row told", async () => {
      for (const source of [
         "pg.table('public.str_t')",
         "pg.table('public.str_v')",
         "pg.table('public.str_empty')",
         'pg.sql("SELECT a, b, c, a COLLATE \\"C\\" AS d, b || \'x\' AS e FROM str_t")',
      ]) {
         const { oneRow, noRow } = await bothOf(source);
         const { fields, isWhole, connection } = await noRow();
         expect({ source, isWhole, fields }).toEqual({
            source,
            isWhole: true,
            fields: (await oneRow()) as typeof fields,
         });
         expect(fields.get(fieldKey(["b"]))!.collation).toBe("binary");
         expect(connection.defaultIdentity).toBeDefined();
      }
   }, 60_000);

   it("tells of reads that are all refused what a load recorded", async () => {
      const [now, before] = await (
         await bothOf(`pg.table('public.str_t')`)
      ).refused();
      expect(now!.connections).toEqual(before!.connections);
      expect(now!.sources.get("s")!.fields).toEqual(
         before!.sources.get("s")!.fields,
      );
   });

   it("computes no row, so it runs no volatile function", async () => {
      const { oneRow, noRow } = await bothOf(
         'pg.sql("SELECT str_touch() AS a")',
      );
      const touched = async () => {
         const { rows } = await pg.runSQL(
            "SELECT row_to_json(x) AS row FROM (SELECT count(*)::int AS n FROM str_touched) x",
         );
         return (rows[0] as { n: number }).n;
      };
      const before = await touched();
      const { fields } = await noRow();
      expect(fields.get("a")!.identity).toBeDefined();
      expect(await touched()).toBe(before);
      // One row is enough to run it.
      await oneRow();
      expect(await touched()).toBeGreaterThan(before);
   }, 60_000);

   it("tells of a column whose first value cannot be computed", async () => {
      const { oneRow, noRow } = await bothOf(
         'pg.sql("SELECT (1 / n)::text COLLATE \\"C\\" AS a FROM str_t ORDER BY n")',
      );
      expect((await oneRow()).get("a")!.collation).toBe("unknown");
      expect((await noRow()).fields.get("a")!.collation).toBe("binary");
   }, 60_000);
});
