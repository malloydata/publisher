// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every DuckDB instance that runs a package's SQL matches the whole text with
 * `~`, answers a division by zero with null and reads the lambda `x -> x + 1`,
 * as DuckDB 1.5 did (config.ts, DUCKDB_1_5_SQL_OPTIONS), and a connection's
 * own SET of any of them wins.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { DUCKDB_1_5_SQL_OPTIONS } from "../../config";
// Installs every patch on db-duckdb, in production's order.
import "../connections/connection";
import { withDuckDBIsolationScope } from "./duckdb_instance_sharing";
import {
   localLockedDuckDBOptions,
   lockDownDuckDBSession,
   networkedDuckDBOptions,
   sandboxedDuckDBOptions,
} from "./duckdb_lockdown";

let root: string;
const open: DuckDBConnection[] = [];

beforeEach(() => {
   root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "duck-15-")));
});
afterEach(async () => {
   for (const connection of open.splice(0)) await connection.close();
   fs.rmSync(root, { recursive: true, force: true });
});

function connect(options: Record<string, unknown>): DuckDBConnection {
   const connection = withDuckDBIsolationScope(
      { owner: "package", root, kind: "sandbox" },
      () =>
         new DuckDBConnection({
            name: "duckdb",
            databasePath: ":memory:",
            ...options,
         }),
   ) as DuckDBConnection;
   open.push(connection);
   return connection;
}

const DIVISIONS =
   "SELECT 7 // d AS i, 7 % d AS r, mod(7, d) AS m, divide(7, d) AS q FROM (VALUES (0)) t(d)";
const LAMBDAS =
   "SELECT list_sum(list_transform([1, 2], x -> x + 1))::INTEGER AS t, len(list_filter([1, 2], (x, i) -> i > 1))::INTEGER AS f, ('{\"a\":1}'::JSON -> 'a')::VARCHAR AS j";
/** Each spelling of the match, over a text the pattern matches in part and one it matches whole. */
const MATCHES = `SELECT s ~ 'b' AS op, NOT (s !~ 'b') AS neg, s SIMILAR TO 'b' AS sim,
   regexp_full_match(s, 'b') AS full_fn, regexp_matches(s, 'b') AS part_fn
   FROM (VALUES ('abc'), ('b')) t(s) ORDER BY s`;
/** What DuckDB 1.5.5 answers. */
const WHOLE = [
   { op: false, neg: false, sim: false, full_fn: false, part_fn: true },
   { op: true, neg: true, sim: true, full_fn: true, part_fn: true },
];
const NULLS = [{ i: null, r: null, m: null, q: null }];
const LISTS = [{ t: 5, f: 1, j: "1" }];

async function expectAsOn15(connection: DuckDBConnection): Promise<void> {
   expect((await connection.runSQL(DIVISIONS)).rows).toEqual(NULLS);
   expect((await connection.runSQL(LAMBDAS)).rows).toEqual(LISTS);
   expect((await connection.runSQL(MATCHES)).rows).toEqual(WHOLE);
}

/** The first line of the error `sql` fails with; "answered" when it does not. */
async function outcomeOf(
   connection: DuckDBConnection,
   sql: string,
): Promise<string> {
   return connection.runSQL(sql).then(
      () => "answered",
      (error: Error) => error.message.split("\n")[0],
   );
}

describe("DUCKDB_1_5_SQL_OPTIONS", () => {
   it("are options this DuckDB has and still needs", async () => {
      const outcomes = async (options: Record<string, string>) => {
         const instance = await DuckDBInstance.create(":memory:", options);
         const session = await instance.connect();
         try {
            return await Promise.all(
               [
                  "SELECT 7 % 0",
                  "SELECT list_transform([1], x -> x + 1)",
                  // Fails where `~` matches a part of the text.
                  "SELECT CASE WHEN s ~ 'b' THEN error('partial') END FROM (VALUES ('abc')) t(s)",
               ].map((sql) =>
                  session.run(sql).then(
                     () => "answered",
                     () => "refused",
                  ),
               ),
            );
         } finally {
            session.closeSync();
            instance.closeSync();
         }
      };
      expect(await outcomes({})).toEqual(["refused", "refused", "refused"]);
      expect(await outcomes({ ...DUCKDB_1_5_SQL_OPTIONS })).toEqual([
         "answered",
         "answered",
         "answered",
      ]);
   });
});

describe("a DuckDB instance Publisher opens", () => {
   const kinds: Record<string, () => Record<string, unknown>> = {
      plain: () => ({}),
      "a database file": () => ({ databasePath: path.join(root, "f.duckdb") }),
      "a package sandbox": () => sandboxedDuckDBOptions(root),
      "a locked connection with setupSQL": () => ({
         ...localLockedDuckDBOptions(root),
         setupSQL: "CREATE TABLE IF NOT EXISTS t(a INTEGER);",
      }),
      "a networked connection": () => networkedDuckDBOptions("attached", root),
   };
   for (const [kind, options] of Object.entries(kinds)) {
      it(`runs SQL as DuckDB 1.5 did, a second session too: ${kind}`, async () => {
         await expectAsOn15(connect(options()));
         await expectAsOn15(connect(options()));
      });

      it(`reads the columns of SQL that uses them: ${kind}`, async () => {
         const { schemas, errors } = await connect(options())
            .fetchSchemaForSQLStruct(
               {
                  type: "sql_select",
                  name: "s",
                  connection: "duckdb",
                  dialect: "duckdb",
                  selectStr:
                     "SELECT 7 // d AS i, list_transform([d], x -> x + 1) AS l, 'abc' ~ 'b' AS m FROM (VALUES (0)) t(d)",
               } as never,
               {},
            )
            .then((answer) => {
               const { structDef, error } = answer as {
                  structDef?: { fields: { name: string }[] };
                  error?: string;
               };
               return {
                  schemas: structDef?.fields.map((f) => f.name),
                  errors: error,
               };
            });
         expect(errors).toBeUndefined();
         expect(schemas).toEqual(["i", "l", "m"]);
      });
   }

   it("does so through the lock of a networked connection", async () => {
      const connection = connect(networkedDuckDBOptions("attached", root));
      await lockDownDuckDBSession(connection, { allow: [root] });
      await expectAsOn15(connection);
   });

   it("does so after the connection goes idle and opens again", async () => {
      const connection = connect({
         databasePath: path.join(root, "idle.duckdb"),
      });
      await expectAsOn15(connection);
      const { connection: session } = connection as unknown as {
         connection: { disconnectSync(): void };
      };
      await connection.idle();
      // db-duckdb's idle() alone keeps the file open until GC, and Windows
      // refuses to open an open file again.
      session.disconnectSync();
      await expectAsOn15(connection);
   });

   it("answers Malloy's own % by zero with null", async () => {
      const runtime = new SingleConnectionRuntime({
         connection: connect(sandboxedDuckDBOptions(root)),
      });
      const { data } = await runtime
         .loadQuery(
            `run: duckdb.sql("SELECT 7 AS n, 0 AS d") -> { select: r is n % d }`,
         )
         .run();
      expect(data.toObject()).toEqual([{ r: null }]);
   });
});

describe("a setupSQL that sets one of them", () => {
   const DIVIDE_ERROR = "SET error_on_division_by_zero=true";
   const NO_ARROW = "SET lambda_syntax='DISABLE_SINGLE_ARROW'";
   const PARTIAL = "SET regex_match_operator_semantics='partial'";
   const tiers: Record<string, () => Record<string, unknown>> = {
      unlocked: () => ({}),
      locked: () => localLockedDuckDBOptions(root),
      networked: () => networkedDuckDBOptions("attached", root),
   };
   for (const [tier, options] of Object.entries(tiers)) {
      it(`wins: ${tier}`, async () => {
         const connection = connect({
            ...options(),
            setupSQL: `${DIVIDE_ERROR};\n${NO_ARROW};\n${PARTIAL};`,
         });
         expect(await outcomeOf(connection, DIVISIONS)).toContain(
            "ivision by zero",
         );
         expect(await outcomeOf(connection, LAMBDAS)).toContain(
            "Deprecated lambda arrow",
         );
         const { rows } = await connection.runSQL("SELECT 'abc' ~ 'b' AS op");
         expect(rows).toEqual([{ op: true }]);
      });

      it(`runs its own statements as DuckDB 1.5 did, and a RESET keeps that: ${tier}`, async () => {
         const connection = connect({
            ...options(),
            setupSQL: [
               "RESET regex_match_operator_semantics",
               "RESET error_on_division_by_zero",
               "RESET lambda_syntax",
               "CREATE TABLE kept AS SELECT 'abc' ~ 'b' AS op, 7 % 0 AS r, list_transform([1], x -> x + 1)[1] AS l",
            ].join(";\n"),
         });
         const { rows } = await connection.runSQL("SELECT * FROM kept");
         expect(rows).toEqual([{ op: false, r: null, l: 2 }]);
         await expectAsOn15(connection);
      });
   }
});

describe("a MotherDuck connection", () => {
   // Its setup loads MotherDuck's own extension, which may download code or
   // reach the service, so no test here may load it.
   let loads: { mockRestore(): void };
   beforeEach(() => {
      const proto = DuckDBConnection.prototype as unknown as {
         loadExtension(name: string, options: unknown): Promise<void>;
      };
      const loadExtension = proto.loadExtension;
      loads = spyOn(proto, "loadExtension").mockImplementation(async function (
         this: DuckDBConnection,
         name: string,
         options: unknown,
      ) {
         if (name === "json" || name === "icu")
            await loadExtension.call(this, name, options);
      });
   });
   afterEach(() => loads.mockRestore());

   /** The options of each open of `md:db`, when `refuse` answers what the open throws. */
   async function opensOver(
      refuse: (options: Record<string, string>) => string | undefined,
      extra: Record<string, unknown> = {},
      dropped = false,
   ): Promise<{ opens: string[][]; connection: DuckDBConnection }> {
      const opens: string[][] = [];
      const create = DuckDBInstance.create.bind(DuckDBInstance);
      const spy = spyOn(DuckDBInstance, "create").mockImplementation(
         async (_path, given = {}) => {
            opens.push(ALL.filter((name) => given[name] !== undefined));
            const refusal = refuse(given);
            if (refusal) throw new Error(refusal);
            const { motherduck_token: _, ...options } = given;
            return create(":memory:", dropped ? {} : options);
         },
      );
      try {
         const connection = connect({
            databasePath: "md:db",
            ...networkedDuckDBOptions("motherduck", String(Math.random())),
            ...extra,
         });
         await (connection as unknown as { connecting: Promise<void> })
            .connecting;
         return { opens, connection };
      } finally {
         spy.mockRestore();
      }
   }
   const ALL = [
      "disabled_optimizers",
      "error_on_division_by_zero",
      "lambda_syntax",
      "regex_match_operator_semantics",
   ];

   const refusing = (names: string[]) => (given: Record<string, string>) => {
      const first = names.find((name) => given[name] !== undefined);
      return first && `not recognized: ${first}`;
   };

   it("runs SQL as DuckDB 1.5 did when it opens without disabled_optimizers", async () => {
      const { opens, connection } = await opensOver(refusing(ALL.slice(0, 1)));
      expect(opens).toEqual([ALL, ALL.slice(1)]);
      await expectAsOn15(connection);
   });

   it("fails such a query when it opens without the division or lambda option", async () => {
      const { opens, connection } = await opensOver(refusing(ALL.slice(1, 3)));
      expect(opens).toHaveLength(3);
      expect(await outcomeOf(connection, DIVISIONS)).toContain(
         "ivision by zero",
      );
      expect(await outcomeOf(connection, LAMBDAS)).toContain(
         "Deprecated lambda arrow",
      );
      expect((await connection.runSQL(MATCHES)).rows).toEqual(WHOLE);
   });

   it("refuses only SQL that uses ~ or !~ when it opens without that option", async () => {
      const { opens, connection } = await opensOver(refusing(ALL));
      expect(opens).toEqual([
         ALL,
         ALL.slice(1),
         ALL.slice(2),
         ALL.slice(3),
         [],
      ]);
      const refusal = (operator: string) =>
         `Connection 'duckdb' refuses \`${operator}\` in SQL: its database does not accept the setting that makes it match the whole text.`;
      for (const [sql, operator] of [
         ["SELECT 'abc' ~ 'b' AS op", "~"],
         ["SELECT 1 AS a WHERE 'abc'/* */!~'b'", "!~"],
         ["SELECT 'abc' NOT ~ 'b' AS op", "NOT ~"],
         ["SELECT * FROM query('SELECT ''abc'' ~ ''b'' AS op')", "~"],
         [
            "SELECT * FROM (SELECT 1 AS a WHERE CASE WHEN true THEN 'a' ~ 'a' END)",
            "~",
         ],
      ]) {
         expect(await outcomeOf(connection, sql)).toContain(refusal(operator));
         const streamed = async () => {
            for await (const _ of connection.runSQLStream(sql)) break;
         };
         expect(streamed()).rejects.toThrow(refusal(operator));
         expect(connection.runRawSQL(sql)).rejects.toThrow(refusal(operator));
         const { error } = (await connection.fetchSchemaForSQLStruct(
            {
               type: "sql_select",
               name: "s",
               connection: "duckdb",
               dialect: "duckdb",
               selectStr: sql,
            } as never,
            {},
         )) as { error?: string };
         expect(error).toContain(refusal(operator));
      }
      const { rows } = await connection.runSQL(
         "SELECT regexp_full_match('abc', 'b') AS f, 'a ~ b' AS s, ~1 AS n",
      );
      expect(rows).toEqual([{ f: false, s: "a ~ b", n: -2 }]);
   });

   it("refuses ~ on a second connection to the instance, and when the option is dropped with no error", async () => {
      const { connection } = await opensOver(refusing(ALL));
      const options = (connection as unknown as { normalized: object })
         .normalized as Record<string, unknown>;
      const { opens, connection: joined } = await opensOver(refusing(ALL), {
         tempDirectory: options.tempDirectory,
      });
      expect(opens).toEqual([]);
      expect(await outcomeOf(joined, MATCHES)).toContain("refuses `~` in SQL");

      const { connection: dropped } = await opensOver(
         () => undefined,
         {},
         true,
      );
      expect(await outcomeOf(dropped, MATCHES)).toContain("refuses `~` in SQL");
   });

   it("answers a model's other SQL, and refuses SQL of it that uses ~", async () => {
      const { connection } = await opensOver(refusing(ALL));
      const runtime = new SingleConnectionRuntime({ connection });
      const model = `##! experimental.sql_functions
source: s is duckdb.sql("SELECT 'abc' AS x") extend {
   dimension: matches is sql_boolean("\${x} ~ 'b'")
}
`;
      const run = (query: string) => runtime.loadQuery(model + query).run();
      expect((await run("run: s -> { select: x }")).data.toObject()).toEqual([
         { x: "abc" },
      ]);
      expect(run("run: s -> { where: matches; select: x }")).rejects.toThrow(
         "refuses `~` in SQL",
      );
   });

   it("is not opened again for any other failure", async () => {
      const { opens, connection } = await opensOver(() => "Invalid token");
      expect(opens).toEqual([ALL]);
      expect(connection.runSQL("SELECT 1")).rejects.toThrow("Invalid token");
   });
});
