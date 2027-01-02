// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { BigQueryConnection } from "@malloydata/db-bigquery";
import { DatabricksConnection } from "@malloydata/db-databricks";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MySQLConnection } from "@malloydata/db-mysql";
import { PostgresConnection } from "@malloydata/db-postgres";
import { SnowflakeConnection } from "@malloydata/db-snowflake";
import { SQLServerConnection } from "@malloydata/db-sqlserver";
import { PrestoConnection, TrinoConnection } from "@malloydata/db-trino";
import { type Connection, getDialect } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { recordConnectionType } from "../connections/connection_type";
import { describeOutputTypes } from "../extracts/describe_extract";
import { toldNativeTypes } from "./check_statements";
import type { ContractColumn, InputContract } from "./contract";
import { judge } from "./judge";
import { InputObservations } from "./observations";
import { nativeTypes, type Reading, readInputs } from "./read_inputs";
import type { OutputTypes } from "./capture";

const TEXT = "SELECT touch() AS n";
const input = {
   connectionName: "db",
   kind: "sql",
   asked: TEXT,
   columns: [{ name: "n" }],
} as const;

type Send = (statement: string, options?: object) => void;

/** `of`'s own code over a client that notes what is sent and answers nothing. */
const over = (of: { prototype: object }, dialect: string, parts: object) =>
   Object.assign(Object.create(of.prototype), {
      name: "db",
      dialect: getDialect(dialect),
      ...parts,
   }) as Connection;

const NONE = { rows: [], totalRows: 0 };
const trino = (of: { prototype: object }, dialect: string, send: Send) =>
   over(of, dialect, {
      ensureSetup: async () => {},
      runSQL: async (sql: string) => (send(sql), NONE),
      client: { runSQL: async (sql: string) => (send(sql), NONE) },
   });

/** What each kind of connection sends when Malloy reads the schema of a text. */
const KINDS: Record<
   string,
   { connection: (send: Send) => Connection; sends: (string | RegExp)[] }
> = {
   duckdb: {
      connection: (send) =>
         over(DuckDBConnection, "duckdb", {
            runRawSQL: async (sql: string) => (send(sql), NONE),
         }),
      sends: [`DESCRIBE SELECT * FROM (${TEXT})`],
   },
   postgres: {
      connection: (send) =>
         over(PostgresConnection, "postgres", {
            connectionSetup: async () => {},
            getClient: async () => ({
               connect: async () => {},
               end: async () => {},
               query: async ({ text }: { text: string }) => {
                  send(text);
                  return { fields: [], rows: [] };
               },
            }),
         }),
      sends: [`SELECT * FROM (${TEXT}) _t LIMIT 0`],
   },
   standardsql: {
      connection: (send) =>
         over(BigQueryConnection, "standardsql", {
            bigQuery: {
               createQueryJob: async (job: { query: string }) => {
                  send(job.query, job);
                  const schema = { fields: [] };
                  return [{ metadata: { statistics: { query: { schema } } } }];
               },
            },
         }),
      sends: [`dry run: ${TEXT}`],
   },
   trino: {
      connection: (send) => trino(TrinoConnection, "trino", send),
      sends: [
         new RegExp(`^PREPARE \\w+ FROM ${TEXT.replace(/[()]/g, "\\$&")}$`),
         /^DESCRIBE OUTPUT \w+$/,
      ],
   },
   presto: {
      connection: (send) => trino(PrestoConnection, "presto", send),
      sends: [`EXPLAIN ${TEXT}`],
   },
   sqlserver: {
      connection: (send) =>
         over(SQLServerConnection, "sqlserver", {
            runBatch: async (sql: string) => (send(sql), NONE),
         }),
      sends: ["EXEC sp_describe_first_result_set @tsql = @sql"],
   },
   databricks: {
      connection: (send) =>
         over(DatabricksConnection, "databricks", {
            ensureConnected: async () => {},
            executeRaw: async (sql: string) => (send(sql), []),
         }),
      sends: [
         new RegExp(
            `^CREATE OR REPLACE TEMPORARY VIEW \\w+ AS \\(${TEXT.replace(/[()]/g, "\\$&")}\\)$`,
         ),
         /^DESCRIBE TABLE \w+$/,
         /^DROP VIEW IF EXISTS \w+$/,
      ],
   },
   // On both, Malloy's read would run the text.
   mysql: {
      connection: (send) =>
         over(MySQLConnection, "mysql", {
            getClient: async () => ({
               query: async (sql: string) => (send(sql), [[], []]),
            }),
         }),
      sends: [],
   },
   snowflake: {
      connection: (send) =>
         over(SnowflakeConnection, "snowflake", {
            runSQL: async (sql: string) => (send(sql), NONE),
            executor: {
               batch: async (sql: string) => (send(sql), []),
               tryBatch: async (sql: string) => (send(sql), []),
            },
         }),
      sends: [],
   },
};

describe("a check of a .sql() text", () => {
   for (const [dialect, { connection, sends }] of Object.entries(KINDS)) {
      it(`has a direct connection to ${dialect} run no text for its schema`, async () => {
         const sent: string[] = [];
         const db = connection((statement, options) => {
            const isDry = (options as { dryRun?: boolean })?.dryRun === true;
            sent.push(isDry ? `dry run: ${statement}` : statement);
         });
         // Nothing else tells of the column, and the check may start a warehouse.
         for (const described of [
            { unsupported: true },
            { failed: "permission denied" },
         ] as OutputTypes[]) {
            sent.length = 0;
            await readInputs(
               nativeTypes(
                  async () => db,
                  async () => described,
               ),
               [{ ...input, mayWakeCompute: true }],
            );
            expect(sent).toHaveLength(sends.length);
            sends.forEach((want, i) => {
               if (typeof want === "string") expect(sent[i]).toBe(want);
               else expect(sent[i]).toMatch(want);
            });
         }
      });
   }

   it.each(Object.keys(KINDS))(
      "has Malloy read it once behind a proxy to %s, which describes none",
      async (dialectName) => {
         let reads = 0;
         const schema = { fields: [{ name: "n", type: "string" }] };
         const db = {
            name: "db",
            dialectName,
            uncachedSchemaRead: async () => ({ schemas: {}, errors: {} }),
            uncachedSqlRead: async () => (reads++, { structDef: schema }),
         } as unknown as Connection;
         recordConnectionType(db, "publisher", {
            config: { name: "db", type: "publisher" },
         });
         // As a check reads it, through its log.
         const types = toldNativeTypes(
            "e",
            async () => db,
            describeOutputTypes,
         );
         const check = async (mayWakeCompute: boolean) =>
            (await readInputs(types, [{ ...input, mayWakeCompute }]))[0];
         expect(await check(true)).toEqual({
            columns: [{ name: "n", type: "string" }],
         });
         expect(reads).toBe(1);
         // It may start a warehouse there, as for a table.
         const isHeld = dialectName === "snowflake";
         expect("notFinished" in (await check(false))).toBe(isHeld);
         expect(reads).toBe(isHeld ? 1 : 2);
      },
   );

   it("takes a dialect that it does not know for one that runs it", async () => {
      const db = {
         name: "db",
         dialectName: "another",
         uncachedSchemaRead: async () => ({ schemas: {}, errors: {} }),
         uncachedSqlRead: async () => {
            throw new Error("sent");
         },
      } as unknown as Connection;
      const types = nativeTypes(
         async () => db,
         async () => ({ unsupported: true }),
      );
      expect(await readInputs(types, [input])).toEqual([
         { columns: [], byDescribe: true },
      ]);
   });
});

describe("a text that only a describe tells of", () => {
   const NEW = { publisher: "0.31.0" };
   const OLD = { publisher: "0.30.0" };
   /** How each check in turn, by what it was told of `n`, leaves the text. */
   async function states(
      dialect: "mysql" | "snowflake",
      {
         rawType,
         ...column
      }: Omit<ContractColumn, "name"> & {
         rawType?: string;
      },
      described: (string | OutputTypes)[],
      capturedBy = OLD,
   ) {
      const contract: InputContract = {
         connectionName: "db",
         handle: TEXT,
         kind: "sql",
         origin: "inferred",
         columns: [{ name: "n", ...column }],
         schema: {
            dialect,
            fields: [{ name: "n", type: column.type, rawType }],
         },
      };
      const observations = InputObservations.ofOneVersion();
      const out: string[] = [];
      for (const [i, one] of described.entries()) {
         const answer: OutputTypes =
            typeof one === "string"
               ? { columns: [{ name: "n", nativeType: one }] }
               : one;
         const [reading] = (await readInputs(
            nativeTypes(
               async () => KINDS[dialect].connection(() => {}),
               async () => answer,
            ),
            [input],
         )) as Reading[];
         await observations.record(
            "e",
            "db",
            {
               startedAt: new Date(i),
               identity: { value: "a", lasting: false },
               readerVersion: 1,
            },
            [{ input, reading }],
         );
         const verdict = judge(
            contract,
            observations.seen("e", "db", input),
            { identity: "a", dialect, readerVersion: 1 },
            capturedBy,
         );
         out.push(
            verdict.state === "bound" && verdict.widened.length > 0
               ? "widened"
               : verdict.state,
         );
      }
      return out;
   }
   const INTEGER = { type: "number", numberKind: "integer" } as const;

   it("is judged by the types that it gives", async () => {
      expect(
         await states("mysql", INTEGER, [
            "int",
            "decimal(10,2)",
            "varchar",
            "int unsigned",
            "json",
            "bigint",
         ]),
      ).toEqual(["bound", "broken", "broken", "bound", "broken", "bound"]);
      // A describe has one word for every kind of bytes.
      const blob = {
         type: "sql native",
         nativeType: "blob",
         rawType: "blob",
      };
      expect(
         await states("mysql", blob, ["varbinary", "json", "int", "varbinary"]),
      ).toEqual(["bound", "broken", "broken", "bound"]);
      const list = { type: "array" };
      expect(
         await states("snowflake", list, ["ARRAY", "DATE", "ARRAY"]),
      ).toEqual(["bound", "broken", "bound"]);
      const typed = { ...INTEGER, nativeType: "int" };
      expect(
         await states("mysql", typed, ["int", "bigint", "varchar"], NEW),
      ).toEqual(["bound", "widened", "broken"]);
      const zoned = { type: "timestamptz", nativeType: "TIMESTAMP_TZ(9)" };
      expect(
         await states(
            "snowflake",
            zoned,
            ["TIMESTAMP_TZ(9)", "TIMESTAMP_NTZ(9)"],
            NEW,
         ),
      ).toEqual(["bound", "broken"]);
   });

   const native = (rawType: string) => ({
      type: "sql native",
      nativeType: rawType,
      rawType,
   });

   it.each([
      ["OBJECT", { type: "record" }, "ARRAY"],
      ["an opaque OBJECT", native("variant"), "ARRAY"],
      ["ARRAY", { type: "array" }, "OBJECT"],
      ["VARCHAR", { type: "string" }, "ARRAY"],
      ["VARCHAR", { type: "string" }, "OBJECT"],
      ["VARCHAR", { type: "string" }, "MAP(VARCHAR, INT)"],
      ["GEOGRAPHY", native("geography"), "ARRAY"],
      ["OBJECT", { type: "record" }, "VARCHAR(10)"],
   ])(
      "on Snowflake refuses %s, now another kind, until its own comes back",
      async (was, column, now) => {
         const own = was.replace("an opaque ", "");
         const silent = { failed: "permission denied" };
         expect(
            await states("snowflake", column, [own, now, silent, own]),
         ).toEqual(["bound", "broken", "broken", "bound"]);
      },
   );

   it.each([
      ["VECTOR(FLOAT, 256)", "vector"],
      ["MAP(VARCHAR, NUMBER(38,0))", "map"],
      ["GEOGRAPHY", "geography"],
      ["VARIANT", "variant"],
      ["OBJECT", "variant"],
   ])(
      "on Snowflake knows its own %s, which Malloy names by one word",
      async (described, word) => {
         expect(await states("snowflake", native(word), [described])).toEqual([
            "bound",
         ]);
      },
   );

   it("stands as it did where it does not tell", async () => {
      const silent: OutputTypes[] = [
         { unsupported: true },
         { failed: "permission denied" },
      ];
      const NAME = { type: "string" };
      // The first check of all refuses nothing.
      expect(await states("mysql", INTEGER, silent)).toEqual([
         "bound",
         "bound",
      ]);
      expect(await states("snowflake", NAME, ["VARIANT", "TEXT"])).toEqual([
         "bound",
         "bound",
      ]);
      expect(
         await states("mysql", INTEGER, ["varchar", ...silent, "int"]),
      ).toEqual(["broken", "broken", "broken", "bound"]);
      expect(
         await states("snowflake", NAME, [
            "DATE",
            "VARIANT",
            ...silent,
            "VARIANT",
         ]),
      ).toEqual(Array(5).fill("broken"));
      // A computed whole number may have had another size there.
      const big = { type: "number", numberKind: "bigint" } as const;
      expect(
         await states("mysql", big, ["int", "varchar", "int", "bigint"]),
      ).toEqual(["bound", "broken", "broken", "bound"]);
   });

   it("is refused when its column is gone, or the text no longer holds", async () => {
      const other = { columns: [{ name: "m", nativeType: "int" }] };
      expect(await states("mysql", INTEGER, ["int", other, "int"])).toEqual([
         "bound",
         "broken",
         "bound",
      ]);
      expect(
         await states("mysql", INTEGER, [
            { failed: "Table 'shop.t' doesn't exist" },
         ]),
      ).toEqual(["broken"]);
   });
});
