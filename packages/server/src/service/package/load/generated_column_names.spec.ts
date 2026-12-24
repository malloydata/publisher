// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A `.sql()` source whose SELECT has an expression with no alias, captured by
// a release whose DuckDB named that column otherwise (docs/inputs.md, "A
// contract captured by another release"): accepted only when the SQL text
// alone shows it is the same column, and nothing in the package names it.
import type {
   InfoConnection,
   LookupConnection,
   SQLSourceRequest,
} from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import type { CheckRead } from "../../inputs/binding_check";
import type { ContractColumn, VersionContract } from "../../inputs/contract";
import { runBindingCheck } from "./run_binding_check";

type Column = [name: string, type: string];

const OLD_CAST = `CAST(d AS "DATE")`;
const NEW_CAST = "CAST(d AS date)";
const SELECT = "SELECT id, cast(d as date) FROM t";
const BEFORE: Column[] = [
   ["id", "number"],
   [OLD_CAST, "date"],
];
const NOW: Column[] = [
   ["id", "number"],
   [NEW_CAST, "date"],
];

/** The findings of `selectStr`, captured as `before` and read now as `now`. */
async function check(
   selectStr: string,
   before: Column[],
   now: Column[],
   options: { unnamed?: string[]; dialect?: string } = {},
) {
   const { unnamed = before.map(([n]) => n), dialect = "duckdb" } = options;
   const schema = (columns: Column[]) => ({
      type: "sql_select",
      name: "q",
      dialect,
      connection: "c",
      selectStr,
      fields: columns.map(([name, type]) => ({
         name,
         type,
         ...(type === "number" ? { numberType: "integer" } : {}),
      })),
   });
   const contract = {
      formatVersion: 1,
      capturedAt: "2026-01-01T00:00:00.000Z",
      inputs: [
         {
            connectionName: "c",
            handle: "sql:q",
            kind: "sql",
            origin: "inferred",
            all: true,
            selectStr,
            columns: before.map(
               ([name, type]) =>
                  ({
                     name,
                     type,
                     ...(type === "number" ? { numberKind: "integer" } : {}),
                  }) as ContractColumn,
            ),
            schema: schema(before),
         },
      ],
   } as unknown as VersionContract;
   const read: CheckRead = {
      connectionName: "c",
      handle: "sql:q",
      kind: "sql",
      selectStr,
      sources: ["s"],
      unnamedColumns: unnamed,
   };
   const { findings } = await runBindingCheck({
      packageName: "p",
      contract,
      reads: [read],
      connections: {
         lookupConnection: async () => ({
            name: "c",
            dialectName: dialect,
            fetchSchemaForSQLStruct: async (_: SQLSourceRequest) => ({
               structDef: schema(now),
            }),
         }),
      } as unknown as LookupConnection<InfoConnection>,
      nativeTypes: async () => ({}),
      contractLargeColumns: 1000,
      deadline: performance.now() + 20_000,
   });
   return findings;
}

const codes = async (...args: Parameters<typeof check>) =>
   (await check(...args)).map((f) => `${f.code}:${f.severity}`);

const ACCEPTED = ["load-type-field-remapped:warn"];
const REFUSED = "load-type-field-missing:error";

describe("a column DuckDB names by its expression", () => {
   it("is the same column under this release's name for it, reported and not refused", async () => {
      const findings = await check(SELECT, BEFORE, NOW);
      expect(findings.map((f) => `${f.code}:${f.severity}`)).toEqual(ACCEPTED);
      expect(findings[0].detail).toMatchObject({ tableColumns: [OLD_CAST] });
      expect(findings[0].why).toContain("alias");
   });

   it("is matched for functions, literals, records and lists, beside named columns", async () => {
      expect(
         await codes(
            "SELECT trim(a), id, extract(year FROM d), a = 'x', 5 AS five FROM t",
            [
               ['main."trim"(a)', "string"],
               ["id", "number"],
               ["main.date_part('year', d)", "number"],
               ["(a = 'x')", "boolean"],
               ["five", "number"],
            ],
            [
               ['"trim"(a)', "string"],
               ["id", "number"],
               ["date_part('year', d)", "number"],
               ["(a = 'x')", "boolean"],
               ["five", "number"],
            ],
         ),
      ).toEqual(ACCEPTED);
   });

   it("still refuses when something in the package names the old column", async () => {
      expect(await codes(SELECT, BEFORE, NOW, { unnamed: ["id"] })).toContain(
         REFUSED,
      );
   });

   it("still refuses a column gone, and one whose type changed", async () => {
      expect(await codes(SELECT, BEFORE, [["id", "number"]])).toContain(
         REFUSED,
      );
      expect(
         await codes(SELECT, BEFORE, [
            ["id", "number"],
            [NEW_CAST, "string"],
         ]),
      ).toEqual(["load-type-field-mismatch:error"]);
   });

   it("still refuses when a real column changed beside it", async () => {
      expect(
         await codes(SELECT, BEFORE, [
            ["key", "number"],
            [NEW_CAST, "date"],
         ]),
      ).toContain(REFUSED);
   });

   it("still refuses a table column or an alias that changed its name", async () => {
      for (const item of ["d", "t.d", "cast(d as date) AS x", "#2"]) {
         expect(
            await codes(`SELECT id, ${item} FROM t`, BEFORE, NOW),
         ).toContain(REFUSED);
      }
   });

   it("still refuses when the table decides what columns the SELECT has", async () => {
      for (const list of [
         "*",
         "t.*, cast(d as date)",
         "id, columns('d.*')",
         "id, min(columns(*))",
         "id, unnest(s)",
      ]) {
         expect(await codes(`SELECT ${list} FROM t`, BEFORE, NOW)).toContain(
            REFUSED,
         );
      }
      expect(await codes("FROM t", BEFORE, NOW)).toContain(REFUSED);
      expect(
         await codes(`${SELECT} UNION ALL ${SELECT}`, BEFORE, NOW),
      ).toContain(REFUSED);
   });

   it("still refuses when a name moved to another position", async () => {
      expect(
         await codes(
            "SELECT trim(a), lower(a) FROM t",
            [
               ["trim(a)", "string"],
               ["lower(a)", "string"],
            ],
            [
               ["lower(a)", "string"],
               ["l(a)", "string"],
            ],
         ),
      ).toContain(REFUSED);
   });

   it("still refuses on another database", async () => {
      expect(
         await codes(SELECT, BEFORE, NOW, { dialect: "postgres" }),
      ).toContain(REFUSED);
   });
});
