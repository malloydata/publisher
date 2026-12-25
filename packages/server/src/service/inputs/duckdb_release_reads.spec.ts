// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { DuckDBDialect, mkFieldDef } from "@malloydata/malloy";
import { inputKey } from "../model/ir/column_reads";
import type { CheckRead } from "./binding_check";
import {
   contractColumnOf,
   type InputContract,
   type VersionContract,
} from "./contract";
import {
   heldForFirstCheck,
   refusedToBuilds,
   withHeld,
} from "./duckdb_release_reads";
import type { InputVerdict } from "./verdict";

type Input = InputContract & { selectStr?: string };

/** An input whose one column, `c`, DuckDB 1.x read as `type`. */
function input(
   kind: Input["kind"],
   handle: string,
   type: string,
   dialect: string | undefined = "duckdb",
): Input {
   const field = mkFieldDef(new DuckDBDialect().parseDuckDBType(type), "c");
   return {
      connectionName: "duckdb",
      handle: kind === "sql" ? `sql:${handle}` : handle,
      kind,
      origin: "inferred",
      columns: [contractColumnOf(field)!],
      schema: { ...(dialect ? { dialect } : {}), fields: [field] },
      ...(kind === "sql" ? { selectStr: handle } : {}),
   };
}

const readsOf = (inputs: Input[]): CheckRead[] =>
   inputs.map((i) => ({ ...i, sources: ["s"] }));

const contractOf = (
   inputs: Input[],
   publisher: string | undefined = "0.29.6",
): VersionContract => ({
   formatVersion: 1,
   capturedAt: "",
   ...(publisher ? { capturedBy: { publisher } } : {}),
   inputs,
});

const WHERE = { environment: "e", package: "p" };

const heldBy = (contract: VersionContract) => [
   ...heldForFirstCheck(
      contract,
      readsOf(contract.inputs),
      WHERE,
      new Date(0),
   ).values(),
];

const isHeld = (...of: Parameters<typeof input>) =>
   heldBy(contractOf([input(...of)])).length === 1;

/** Types no kind of file DuckDB was compared on reads otherwise. */
const SAFE = [
   "BIGINT",
   "HUGEINT",
   "BOOLEAN",
   "DATE",
   "TIMESTAMP WITH TIME ZONE",
   "UUID",
   "JSON",
];

describe("the inputs held until a check has read them", () => {
   it("are, for each kind of file, those with a type that may change", () => {
      const kinds: [string, string[], string[]][] = [
         [
            "data/a.json",
            [
               "TIMESTAMP",
               "VARCHAR",
               "TIMESTAMP[]",
               "STRUCT(a TIMESTAMP)",
               "STRUCT(a STRUCT(b VARCHAR)[])",
               "MAP(VARCHAR, JSON)",
            ],
            ["DOUBLE", "STRUCT(a BIGINT)", "BIGINT[]"],
         ],
         ["data/a.csv", ["VARCHAR", "DOUBLE"], ["TIMESTAMP"]],
         [
            "data/a.parquet",
            // A UNION, as 1.x read one.
            ["STRUCT(UTINYINT, INTEGER, VARCHAR)"],
            ["VARCHAR", "DOUBLE", "TIMESTAMP", "STRUCT(a VARCHAR)", "TIME[]"],
         ],
         ["data/a.xlsx", [], ["VARCHAR", "DOUBLE", "TIMESTAMP"]],
      ];
      for (const [file, may, never] of kinds) {
         const wrong = [
            ...may.filter((t) => !isHeld("table", file, t)),
            ...[...never, ...SAFE].filter((t) => isHeld("table", file, t)),
         ];
         expect({ file, wrong }).toEqual({ file, wrong: [] });
      }
   });

   it("are named by a path in any form, and every type of a file that was not compared", () => {
      for (const path of [
         "'data/a.json'",
         "data/*.json",
         "data/a.ndjson",
         "data/a.json.gz",
         "https://h/a.json?v=1",
      ]) {
         expect([path, isHeld("table", path, "TIMESTAMP")]).toEqual([
            path,
            true,
         ]);
         expect([path, isHeld("table", path, "BIGINT")]).toEqual([path, false]);
      }
      expect(isHeld("virtual", "data/a.csv", "VARCHAR", undefined)).toBe(true);
      expect(isHeld("table", "data/a.avro", "BIGINT")).toBe(true);
      expect(isHeld("table", "s3://b/t", "BIGINT")).toBe(true);
   });

   it("are, for SQL, those of the files it reads and the literals that changed", () => {
      const held: [string, string][] = [
         ["SELECT * FROM read_json('data/a', format = 'array')", "TIMESTAMP"],
         ["SELECT * FROM 'data/a.json' -- it's a file", "TIMESTAMP"],
         ["SELECT * FROM read_csv('data/a.csv')", "DOUBLE"],
         ["SELECT p.c FROM 'a.parquet' p JOIN 'a.json' j USING (k)", "VARCHAR"],
         ["FROM delta_scan('s3://b/t')", "BIGINT"],
         ["SELECT * FROM 's3://b/t'", "BIGINT"],
         ["SELECT x'00' AS c", "VARCHAR"],
         [`SELECT ${"9".repeat(42)} AS c`, "DOUBLE"],
         ["SELECT row(1, 2) AS c", "STRUCT(INTEGER, INTEGER)"],
         // Each may read a view of a file.
         ["SELECT c FROM v", "TIMESTAMP"],
         ['SELECT c FROM "my v"', "DOUBLE"],
         ["TABLE v", "VARCHAR"],
         ["SELECT c FROM (SELECT * FROM db.main.v)", "VARCHAR"],
         ["SELECT v.c FROM 'a.parquet' p, v", "VARCHAR"],
         ["SELECT v.c FROM (VALUES (1)) AS t(a), v", "VARCHAR"],
         ["SELECT v.c FROM (VALUES (1)) t JOIN v ON true", "VARCHAR"],
         ["SELECT '--' AS a, c FROM v", "VARCHAR"],
         ["SELECT E'\\'' AS a, c FROM v -- '", "VARCHAR"],
         ["SELECT $$'$$ AS a, c FROM v -- '", "VARCHAR"],
         ["SELECT c FROM query_table('v')", "VARCHAR"],
      ];
      const not: [string, string][] = [
         ["SELECT * FROM read_json('data/a.json')", "BIGINT"],
         ['SELECT * FROM "data/a.parquet"', "VARCHAR"],
         ["SELECT * FROM parquet_scan('s3://b/a.parquet')", "TIMESTAMP"],
         [
            "SELECT ts AT TIME ZONE 'America/New_York' AS c FROM 'a.parquet'",
            "TIMESTAMP",
         ],
         ["SELECT 'a/b' AS c", "VARCHAR"],
         ["SELECT * FROM (VALUES ('x', 1), ('y', 2)) AS t(c, n)", "VARCHAR"],
         ["SELECT 'x' AS c FROM range(3)", "VARCHAR"],
         ["SELECT 1 AS c /* FROM v */", "VARCHAR"],
         ["SELECT c FROM v", "BIGINT"],
      ];
      expect(held.filter(([sql, t]) => !isHeld("sql", sql, t))).toEqual([]);
      expect(not.filter(([sql, t]) => isHeld("sql", sql, t))).toEqual([]);
   });

   it("are those of a name, which may be a view of a file", () => {
      for (const name of ["v", "main.orders", '"db"."main"."v"']) {
         for (const type of ["TIMESTAMP", "VARCHAR", "DOUBLE"]) {
            expect([name, type, isHeld("table", name, type)]).toEqual([
               name,
               type,
               true,
            ]);
         }
         expect(isHeld("table", name, "BIGINT")).toBe(false);
      }
   });

   it("are none that another engine or this DuckDB captured", () => {
      expect(isHeld("table", "p.d.events_*", "VARCHAR", "standardsql")).toBe(
         false,
      );
      const file = input("table", "data/a.json", "TIMESTAMP");
      const by = (publisher: string | undefined) =>
         heldBy({
            ...contractOf([file]),
            capturedBy: publisher ? { publisher } : undefined,
         }).length;
      expect([undefined, "0.25.0", "0.29.6"].map(by)).toEqual([1, 1, 1]);
      // 0.0.0 is a build from source.
      expect(["0.30.0", "0.31.2", "1.0.0", "0.0.0"].map(by)).toEqual([
         0, 0, 0, 0,
      ]);
   });
});

describe("the refusals no build may read past", () => {
   const json = input("table", "data/a.json", "TIMESTAMP");
   const table = input("table", "main.orders", "BIGINT");
   const contract = contractOf([json, table]);
   const refused = (i: Input, code: string, column = "c"): InputVerdict => ({
      connectionName: i.connectionName,
      handle: i.handle,
      verdict: "refused",
      reason: "refused",
      findings: [
         {
            id: "f",
            code,
            severity: "error",
            scope: "source",
            cause: "origin",
            message: "m",
            why: "w",
            detectedAt: "",
            detail: { tableColumns: [column] },
         } as unknown as InputVerdict["findings"][number],
      ],
      at: "",
   });
   const refusedOf = (...verdicts: InputVerdict[]) => [
      ...refusedToBuilds(
         contract,
         readsOf(contract.inputs),
         new Map(verdicts.map((v) => [inputKey("duckdb", v.handle), v])),
      ).values(),
   ];

   it("are an input still held and one whose column changed type with the release", () => {
      for (const verdict of [
         withHeld(
            undefined,
            heldForFirstCheck(
               contract,
               readsOf(contract.inputs),
               WHERE,
               new Date(0),
            ),
         )!.get(inputKey("duckdb", json.handle))!,
         refused(json, "load-type-field-mismatch"),
      ]) {
         expect(refusedOf(verdict)).toEqual([verdict]);
      }
   });

   it("are not drift: a table's, a column's that cannot have changed so, or a file gone", () => {
      expect(
         refusedOf(
            refused(table, "load-type-field-mismatch"),
            refused(json, "load-type-field-mismatch", "other"),
         ),
      ).toEqual([]);
      expect(refusedOf(refused(json, "load-table-missing"))).toEqual([]);
      expect(refusedOf({ ...refused(json, "x"), verdict: "bound" })).toEqual(
         [],
      );
   });
});
