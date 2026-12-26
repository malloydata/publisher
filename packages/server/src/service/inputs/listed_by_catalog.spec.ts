// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Contracts that v0.30.0 captured, judged after a check by this release: the
// judge refuses a contract with the database's type for a column that the
// catalog does not list, so one of a table that no check finds listed would be
// refused by the upgrade alone. testdata/release_skew/listed holds the data,
// the package, and the contract that v0.30.0's own code captured from them; the
// BigQuery wildcard's is that release's buildContract over a schema as Malloy
// reads one, with no BigQuery behind it.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { describeOutputTypes } from "../extracts/describe_extract";
import { decodeContract, type InputContract } from "./contract";
import { judge, type ObservedColumn } from "./judge";
import { foundBy } from "./observations";
import { nativeTypes, readInputs, type Reading } from "./read_inputs";

const FIXTURES = path.join(__dirname, "testdata", "release_skew");
const text = (...file: string[]) =>
   fs.readFileSync(path.join(FIXTURES, ...file), "utf8");
const BOUND = { state: "bound", widened: [] as string[] } as const;
const seenIn = (reading: Reading) => {
   if (!("columns" in reading)) throw new Error(JSON.stringify(reading));
   return {
      connectionIdentity: "a",
      readerVersion: 1,
      checkedAt: new Date(0),
      ...foundBy(reading),
   };
};
const on = (dialect: string) => ({ identity: "a", readerVersion: 1, dialect });

describe("a contract from v0.30.0, judged after a check", () => {
   let dir: string;
   let db: DuckDBConnection;
   let inputs: InputContract[];
   const { capturedBy } = decodeContract(
      JSON.parse(text("listed", "contract.v0.30.0.json")),
   );
   const inputOf = (handle: string): InputContract => {
      const input = inputs.find((i) => i.handle.endsWith(handle));
      if (!input) throw new Error(`no input ${handle}`);
      return input;
   };

   beforeAll(async () => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "listed-"));
      const at = dir.replaceAll("\\", "/");
      const filled = (file: string) =>
         text("listed", file).replaceAll("$DIR", at);
      inputs = decodeContract(
         JSON.parse(filled("contract.v0.30.0.json")),
      ).inputs;
      db = new DuckDBConnection("db", path.join(dir, "d.duckdb"));
      for (const sql of filled("data.sql").split(/;\r?\n/)) {
         if (sql.trim()) await db.runSQL(sql);
      }
   }, 60_000);
   afterAll(async () => {
      await db?.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   for (const handle of ["plain", "seen", "file.parquet'", "lk.main.plain"]) {
      it(`binds ${handle}`, async () => {
         const { columns, ...input } = inputOf(handle);
         const [reading] = await readInputs(
            nativeTypes(async () => db, describeOutputTypes),
            [
               {
                  connectionName: "db",
                  kind: "table",
                  asked: input.handle,
                  columns: columns.map((c) => c.name),
               },
            ],
            0,
         );
         expect(columns.length).toBeGreaterThan(3);
         expect(
            judge(
               { ...input, columns },
               seenIn(reading),
               on("duckdb"),
               capturedBy,
            ),
         ).toEqual(BOUND);
      });
   }

   it("binds a BigQuery wildcard, which no catalog lists, by Malloy's read", () => {
      const input = inputOf("events_*");
      const place = input.columns.find((c) => c.name === "place");
      expect(place).toMatchObject({ nativeType: "geography" });
      const read = (type: string, by = capturedBy) =>
         judge(
            input,
            seenIn({
               columns: [
                  { name: "id", type: "number", numberKind: "bigint" },
                  { name: "place", type },
               ],
               notInCatalog: true,
            }),
            on("standardsql"),
            by,
         );
      expect(read("sql native")).toEqual(BOUND);
      expect(read("string").state).toBe("broken");
      // This release writes no such word for a table: there it is the catalog's.
      for (const publisher of ["0.31.0", "0.0.0-dev"]) {
         expect(read("sql native", { publisher })).toEqual({
            state: "broken",
            finding: {
               kind: "columns",
               columns: [
                  { name: "place", expected: "geography", unlisted: true },
               ],
            },
         });
      }
   });
});

describe("a type that an earlier Malloy read another way", () => {
   const capturedBy = { publisher: "0.30.0" };
   type Side = Omit<ObservedColumn, "name"> & { nativeType: string };
   const { cases } = JSON.parse(text("earlier_spellings.json")) as {
      cases: { dialect: string; column: string; captured: Side; read: Side }[];
   };
   for (const { dialect, column: name, captured, read } of cases) {
      it(`is no change of a ${dialect} ${captured.nativeType} read as ${read.nativeType}`, () => {
         const input = {
            connectionName: "db",
            handle: "t",
            kind: "table",
            origin: "inferred",
            columns: [{ name, ...captured }],
            schema: { dialect },
         } as InputContract;
         // As a capture reads it, with both types, and as a check does.
         for (const now of [read, { nativeType: read.nativeType }]) {
            const columns = [{ name, ...now }] as ObservedColumn[];
            expect(
               judge(input, seenIn({ columns }), on(dialect), capturedBy),
            ).toEqual(BOUND);
         }
      });
   }

   it("is no change either where only Malloy's types are read", () => {
      const state = (contract: object, numberKind: string) =>
         judge(
            {
               connectionName: "db",
               handle: "t",
               kind: "table",
               origin: "inferred",
               columns: [{ name: "big", ...contract }],
               schema: { dialect: "duckdb" },
            } as InputContract,
            seenIn({
               columns: [
                  { name: "big", type: "number", numberKind },
               ] as ObservedColumn[],
            }),
            on("duckdb"),
            capturedBy,
         ).state;
      // This release reads a HUGEINT as a bigint.
      const nativeType = "HUGEINT";
      expect(state({ type: "sql native", nativeType }, "bigint")).toBe("bound");
      expect(
         state({ type: "number", numberKind: "float", nativeType }, "bigint"),
      ).toBe("bound");
      expect(state({ type: "sql native", nativeType }, "float")).toBe("broken");
   });
});
