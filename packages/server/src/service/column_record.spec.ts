// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How a version's drift baseline is settled from the record it was given and
 * what a load read (docs/package-versions.md, "Refused parts"): nothing a
 * record leaves out is skipped silently, a placement never overrides what an
 * accepting publish took, and a key is only ever looked up.
 */
import { describe, expect, it } from "bun:test";
import {
   collationDrift,
   gateComparedColumns,
   columnKey,
   combineRecords,
   completeBaseline,
   placedColumnRecord,
   unknownTables,
   type ColumnRecord,
   lostTableCode,
   driftRefusals,
} from "./column_record";
import { testFileURL } from "../test_helpers/test_file_url";

const T = "warehouse:public.t";
const U = "warehouse:public.u";

describe("completeBaseline", () => {
   it("takes a table the record holds no collations for from the load, and names it", () => {
      const compared: ColumnRecord = { types: { [T]: { a: "string" } } };
      const read: ColumnRecord = {
         types: { [T]: { a: "string" } },
         collations: { [T]: { a: "C" } },
      };
      expect(completeBaseline(compared, read, false)).toEqual({
         types: { [T]: { a: "string" } },
         collations: { [T]: { a: "C" } },
         firstLoad: [T],
      });
   });

   it("takes a table the record holds no types for from the load, and names it", () => {
      const read: ColumnRecord = {
         types: { [T]: { a: "string" }, [U]: { b: "number" } },
      };
      const baseline = completeBaseline(
         { types: { [T]: { a: "number" } } },
         read,
         false,
      );
      expect(baseline.types[T]).toEqual({ a: "number" });
      expect(baseline.firstLoad).toEqual([U]);
   });

   it("names nothing for an accepting publish, whose own read is the baseline", () => {
      const read: ColumnRecord = { types: { [T]: { a: "string" } } };
      expect(completeBaseline(undefined, read, true)).toEqual(read);
   });
});

describe("collationDrift", () => {
   const compared: ColumnRecord = {
      types: { [T]: { a: "string", b: "string" } },
      collations: { [T]: { a: "C" } },
   };

   it("counts a changed collation, and a column the record holds none for", () => {
      expect(collationDrift(compared, { [T]: { a: "und", b: "C" } })).toEqual([
         columnKey(T, "a"),
         columnKey(T, "b"),
      ]);
   });

   it("leaves a table the record holds no collations for to completeBaseline", () => {
      expect(collationDrift(compared, { [U]: { c: "C" } })).toEqual([]);
   });
});

describe("combineRecords", () => {
   it("treats an empty record as no record", () => {
      expect(combineRecords(undefined, { types: {} })).toBeUndefined();
   });

   it("fills a first-load table from a placement, never one an accepting publish took", () => {
      const stored: ColumnRecord = {
         types: { [T]: { a: "string" }, [U]: { b: "string" } },
         firstLoad: [U],
      };
      const placed: ColumnRecord = {
         types: { [T]: { a: "number" }, [U]: { b: "number" } },
      };
      expect(combineRecords(stored, placed)).toEqual({
         types: { [T]: { a: "string" }, [U]: { b: "number" } },
      });
   });
});

describe("a placement's record keys", () => {
   it("are refused unless the compiled version reads the table they name", () => {
      const read: ColumnRecord = { types: { [T]: { a: "string" } } };
      expect(
         unknownTables(
            {
               types: { [T]: { a: "string" } },
               collations: { "warehouse:sql:SELECT pg_sleep(30)": {} },
            },
            read,
         ),
      ).toEqual(["warehouse:sql:SELECT pg_sleep(30)"]);
   });

   it("must read as <connection>:<table>, and never carry firstLoad", () => {
      for (const value of [
         { types: { "x'); DROP TABLE t; --": {} } },
         { types: { ":t": {} } },
         { types: {}, collations: { "no-table:": {} } },
         { types: {}, firstLoad: [T] },
      ]) {
         expect(() => placedColumnRecord(value)).toThrow();
      }
      expect(placedColumnRecord({ types: { [T]: { a: "string" } } })).toEqual({
         types: { [T]: { a: "string" } },
      });
   });
});

describe("gateComparedColumns", () => {
   const source = (notes: string[], blockNotes: string[] = []) => ({
      type: "table",
      connection: "duckdb",
      tablePath: "t",
      fields: [
         { name: "region", type: "string" },
         { name: "id", type: "number" },
      ],
      annotations: {
         notes: notes.map((text) => ({ text })),
         blockNotes: blockNotes.map((text) => ({ text })),
      },
   });
   const region = (s: unknown) =>
      [...gateComparedColumns(s as never)].map((k) => k.split("\u0000")[1]);

   it.each([
      ["on the definition itself", source(["#(authorize) region = 'x'\n"])],
      ["on the statement", source([], ["#(access_filter) region = 'x'\n"])],
      ["in brackets", source(["#[access_filter] region = 'x'\n"])],
      ["as a block", source(["#|(authorize)\nregion = 'x'\n|#\n"])],
   ])("reads a gate written %s as the compiler attaches it", (_how, s) => {
      expect(region(s)).toEqual(["region"]);
   });

   it("reads no gate from a note on another route", () => {
      expect(region(source(["#(doc) region = 'x'\n"]))).toEqual([]);
   });
});

describe("lostTableCode", () => {
   it("names a lost connection, an unreadable table and a missing one by what the warehouse said", () => {
      expect(lostTableCode('password authentication failed for user "x"')).toBe(
         "load-connection-unavailable",
      );
      expect(lostTableCode("connect ECONNREFUSED 127.0.0.1:5432")).toBe(
         "load-connection-unavailable",
      );
      expect(lostTableCode("permission denied for table t")).toBe(
         "load-table-unreadable",
      );
      expect(lostTableCode('relation "t" does not exist')).toBe(
         "load-table-missing",
      );
   });
});

describe("driftRefusals", () => {
   const at = (line: number) => ({
      url: testFileURL("p", "m.malloy"),
      range: {
         start: { line, character: 8 },
         end: { line, character: 40 },
      },
   });
   const table = { type: "table", connection: "c", tablePath: "t" };
   const modelDef = {
      contents: {
         gated: {
            ...table,
            location: at(1),
            fields: [{ name: "region", type: "string" }],
            annotations: {
               blockNotes: [{ text: "#(access_filter) region = 'x'\n" }],
            },
         },
         plain: {
            ...table,
            location: at(2),
            fields: [
               { name: "region", type: "string" },
               {
                  name: "r",
                  type: "string",
                  e: { node: "field", path: ["region"] },
               },
            ],
         },
      },
   };
   const none = { lost: new Map(), changed: new Map() };

   it("refuses only a gate comparing a column whose collation changed, never a reader of it", () => {
      expect(
         driftRefusals("m.malloy", modelDef, {
            ...none,
            collation: new Set([columnKey("c:t", "region")]),
         }).map((r) => [r.name, r.code]),
      ).toEqual([["gated", "load-gate-compare-changed"]]);
   });

   it("refuses the gate and every reader of a column whose type changed", () => {
      expect(
         driftRefusals("m.malloy", modelDef, {
            ...none,
            changed: new Map([["c:t", new Set(["region"])]]),
         }).map((r) => [r.name, r.code]),
      ).toEqual([
         ["gated", "load-gate-compare-changed"],
         ["plain", "load-type-changed"],
      ]);
   });
});
