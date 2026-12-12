// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { cellsEqual, compareRows, parseCsv, showRow, toCsv } from "./compare";

describe("cellsEqual", () => {
   it("compares a non-integer within a relative 1e-9 by default", () => {
      expect(cellsEqual(0.1 + 0.2, 0.3)).toBe(true);
      expect(cellsEqual(1.0000000001, 1)).toBe(true);
      expect(cellsEqual(1.001, 1)).toBe(false);
   });

   it("compares integers exactly, even where 1e-9 would pass", () => {
      expect(cellsEqual(3, 4)).toBe(false);
      expect(cellsEqual(1_000_000_000_000, 1_000_000_000_001)).toBe(false);
      expect(cellsEqual(42, 42)).toBe(true);
   });

   it("tolerance.abs: a difference within it passes", () => {
      expect(cellsEqual(455.75, 455.754, { abs: 0.005 })).toBe(true);
      expect(cellsEqual(455.75, 455.76, { abs: 0.005 })).toBe(false);
      // With a tolerance written, integers compare within it too.
      expect(cellsEqual(3, 4, { abs: 1 })).toBe(true);
   });

   it("tolerance.rel: a difference within that share of the larger passes", () => {
      expect(cellsEqual(100, 100.5, { rel: 0.01 })).toBe(true);
      expect(cellsEqual(100, 102, { rel: 0.01 })).toBe(false);
   });

   it("abs and rel together: within either passes", () => {
      expect(cellsEqual(1000, 1009, { abs: 0.5, rel: 0.01 })).toBe(true);
      expect(cellsEqual(0.001, 0.4, { abs: 0.5, rel: 0.01 })).toBe(true);
      expect(cellsEqual(1000, 1020, { abs: 0.5, rel: 0.01 })).toBe(false);
   });

   it("null equals null, and nothing else", () => {
      expect(cellsEqual(null, null)).toBe(true);
      expect(cellsEqual(null, undefined)).toBe(true);
      expect(cellsEqual(null, 0)).toBe(false);
      expect(cellsEqual(0, null)).toBe(false);
      expect(cellsEqual("", null)).toBe(false);
   });

   it("strings compare exactly", () => {
      expect(cellsEqual("emea", "emea")).toBe(true);
      expect(cellsEqual("emea", "EMEA")).toBe(false);
      // Not loose: a string does not read as the number it spells.
      expect(cellsEqual("42.50", 42.5)).toBe(false);
   });

   it("times: an ISO string and a Date name one instant", () => {
      expect(cellsEqual("2026-03-01", new Date("2026-03-01T00:00:00Z"))).toBe(
         true,
      );
      expect(
         cellsEqual("2026-03-01 09:00:00", new Date("2026-03-01T09:00:00Z")),
      ).toBe(true);
      expect(
         cellsEqual("2026-03-01 09:00:01", new Date("2026-03-01T09:00:00Z")),
      ).toBe(false);
   });

   it("loose (a CSV cell): numbers and booleans as spelled", () => {
      expect(cellsEqual(null, null, {}, true)).toBe(true);
      expect(cellsEqual("", "", {}, true)).toBe(true);
      expect(cellsEqual("", null, {}, true)).toBe(false);
      expect(cellsEqual("", "x", {}, true)).toBe(false);
      expect(cellsEqual("42.50", 42.5, {}, true)).toBe(true);
      expect(cellsEqual("42", 42, {}, true)).toBe(true);
      expect(cellsEqual("true", true, {}, true)).toBe(true);
      expect(cellsEqual("TRUE", true, {}, true)).toBe(true);
      expect(cellsEqual("false", true, {}, true)).toBe(false);
      expect(cellsEqual("emea", "emea", {}, true)).toBe(true);
   });
});

describe("compareRows", () => {
   it("a multiset: order does not matter", () => {
      const cmp = compareRows([{ a: 1 }, { a: 2 }], [{ a: 2 }, { a: 1 }]);
      expect(cmp).toEqual({ equal: true, failures: 0, diff: [] });
   });

   it("a multiset counts repeats", () => {
      const cmp = compareRows([{ a: 1 }, { a: 1 }], [{ a: 1 }, { a: 2 }]);
      expect(cmp.equal).toBe(false);
      expect(cmp.failures).toBe(2);
      expect(cmp.diff).toEqual([
         { kind: "missing", row: { a: 1 } },
         { kind: "extra", row: { a: 2 } },
      ]);
   });

   it("ordered: a swap is two moved rows", () => {
      const cmp = compareRows([{ a: 1 }, { a: 2 }], [{ a: 2 }, { a: 1 }], {
         ordered: true,
      });
      expect(cmp.equal).toBe(false);
      expect(cmp.failures).toBe(2);
      expect(cmp.diff.map((d) => d.kind)).toEqual(["moved", "moved"]);
   });

   it("ordered: a short result reports the missing rows", () => {
      const cmp = compareRows([{ a: 1 }, { a: 2 }], [{ a: 1 }], {
         ordered: true,
      });
      expect(cmp.diff).toEqual([{ kind: "missing", row: { a: 2 } }]);
   });

   it("compares only the columns the expectation names", () => {
      const cmp = compareRows([{ a: 1 }], [{ a: 1, b: "ignored" }]);
      expect(cmp.equal).toBe(true);
   });

   it("keyed: a changed row reports only the cells that differ", () => {
      const expected = [
         { region: "amer", revenue: 80.5, orders: 2 },
         { region: "emea", revenue: 165, orders: 2 },
         { region: "apac", revenue: 150, orders: 1 },
      ];
      const actual = [
         { region: "apac", revenue: 150, orders: 1 },
         { region: "emea", revenue: 166, orders: 2 },
         { region: "amer", revenue: 80.5, orders: 2 },
      ];
      const cmp = compareRows(expected, actual, { keys: ["region"] });
      expect(cmp.equal).toBe(false);
      expect(cmp.failures).toBe(1);
      expect(cmp.diff).toEqual([
         {
            kind: "changed",
            key: { region: "emea" },
            cells: [{ column: "revenue", expected: 165, actual: 166 }],
         },
      ]);
   });

   it("keyed: missing and extra keys", () => {
      const cmp = compareRows(
         [
            { k: "a", v: 1 },
            { k: "b", v: 2 },
         ],
         [
            { k: "a", v: 1 },
            { k: "c", v: 3 },
         ],
         { keys: ["k"] },
      );
      expect(cmp.diff).toEqual([
         { kind: "missing", row: { k: "b", v: 2 } },
         { kind: "extra", row: { k: "c", v: 3 } },
      ]);
      expect(cmp.failures).toBe(2);
   });

   it("one row expected, one returned, unequal: one changed entry naming the cells", () => {
      const cmp = compareRows(
         [{ revenue: 455.75, n: 6 }],
         [{ revenue: 490.75, n: 6 }],
      );
      expect(cmp).toEqual({
         equal: false,
         failures: 1,
         diff: [
            {
               kind: "changed",
               key: {},
               cells: [{ column: "revenue", expected: 455.75, actual: 490.75 }],
            },
         ],
      });
   });

   it("a column the result lacks is reported as a column", () => {
      const cmp = compareRows([{ a: 1, z: 2 }], [{ a: 1 }]);
      expect(cmp.equal).toBe(false);
      expect(cmp.diff).toEqual([{ kind: "column", column: "z" }]);
      expect(cmp.failures).toBeGreaterThan(0);
   });

   it("an empty result against expected rows: each row missing", () => {
      const cmp = compareRows([{ a: 1 }, { a: 2 }], []);
      expect(cmp.failures).toBe(2);
      expect(cmp.diff.every((d) => d.kind === "missing")).toBe(true);
   });

   it("tolerance applies to every cell", () => {
      expect(
         compareRows([{ v: 1.5 }], [{ v: 1.504 }], {
            tolerance: { abs: 0.005 },
         }).equal,
      ).toBe(true);
   });

   it("a key aligns rows but its cells still compare exactly", () => {
      const cmp = compareRows([{ k: "01", n: 1 }], [{ k: "1", n: 1 }], {
         keys: ["k"],
      });
      expect(cmp.equal).toBe(false);
   });

   it("within a tolerance, the actual rows' order does not change the verdict", () => {
      const expected = [{ v: 0 }, { v: 1 }];
      const tolerance = { abs: 0.6 };
      expect(
         compareRows(expected, [{ v: 0.5 }, { v: -0.5 }], { tolerance }).equal,
      ).toBe(true);
      expect(
         compareRows(expected, [{ v: -0.5 }, { v: 0.5 }], { tolerance }).equal,
      ).toBe(true);
   });

   it("loose: CSV text cells against typed values", () => {
      const cmp = compareRows(
         [{ region: "emea", revenue: "42.50", ok: "true", note: null }],
         [{ region: "emea", revenue: 42.5, ok: true, note: null }],
         { loose: true },
      );
      expect(cmp.equal).toBe(true);
   });
});

describe("CSV", () => {
   it("parses quotes, embedded commas, quotes and newlines, and CRLF", () => {
      const text =
         'name,quote,n\r\n"Smith, Ada","she said ""hi""",1\r\n"two\nlines",,2\r\n';
      expect(parseCsv(text)).toEqual({
         columns: ["name", "quote", "n"],
         rows: [
            { name: "Smith, Ada", quote: 'she said "hi"', n: "1" },
            { name: "two\nlines", quote: null, n: "2" },
         ],
      });
   });

   it("an unquoted empty cell is null, a quoted one the empty string", () => {
      expect(parseCsv('a,b\n,""\n').rows).toEqual([{ a: null, b: "" }]);
   });

   it("roundtrips null and the empty string, and a one-column null row", () => {
      const rows = [
         { id: "1", note: "" },
         { id: "2", note: null },
      ];
      expect(parseCsv(toCsv(["id", "note"], rows)).rows).toEqual(rows);
      expect(parseCsv(toCsv(["note"], [{ note: null }])).rows).toEqual([
         { note: null },
      ]);
      expect(parseCsv(toCsv(["note"], [])).rows).toEqual([]);
      expect(parseCsv(toCsv(["note"], [{ note: "" }])).rows).toEqual([
         { note: "" },
      ]);
   });

   it("a generated golden matches the rows it was written from", () => {
      const rows = [
         { id: 1, note: "" },
         { id: 2, note: null },
      ];
      const golden = parseCsv(toCsv(["id", "note"], rows));
      expect(
         compareRows(golden.rows, rows, { loose: true, keys: ["id"] }).equal,
      ).toBe(true);
      const one = parseCsv(toCsv(["note"], [{ note: null }]));
      expect(
         compareRows(one.rows, [{ note: null }], { loose: true }).equal,
      ).toBe(true);
   });

   it("reads a file with no final newline, skips blank lines and a BOM", () => {
      expect(parseCsv("﻿a,b\n\n1,2")).toEqual({
         columns: ["a", "b"],
         rows: [{ a: "1", b: "2" }],
      });
   });

   it("a short row's missing cells are null", () => {
      expect(parseCsv("a,b\n1\n").rows).toEqual([{ a: "1", b: null }]);
   });

   it("toCsv quotes what needs it and writes null as empty", () => {
      expect(
         toCsv(
            ["a", "b"],
            [
               { a: "x,y", b: null },
               { a: 'say "hi"', b: 3 },
            ],
         ),
      ).toBe('a,b\n"x,y",\n"say ""hi""",3\n');
   });

   it("toCsv then parseCsv roundtrips text", () => {
      const columns = ["id", "text", "multi"];
      const rows = [
         { id: "1", text: 'a "quoted", comma', multi: "line one\nline two" },
         { id: "2", text: "", multi: "crlf\r\nend" },
         { id: "3", text: "plain", multi: "x" },
      ];
      const back = parseCsv(toCsv(columns, rows));
      expect(back.columns).toEqual(columns);
      expect(back.rows).toEqual(rows);
   });

   it("toCsv writes a Date as ISO", () => {
      expect(toCsv(["t"], [{ t: new Date("2026-03-01T09:00:00Z") }])).toBe(
         "t\n2026-03-01T09:00:00.000Z\n",
      );
   });
});

describe("cellsEqual: review cases", () => {
   it("integers past 2^53 compare exactly, as text against a bigint", () => {
      expect(cellsEqual("9007199254740992", 9007199254740993n, {}, true)).toBe(
         false,
      );
      expect(cellsEqual("9007199254740993", 9007199254740993n, {}, true)).toBe(
         true,
      );
   });

   it("an infinity equals only itself", () => {
      expect(cellsEqual("Infinity", 1, {}, true)).toBe(false);
      expect(cellsEqual(Infinity, Infinity)).toBe(true);
   });

   it("a nested cell compares as its JSON", () => {
      expect(cellsEqual('[{"n":1}]', [{ n: 2 }], {}, true)).toBe(false);
      expect(cellsEqual('[{"n":1}]', [{ n: 1 }], {}, true)).toBe(true);
      expect(toCsv(["c"], [{ c: [{ n: 1 }] }])).toBe('c\n"[{""n"":1}]"\n');
   });

   it("text that looks like a date compares as text in a text column", () => {
      expect(
         cellsEqual("2026-03-01", "2026-03-01 00:00:00", {}, false, false),
      ).toBe(false);
      expect(
         cellsEqual("2026-03-01", "2026-03-01 00:00:00", {}, false, true),
      ).toBe(true);
      expect(
         cellsEqual(
            "2026-03-01",
            new Date("2026-03-01T00:00:00Z"),
            {},
            false,
            false,
         ),
      ).toBe(true);
   });

   it("a fractional key pairs within the tolerance", () => {
      const cmp = compareRows([{ k: 1.5, n: 1 }], [{ k: 1.5000000001, n: 1 }], {
         keys: ["k"],
      });
      expect(cmp.failures).toBe(0);
   });
});

describe("compareRows: review cases, second round", () => {
   it("takes the row whose key matches exactly before a normalized one", () => {
      const expected = [{ k: "1", n: 1 }];
      for (const actual of [
         [
            { k: "01", n: 1 },
            { k: "1", n: 1 },
         ],
         [
            { k: "1", n: 1 },
            { k: "01", n: 1 },
         ],
      ]) {
         expect(compareRows(expected, actual, { keys: ["k"] }).failures).toBe(
            1,
         );
      }
   });

   it("re-pairs rows under the default tolerance, whatever their order", () => {
      const expected = [{ v: 1.5 }, { v: 1.500000002 }];
      const a = [{ v: 1.500000001 }, { v: 1.499999999 }];
      expect(compareRows(expected, a).failures).toBe(0);
      expect(compareRows(expected, [...a].reverse()).failures).toBe(0);
   });

   it("an ordered row's diff names the cells that decided it", () => {
      const cmp = compareRows(
         [{ d: "2026-03-01", n: 1 }],
         [{ d: "2026-03-01 00:00:00", n: 1 }],
         { ordered: true, temporal: [] },
      );
      expect(cmp.diff).toMatchObject([{ kind: "moved", cells: ["d"] }]);
   });

   it("parseCsv refuses a quoted cell the file never closes", () => {
      expect(() => parseCsv('n\n"7')).toThrow(/not closed/);
      expect(parseCsv('n\n"7"').rows).toEqual([{ n: "7" }]);
   });
});

describe("showRow", () => {
   it("shows a row as key=value pairs", () => {
      expect(showRow({ region: "emea", revenue: 42.5, x: null })).toBe(
         'region="emea" revenue=42.5 x=null',
      );
   });
});
