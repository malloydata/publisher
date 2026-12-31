// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The conformance runner's strict comparison of a stored answer with live: it
// must not flag differences two correct plans produce (float noise, row order, -0, a bigint and a number of one
// value, the reference id Malloy mints per compile on a nested field), and it
// must still flag real ones (digit strings, integers beyond float tolerance,
// bigints above 2^53, null against a value). Then how both comparisons pair
// unordered rows: float noise never decides it, and a real difference still
// fails.

import { describe, expect, it } from "bun:test";
import {
   type Row,
   rowDifference,
   strictFieldDifference,
   strictRowDifference,
   withOrdering,
} from "./answer_difference";

describe("strictRowDifference: no false differences", () => {
   it("a float sum landing on an integer one way and just off it the other", () => {
      // sum of ten 0.1s: 0.9999999999999999 in one order, 1 in another.
      let s = 0;
      for (let i = 0; i < 10; i++) s += 0.1;
      expect(s).not.toBe(1);
      expect(strictRowDifference([{ v: 1 }], [{ v: s }])).toBeUndefined();
      expect(
         strictRowDifference([{ v: 3 }], [{ v: 3.0000000000000004 }]),
      ).toBeUndefined();
   });

   it("float noise that reorders rows tied on a float column", () => {
      const a = 0.1 + 0.2; // 0.30000000000000004
      const b = 0.3;
      const today = [
         { avg: a, name: "z" },
         { avg: b, name: "a" },
      ];
      const cutover = [
         { avg: b, name: "z" },
         { avg: a, name: "a" },
      ];
      expect(strictRowDifference(today, cutover)).toBeUndefined();
   });

   it("row order, -0 and 0, bigint and number of one value", () => {
      expect(
         strictRowDifference(
            [
               { k: "a", n: 1 },
               { k: "b", n: 2 },
            ],
            [
               { k: "b", n: 2 },
               { k: "a", n: 1 },
            ],
         ),
      ).toBeUndefined();
      expect(strictRowDifference([{ v: -0 }], [{ v: 0 }])).toBeUndefined();
      expect(
         strictRowDifference([{ v: 12345678901n }], [{ v: 12345678901 }]),
      ).toBeUndefined();
      expect(strictRowDifference([{ v: null }], [{ v: null }])).toBeUndefined();
   });
});

describe("strictRowDifference: real differences still flagged", () => {
   it("integers, strings with leading zeros, null against a value, bigints", () => {
      expect(strictRowDifference([{ v: 1 }], [{ v: 2 }])).toBeDefined();
      expect(strictRowDifference([{ v: "007" }], [{ v: "7" }])).toBeDefined();
      expect(strictRowDifference([{ v: "7" }], [{ v: 7 }])).toBeDefined();
      expect(strictRowDifference([{ v: null }], [{ v: 0 }])).toBeDefined();
      expect(strictRowDifference([{ v: true }], [{ v: 1 }])).toBeDefined();
      expect(
         strictRowDifference(
            [{ v: 9007199254740993n }],
            [{ v: 9007199254740992 }],
         ),
      ).toBeDefined();
      expect(strictRowDifference([{ v: 1.5 }], [{ v: 1.6 }])).toBeDefined();
      expect(
         strictRowDifference([{ d: "2024-01-01" }], [{ d: "2024-01-02" }]),
      ).toBeDefined();
      expect(
         strictRowDifference(
            [{ d: "2024-01-01" }],
            [{ d: "2024-01-01T00:00:00.000Z" }],
         ),
      ).toBeDefined();
      expect(strictRowDifference([{ v: 1 }], [{ v: 1 }, { v: 1 }])).toBe(
         "row counts differ: 1 against 2",
      );
   });
});

describe("rowDifference: values as DuckDB returns them", () => {
   it("a digit string pairs with its number, float noise beside it", () => {
      expect(
         rowDifference(
            [
               { a: 3.3, n: "12", r: "x" },
               { a: 3.3, n: 12, r: "y" },
            ],
            [
               { a: 3.3, n: "12", r: "y" },
               { a: 3.3000000000000003, n: 12, r: "x" },
            ],
         ),
      ).toBeUndefined();
      expect(rowDifference([{ t: ["a", "b"] }], [{ t: ["b", "a"] }])).toBe(
         'row 0 column t: ["a","b"] against ["b","a"]',
      );
   });
});

describe("strictRowDifference: false equals", () => {
   it("tells two different strings of digits apart", () => {
      // A zip or account code; a cast that round-trips through a number
      // drops the leading zeros.
      expect(strictRowDifference([{ z: "007" }], [{ z: "7" }])).toBeDefined();
   });
   it("compares integers exactly, not within a float tolerance", () => {
      expect(
         strictRowDifference(
            [{ n: 1_000_000_000_000 }],
            [{ n: 1_000_000_000_500 }],
         ),
      ).toBeDefined();
   });
   it("tells two bigints above 2^53 apart", () => {
      expect(
         strictRowDifference(
            [{ n: 9007199254740993n }],
            [{ n: 9007199254740992n }],
         ),
      ).toBeDefined();
   });
});

const nest = (refId: string) => [
   {
      name: "x",
      type: {
         kind: "array_type",
         element_type: {
            kind: "record_type",
            fields: [
               {
                  name: "d",
                  annotations: [
                     {
                        value: `#(malloy) reference_id = "${refId}" drill_expression { kind = field_reference name = d path = [x] code = d }\n`,
                     },
                  ],
                  type: { kind: "date_type" },
               },
            ],
         },
      },
      annotations: [],
   },
];

describe("strictFieldDifference over a nest", () => {
   it("two compiles of one nest query are equal", () => {
      expect(
         strictFieldDifference(
            nest("6b35ece0-770f-4987-afdd-155867a7bb84"),
            nest("9fda3b84-333a-47ef-998a-63e825a0b22a"),
         ),
      ).toBeUndefined();
   });
});

const field = (
   name: string,
   type: unknown,
   annotations: string[] = [],
): unknown => ({
   name,
   type,
   annotations: annotations.map((value) => ({ value })),
});

const LIVE = {
   rows: [
      { region: "east", total: 3 },
      { region: "west", total: 1.5 },
   ],
   fields: [
      field("region", { kind: "string_type" }),
      field("total", { kind: "number_type", subtype: "integer" }, [
         "# currency",
      ]),
   ],
};

describe("a stored answer against live", () => {
   it("is equal for the same rows in another order, a number's subtype and drill annotations aside", () => {
      expect(
         strictRowDifference(LIVE.rows, [
            { region: "west", total: 1.5 + 1e-12 },
            { region: "east", total: 3 },
         ]),
      ).toBeUndefined();
      expect(
         strictFieldDifference(LIVE.fields, [
            field("region", { kind: "string_type" }, [
               '#(malloy) drill_expression = region reference_id = "x"',
            ]),
            field("total", { kind: "number_type" }, ["# currency"]),
         ]),
      ).toBeUndefined();
   });

   it("names where rows differ, never a value", () => {
      expect(
         strictRowDifference(LIVE.rows, [
            { region: "east", total: 4 },
            { region: "west", total: 1.5 },
         ]),
      ).toBe("row 0 column total");
      expect(strictRowDifference(LIVE.rows, LIVE.rows.slice(1))).toBe(
         "row counts differ: 2 against 1",
      );
   });

   it("names a metadata difference: a dropped annotation or timeframe", () => {
      expect(
         strictFieldDifference(LIVE.fields, [
            LIVE.fields[0],
            field("total", { kind: "number_type" }),
         ]),
      ).toBe("total.annotations");
      expect(
         strictFieldDifference(
            [field("m", { kind: "date_type", timeframe: "month" })],
            [field("m", { kind: "date_type" })],
         ),
      ).toBe("m.type");
   });
});

const NOISY = 3.3000000000000003;

for (const [name, difference] of [
   ["rowDifference", rowDifference],
   ["strictRowDifference", strictRowDifference],
] as const) {
   describe(`${name}: pairing unordered rows`, () => {
      /** Two regions a query's other columns do not tell apart. */
      const regions = (north: number, south: number): Row[] => [
         { a: north, c: 20, nn: 11, region: "north" },
         { a: south, c: 20, nn: 11, region: "south" },
      ];

      it("float noise on either side does not swap rows alike in every other number", () => {
         expect(3.3).not.toBe(NOISY);
         for (const [x, y] of [
            [regions(3.3, 3.3), regions(NOISY, 3.3)],
            [regions(3.3, 3.3), regions(3.3, NOISY)],
            [regions(NOISY, 3.3), regions(3.3, NOISY)],
            [regions(3.3, NOISY), regions(NOISY, 3.3).reverse()],
         ]) {
            expect(difference(x, y)).toBeUndefined();
            expect(difference(y, x)).toBeUndefined();
         }
      });

      it("noise that rounds to different digits still pairs", () => {
         // Either side of a 12-digit rounding boundary.
         const low = 1.0000000000049;
         const high = 1.0000000000051;
         expect(
            difference(regions(low, high), regions(high, low)),
         ).toBeUndefined();
      });

      it("rows of numbers alone pair by a full matching, not the first fit", () => {
         // 1 + 6e-10 is within tolerance of both others; they are not of
         // each other. Taking it for the first row leaves the last unpaired.
         const mid = 1 + 6e-10;
         const far = 1 + 1.2e-9;
         expect(
            difference(
               [{ v: mid }, { v: 1.5 }, { v: far }],
               [{ v: mid }, { v: 1 }, { v: 1.5 }],
            ),
         ).toBeUndefined();
         expect(
            difference([{ v: 1 }, { v: 1 }], [{ v: mid }, { v: far }]),
         ).toBeDefined();
      });

      it("agrees with trying every pairing, on small random sets", () => {
         let seed = 7;
         const next = (n: number) => {
            seed = (seed * 48271) % 2147483647;
            return seed % n;
         };
         const steps = [0, 6e-10, 1.2e-9, 1.8e-9];
         const row = (): Row => ({
            v: 1 + steps[next(4)],
            w: 1.5 + steps[next(2)],
            // In an order no one knows, so compared in order.
            nest: next(3) === 0 ? [{ r: 1 }, { r: 2 }] : [{ r: 2 }, { r: 1 }],
         });
         const close = (x: Row, y: Row) =>
            JSON.stringify(x.nest) === JSON.stringify(y.nest) &&
            ["v", "w"].every((c) => {
               const [p, q] = [x[c] as number, y[c] as number];
               return Math.abs(p - q) <= 1e-9 * Math.max(p, q);
            });
         const pairs = (x: Row[], y: Row[]): boolean =>
            x.length === 0 ||
            y.some(
               (r, i) =>
                  close(x[0], r) &&
                  pairs(
                     x.slice(1),
                     y.filter((_, j) => j !== i),
                  ),
            );
         const seen = { equal: 0, different: 0 };
         for (let i = 0; i < 2_000; i++) {
            const x = Array.from({ length: 5 }, row);
            const y = Array.from({ length: 5 }, row);
            const equal = pairs(x, y);
            seen[equal ? "equal" : "different"]++;
            expect(difference(x, y) === undefined).toBe(equal);
         }
         expect(seen.equal).toBeGreaterThan(20);
         expect(seen.different).toBeGreaterThan(20);
      });

      it("a value moved from one row to another is a difference", () => {
         expect(
            difference(
               [
                  { a: 3.3, region: "north" },
                  { a: 4.4, region: "south" },
               ],
               [
                  { a: 4.4, region: "north" },
                  { a: 3.3, region: "south" },
               ],
            ),
         ).toBe(
            name === "rowDifference"
               ? "row 0 column a: 3.3 against 4.4"
               : "row 0 column a",
         );
      });

      it("a row duplicated in place of another is a difference", () => {
         const [north, south] = regions(3.3, 3.3);
         expect(difference([north, south], [north, north])).toBeDefined();
         expect(difference([north, north], [north, south])).toBeDefined();
         expect(
            difference([north, north, south], [north, south, south]),
         ).toBeDefined();
      });

      it("a float beyond the tolerance is a difference", () => {
         expect(
            difference(regions(3.3, 3.3), regions(3.3, 3.3 + 1e-8)),
         ).toBeDefined();
      });

      it("an infinity equals only itself, and NaN only NaN", () => {
         const inf = Infinity;
         for (const [x, y] of [
            [inf, 5],
            [inf, 5.5],
            [-inf, 5.5],
            [inf, -inf],
            [inf, NaN],
            [NaN, 5.5],
         ]) {
            expect(difference([{ v: x }], [{ v: y }])).toBeDefined();
            expect(difference([{ v: y }], [{ v: x }])).toBeDefined();
            expect(difference(regions(x, 3.3), regions(y, 3.3))).toBeDefined();
         }
         for (const x of [inf, -inf, NaN]) {
            expect(difference([{ v: x }], [{ v: x }])).toBeUndefined();
            expect(
               difference(regions(x, 3.3), regions(x, 3.3).reverse()),
            ).toBeUndefined();
         }
         if (name === "rowDifference") {
            expect(difference([{ v: inf }], [{ v: 5 }])).toBe(
               "row 0 column v: Infinity against 5",
            );
         }
      });

      it("an integer or a string off by one is a difference, noise beside it", () => {
         const [north, south] = regions(3.3, 3.3);
         expect(
            difference(
               [north, south],
               [
                  { ...north, a: NOISY },
                  { ...south, c: 21 },
               ],
            ),
         ).toBeDefined();
         expect(
            difference(
               [north, south],
               [
                  { ...north, a: NOISY },
                  { ...south, region: "West" },
               ],
            ),
         ).toBeDefined();
      });

      it("a nest's noise pairs its row, and a nest's difference does not", () => {
         const rows = (north: number, south: number, last = "z"): Row[] => [
            {
               k: 1,
               nest: [
                  { a: north, r: "x" },
                  { a: 1.5, r: "y" },
               ],
            },
            {
               k: 1,
               nest: [
                  { a: south, r: "x" },
                  { a: 1.5, r: last },
               ],
            },
         ];
         expect(difference(rows(3.3, 3.3), rows(NOISY, 3.3))).toBeUndefined();
         expect(difference(rows(3.3, 3.3), rows(3.3, NOISY))).toBeUndefined();
         expect(difference(rows(3.3, 3.3), rows(3.3, 3.4))).toBeDefined();
         expect(
            difference(rows(3.3, 3.3), rows(3.3, NOISY, "y")),
         ).toBeDefined();
         // A value moved between two rows' nests.
         expect(difference(rows(3.3, 4.4), rows(4.4, 3.3))).toBeDefined();
      });

      it("a nest is held to its order: strictly when unknown, up to ties when known", () => {
         const nest = (...r: string[]): Row[] => [
            { k: 1, nest: r.map((x) => ({ n: x === "low" ? 1 : 2, r: x })) },
         ];
         const known = (rows: Row[]) =>
            withOrdering(rows, {
               orderBy: [],
               nests: {
                  nest: { orderBy: [{ field: "n", dir: "desc" }], nests: {} },
               },
            });
         expect(difference(nest("x", "y"), nest("y", "x"))).toBeDefined();
         expect(
            difference(
               known(nest("x", "y", "low")),
               known(nest("y", "x", "low")),
            ),
         ).toBeUndefined();
         expect(
            difference(
               known(nest("x", "y", "low")),
               known(nest("low", "x", "y")),
            ),
         ).toBeDefined();
      });

      it("pairs a large noisy set of numbers quickly, and finds one bad row in it", () => {
         const n = 20_000;
         const rows = Array.from({ length: n }, (_, i) => ({
            a: (i % 100) / 7,
            id: i,
         }));
         const noisy = rows
            .map((r) => ({ ...r, a: r.a * (1 + 2 ** -52) }))
            .reverse();
         const start = performance.now();
         expect(difference(rows, noisy)).toBeUndefined();
         noisy[5] = { ...noisy[5], a: noisy[5].a + 1 };
         expect(difference(rows, noisy)).toBeDefined();
         expect(performance.now() - start).toBeLessThan(5_000);
      });
   });
}
