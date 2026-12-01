// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   STORED_STRINGS_COMPARE_UNKNOWN_CODE,
   storedStringsCompareUnknownWarnings,
} from "./package_warnings";
import { withStringsUnknownFacts } from "../compile_source";

/**
 * `stored-strings-compare-unknown`: one warning per bound `storage=` table
 * whose contract records every string column, or a string column of its
 * source's primary key, compared `none` for a reason that is not a
 * collation. It says what (the source, its destination, the columns), why
 * (a closed `reason`) and what to do, and never names a project.
 */
describe("storedStringsCompareUnknownWarnings", () => {
   type Table = Parameters<typeof storedStringsCompareUnknownWarnings>[0][0];
   const column = (
      name: string,
      compare: "exact" | "none",
      compareFrom: "read" | "unread" = "read",
      collation: string | null = "binary",
   ) => ({ name, collation, compare, compareFrom });
   const table = (over: Partial<Table> = {}): Table => ({
      sourceEntityId: "addr1",
      sourceName: "rows",
      modelPath: "m.malloy",
      destinationName: "lake",
      contract: {
         columns: [
            column("region", "none", "unread"),
            column("actor", "none", "unread"),
            { name: "n", collation: null, compare: "exact" },
         ],
      },
      ...over,
   });

   it("warns of a table whose every string its build could not read, naming the source, destination, columns and what to do", () => {
      expect(storedStringsCompareUnknownWarnings([table()])).toEqual([
         {
            model: "m.malloy",
            subject: "rows",
            code: STORED_STRINGS_COMPARE_UNKNOWN_CODE,
            reason: "contract_unread",
            sourceEntityId: "addr1",
            sourceName: "rows",
            severity: "warn",
            message:
               "`rows` is stored in `lake`, but how its source compares its string columns `region`, `actor` is not known: its build could not read how its source compares them (contract_unread). Its own queries may still read the table, but a `storage=` table built over it refuses them. Rebuild it once that read can complete.",
         },
      ]);
   });

   it("takes why from the bind's read of the source, a closed reason each, and says what to do", () => {
      for (const gap of [
         "dry_run_failed",
         "dry_run_unverified",
         "dry_run_incomplete",
         "referenced_table_unread",
         "referenced_table_collated",
      ] as const) {
         const [w] = storedStringsCompareUnknownWarnings([
            table({
               gap,
               contract: {
                  columns: [column("region", "none"), column("actor", "none")],
               },
            }),
         ]);
         expect(w.reason).toBe(gap);
         expect(w.message).toContain(`(${gap})`);
         expect(w.message).toContain(
            "every query that groups, filters or orders by them is answered live",
         );
      }
   });

   it("warns of a key string column alone, naming only it", () => {
      const [w] = storedStringsCompareUnknownWarnings([
         table({
            primaryKey: "account_key",
            contract: {
               columns: [
                  column("account_key", "none", "unread"),
                  column("region", "exact"),
               ],
            },
         }),
      ]);
      expect(w.message).toContain("its key string column `account_key`");
      expect(w.message).not.toContain("`region`");
   });

   it("is not emitted when the strings are exact, when only a non-key string is unread, or when a string is only known collated", () => {
      expect(
         storedStringsCompareUnknownWarnings([
            table({
               contract: {
                  columns: [
                     column("region", "exact"),
                     column("actor", "exact"),
                  ],
               },
            }),
            table({
               primaryKey: "region",
               contract: {
                  columns: [
                     column("region", "exact"),
                     column("actor", "none", "unread"),
                  ],
               },
            }),
            // `none` from a read that settled it (a collation) is no unread.
            table({
               contract: {
                  columns: [column("region", "none"), column("actor", "none")],
               },
            }),
            // No string column at all.
            table({
               contract: {
                  columns: [{ name: "n", collation: null, compare: "exact" }],
               },
            }),
         ]),
      ).toEqual([]);
   });

   it("never lists a column the bind's dry run knows is collated as not known", () => {
      const [w] = storedStringsCompareUnknownWarnings([
         table({
            gap: "dry_run_incomplete",
            collated: ["region"],
            contract: {
               columns: [column("region", "none"), column("actor", "none")],
            },
         }),
      ]);
      expect(w.message).toContain("its string column `actor`");
      expect(w.message).not.toContain("`region`");
      // Only collated strings: nothing is unknown, so no warning.
      expect(
         storedStringsCompareUnknownWarnings([
            table({
               gap: "dry_run_incomplete",
               collated: ["region", "actor"],
               contract: {
                  columns: [column("region", "none"), column("actor", "none")],
               },
            }),
         ]),
      ).toEqual([]);
   });

   it("tells a wildcard or external table apart, and not to grant a read that cannot help", () => {
      const [w] = storedStringsCompareUnknownWarnings([
         table({ gap: "referenced_table_unsupported" }),
      ]);
      expect(w.reason).toBe("referenced_table_unsupported");
      expect(w.message).not.toContain("INFORMATION_SCHEMA");
   });

   it("names five columns and counts the rest, and never a project", () => {
      const names = ["a", "b", "c", "d", "e", "f", "g"];
      const [w] = storedStringsCompareUnknownWarnings([
         table({
            gap: "dry_run_failed",
            contract: {
               columns: names.map((n) => column(n, "none", "unread")),
            },
         }),
      ]);
      expect(w.message).toContain(
         "its string columns `a`, `b`, `c`, `d`, `e` and 2 more",
      );
      expect(w.message).not.toMatch(/project `|bigquery-public-data/);
   });
});

/**
 * The compile-scope `package` dry run's materialization summary: the row of
 * each stored table the warning names gains a `stringsCompare` fact.
 */
describe("the compile-scope dry run's summary", () => {
   type Summary = NonNullable<Parameters<typeof withStringsUnknownFacts>[0]>;
   const summary = {
      mode: "local",
      counts: {},
      items: [
         { name: "rows", sourceEntityId: "addr1", facts: [] },
         { name: "other", sourceEntityId: "addr2" },
      ],
   } as unknown as Summary;

   it("marks the stored table the warning names, and only it", () => {
      const [w] = storedStringsCompareUnknownWarnings([
         {
            sourceEntityId: "addr1",
            sourceName: "rows",
            destinationName: "lake",
            gap: "dry_run_failed",
            contract: {
               columns: [
                  {
                     name: "region",
                     collation: "binary",
                     compare: "none",
                     compareFrom: "unread",
                  },
               ],
            },
         },
      ]);
      expect(withStringsUnknownFacts(summary, [w])?.items).toEqual([
         {
            name: "rows",
            sourceEntityId: "addr1",
            facts: [
               {
                  fact: "stringsCompare",
                  value: "unknown (dry_run_failed)",
                  basis: "exact",
                  method: "catalog",
               },
            ],
         },
         { name: "other", sourceEntityId: "addr2" },
      ] as unknown as Summary["items"]);
      expect(withStringsUnknownFacts(summary, [])).toBe(summary);
   });
});
