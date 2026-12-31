// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { createHash } from "crypto";
import { describe, expect, it } from "bun:test";
import type { TableCollations } from "../domain/collation";
import type { MaterializePlan } from "../domain/table_plans";
import {
   assertInlinedJoinsUnique,
   InlinedJoinCollationError,
   InlinedJoinNotUniqueError,
   UniquenessLedger,
} from "./inline_uniqueness";

describe("InlinedJoinNotUniqueError's message", () => {
   it("names one key column as it always has", () => {
      expect(new InlinedJoinNotUniqueError("s", "j", ["k"]).message).toBe(
         "'s' is not built: it inlines the join_one 'j', but the joined " +
            "source holds a 'k' value more than once, so a row would be " +
            "stored once per match. Make 'k' unique in the joined source, " +
            "or leave 'j' out of inline=.",
      );
   });

   it("names a key of several columns as a combination", () => {
      const e = new InlinedJoinNotUniqueError("sessions", "spend", [
         "dt",
         "campaign",
      ]);
      expect(e.kind).toBe("inlined_join_not_unique");
      expect(e.message).toBe(
         "'sessions' is not built: it inlines the join_one 'spend', but " +
            "the joined source holds a ('dt', 'campaign') combination more " +
            "than once (NULLs aside), so a row would be stored once per " +
            "match. Make ('dt', 'campaign') unique in the joined source, or " +
            "leave 'spend' out of inline=.",
      );
      expect(
         new InlinedJoinNotUniqueError("s", "j", ["a", "b"], true).message,
      ).toContain("a duplicate ('a', 'b') combination could not be ruled out");
   });
});

describe("assertInlinedJoinsUnique over a key of several columns", () => {
   const plan = (sql?: string) =>
      ({
         sourceName: "sessions",
         uniquenessChecks: [
            {
               join: "spend",
               keyColumns: ["dt", "campaign"],
               queryName: "q",
               joinedSourceID: "spend",
               ...(sql ? { sql } : {}),
            },
         ],
      }) as unknown as MaterializePlan;
   const returning = (rows: unknown[]) => ({
      runSQL: async () => ({ rows, totalRows: rows.length }),
   });

   it("fails the build when the check returns a row, naming the combination", async () => {
      const failed = assertInlinedJoinsUnique(
         plan("SELECT 1"),
         returning([{ dt: "2024-01-01", campaign: "c" }]) as never,
      );
      await expect(failed).rejects.toThrow("('dt', 'campaign') combination");
   });

   it("passes when it returns none", async () => {
      await assertInlinedJoinsUnique(plan("SELECT 1"), returning([]) as never);
   });

   it("runs the check over a table that changes in place, whatever pass is held for it", async () => {
      const stored = { sql: "SELECT 1", address: "a1", table: "t1" };
      const digest = createHash("sha256")
         .update("t1")
         .update("\u0000")
         .update("SELECT 1")
         .digest("hex");
      const ledger = () =>
         new UniquenessLedger({
            [digest]: { joinedAddress: "a1", joinedTable: "t1" },
         });
      const duplicated = returning([{ dt: "2024-01-01", campaign: "c" }]);
      // An ordinary stored table: the held pass is reused, nothing runs.
      await assertInlinedJoinsUnique(
         plan("SELECT 0"),
         duplicated as never,
         ledger(),
         async () => stored,
      );
      // An incremental one: checked, and its duplicate refuses the build.
      await expect(
         assertInlinedJoinsUnique(
            plan("SELECT 0"),
            duplicated as never,
            ledger(),
            async () => ({ ...stored, changesInPlace: true as const }),
         ),
      ).rejects.toThrow("('dt', 'campaign') combination");
   });

   it("refuses a plan that carries no compiled check", async () => {
      await expect(
         assertInlinedJoinsUnique(plan(), returning([]) as never),
      ).rejects.toThrow("could not be ruled out");
   });
});

describe("assertInlinedJoinsUnique over a string key column", () => {
   const plan = {
      sourceName: "sessions",
      uniquenessChecks: [
         {
            join: "spend",
            keyColumns: ["dt", "campaign"],
            queryName: "q",
            joinedSourceID: "spend",
            sql: "SELECT 1",
            collationKeys: [
               {
                  column: "campaign",
                  scope: "column",
                  joinedTable: "ads.spend",
                  joinedColumn: "campaign",
                  joiningTable: "ga.sessions",
                  joiningColumn: "campaign",
               },
            ],
         },
      ],
   } as unknown as MaterializePlan;
   let ran = 0;
   const clean = {
      runSQL: async () => {
         ran++;
         return { rows: [], totalRows: 0 };
      },
   } as never;
   const tables = (
      by: Record<string, Record<string, string | null> | undefined>,
   ) => {
      const read: string[][] = [];
      const tablesOf = async (paths: readonly string[]) => {
         read.push([...paths]);
         const out = new Map<string, TableCollations>();
         for (const [t, cols] of Object.entries(by)) {
            if (cols) {
               out.set(t, {
                  byColumn: new Map(Object.entries(cols)),
                  otherwise: "binary",
               });
            }
         }
         return out;
      };
      return {
         reader: { tables: tablesOf, instanceCompareBytes: async () => true },
         read,
      };
   };

   it("runs the check when both columns read one collation", async () => {
      ran = 0;
      const { reader, read } = tables({
         "ads.spend": { campaign: "binary" },
         "ga.sessions": {},
      });
      await assertInlinedJoinsUnique(plan, clean, undefined, undefined, reader);
      expect(read).toEqual([["ads.spend", "ga.sessions"]]);
      expect(ran).toBe(1);
   });

   it("fails the build, before the check, when they differ", async () => {
      ran = 0;
      const { reader } = tables({
         "ads.spend": { campaign: "duckdb:nocase" },
         "ga.sessions": {},
      });
      const failed = assertInlinedJoinsUnique(
         plan,
         clean,
         undefined,
         undefined,
         reader,
      );
      await expect(failed).rejects.toBeInstanceOf(InlinedJoinCollationError);
      await expect(failed).rejects.toThrow(
         "'sessions' is not built: it inlines the join_one 'spend', whose key " +
            "'campaign' is a string, and the build could not prove 'sessions' " +
            "and the joined source compare it under one collation (the two " +
            "columns' collations differ), so two rows of 'spend' could match " +
            "one source row. Give both columns one collation, or leave 'spend' " +
            "out of inline=.",
      );
      expect(ran).toBe(0);
   });

   it("fails closed when a table's collations are not read, or no reader is given", async () => {
      const { reader } = tables({ "ads.spend": { campaign: "binary" } });
      await expect(
         assertInlinedJoinsUnique(plan, clean, undefined, undefined, reader),
      ).rejects.toThrow("a column's collation could not be read");
      await expect(assertInlinedJoinsUnique(plan, clean)).rejects.toThrow(
         "a column's collation could not be read",
      );
      const { reader: nulls } = tables({
         "ads.spend": { campaign: null },
         "ga.sessions": {},
      });
      await expect(
         assertInlinedJoinsUnique(plan, clean, undefined, undefined, nulls),
      ).rejects.toBeInstanceOf(InlinedJoinCollationError);
   });
});

describe("assertInlinedJoinsUnique over a string key a DuckDB instance proves", () => {
   const plan = {
      sourceName: "sessions",
      uniquenessChecks: [
         {
            join: "spend",
            keyColumns: ["campaign"],
            queryName: "q",
            joinedSourceID: "spend",
            sql: "SELECT 1",
            collationKeys: [{ column: "campaign", scope: "instance" }],
         },
      ],
   } as unknown as MaterializePlan;
   const clean = {
      runSQL: async () => ({ rows: [], totalRows: 0 }),
   } as never;
   const reader = (bytes: boolean | Error) => ({
      tables: async () => new Map<string, TableCollations>(),
      instanceCompareBytes: async () => {
         if (bytes instanceof Error) throw bytes;
         return bytes;
      },
   });

   it("runs the check when the instance compares bytes", async () => {
      await assertInlinedJoinsUnique(
         plan,
         clean,
         undefined,
         undefined,
         reader(true),
      );
   });

   it("fails the build when it holds a collation, or cannot be read", async () => {
      for (const r of [reader(false), reader(new Error("down")), undefined]) {
         await expect(
            assertInlinedJoinsUnique(plan, clean, undefined, undefined, r),
         ).rejects.toThrow(
            "(the DuckDB instance sets a default_collation or holds a " +
               "definition naming a COLLATE, or could not be read)",
         );
      }
   });
});
