// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { MaterializePlan } from "../domain/table_plans";
import {
   assertInlinedJoinsUnique,
   InlinedJoinNotUniqueError,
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

   it("refuses a plan that carries no compiled check", async () => {
      await expect(
         assertInlinedJoinsUnique(plan(), returning([]) as never),
      ).rejects.toThrow("could not be ruled out");
   });
});
