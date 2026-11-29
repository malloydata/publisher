// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   freshTwinReadsDatabase,
   instructionTier,
   readTier,
   servedCopyReadsTier,
} from "./placement";

describe("the tier an instruction builds into", () => {
   it("is its destination's when it names one, else the database", () => {
      expect(instructionTier({ destination: "lake" })).toBe("storage");
      expect(instructionTier({})).toBe("database");
   });
});

describe("the tier a query reads a source bound in both tiers in", () => {
   it("the served copy re-roots on the storage table over the database one", () => {
      expect(servedCopyReadsTier("storage", ["database", "storage"])).toBe(
         true,
      );
      expect(servedCopyReadsTier("database", ["database", "storage"])).toBe(
         false,
      );
      expect(servedCopyReadsTier("database", ["database"])).toBe(true);
   });

   it("is the tier the served copy reads, for each freshness", () => {
      const both = {
         storageBound: true,
         databaseBound: true,
         declaredStorage: false,
      };
      const rows = (
         [
            [true, true],
            [true, false],
            [false, true],
            [false, false],
         ] as const
      ).map(([storageFresh, databaseFresh]) => [
         `storage ${storageFresh ? "fresh" : "stale"}, database ${databaseFresh ? "fresh" : "stale"}`,
         readTier({ ...both, storageFresh, databaseFresh }),
      ]);
      expect(Object.fromEntries(rows)).toEqual({
         "storage fresh, database fresh": "storage",
         "storage fresh, database stale": "storage",
         "storage stale, database fresh": "database",
         "storage stale, database stale": "storage",
      });
   });

   it("is the same on every other leg: a stale storage table gives way to a fresh database twin", () => {
      expect(
         readTier({
            storageBound: true,
            storageFresh: false,
            databaseBound: true,
            databaseFresh: true,
            declaredStorage: false,
         }),
      ).toBe("database");
      expect(freshTwinReadsDatabase({ state: "stale" }, true)).toBe(true);
      expect(freshTwinReadsDatabase({ state: "stale" }, false)).toBe(false);
      // `stale_ok` reads the storage table: it is not given up.
      expect(freshTwinReadsDatabase({ state: "stale_ok" }, true)).toBe(false);
      expect(freshTwinReadsDatabase({ state: "fresh" }, true)).toBe(false);
      expect(freshTwinReadsDatabase(undefined, true)).toBe(false);
   });

   it("follows the database table where the served copy dropped the storage one", () => {
      const base = {
         storageBound: true,
         storageFresh: true,
         databaseBound: true,
         servedCopyOnDatabase: true,
         declaredStorage: false,
      };
      expect(readTier({ ...base, databaseFresh: true })).toBe("database");
      // A database table gone stale since that compile is not read.
      expect(readTier({ ...base, databaseFresh: false })).toBe("storage");
   });
});
