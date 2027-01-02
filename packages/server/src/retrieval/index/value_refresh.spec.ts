// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * When a live-source value index re-reads a dimension (freshness design v1,
 * docs/freshness.md §3.5): its own window, else the package default window,
 * else the package schedule, else the 24-hour built-in default for indexes.
 */

import { beforeAll, describe, expect, it, setSystemTime } from "bun:test";
import { createCatalogTables } from "../../storage/duckdb/schema";
import {
   compileFcjFixture,
   openTempDb,
   type FcjFixture,
} from "../../test_helpers/fcj_fixture";
import type { DocParts } from "./doc_parts";
import {
   readDueAt,
   UNDECLARED_LIVE_INDEX_REFRESH_SECONDS,
   valueRefreshOf,
} from "./value_refresh";
import { buildValueIndex, type IndexValueFetcher } from "./values_index";

describe("a live-source index's refresh rule", () => {
   it("is the index's own window first, then the package default, then the schedule", () => {
      const pkg = { window: "24h", schedule: "0 6 * * *" };
      expect(valueRefreshOf("1h", pkg)).toEqual({
         kind: "window",
         seconds: 3600,
         origin: "index",
      });
      expect(valueRefreshOf(undefined, pkg)).toEqual({
         kind: "window",
         seconds: 86400,
         origin: "package",
      });
      expect(valueRefreshOf(undefined, { schedule: "0 6 * * *" })).toEqual({
         kind: "schedule",
         cron: "0 6 * * *",
      });
   });

   it("re-reads an undeclared live index every 24 hours, an index-only default", () => {
      expect(UNDECLARED_LIVE_INDEX_REFRESH_SECONDS).toBe(24 * 60 * 60);
      expect(valueRefreshOf(undefined, {})).toEqual({
         kind: "window",
         seconds: 24 * 60 * 60,
         origin: "default",
      });
   });

   it("is due a window after a read, or at the schedule's next fire after it", () => {
      const at = Date.parse("2026-12-13T12:00:00.000Z");
      expect(
         readDueAt({ kind: "window", seconds: 60, origin: "index" }, at),
      ).toBe(at + 60_000);
      expect(
         new Date(
            readDueAt({ kind: "schedule", cron: "0 6 * * *" }, at),
         ).toISOString(),
      ).toBe("2026-12-14T06:00:00.000Z");
   });
});

describe("a value index build under a refresh rule", () => {
   let fixture: FcjFixture;
   beforeAll(async () => {
      fixture = await compileFcjFixture();
   });
   const asked: string[] = [];
   // How long the live read takes, on a frozen clock.
   let readTakesMs = 0;
   const fetcher: IndexValueFetcher = async (req) => {
      asked.push(req.source);
      if (readTakesMs > 0) setSystemTime(new Date(Date.now() + readTakesMs));
      return { values: [{ value: "x", count: 1 }], truncated: false };
   };
   const build = (
      derived: Parameters<typeof buildValueIndex>[0]["derived"],
      seconds: number,
   ) =>
      buildValueIndex({
         catalog: fixture.catalog,
         parts: new Map<string, DocParts>(),
         cap: 100,
         derived,
         read: {
            environmentStore: {
               getEnvironment: async () => ({
                  listApiConnections: () => [
                     { name: "duckdb", type: "duckdb" },
                  ],
               }),
            } as never,
            environmentName: "env",
            packageName: "fixture",
            fetcher,
            // `cities` reads a stored table, `flights` reads none (live).
            boundData: (node) => (node.source === "cities" ? "g1" : ""),
         },
         refresh: () => ({ kind: "window", seconds, origin: "index" }),
      });

   it("re-reads a live dimension once its window passes, keeps a stored one, and says when it is next due", async () => {
      const { derived, close } = await openTempDb(createCatalogTables);
      try {
         const before = Date.now();
         const first = await build(derived, 3600);
         expect(asked.sort()).toEqual(["cities", "flights"]);
         expect(first.valuesDueAt).toBeGreaterThanOrEqual(before + 3600_000);
         // Inside the window: both reads reused.
         asked.length = 0;
         await build(derived, 3600);
         expect(asked).toEqual([]);
         // A window that has passed: only the live dimension is read again.
         asked.length = 0;
         await build(derived, 0);
         expect(asked).toEqual(["flights"]);
      } finally {
         await close();
      }
   });

   it("is due a window after the read completes, not after it started", async () => {
      const { derived, close } = await openTempDb(createCatalogTables);
      const start = Date.parse("2026-12-13T12:00:00.000Z");
      setSystemTime(new Date(start));
      readTakesMs = 2_000;
      try {
         const first = await build(derived, 10);
         // Each read moves the clock 2 s; the live one is read second at
         // the latest, and its window runs from when it finished.
         const live = await build(derived, 10);
         expect(asked).toContain("flights");
         expect(first.valuesDueAt).toBeGreaterThanOrEqual(
            start + 2_000 + 10_000,
         );
         // Reused inside the window it stored.
         expect(live.valuesDueAt).toBe(first.valuesDueAt);
      } finally {
         readTakesMs = 0;
         setSystemTime();
         await close();
      }
   });
});
