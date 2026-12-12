// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   attachReservation,
   capForLongLivedAttaches,
   longLivedAttachesAllowed,
   laneAdmits,
   laneLimits,
   type PerLane,
} from "./lanes";

const idle: PerLane = { query: 0, metadata: 0, build: 0 };

describe("the lane rule", () => {
   it.each([
      [1, [0, 0, 0], [1, 1, 1]],
      [2, [0, 0, 0], [2, 2, 1]],
      [3, [2, 1, 0], [2, 1, 1]],
      [5, [3, 1, 0], [4, 2, 1]],
      [10, [5, 1, 0], [9, 4, 3]],
   ])("cap %i: floors %j, ceilings %j", (cap, floors, ceilings) => {
      const { floor, ceiling } = laneLimits(cap);
      expect([floor.query, floor.metadata, floor.build]).toEqual(floors);
      expect([ceiling.query, ceiling.metadata, ceiling.build]).toEqual(
         ceilings,
      );
   });

   it("a build attach reserves one session from the build lane", () => {
      expect(attachReservation("build")).toEqual({ lane: "build", k: 1 });
   });

   it.each([
      [5, 1],
      [6, 2],
      [10, 3],
   ])(
      "cap %i: as many build attaches hold at once as the build ceiling, %i",
      (cap, builds) => {
         const { k } = attachReservation("build");
         expect(laneLimits(cap).ceiling.build).toBe(builds);
         const busy = { query: 0, metadata: 0, build: (builds - 1) * k };
         expect(laneAdmits("build", k, cap, busy)).toBe(true);
         expect(
            laneAdmits("build", k, cap, { ...busy, build: builds * k }),
         ).toBe(false);
      },
   );

   it("a long-lived attach reserves one session from the query lane", () => {
      expect(attachReservation("long-lived")).toEqual({
         lane: "query",
         k: 1,
      });
      for (const cap of [1, 2, 3, 5, 10]) {
         expect(laneAdmits("query", 1, cap, idle)).toBe(true);
      }
   });

   it.each([2, 3, 5, 10])(
      "cap %i: a build attach is always admitted when the build lane is idle",
      (cap) => {
         const { k } = attachReservation("build");
         const { floor } = laneLimits(cap);
         // Every lane idle.
         expect(laneAdmits("build", k, cap, idle)).toBe(true);
         // Metadata at its floor and query at its floor, less what the
         // build's ceiling takes from query's share (a cap of 3).
         expect(
            laneAdmits("build", k, cap, {
               query: Math.min(floor.query, cap - floor.metadata - k),
               metadata: floor.metadata,
               build: 0,
            }),
         ).toBe(true);
      },
   );

   it("takes a cap-3 build session from query's share, never metadata's floor", () => {
      // Query at its floor of 2: the third session is metadata's.
      expect(
         laneAdmits("build", 1, 3, { query: 2, metadata: 0, build: 0 }),
      ).toBe(false);
      // Query at 1: the build takes query's second, metadata keeps its floor.
      expect(
         laneAdmits("build", 1, 3, { query: 1, metadata: 0, build: 0 }),
      ).toBe(true);
   });

   it("cap 5: query 3 to 4, metadata 1 to 2, build 0 to 1", () => {
      expect(
         laneAdmits("query", 1, 5, { query: 3, metadata: 0, build: 0 }),
      ).toBe(true);
      expect(
         laneAdmits("query", 1, 5, { query: 4, metadata: 0, build: 0 }),
      ).toBe(false);
      expect(
         laneAdmits("metadata", 1, 5, { query: 0, metadata: 2, build: 0 }),
      ).toBe(false);
      expect(
         laneAdmits("build", 1, 5, { query: 3, metadata: 1, build: 0 }),
      ).toBe(true);
      expect(
         laneAdmits("build", 1, 5, { query: 0, metadata: 0, build: 1 }),
      ).toBe(false);
   });

   it("cap 3: a catalog read is admitted while a build holds query's borrowed session", () => {
      expect(
         laneAdmits("metadata", 1, 3, { query: 0, metadata: 0, build: 1 }),
      ).toBe(true);
      // And a query still has the one left.
      expect(
         laneAdmits("query", 1, 3, { query: 0, metadata: 1, build: 1 }),
      ).toBe(true);
   });

   it("leaves long-lived attaches only the query sessions above the floor, and room for a federated build", () => {
      // Cap 4 holds a federated build or an attach, not both: the build.
      expect(
         [1, 2, 3, 4, 5, 6, 7, 8, 10].map(longLivedAttachesAllowed),
      ).toEqual([0, 1, 0, 0, 1, 2, 2, 3, 4]);
      expect(capForLongLivedAttaches(1)).toBe(5);
      expect(capForLongLivedAttaches(2)).toBe(6);
      for (const n of [1, 2, 3, 5]) {
         expect(
            longLivedAttachesAllowed(capForLongLivedAttaches(n)),
         ).toBeGreaterThanOrEqual(n);
      }
   });

   // A deployment that sets the deprecated postgres.poolMax: 10 (the file
   // key, or PUBLISHER_POSTGRES_POOL_MAX=10) runs sessions.perDatabase 10, so
   // these lanes (the alias itself is pinned in settings/contract.spec.ts).
   it("at cap 10: query 5 to 9, metadata 1 to 4 (2 catalog statements at once), build 0 to 3", () => {
      expect(laneLimits(10)).toEqual({
         floor: { query: 5, metadata: 1, build: 0 },
         ceiling: { query: 9, metadata: 4, build: 3 },
      });
   });

   it.each([5, 6])(
      "cap %i: admits a build's attach beside a long-lived attach",
      (cap) => {
         // An attach holds a slot above the floors.
         expect(longLivedAttachesAllowed(cap)).toBeGreaterThanOrEqual(1);
         expect(
            laneAdmits("build", 1, cap, { query: 1, metadata: 0, build: 0 }, 1),
         ).toBe(true);
      },
   );

   it.each([3, 4, 5, 6, 8, 10, 16])(
      "cap %i: with every attach and build held, catalog reads cannot take a direct query's last slot",
      (cap) => {
         const { floor, ceiling } = laneLimits(cap);
         const attached = longLivedAttachesAllowed(cap);
         const inUse = { query: attached, metadata: 0, build: 0 };
         // Every build the lane admits, then every catalog read admitted.
         while (laneAdmits("build", 1, cap, inUse, attached)) inUse.build++;
         while (laneAdmits("metadata", 1, cap, inUse, attached)) {
            inUse.metadata++;
         }
         expect(inUse.build).toBeGreaterThanOrEqual(1);
         // Then direct queries: at least one whenever their floor is more
         // than one, however the others filled up first.
         let direct = 0;
         while (laneAdmits("query", 1, cap, inUse, attached)) {
            inUse.query++;
            direct++;
         }
         expect(direct).toBeGreaterThanOrEqual(floor.query > 1 ? 1 : 0);
         expect(inUse.query + inUse.metadata + inUse.build).toBeLessThanOrEqual(
            cap,
         );
         void ceiling;
      },
   );
});
