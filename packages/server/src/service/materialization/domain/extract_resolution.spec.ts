// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The extract half of the binding store decides an extract's expiry at the
// pin, with its generation: a reader never judges it again.

import { describe, expect, it } from "bun:test";

import { generationTable } from "./extract_generation";
import {
   resolveExtracts,
   ServedGenerations,
   type ExtractRefusalLike,
} from "./extract_resolution";

const NOW = Date.parse("2026-07-07T12:00:00.000Z");
const ADDRESS = "x__abc123";
const TABLE = generationTable(ADDRESS, 1);

function resolve(dataAgeSeconds: number, expiresAt?: number) {
   return resolveExtracts<ExtractRefusalLike>(
      [
         {
            address: ADDRESS,
            declared: "lake.x",
            queryName: "x",
            generated: false,
            freshness: { windowSeconds: 3600 },
         },
      ],
      {
         now: NOW,
         ...(expiresAt !== undefined ? { expiresAt } : {}),
         entries: [
            {
               physicalTableName: TABLE,
               destination: "lake",
               dataAsOf: new Date(NOW - dataAgeSeconds * 1000).toISOString(),
               extract: {
                  target: "lake.x",
                  address: ADDRESS,
                  generation: 1,
                  snapshot: 7,
               },
            },
         ],
         destination: "lake",
         served: new ServedGenerations(),
         outlasts: () => false,
         readCatalog: async () => ({
            facts: new Map([[TABLE, { exists: true, baseTable: true }]]),
            tags: new Map([[7, { address: ADDRESS, generation: 1 }]]),
            changing: new Map([[TABLE, new Set([7])]]),
         }),
         unreadable: () => "unreadable",
         readable: () => {},
         problem: () => {},
         outlasted: () => {},
      },
   );
}

describe("resolveExtracts: expiry at the pin", () => {
   it("binds a generation within its bound, not expired", async () => {
      const r = (await resolve(60)).get(ADDRESS)!;
      expect(r.state).toBe("bound");
      expect(r.state === "bound" && r.expired).toBeFalsy();
   });

   it("marks a generation past its bound (twice the window) expired", async () => {
      const r = (await resolve(3 * 3600)).get(ADDRESS)!;
      expect(r.state === "bound" && r.expired).toBe(true);
   });

   it("judges expiry at the pin's instant, not the clock", async () => {
      // Three hours old now, but the query pinned two hours ago.
      const r = (await resolve(3 * 3600, NOW - 2 * 3600 * 1000)).get(ADDRESS)!;
      expect(r.state).toBe("bound");
      expect(r.state === "bound" && r.expired).toBeFalsy();
   });
});
