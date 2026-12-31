// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A build's staging name is scoped to its generation, inside the characters
// every Publisher-named table leaves for it: an orphan of generation g never
// collides with the build of g+1, even where the warehouse cuts a long name.

import { describe, expect, it } from "bun:test";
import { leafBudget } from "../domain/table_name";
import {
   backupNameOf,
   generationStagingSuffix,
   scratchNameOf,
   STAGING_ID_LEN,
   stagingNameOf,
   stagingNamesOf,
} from "./build_table_names";

const ADDRESS = "7e489f685eb7638f1e68b1dedb919b61";
/** Postgres keeps the first 63 bytes of an identifier and drops the rest, silently. */
const POSTGRES_IDENTIFIER_LIMIT = 63;
const postgresCut = (name: string) => name.slice(0, POSTGRES_IDENTIFIER_LIMIT);

describe("a generation's staging name", () => {
   it("is the address's first 8 characters and the generation in base 36, 13 characters like the name before generations", () => {
      expect(generationStagingSuffix(ADDRESS, 1)).toBe("_7e489f68g001");
      expect(generationStagingSuffix(ADDRESS, 46655)).toBe("_7e489f68gzzz");
      expect(generationStagingSuffix(ADDRESS, 1).length).toBe(
         STAGING_ID_LEN + 1,
      );
      expect(stagingNameOf("orders", ADDRESS, 37)).toBe("orders_7e489f68g011");
      // Without a generation: the name builds before generations wrote.
      expect(stagingNameOf("orders", ADDRESS)).toBe("orders_7e489f685eb7");
      // Inside a quoted last part.
      expect(stagingNameOf('"s"."Orders"', ADDRESS, 2)).toBe(
         '"s"."Orders_7e489f68g002"',
      );
   });

   it("differs between g and g+1 at a full-length Postgres name, after the database cuts it", () => {
      const leaf = "t".repeat(leafBudget("postgres"));
      for (const g of [1, 9, 35, 36, 1295, 46655, 46656, 1_000_000]) {
         const now = stagingNameOf(leaf, ADDRESS, g);
         const next = stagingNameOf(leaf, ADDRESS, g + 1);
         expect(now.length).toBeLessThanOrEqual(POSTGRES_IDENTIFIER_LIMIT);
         expect(postgresCut(now)).toBe(now);
         expect(postgresCut(now)).not.toBe(postgresCut(next));
         // Never the served name, nor its backup copy.
         expect(postgresCut(now)).not.toBe(leaf);
         expect(postgresCut(now)).not.toBe(
            postgresCut(backupNameOf(leaf, ADDRESS)),
         );
      }
   });

   it("gives each run a scratch name of its own, the staging name's length, and never a staging or backup name", () => {
      const a = scratchNameOf("orders", "run-a");
      const b = scratchNameOf("orders", "run-b");
      expect(a).toMatch(/^orders_r[0-9a-f]{11}$/);
      expect(a.length).toBe(stagingNameOf("orders", ADDRESS, 2).length);
      expect(a).not.toBe(b);
      expect(a).not.toBe(stagingNameOf("orders", ADDRESS, 2));
      expect(a).not.toBe(backupNameOf("orders", ADDRESS));
   });

   it("lists both staging names a crash can leave: the one without a generation, and the generation's", () => {
      expect(stagingNamesOf("orders", ADDRESS, 3)).toEqual([
         "orders_7e489f685eb7",
         "orders_7e489f68g003",
      ]);
      expect(stagingNamesOf("orders", ADDRESS)).toEqual([
         "orders_7e489f685eb7",
      ]);
   });
});
