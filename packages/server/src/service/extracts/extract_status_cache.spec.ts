// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   agedStatuses,
   MAX_HUNG_STATUS_READS,
   mayStartStatusRead,
} from "./extract_status_cache";

const ABANDON = 60_000;
const NOW = 10_000_000;

describe("when /status reads its extract states again", () => {
   it("starts a read beside at most one hung read", () => {
      expect(mayStartStatusRead([], NOW, ABANDON)).toBe(true);
      expect(mayStartStatusRead([NOW - 1_000], NOW, ABANDON)).toBe(true);
      expect(mayStartStatusRead([NOW - 1_000, NOW - 2_000], NOW, ABANDON)).toBe(
         false,
      );
   });

   it("starts one again once the oldest hung read is three ceilings old", () => {
      expect(
         mayStartStatusRead([NOW - 3 * ABANDON, NOW - 1_000], NOW, ABANDON),
      ).toBe(true);
   });

   it("never starts one at the hard ceiling of hung reads, whatever their age", () => {
      const old = Array.from(
         { length: MAX_HUNG_STATUS_READS },
         () => NOW - 10 * ABANDON,
      );
      expect(MAX_HUNG_STATUS_READS).toBe(4);
      expect(mayStartStatusRead(old, NOW, ABANDON)).toBe(false);
   });
});

describe("what states read long ago say of their age", () => {
   const status = {
      target: "credible.orders",
      modelPath: "m.malloy",
      address: "orders__x0123456789abcdef",
      state: "bound" as const,
   };

   it("answers fresh states as they are", () => {
      expect(agedStatuses([status], 5_000, 20_000, false)).toEqual([status]);
   });

   it("says the reads again have not finished, when they hang", () => {
      expect(agedStatuses([status], 95_400, 20_000, false)).toEqual([
         {
            ...status,
            problem:
               "these states were read 95s ago, and reading them again has not finished",
         },
      ]);
   });

   it("says they could not be read again, when the reads fail fast, beside a problem already there", () => {
      expect(
         agedStatuses(
            [{ ...status, problem: "not found" }],
            30_000,
            20_000,
            true,
         ),
      ).toEqual([
         {
            ...status,
            problem:
               "not found; these states were read 30s ago, and could not be read again since",
         },
      ]);
   });
});
