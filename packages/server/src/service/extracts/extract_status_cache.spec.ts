// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { ManifestEntry } from "../materialization/domain/types";
import { pinnedExtractEntries, withPinnedExtracts } from "./extract_pin";
import { makeSnapshot, pin } from "../materialization/domain/binding";
import {
   agedStatuses,
   ExtractStatusCache,
   MAX_HUNG_STATUS_READS,
   mayStartStatusRead,
} from "./extract_status_cache";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** A cache over reads the spec answers, on short clocks. */
function harness() {
   const pending: {
      resolve: (s: never[]) => void;
      reject: (e: Error) => void;
   }[] = [];
   const failures: unknown[] = [];
   let entries: ManifestEntry[] = [];
   const cache = new ExtractStatusCache(
      {
         statuses: () =>
            new Promise((resolve, reject) =>
               pending.push({ resolve: resolve as never, reject }),
            ),
         boundEntries: () => entries,
         readFailed: (error) => failures.push(error),
      },
      { staleMs: 5, timeoutMs: 20, abandonMs: 40 },
   );
   return {
      cache,
      pending,
      failures,
      bind: (e: ManifestEntry[]) => {
         entries = e;
      },
   };
}

const BOUND = {
   target: "credible.orders",
   modelPath: "m.malloy",
   address: "orders__x0123456789abcdef",
   state: "bound" as const,
   physicalTableName: "orders__x0123456789abcdef__g1",
   generation: 1,
   snapshot: 3,
};

describe("an extract status cache", () => {
   it("answers nothing until a read lands, then what it read", async () => {
      const h = harness();
      expect(h.cache.now()).toBeUndefined();
      expect(h.pending).toHaveLength(1);
      h.pending[0].resolve([BOUND] as never);
      await sleep(1);
      expect(h.cache.now()).toEqual([BOUND]);
   });

   it("reads under new bound entries report the generation they name, not yet verified", async () => {
      const h = harness();
      h.cache.now();
      h.pending[0].resolve([BOUND] as never);
      await sleep(1);
      h.bind([
         {
            physicalTableName: "orders__x0123456789abcdef__g1",
            extract: {
               target: "credible.orders",
               address: BOUND.address,
               generation: 2,
               snapshot: 5,
            },
         } as ManifestEntry,
      ]);
      expect(h.cache.now()).toEqual([
         {
            target: BOUND.target,
            modelPath: BOUND.modelPath,
            address: BOUND.address,
            state: "awaiting_build",
            manifestGeneration: 2,
            problem:
               "the bound manifest names generation 2, not yet verified on this replica",
         },
      ]);
   });

   it("reads again when only an entry's top-level generation changes", async () => {
      const h = harness();
      const entry = (generation: number) =>
         ({
            physicalTableName: "orders__x0123456789abcdef__g1",
            generation,
            extract: {
               target: "credible.orders",
               address: BOUND.address,
               generation: 1,
               snapshot: 3,
            },
         }) as ManifestEntry;
      h.bind([entry(1)]);
      h.cache.now();
      h.pending[0].resolve([BOUND] as never);
      await sleep(1);
      expect(h.cache.now()).toEqual([BOUND]);
      // The top-level field alone moves (and now disagrees with the alias):
      // the state is read again, not answered from the read before.
      h.bind([entry(2)]);
      const now = h.cache.now();
      expect(h.pending).toHaveLength(2);
      expect(now).not.toEqual([BOUND]);
   });

   it("abandons a read at its bound, and starts none beside it until it settles or its ceiling passes", async () => {
      const h = harness();
      h.cache.now();
      await sleep(30);
      // Abandoned at 20ms: told, and no second read while it may still run.
      expect(h.failures).toHaveLength(1);
      h.cache.now();
      expect(h.pending).toHaveLength(1);
      await sleep(50);
      // Past its ceiling: a new read starts.
      h.cache.now();
      expect(h.pending).toHaveLength(2);
   });

   it("says a read failed fast since, beside states read long ago", async () => {
      const h = harness();
      h.cache.now();
      h.pending[0].resolve([BOUND] as never);
      await sleep(1);
      await sleep(10);
      h.cache.now();
      h.pending[1].reject(new Error("catalog unreachable"));
      await sleep(45);
      const [status] = h.cache.now()!;
      expect(status.problem).toMatch(
         /^these states were read \d+s ago, and could not be read again since$/,
      );
   });
});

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

describe("a background status read a query starts", () => {
   it("runs outside that query's pinned generations", async () => {
      const pinnedAtRead: unknown[] = [];
      const cache = new ExtractStatusCache(
         {
            statuses: async () => {
               pinnedAtRead.push(pinnedExtractEntries());
               return [];
            },
            boundEntries: () => [],
            readFailed: () => undefined,
         },
         { staleMs: 5, timeoutMs: 20, abandonMs: 40 },
      );
      await withPinnedExtracts(
         pin(
            makeSnapshot([], {}, undefined, undefined, undefined, [
               {} as ManifestEntry,
            ]),
            new Date(),
         ),
         async () => {
            cache.now();
         },
      );
      expect(pinnedAtRead).toEqual([undefined]);
   });
});
