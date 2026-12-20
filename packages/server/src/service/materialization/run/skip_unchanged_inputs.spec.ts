// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Skip-when-unchanged (freshness design v1, docs/freshness.md §3.3): a table
 * built only from the package's stored tables is skipped when it comes due
 * and none of them has new data, with the reason recorded, and rebuilt when
 * one advances. A scheduled fire rebuilds the rest, inputs first.
 */

import { describe, expect, it } from "bun:test";
import { contractFor } from "../../../test_helpers/contract_fixture";
import {
   compiledWith,
   fakeSource,
} from "../../../test_helpers/materialization_test_fixtures";
import { rebuiltAddresses } from "./materialization_service";
import { deriveSelfInstructions } from "./run_instructions";

const ORDERS = { type: "table", connection: "duckdb", tablePath: "orders" };
const CUSTOMERS = {
   type: "table",
   connection: "duckdb",
   tablePath: "customers",
};

/** A query over the stored source `sourceID`, whose relation it reaches. */
const over = (sourceID: string) => ({
   type: "query_source",
   query: { structRef: { ...ORDERS, sourceID }, pipeline: [] },
});
/** `s2`'s definition: it reads `orders` only through `s1`, a stored source. */
const OVER_S1 = over("s1");

const INPUT = "c1aaaaaaaaaaaaaa";
const TOP = "c3cccccccccccccc";
const READER = "c2bbbbbbbbbbbbbb";
const BUILT = "2026-11-01T00:00:00.000Z";
const NEWER = "2026-11-03T00:00:00.000Z";

/**
 * `s1` stores `orders`; `s2` is built from `s1`'s table and reads what
 * `readerDef` names: by default `orders` through `s1` only.
 */
function plan(readerDef: unknown = OVER_S1) {
   const c = compiledWith(
      {
         s1: fakeSource({
            name: "s1",
            sourceEntityId: INPUT,
            sourceDef: ORDERS,
         }),
         s2: fakeSource({
            name: "s2",
            sourceEntityId: READER,
            sourceDef: readerDef,
         }),
      },
      [["s1"], ["s2"]],
   );
   c.builds[0].dependsOn = { s1: [], s2: ["s1"] };
   return c;
}

/** Both tables built, `s2` from `s1`'s build at `readBuiltAt`. */
function prior(inputBuiltAt = BUILT, readBuiltAt = BUILT) {
   return {
      [INPUT]: {
         sourceEntityId: INPUT,
         physicalTableName: "s1",
         connectionName: "duckdb",
         builtAt: inputBuiltAt,
         dataAsOf: inputBuiltAt,
         contract: contractFor(),
      },
      [READER]: {
         sourceEntityId: READER,
         physicalTableName: "s2",
         connectionName: "duckdb",
         builtAt: BUILT,
         dataAsOf: BUILT,
         contract: contractFor(),
         builtFrom: [
            {
               sourceEntityId: INPUT,
               physicalTableName: "s1",
               builtAt: readBuiltAt,
            },
         ],
      },
   };
}

/** Only the reader is past its window. */
const readerDue = {
   pastWindow: (address: string) => address === READER,
};

describe("a due table built only from stored tables", () => {
   it("is skipped when its input has no new data, with the reason recorded", () => {
      const { instructions, carried, skipped } = deriveSelfInstructions(
         plan(),
         undefined,
         prior() as never,
         undefined,
         undefined,
         readerDue,
      );
      expect(instructions).toEqual([]);
      expect(Object.keys(carried).sort()).toEqual([INPUT, READER]);
      expect(skipped).toEqual({ [READER]: "inputs_unchanged" });
   });

   it("is rebuilt once its input has advanced (a newer build carried)", () => {
      const { instructions, skipped } = deriveSelfInstructions(
         plan(),
         undefined,
         prior(NEWER, BUILT) as never,
         undefined,
         undefined,
         readerDue,
      );
      expect(instructions.map((i) => i.sourceEntityId)).toEqual([READER]);
      expect(skipped).toEqual({});
   });

   it("is rebuilt when the run rebuilds its input", () => {
      const { instructions, skipped } = deriveSelfInstructions(
         plan(),
         undefined,
         prior() as never,
         undefined,
         undefined,
         { pastWindow: () => true },
      );
      expect(instructions.map((i) => i.sourceEntityId)).toEqual([
         INPUT,
         READER,
      ]);
      expect(skipped).toEqual({});
   });

   it("is rebuilt, input first, when its input is past its own window", () => {
      // The reader's 1h window reaches its input, built a day ago: the input
      // is rebuilt rather than read stale, and the reader with it.
      const { instructions, skipped } = deriveSelfInstructions(
         plan(),
         undefined,
         prior() as never,
         undefined,
         undefined,
         {
            ...readerDue,
            upstreams: {
               windowSecondsAt: (address) =>
                  address === READER ? 3600 : undefined,
               upstreamsOf: (address) => (address === READER ? [INPUT] : []),
               at: new Date(Date.parse(BUILT) + 24 * 3600_000),
            },
         },
      );
      expect(instructions.map((i) => i.sourceEntityId)).toEqual([
         INPUT,
         READER,
      ]);
      expect(skipped).toEqual({});
   });

   it("is never skipped when it also reads a warehouse table of its own", () => {
      const joined = {
         type: "query_source",
         query: {
            structRef: ORDERS,
            pipeline: [{ activeJoins: [] }],
         },
      };
      // `customers` is read by the reader alone: live data, so not skipped.
      const withLive = {
         type: "composite",
         sources: [joined, CUSTOMERS],
      };
      const { instructions, skipped } = deriveSelfInstructions(
         plan(withLive),
         undefined,
         prior() as never,
         undefined,
         undefined,
         readerDue,
      );
      expect(instructions.map((i) => i.sourceEntityId)).toEqual([READER]);
      expect(skipped).toEqual({});
   });

   it("is never skipped when it reads a table directly that its stored input also reads", () => {
      // `orders` through `s1`, and `orders` again straight from the
      // warehouse: the second read is live data.
      const { instructions, skipped } = deriveSelfInstructions(
         plan({ type: "composite", sources: [OVER_S1, ORDERS] }),
         undefined,
         prior() as never,
         undefined,
         undefined,
         readerDue,
      );
      expect(instructions.map((i) => i.sourceEntityId)).toEqual([READER]);
      expect(skipped).toEqual({});
   });

   it("is rebuilt when its prior entry does not say which build of its input it read", () => {
      const entries = prior();
      delete (entries[READER] as { builtFrom?: unknown }).builtFrom;
      const { instructions, skipped } = deriveSelfInstructions(
         plan(),
         undefined,
         entries as never,
         undefined,
         undefined,
         readerDue,
      );
      expect(instructions.map((i) => i.sourceEntityId)).toEqual([READER]);
      expect(skipped).toEqual({});
   });
});

describe("a scheduled fire (forceRefresh)", () => {
   it("rebuilds everything, the input before the table built from it", () => {
      const { instructions, carried, skipped } = deriveSelfInstructions(
         plan(),
         undefined,
         prior() as never,
         undefined,
         undefined,
         { forceRefresh: true },
      );
      expect(instructions.map((i) => i.sourceEntityId)).toEqual([
         INPUT,
         READER,
      ]);
      expect(carried).toEqual({});
      expect(skipped).toEqual({});
   });

   it("rebuilds a table a run of named sources names and forces, even with its inputs unchanged", () => {
      // The caller forcing `s2` expects `s2` rebuilt; its input, pulled in
      // and never forced, is carried.
      const { instructions, skipped } = deriveSelfInstructions(
         plan(),
         ["s2"],
         prior() as never,
         undefined,
         undefined,
         { forceRefresh: true },
      );
      expect(instructions.map((i) => i.sourceEntityId)).toEqual([READER]);
      expect(skipped).toEqual({});
   });

   it("skips a table it pulls in, past its window, whose stored input has no new data", () => {
      // A forced run of `s3`: `s2`, pulled in and past its window, is built
      // only from `s1`, carried unchanged, so it is skipped; `s3` is rebuilt.
      const c = compiledWith(
         {
            s1: fakeSource({
               name: "s1",
               sourceEntityId: INPUT,
               sourceDef: ORDERS,
            }),
            s2: fakeSource({
               name: "s2",
               sourceEntityId: READER,
               sourceDef: OVER_S1,
            }),
            s3: fakeSource({
               name: "s3",
               sourceEntityId: TOP,
               sourceDef: over("s2"),
            }),
         },
         [["s1"], ["s2"], ["s3"]],
      );
      c.builds[0].dependsOn = { s1: [], s2: ["s1"], s3: ["s2"] };
      const { instructions, skipped } = deriveSelfInstructions(
         c,
         ["s3"],
         prior() as never,
         undefined,
         undefined,
         { forceRefresh: true, ...readerDue },
      );
      expect(instructions.map((i) => i.sourceEntityId)).toEqual([TOP]);
      expect(skipped).toEqual({ [READER]: "inputs_unchanged" });
   });
});

describe("a skip a later check undoes", () => {
   it("is rebuilt when the run's sandbox or ownership check moves its input back to the build", () => {
      const derived = deriveSelfInstructions(
         plan(),
         undefined,
         prior() as never,
         undefined,
         undefined,
         readerDue,
      );
      expect(derived.skipped).toEqual({ [READER]: "inputs_unchanged" });
      // What uncarryLostTables does when the input's sandbox table is gone.
      const input = derived.confirmExists[INPUT];
      expect(input).toBeDefined();
      delete derived.carried[INPUT];
      derived.instructions.push(input);

      expect(derived.resettleSkips?.()).toEqual({});
      expect(derived.instructions.map((i) => i.sourceEntityId)).toEqual([
         INPUT,
         READER,
      ]);
      expect(derived.carried).toEqual({});
   });

   it("still stands when nothing it reads moved", () => {
      const derived = deriveSelfInstructions(
         plan(),
         undefined,
         prior() as never,
         undefined,
         undefined,
         readerDue,
      );
      expect(derived.resettleSkips?.()).toEqual({
         [READER]: "inputs_unchanged",
      });
      expect(derived.instructions).toEqual([]);
   });
});

describe("the tables a run's outcome says it rebuilt", () => {
   it("leaves out a skipped or carried table and one left untouched, so their recorded reasons stand", () => {
      const entry = prior()[INPUT] as never;
      expect(
         rebuiltAddresses(
            { [INPUT]: entry, [READER]: entry, [TOP]: entry },
            { carried: { [READER]: entry }, untouched: { [TOP]: entry } },
         ),
      ).toEqual([INPUT]);
   });
});

describe("which build of its input a carried reader read", () => {
   /**
    * `prior()` with generations: the input's entry at `input`, built at
    * INPUT, and the reader's record of the build it read at `read`.
    */
   function withGenerations(
      input: { generation?: number; builtAt: string; builtAddress?: string },
      read: { generation?: number; builtAt: string },
   ) {
      const entries = prior(input.builtAt, read.builtAt);
      Object.assign(entries[INPUT], {
         builtAddress: input.builtAddress ?? INPUT,
         ...(input.generation !== undefined
            ? { generation: input.generation }
            : {}),
      });
      if (read.generation !== undefined) {
         Object.assign(entries[READER].builtFrom[0], {
            generation: read.generation,
         });
      }
      return entries;
   }
   const derive = (entries: unknown) =>
      deriveSelfInstructions(
         plan(),
         undefined,
         entries as never,
         undefined,
         undefined,
         readerDue,
      );

   it("is carried while the input's entry is the build it read", () => {
      const { instructions, skipped } = derive(
         withGenerations(
            { generation: 3, builtAt: BUILT },
            { generation: 3, builtAt: BUILT },
         ),
      );
      expect(instructions).toEqual([]);
      expect(skipped).toEqual({ [READER]: "inputs_unchanged" });
   });

   it("is rebuilt once the input's entry is another build", () => {
      const { instructions } = derive(
         withGenerations(
            { generation: 4, builtAt: NEWER },
            { generation: 3, builtAt: BUILT },
         ),
      );
      expect(instructions.map((i) => i.sourceEntityId)).toEqual([READER]);
   });

   it("is rebuilt when its input's entry names a generation and its record of the read names none", () => {
      const { instructions } = derive(
         withGenerations({ generation: 3, builtAt: NEWER }, { builtAt: BUILT }),
      );
      expect(instructions.map((i) => i.sourceEntityId)).toEqual([READER]);
   });

   it("is carried when its input's build finished again without writing (a refresh that applied nothing keeps its generation)", () => {
      const { instructions, skipped } = derive(
         withGenerations(
            { generation: 3, builtAt: NEWER },
            { generation: 3, builtAt: BUILT },
         ),
      );
      expect(instructions).toEqual([]);
      expect(skipped).toEqual({ [READER]: "inputs_unchanged" });
   });

   it("is rebuilt when the input's generation moved, whatever its builtAt says", () => {
      const { instructions } = derive(
         withGenerations(
            { generation: 4, builtAt: BUILT },
            { generation: 3, builtAt: BUILT },
         ),
      );
      expect(instructions.map((i) => i.sourceEntityId)).toEqual([READER]);
   });

   it("is rebuilt when the input's generation counts at another address", () => {
      const { instructions } = derive(
         withGenerations(
            { generation: 3, builtAt: BUILT, builtAddress: "c9other" },
            { generation: 3, builtAt: BUILT },
         ),
      );
      expect(instructions.map((i) => i.sourceEntityId)).toEqual([READER]);
   });

   it("reads an entry written before stored generations by its builtAt (deprecated)", () => {
      expect(
         derive(withGenerations({ builtAt: BUILT }, { builtAt: BUILT }))
            .instructions,
      ).toEqual([]);
      expect(
         derive(
            withGenerations({ builtAt: NEWER }, { builtAt: BUILT }),
         ).instructions.map((i) => i.sourceEntityId),
      ).toEqual([READER]);
   });
});
