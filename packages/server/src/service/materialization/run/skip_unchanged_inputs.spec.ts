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
import { deriveSelfInstructions } from "./run_instructions";

const ORDERS = { type: "table", connection: "duckdb", tablePath: "orders" };
const CUSTOMERS = {
   type: "table",
   connection: "duckdb",
   tablePath: "customers",
};

const INPUT = "c1aaaaaaaaaaaaaa";
const READER = "c2bbbbbbbbbbbbbb";
const BUILT = "2026-11-01T00:00:00.000Z";
const NEWER = "2026-11-03T00:00:00.000Z";

/**
 * `s1` stores `orders`; `s2` is built from `s1`'s table and, with
 * `readerDef`, reads what it names structurally.
 */
function plan(readerDef: unknown = ORDERS) {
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

   it("skips a table whose stored input it does not rebuild and has no new data", () => {
      // A run of `s2` alone: its input is pulled in and carried (only what
      // was named is forced), so the fire skips `s2` rather than rebuild it
      // over the same data.
      const { instructions, skipped } = deriveSelfInstructions(
         plan(),
         ["s2"],
         prior() as never,
         undefined,
         undefined,
         { forceRefresh: true },
      );
      expect(instructions).toEqual([]);
      expect(skipped).toEqual({ [READER]: "inputs_unchanged" });
   });
});
