// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Which sources a saved copy reads from their tables, where several share one. */

import { describe, expect, it } from "bun:test";
import { testSourceID } from "../../../test_helpers/test_file_url";
import type { Binding } from "../domain/binding";
import { type SavedServedCopy, servedCopyOf } from "./saved_copy";

const SHARED =
   "61533ab8a1b9ee6a93b3a48f3ac9770af0d95fdde4c60d7bd1e0576ffcff973d";
const STRICT =
   "071dca4d53487d9f69e429fc9dc024791f47009bf7b1be445563bebfdf1e0473";

/** What 0.32.7 saved of a copy that reads `sources`, each with its table. Its model is left out. */
const of0327 = (sources: [id: string, handle: string][]) =>
   ({
      copy: {
         lane: 0,
         builtZones: { map: sources.map(([id]) => [id]) },
         computedTables: { set: [] },
         zonedColumns: { map: [] },
         zonedLeftOut: { map: [] },
         stageZonedTruncations: { map: [] },
         joinedTruncations: { map: [] },
         leftOutTables: { set: [] },
         leftOutColumns: { map: [] },
         leftOutWhy: { map: [] },
         inlinedJoins: { map: [] },
         optOutIDs: { set: [] },
         unsafeIDs: { set: [] },
         rerootedSourceIDs: { set: sources.map(([id]) => id) },
         problems: [],
         pairs: [],
         hasRowLevelGates: false,
         sourceDeclines: { map: sources.map(([id]) => [id.split("@")[0], {}]) },
         rerooted: sources.map(([, handle]) => handle),
         parameterized: { map: [] },
      },
   }) as unknown as SavedServedCopy;

const ALPHA: [string, string] = [testSourceID("alpha", "base.malloy"), SHARED];
const GAMMA: [string, string] = [testSourceID("gamma", "other.malloy"), SHARED];
const ZZ: [string, string] = [testSourceID("zz", "last.malloy"), SHARED];
const STRICT_ONE: [string, string] = [
   testSourceID("strict", "base.malloy"),
   STRICT,
];

const BINDINGS = [ALPHA, STRICT_ONE, GAMMA, ZZ].map(
   ([id, virtualHandle]) =>
      ({
         sourceName: id.split("@")[0],
         sourceIDs: [`built:${id}`],
         virtualHandle,
         tablePath: `t_${virtualHandle}`,
      }) as unknown as Binding,
);

const openedOver = (saved: SavedServedCopy, bindings = BINDINGS) =>
   servedCopyOf(saved, bindings, {
      key: "k",
      generation: 0,
      authorModelDef: undefined,
      over: { packagePath: "/", config: {} as never },
      authorIDOf: (id) => id.replace("built:", ""),
   }).rerooted.map(({ sourceName }) => sourceName);

describe("a copy that 0.32.7 saved", () => {
   it("reads each table as the sources that it was saved with", () => {
      expect(openedOver(of0327([ALPHA, STRICT_ONE]))).toEqual([
         "alpha",
         "strict",
      ]);
      expect(openedOver(of0327([ALPHA, STRICT_ONE, GAMMA]))).toEqual([
         "alpha",
         "strict",
         "gamma",
      ]);
      expect(openedOver(of0327([ZZ]))).toEqual(["zz"]);
   });

   it("does not read its own table for an extension that is read through its base's", () => {
      const saved = of0327([ALPHA]);
      const { copy } = saved as unknown as {
         copy: { rerootedSourceIDs: { set: string[] } };
      };
      copy.rerootedSourceIDs.set.push(GAMMA[0]);
      expect(openedOver(saved)).toEqual(["alpha"]);
   });

   it("is not used where what is bound does not have one of its sources", () => {
      const others = BINDINGS.filter(({ sourceName }) => sourceName !== "zz");
      expect(() => openedOver(of0327([ZZ]), others)).toThrow(
         "do not agree on the sources",
      );
   });
});
