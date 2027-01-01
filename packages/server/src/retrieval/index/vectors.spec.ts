// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Which stored vectors a build may use: those made from the same text by the same model at the same address. */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import {
   ageDerivedRows,
   memoryDerivedStore,
} from "../../test_helpers/derived_store_fixture";
import {
   UNWANTED_KEPT_MS,
   type DerivedStore,
} from "../../storage/derived_store";
import { createEmbeddingModel } from "../llm/registry";
import type { EmbeddingSettings } from "../../settings/retrieval_config";
import type { EmbeddingModel } from "../llm/types";
import { setEventLoopYieldBudgetMsForTesting } from "../../service/core/event_loop_yield";
import { syncVectors } from "./vectors";

const owner = { environmentName: "env", packageName: "pkg" };
let derived: DerivedStore;
beforeEach(async () => {
   derived = await memoryDerivedStore();
});
afterEach(() => derived.close());

/** A model that says what it was sent. */
function model(over: Partial<EmbeddingModel> = {}) {
   const sent: string[] = [];
   const provider = {
      provider: "openai",
      address: "https://one.example/v1",
      model: "m",
      dimensions: undefined,
      maxBatch: 2,
      minSimilarity: 0,
      queryPrefix: "",
      documentPrefix: "",
      embed: async (texts: string[]) => texts.map(() => [1, 0]),
      embedBatch: async (texts: string[]) => {
         sent.push(...texts);
         return texts.map((t) => [t.length, 1]);
      },
      ...over,
   } satisfies EmbeddingModel;
   return { provider, sent };
}
const rowsOf = (...texts: string[]) =>
   texts.map((text) => ({ node: `n:${text}`, facet: "derived", text }));
const sync = (provider: EmbeddingModel, ...texts: string[]) =>
   syncVectors({ derived, provider, ...owner, rows: rowsOf(...texts) });

describe("stored vectors", () => {
   it("are used again for the same text, and an edit that is put back sends nothing", async () => {
      await sync(model().provider, "a", "b");
      const edited = model();
      await sync(edited.provider, "a", "b, edited");
      expect(edited.sent).toEqual(["b, edited"]);
      const back = model();
      const out = await sync(back.provider, "a", "b");
      expect(back.sent).toEqual([]);
      expect(out).toMatchObject({ rows: 2, reused: 2, embedded: 0 });
   });

   it("send a text once however many entities have it, and give the same index when reused", async () => {
      const rows = [
         { node: "x", facet: "derived", text: "own x" },
         { node: "x", facet: "q1", text: "shared" },
         { node: "y", facet: "derived", text: "shared" },
      ];
      const first = model();
      const built = await syncVectors({
         derived,
         provider: first.provider,
         ...owner,
         rows,
      });
      expect(first.sent).toEqual(["own x", "shared"]);
      const again = await syncVectors({
         derived,
         provider: model().provider,
         ...owner,
         rows,
      });
      expect(again.vectors).toEqual(built.vectors);
      expect(again.vectors.get("x")?.map((f) => f.facet)).toEqual([
         "derived",
         "q1",
      ]);
   });

   for (const [what, over] of [
      ["address", { address: "https://two.example/v1" }],
      ["model", { model: "m2" }],
      ["provider", { provider: "ollama" }],
      ["length", { dimensions: 8 }],
      ["document prefix", { documentPrefix: "passage: " }],
   ] as const) {
      it(`are not used after a change of ${what}, and are again when it is put back`, async () => {
         await sync(model().provider, "a");
         const changed = model(over);
         await sync(changed.provider, "a");
         expect(changed.sent).toHaveLength(1);
         const back = model();
         await sync(back.provider, "a");
         expect(back.sent).toEqual([]);
      });
   }

   it("are not mixed when the address changes while a build runs", async () => {
      let address = "https://one.example/v1";
      const { provider, sent } = model({
         embedBatch: async (texts) => {
            sent.push(...texts);
            address = "https://two.example/v1";
            return texts.map(() => [1, 1]);
         },
      });
      Object.defineProperty(provider, "address", { get: () => address });
      await expect(sync(provider, "a", "b", "c")).rejects.toThrow(
         "the embedding address changed while the index was being built",
      );
      // The batch that went to the first address is stored under it.
      expect(sent).toEqual(["a", "b"]);
      const one = model();
      await sync(one.provider, "a", "b", "c");
      expect(one.sent).toEqual(["c"]);
   });

   it("are taken up with a turn for the event loop at each", async () => {
      const texts = Array.from({ length: 20 }, (_, i) => `text ${i}`);
      await sync(model().provider, ...texts);
      const budget = setEventLoopYieldBudgetMsForTesting(0);
      const turns = spyOn(globalThis, "setImmediate");
      try {
         expect((await sync(model().provider, ...texts)).reused).toBe(20);
         // Each text, each stored row and each facet put in order.
         expect(turns.mock.calls.length).toBeGreaterThanOrEqual(60);
      } finally {
         turns.mockRestore();
         setEventLoopYieldBudgetMsForTesting(budget);
      }
   });

   it("that no build wants go after 30 days, and value vectors at once", async () => {
      await sync(model().provider, "a", "b");
      await sync(model().provider, "a");
      expect(await derived.rows(owner, "vector")).toHaveLength(2);
      await ageDerivedRows(derived, owner, "vector", UNWANTED_KEPT_MS + 1000);
      expect((await sync(model().provider, "a")).deleted).toBe(1);
      const values = (...texts: string[]) =>
         syncVectors({
            derived,
            provider: model().provider,
            ...owner,
            rows: rowsOf(...texts),
            kind: "value_vector",
         });
      await values("Denver", "Boulder");
      expect((await values("Denver")).deleted).toBe(1);
      // The two kinds never count as each other's.
      expect(await derived.rows(owner, "vector")).toHaveLength(1);
   });
});

describe("the address in a stored vector's key", () => {
   const at = (settings: Partial<EmbeddingSettings>) =>
      createEmbeddingModel({
         provider: "openai",
         apiKey: "k",
         model: "m",
         ...settings,
      } as EmbeddingSettings).address;

   it("is the vendor's own when none is set, so writing it out changes nothing", () => {
      expect(at({ baseUrl: "https://api.openai.com/v1" })).toBe(at({}));
      expect(at({ baseUrl: "https://api.openai.com/v1/" })).toBe(at({}));
      expect(at({ baseUrl: "http://localhost:11434/v1" })).not.toBe(at({}));
   });

   it("leaves out where a Vertex model runs and who pays", () => {
      const vertex = (projectId: string, location: string) =>
         at({ provider: "vertex", projectId, location });
      expect(vertex("p1", "us-central1")).toBe(vertex("p2", "europe-west4"));
   });
});
