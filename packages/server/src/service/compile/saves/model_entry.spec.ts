// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Runtime, type ModelDef } from "@malloydata/malloy";
import {
   afterAll,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import { surfaceModelDef } from "../../governance/surface_view";
import { modelDefOfModel } from "../../model/ir/compiled_model";
import type { HydrationRuntime } from "../../model/model_runtime";
import { ModelEntry, MOST_COPIES } from "./model_entry";
import type { SavedModel } from "./saved_model";

const TEXT = `
source: hidden is duckdb.sql("SELECT 1 AS id, 'CA' AS state") extend {
   measure: n is count()
}
source: orders is hidden extend { where: id > 0 }`;

function frozen<T>(value: T): T {
   if (value && typeof value === "object" && !Object.isFrozen(value)) {
      Object.freeze(value);
      Object.values(value).forEach(frozen);
   }
   return value;
}

describe("a saved model in memory", () => {
   const duckdb = new DuckDBConnection("duckdb", ":memory:");
   const runtime = () =>
      new Runtime({
         connection: duckdb,
         urlReader: {
            readURL: async () => Promise.reject(new Error("no text")),
         },
      }) as HydrationRuntime;
   let model: ModelDef;
   let bytes: number;
   let entry: ModelEntry;

   beforeAll(async () => {
      const compiled = await runtime().loadModel(TEXT).getModel();
      // What versions share is never written to.
      model = frozen(structuredClone(modelDefOfModel(compiled)));
   });
   beforeEach(() => {
      const saved = {
         model,
         cells: [
            { type: "markdown", text: "" },
            { type: "code", model },
         ],
      } as unknown as SavedModel;
      entry = new ModelEntry(saved, 100, (more) => (bytes += more));
      bytes = entry.bytes;
   });
   afterAll(() => duckdb.close());

   const cut = (name: string) => ({
      key: `without ${name}`,
      whole: false,
      make: (whole: ModelDef) =>
         surfaceModelDef(whole, (other) => other !== name) ?? whole,
   });
   const cloned = (key: string) => ({
      key,
      whole: true,
      make: (whole: ModelDef) => structuredClone(whole),
   });

   it("answers over any runtime, and builds its query model once", async () => {
      expect(bytes).toBe(200);
      const [one, two] = [
         await entry.model().over(runtime()),
         await entry.model().over(runtime()),
      ];
      expect((await one.getModel()).queryModel).toBe(
         (await two.getModel()).queryModel,
      );
      expect(bytes).toBe(250);
      for (const materializer of [one, two]) {
         const { data } = await materializer
            .loadQuery("run: orders -> { group_by: state; aggregate: n }")
            .run();
         expect(data.toObject()).toEqual([{ state: "CA", n: 1 }]);
      }
      // A notebook's cell that declares nothing has the model of its file.
      expect(entry.model(1)).toBe(entry.model());
      expect(() => entry.model(0)).toThrow("Cell 0");
   });

   it("makes a copy once for each key, and leaves the model as it is", async () => {
      const copy = entry.copy(cut("hidden"));
      expect(entry.copy(cut("hidden"))).toBe(copy);
      const over = await copy.over(runtime());
      const run = (source: string) =>
         over.loadQuery(`run: ${source} -> { aggregate: n }`).getSQL();
      expect(await run("orders")).toContain("COUNT");
      await expect(run("hidden")).rejects.toThrow("hidden");
      const whole = await entry.model().over(runtime());
      expect(
         await whole.loadQuery("run: hidden -> { aggregate: n }").getSQL(),
      ).toContain("COUNT");
      // The two query models. A cut copy shares the rest.
      expect(bytes).toBe(200 + 50 + 50);
   });

   it("counts a whole copy, and what leaves when there are too many", async () => {
      const first = entry.copy(cloned("0"));
      expect(bytes).toBe(300);
      for (let i = 1; i < MOST_COPIES; i++) entry.copy(cloned(`${i}`));
      expect(bytes).toBe(200 + 100 * MOST_COPIES);
      // The first was used last, so the second leaves.
      expect(entry.copy(cloned("0"))).toBe(first);
      const second = entry.copy(cloned("1"));
      entry.copy(cloned("one more"));
      entry.copy(cloned("0"));
      expect(bytes).toBe(200 + 100 * MOST_COPIES);
      for (let i = 0; i < MOST_COPIES; i++) entry.copy(cloned(`new ${i}`));
      expect(entry.copy(cloned("1"))).not.toBe(second);

      // A copy that has left is not counted when its query model is built.
      const before = bytes;
      await second.over(runtime());
      expect(bytes).toBe(before);
   });
});
