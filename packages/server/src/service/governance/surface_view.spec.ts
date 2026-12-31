// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { ModelDef } from "@malloydata/malloy";
import {
   surfaceModelDef,
   withHiddenSourcesBack,
   fullModelIndex,
   withSurface,
} from "./surface_view";

const table = (name: string) => ({
   type: "table",
   name,
   tablePath: `${name}.csv`,
   connection: "duckdb",
   dialect: "duckdb",
   fields: [],
   sourceID: `${name}@mem://pkg/m.malloy`,
});

function model(): ModelDef {
   return {
      name: "m",
      modelID: "mem://pkg/m.malloy",
      exports: ["shown", "q_shown"],
      contents: {
         shown: table("shown"),
         hidden: table("hidden"),
         q_hidden: {
            type: "query",
            name: "q_hidden",
            structRef: "hidden",
            pipeline: [],
         },
         // An exported query over an unexported source, and over an
         // unexported query, each referring to it by name.
         q_shown: {
            type: "query",
            name: "q_shown",
            structRef: "hidden",
            pipeline: [{ type: "reduce", queryFields: [] }],
         },
         nested: {
            type: "query",
            name: "nested",
            structRef: {
               type: "query_source",
               name: "inner",
               query: { structRef: "hidden", pipeline: [] },
            },
            pipeline: [],
         },
         GROUPS: { type: "given", name: "GROUPS", id: "g1" },
      },
      sourceRegistry: {
         "shown@mem://pkg/m.malloy": {
            entry: { type: "source_registry_reference", name: "shown" },
         },
         "hidden@mem://pkg/m.malloy": {
            entry: { type: "source_registry_reference", name: "hidden" },
            persist: true,
         },
      },
      queryList: [{ structRef: "hidden", pipeline: [] }],
      dependencies: {},
      modelAnnotations: {},
   } as unknown as ModelDef;
}

const onSurface = (name: string) =>
   ["shown", "q_shown", "nested"].includes(name);

describe("surfaceModelDef", () => {
   it("takes every source and query off the surface out of the namespace, and keeps givens", () => {
      const view = surfaceModelDef(model(), onSurface)!;
      expect(Object.keys(view.contents).sort()).toEqual([
         "GROUPS",
         "nested",
         "q_shown",
         "shown",
      ]);
      expect(view.exports).toEqual(["shown", "q_shown"]);
   });

   it("inlines a reference by name to what it took out, at any depth", () => {
      const original = model();
      const view = surfaceModelDef(original, onSurface)!;
      const hidden = original.contents["hidden"];
      expect(
         (view.contents["q_shown"] as { structRef: unknown }).structRef,
      ).toBe(hidden);
      const nested = view.contents["nested"] as unknown as {
         structRef: { query: { structRef: unknown } };
      };
      expect(nested.structRef.query.structRef).toBe(hidden);
      expect(
         (view.queryList[0] as unknown as { structRef: unknown }).structRef,
      ).toBe(hidden);
      // What stays and refers to nothing taken out is the same object.
      expect(view.contents["shown"]).toBe(original.contents["shown"]);
      // The original is not edited.
      expect(
         (original.contents["q_shown"] as { structRef: unknown }).structRef,
      ).toBe("hidden");
   });

   it("holds what it took out in the source registry by value, as an import's unexported dependency is held", () => {
      const original = model();
      const view = surfaceModelDef(original, onSurface)!;
      expect(view.sourceRegistry["hidden@mem://pkg/m.malloy"]).toEqual({
         entry: original.contents["hidden"] as never,
         persist: true,
      });
      expect(view.sourceRegistry["shown@mem://pkg/m.malloy"]).toBe(
         original.sourceRegistry["shown@mem://pkg/m.malloy"],
      );
   });

   it("keeps a name such as __proto__ as an own entry", () => {
      const original = model();
      Object.defineProperty(original.contents, "__proto__", {
         value: table("__proto__"),
         enumerable: true,
         configurable: true,
         writable: true,
      });
      const view = surfaceModelDef(
         original,
         (name) => name === "__proto__" || onSurface(name),
      )!;
      expect(Object.hasOwn(view.contents, "__proto__")).toBe(true);
      expect(Object.keys(view.contents)).toContain("__proto__");
   });

   it("is undefined when every name is on the surface", () => {
      expect(surfaceModelDef(model(), () => true)).toBeUndefined();
   });
});

describe("withHiddenSourcesBack", () => {
   // A source with its own name and registry key.
   const held = (name: string, file: string) => ({
      ...table(name),
      as: name,
      sourceID: `${name}@mem://pkg/${file}.malloy`,
   });
   const compile = (): ModelDef =>
      ({
         ...model(),
         contents: { shown: table("shown") },
         sourceRegistry: {},
      }) as unknown as ModelDef;

   it("puts back what the compile lacks, keeps what it declares, and is built once per compile", async () => {
      // The full model holds a hidden source under a name the compile lacks.
      const full = model();
      const hiddenDep = held("dep", "full");
      (full.contents as Record<string, unknown>)["renamed"] = hiddenDep;
      await withSurface(onSurface, async () => {
         const c = compile();
         const back = withHiddenSourcesBack(c, () => fullModelIndex(full));
         // Back in the namespace under its name there, and in the registry.
         expect(back.contents["renamed"]).toBe(hiddenDep as never);
         expect(back.contents["hidden"]).toBe(full.contents["hidden"]);
         expect(back.sourceRegistry[hiddenDep.sourceID]).toEqual({
            entry: hiddenDep as never,
         });
         // What the compile declares is kept as written.
         expect(back.contents["shown"]).toBe(c.contents["shown"]);
         // The compile itself is not edited.
         expect(Object.hasOwn(c.contents, "renamed")).toBe(false);
         // The same compile gets the same object back.
         expect(withHiddenSourcesBack(c, () => fullModelIndex(full))).toBe(
            back,
         );
      });
   });
});
