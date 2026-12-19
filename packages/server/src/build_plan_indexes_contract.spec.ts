// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";
import { renderIndexes } from "./service/materialization/plan/index_upstreams";

/**
 * `BuildPlan.indexes` is what a host's scheduled refresh reads to re-embed
 * only the indexes a run changed, so both specs must declare it, the same
 * way: one field list, `readsSourceEntityIds` nullable, and the rules a host
 * cannot infer (null and absent both mean "re-embed every run", merge only
 * within one version's plan, the query shapes it covers) in its words.
 */
const REPO_ROOT = resolve(import.meta.dir, "../../..");

type Schema = {
   type?: string | string[];
   description?: string;
   required?: string[];
   items?: Schema & { $ref?: string };
   properties?: Record<string, Schema>;
};

function schemasOf(file: string): Record<string, Schema> {
   return parse(readFileSync(resolve(REPO_ROOT, file), "utf8")).components
      .schemas as Record<string, Schema>;
}

const v0 = schemasOf("api-doc.yaml");
const v1 = schemasOf("api-doc.v1.yaml");

/** v1 names the partition set as its own `IndexFingerprint` does. */
const V0_TO_V1: Record<string, string> = {
   requiredFilterDimensions: "partitionDimensionNames",
};

describe("the BuildPlan.indexes contract", () => {
   for (const [name, schemas] of [
      ["v0", v0],
      ["v1", v1],
   ] as const) {
      it(`${name}: BuildPlan.indexes is an optional list of IndexUpstreams`, () => {
         const field = schemas.BuildPlan.properties?.indexes;
         expect(field?.type).toBe("array");
         expect(field?.items?.$ref).toBe("#/components/schemas/IndexUpstreams");
         expect(schemas.BuildPlan.required ?? []).not.toContain("indexes");
         // What a host must know to read it at all.
         const text = field?.description ?? "";
         expect(text).toContain("never across versions");
         expect(text).toMatch(/absent/);
         expect(text).toContain("`null`");
      });

      it(`${name}: every IndexUpstreams field is required, and readsSourceEntityIds may be null`, () => {
         const schema = schemas.IndexUpstreams;
         expect(schema.required?.sort()).toEqual(
            Object.keys(schema.properties ?? {}).sort(),
         );
         expect(schema.properties?.readsSourceEntityIds?.type).toEqual([
            "array",
            "null",
         ]);
         expect(schema.properties?.readsSourceEntityIds?.items?.type).toBe(
            "string",
         );
         // The query-shape promise, scoped to the model file's own compile.
         expect(schema.description).toContain("`count()`");
         expect(schema.description).toContain("`modelPath`");
      });

      it(`${name}: IndexFingerprint points at the plan for the tables an index reads`, () => {
         expect(schemas.IndexFingerprint.description).toContain("indexes");
      });
   }

   it("v0 and v1 declare the same fields, bar v1's name for the partition set", () => {
      const v0Fields = Object.keys(v0.IndexUpstreams.properties ?? {})
         .map((f) => V0_TO_V1[f] ?? f)
         .sort();
      expect(Object.keys(v1.IndexUpstreams.properties ?? {}).sort()).toEqual(
         v0Fields,
      );
   });

   it("a rendered entry carries exactly the fields v0 declares", () => {
      const { indexes } = renderIndexes(
         [
            {
               dimension: {
                  modelPath: "m.malloy",
                  sourceName: "s",
                  fieldName: "f",
                  sqlHash: "h",
                  requiredFilterDimensions: [],
               },
               reach: { bound: [], reachable: [] },
            },
         ],
         { graphs: [], sources: {} },
         { resolvedConnections: new Set(), rollupBases: {} },
      );
      const wire = JSON.parse(JSON.stringify(indexes));
      expect(Object.keys(wire[0]).sort()).toEqual(
         Object.keys(v0.IndexUpstreams.properties ?? {}).sort(),
      );
   });
});
