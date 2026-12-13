// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";
import {
   EXTRACT_FALLBACK,
   neverLiveOf,
} from "./service/materialization/domain/never_live";

/**
 * `neverLive` is how a host learns a plan entry's table is the only answer
 * its readers get, so it never plans or serves one with a live fallback.
 * Both specs declare it the same way, optional, absent meaning false.
 * Publisher derives it from the entry's resolved `freshness.fallback`, never
 * from its kind (materialization architecture, divergence 2): every entry
 * declared `refuse`, and every extract's, which resolves to `refuse`.
 */
const REPO_ROOT = resolve(import.meta.dir, "../../..");

type Schema = {
   type?: string;
   description?: string;
   required?: string[];
   properties?: Record<string, Schema>;
};

const schemasOf = (file: string) =>
   parse(readFileSync(resolve(REPO_ROOT, file), "utf8")).components
      .schemas as Record<string, Schema>;

describe("the neverLive contract", () => {
   for (const [name, schemas] of [
      ["v0", schemasOf("api-doc.yaml")],
      ["v1", schemasOf("api-doc.v1.yaml")],
   ] as const) {
      const entry = name === "v0" ? "PersistSourcePlan" : "BuildPlanEntry";
      for (const schema of [entry, "RefusedSource"]) {
         it(`${name}: ${schema}.neverLive is an optional boolean, absent meaning false`, () => {
            const field = schemas[schema].properties?.neverLive;
            expect(field?.type).toBe("boolean");
            expect(schemas[schema].required ?? []).not.toContain("neverLive");
            expect(field?.description ?? "").toContain("Absent means false");
            const text = (field?.description ?? "").replace(/\s+/g, " ");
            expect(text).toContain("`refuse`");
            expect(text).not.toContain("Not emitted");
         });
      }
   }

   it("is derived from the resolved fallback: refuse (and the retired stale_ok, and an extract's fixed refuse), never live or none", () => {
      expect(neverLiveOf({ fallback: "refuse" })).toEqual({ neverLive: true });
      expect(neverLiveOf({ fallback: "stale_ok" })).toEqual({
         neverLive: true,
      });
      expect(neverLiveOf({ fallback: EXTRACT_FALLBACK })).toEqual({
         neverLive: true,
      });
      expect(neverLiveOf({ fallback: "live" })).toEqual({});
      expect(neverLiveOf(null)).toEqual({});
   });
});
