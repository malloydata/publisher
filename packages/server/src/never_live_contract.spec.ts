// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";
import { neverLiveField } from "./service/materialization/domain/never_live";

/**
 * `neverLive` is how a host learns a plan entry's table is the only answer
 * its readers get (an extract's), so it never plans or serves one with a live
 * fallback. Both specs declare it the same way, optional, absent meaning
 * false. Every serving surface now fails an extract's readers closed, so
 * Publisher marks an extract's entry; no entry is an extract's until phase 3
 * builds extracts, so the specs say no release emits it yet.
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
      for (const schema of ["PersistSourcePlan", "RefusedSource"]) {
         it(`${name}: ${schema}.neverLive is an optional boolean, absent meaning false, emitted by no release until extracts are built`, () => {
            const field = schemas[schema].properties?.neverLive;
            expect(field?.type).toBe("boolean");
            expect(schemas[schema].required ?? []).not.toContain("neverLive");
            expect(field?.description ?? "").toContain("Absent means false");
            expect(field?.description ?? "").toContain(
               "Not emitted by any release yet",
            );
            expect(field?.description ?? "").toContain("builds extracts");
         });
      }
   }

   it("marks an extract's entry, and never a cache of a live source", () => {
      expect(neverLiveField(true)).toEqual({ neverLive: true });
      expect(neverLiveField(false)).toEqual({});
   });
});
