// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";

/**
 * A repeated `merge_key=` is reported on the run's manifest entry, in both
 * specs, the same structured field: read from the run, never from a log.
 */
const REPO_ROOT = resolve(import.meta.dir, "../../..");

type Schema = {
   type?: string;
   readOnly?: boolean;
   required?: string[];
   items?: Schema;
   properties?: Record<string, Schema>;
   allOf?: Schema[];
};

const schemasOf = (file: string) =>
   parse(readFileSync(resolve(REPO_ROOT, file), "utf8")).components
      .schemas as Record<string, Schema>;

function propertiesOf(schema: Schema): Record<string, Schema> {
   return Object.assign(
      {},
      schema.properties,
      ...(schema.allOf ?? []).map((s) => s.properties ?? {}),
   );
}

describe("the mergeKeyNotUnique contract", () => {
   for (const file of ["api-doc.yaml", "api-doc.v1.yaml"]) {
      it(`${file}: an optional ManifestEntry object naming the merge keys`, () => {
         const entry = schemasOf(file).ManifestEntry;
         const field = propertiesOf(entry).mergeKeyNotUnique;
         expect(field?.type).toBe("object");
         expect(field?.required).toEqual(["mergeKeys"]);
         expect(field?.properties?.mergeKeys?.items?.type).toBe("string");
         const required = [
            ...(entry.required ?? []),
            ...(entry.allOf ?? []).flatMap((s) => s.required ?? []),
         ];
         expect(required).not.toContain("mergeKeyNotUnique");
      });
   }
});
