// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";

/**
 * The extracts contract a control plane builds against ahead of the
 * implementation: the plan's `extract`, the manifest entry's `extract`,
 * `/status` extracts, the finding codes, the path report's `extract` kind and
 * the `EXTRACT_*` 409 body. Both specs declare it with the same components,
 * byte for byte, each marked as not yet emitted, and docs/extracts.md words
 * every finding code.
 */
const REPO_ROOT = resolve(import.meta.dir, "../../..");

type Schema = {
   type?: string | string[];
   description?: string;
   required?: string[];
   enum?: string[];
   $ref?: string;
   items?: Schema;
   allOf?: Schema[];
   properties?: Record<string, Schema>;
};

function schemasOf(file: string): Record<string, Schema> {
   return parse(readFileSync(resolve(REPO_ROOT, file), "utf8")).components
      .schemas as Record<string, Schema>;
}

const v0 = schemasOf("api-doc.yaml");
const v1 = schemasOf("api-doc.v1.yaml");
const docs = readFileSync(resolve(REPO_ROOT, "docs/extracts.md"), "utf8");

const NOT_EMITTED = "In development; not yet emitted by any release.";
const ref = (name: string) => `#/components/schemas/${name}`;

/** The components both specs share verbatim. */
const SHARED = [
   "ExtractPlan",
   "ExtractManifestFields",
   "ExtractStatus",
   "ExtractFindingCode",
   "ExtractFinding",
   "ExtractFix",
   "ExtractEdit",
   "ExtractUnavailableDetails",
   "QueryPathExtract",
];

/** A property of `schema`, looking through an `allOf`. */
function propertyOf(schema: Schema, name: string): Schema | undefined {
   return (
      schema.properties?.[name] ??
      schema.allOf?.map((s) => s.properties?.[name]).find(Boolean)
   );
}

describe("the extracts contract", () => {
   it("v0 and v1 declare the same extract components", () => {
      for (const name of SHARED) {
         expect(v1[name]).toBeDefined();
         expect(v0[name]).toEqual(v1[name]);
      }
   });

   for (const [name, schemas] of [
      ["v0", v0],
      ["v1", v1],
   ] as const) {
      it(`${name}: every extract component says it is not yet emitted`, () => {
         for (const component of [
            "ExtractPlan",
            "ExtractManifestFields",
            "ExtractStatus",
            "ExtractFindingCode",
            "ExtractFinding",
            "ExtractUnavailableDetails",
            "QueryPathExtract",
         ]) {
            expect(schemas[component].description).toContain(NOT_EMITTED);
         }
      });

      it(`${name}: the plan entry carries extract and neverLive, both optional`, () => {
         const plan = schemas.PersistSourcePlan;
         expect(plan.properties?.extract?.$ref).toBe(ref("ExtractPlan"));
         expect(plan.required ?? []).not.toContain("extract");
         for (const schema of ["PersistSourcePlan", "RefusedSource"]) {
            const field = schemas[schema].properties?.neverLive;
            expect(field?.type).toBe("boolean");
            expect(schemas[schema].required ?? []).not.toContain("neverLive");
            expect(field?.description).toContain("Absent means false");
            expect(field?.description).toContain("Not emitted");
         }
         expect(schemas.RefusedSource.properties?.extractFinding?.$ref).toBe(
            ref("ExtractFinding"),
         );
         expect(schemas.ExtractPlan.required?.sort()).toEqual(
            [
               "address",
               "freshnessWindowSeconds",
               "modelPath",
               "queryName",
               "target",
            ].sort(),
         );
      });

      it(`${name}: a manifest entry carries extract; freshness.max has no default`, () => {
         const field = propertyOf(schemas.ManifestEntry, "extract");
         expect(field?.$ref).toBe(ref("ExtractManifestFields"));
         const fields = schemas.ExtractManifestFields;
         expect(fields.required?.sort()).toEqual(
            ["builtAt", "generation", "target"].sort(),
         );
         expect(Object.keys(fields.properties ?? {}).sort()).toEqual(
            [
               "builtAt",
               "freshnessMaxSeconds",
               "freshnessWindowSeconds",
               "generation",
               "target",
            ].sort(),
         );
         expect(fields.properties?.freshnessMaxSeconds?.description).toContain(
            "no default",
         );
         // Publisher derives neverLive; the entry never carries it.
         expect(fields.properties?.neverLive).toBeUndefined();
         expect(fields.description).toContain("no `neverLive`");
      });

      it(`${name}: /status lists this replica's extracts per version`, () => {
         const holder =
            name === "v0"
               ? schemas.PackageStatusEntryFields
               : schemas.VersionStatus;
         const field = holder.properties?.extracts;
         expect(field?.type).toBe("array");
         expect(field?.items?.$ref).toBe(ref("ExtractStatus"));
         const status = schemas.ExtractStatus;
         expect(status.properties?.state?.enum).toEqual([
            "bound",
            "not_built",
            "refused",
            "expired",
         ]);
         expect(status.required?.sort()).toEqual(
            ["address", "modelPath", "queryName", "state", "target"].sort(),
         );
         for (const confirmation of [
            "generation",
            "builtAt",
            "physicalTableName",
            "manifestGeneration",
            "built",
            "finding",
         ]) {
            expect(status.properties?.[confirmation]).toBeDefined();
         }
         expect(status.description).toContain("THIS server");
         expect(status.description).toContain("aggregates");
      });

      it(`${name}: the path report has an extract kind naming each extract read`, () => {
         expect(schemas.QueryPathTableKind.enum).toContain("extract");
         const field = schemas.QueryPathServer.properties?.extracts;
         expect(field?.items?.$ref).toBe(ref("QueryPathExtract"));
         expect(schemas.QueryPathExtract.required?.sort()).toEqual(
            ["builtAt", "generation", "physicalTableName", "target"].sort(),
         );
      });

      it(`${name}: the EXTRACT_* 409 body carries ExtractUnavailableDetails`, () => {
         if (name === "v0") {
            expect(schemas.Error.properties?.extract?.$ref).toBe(
               ref("ExtractUnavailableDetails"),
            );
         } else {
            for (const reason of [
               "EXTRACT_NOT_BUILT",
               "EXTRACT_REFUSED",
               "EXTRACT_EXPIRED",
            ]) {
               expect(schemas.ErrorReason.enum).toContain(reason);
            }
            expect(schemas.Error.properties?.details?.description).toContain(
               "`ExtractUnavailableDetails`",
            );
         }
         expect(schemas.ExtractUnavailableDetails.required?.sort()).toEqual(
            ["modelPath", "queryName", "target"].sort(),
         );
      });
   }

   it("docs/extracts.md words every finding code", () => {
      for (const code of v1.ExtractFindingCode.enum ?? []) {
         expect(docs).toMatch(new RegExp(`^\\| \`${code}\``, "m"));
      }
   });
});
