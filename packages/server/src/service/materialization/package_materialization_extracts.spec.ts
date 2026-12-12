// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's `#(extract)`s on its materialization facade: an extract
 * refused at load warns `extract-refused` on the package.
 */

import { describe, expect, it } from "bun:test";
import type { PlannedExtract } from "./domain/extract_generation";
import { PackageMaterialization } from "./package_materialization";

function facade(): PackageMaterialization {
   return new PackageMaterialization({
      packageName: () => "pkg",
      versionId: () => undefined,
      metadata: () => ({}) as never,
      models: () => new Map(),
      modelPolicy: () => ({ setServingResolvers: () => {} }) as never,
      packagePath: () => "/pkg",
      malloyConfig: () => ({}) as never,
      connection: async () => ({}) as never,
      buildPlanPackage: {} as never,
      publishedSurface: () => undefined,
   });
}

const extract = (name: string, refused?: boolean): PlannedExtract =>
   ({
      sourceEntityId: `${name}__x0123456789abcdef`,
      sourceID: `${name}_extract@a.malloy`,
      target: `lake.${name}`,
      connection: "lake",
      table: name,
      address: `${name}__x0123456789abcdef`,
      queryName: `${name}_extract`,
      modelPath: "a.malloy",
      line: 3,
      originConnection: "bq",
      originDialect: "standardsql",
      sql: `SELECT id FROM ${name}`,
      columns: [{ name: "id", type: "number" }],
      upstreams: [],
      upstreamAddresses: {},
      exactCompare: [],
      ...(refused
         ? {
              refusal: {
                 code: "extract-type-unmapped",
                 message:
                    "geo_extract.geo is GEOGRAPHY on bq; no DuckDB type holds it exactly",
              },
           }
         : {}),
   }) as PlannedExtract;

describe("an extract refused at load, on the package's warnings", () => {
   it("R3-C-03: warns extract-refused for each refused extract, and none for one that is not", async () => {
      const m = facade();
      await m.refreshExtractPlan(async () => [
         extract("orders"),
         extract("geo", true),
      ]);
      expect(
         m.warnings([]).filter((w) => w.code === "extract-refused"),
      ).toEqual([
         {
            model: "a.malloy",
            subject: "geo_extract",
            code: "extract-refused",
            reason: "extract_type_unmapped",
            severity: "warn",
            message:
               'a.malloy:4: [extract-refused] geo_extract (into="lake.geo") is refused at load: extract-type-unmapped: geo_extract.geo is GEOGRAPHY on bq; no DuckDB type holds it exactly',
         },
      ]);
   });
});
