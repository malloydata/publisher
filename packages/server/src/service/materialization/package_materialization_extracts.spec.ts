// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's `#(extract)`s on its materialization facade: an extract
 * refused at load warns `extract-refused` on the package (R3-C-03), and a
 * package whose only stored sources are extracts has a materialization
 * summary and previewed serve verdicts (M-15).
 */

import { describe, expect, it } from "bun:test";
import type { PlannedExtract } from "./domain/extract_generation";
import { PackageMaterialization } from "./package_materialization";

function facade(
   surface?: { modelPath: string; names: string[] }[],
): PackageMaterialization {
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
      publishedSurface: () => surface,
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

describe("a package whose only stored sources are extracts", () => {
   const planned = async () => {
      const m = facade();
      await m.refreshExtractPlan(async () => [
         extract("orders"),
         extract("geo", true),
      ]);
      return m;
   };

   it("M-15: summarizes each extract: awaiting its build, or refused with its finding", async () => {
      const summary = (await planned()).materializationSummary();
      expect(summary?.counts).toEqual({
         bound: 0,
         awaiting_build: 1,
         not_buildable: 0,
         refused: 1,
         failed: 0,
      });
      expect(summary?.items).toEqual([
         {
            name: "orders_extract",
            kind: "extract",
            queries: ["orders_extract"],
            sourceID: "orders_extract@a.malloy",
            sourceEntityId: "orders__x0123456789abcdef",
            modelPath: "a.malloy",
            tier: "extract",
            destination: "lake",
            mode: "local",
            state: "awaiting_build",
            serves: "after_build",
            message:
               "No generation of lake.orders is bound yet: queries on it fail 409 EXTRACT_AWAITING_BUILD until a build binds one, and are never answered live.",
         },
         {
            name: "geo_extract",
            kind: "extract",
            queries: ["geo_extract"],
            sourceID: "geo_extract@a.malloy",
            modelPath: "a.malloy",
            tier: "extract",
            destination: "lake",
            mode: "local",
            state: "refused",
            serves: "not_judged",
            reason: "extract_finding",
            message:
               "extract-type-unmapped: geo_extract.geo is GEOGRAPHY on bq; no DuckDB type holds it exactly",
         },
      ]);
   });

   it("M-15: previews a serve verdict for each extract its load did not refuse", async () => {
      expect(await (await planned()).previewServeVerdicts()).toEqual([
         {
            sourceName: "orders_extract",
            sourceID: "orders_extract@a.malloy",
            modelPath: "a.malloy",
            origin: "extract",
            tier: "extract",
            verdict: "awaiting_build",
            message:
               "No generation of lake.orders is bound yet: queries on it fail 409 EXTRACT_AWAITING_BUILD until a build binds one, and are never answered live.",
         },
      ]);
   });

   it("M-15: reads an extract with a generation bound as bound, and serving from it", async () => {
      const m = await planned();
      // The bound generation, as a bind leaves it.
      (
         m as unknown as {
            binding: { extractEntries: Record<string, unknown> };
         }
      ).binding.extractEntries = {
         orders__x0123456789abcdef__g1: {
            physicalTableName: "orders__x0123456789abcdef__g1",
            extract: {
               target: "lake.orders",
               address: "orders__x0123456789abcdef",
               generation: 1,
            },
         },
      };
      const orders = m
         .materializationSummary()
         ?.items.find((i) => i.name === "orders_extract");
      expect(orders).toMatchObject({ state: "bound", serves: "serves" });
      expect(
         (await m.previewServeVerdicts()).map((v) => [v.sourceName, v.verdict]),
      ).toEqual([["orders_extract", "serves"]]);
   });
});

describe("an extract-refused warning's message", () => {
   it("names no place the server keeps files: the package's own package-relative, any other path hidden", async () => {
      const m = facade();
      const planned = extract("geo", true);
      await m.refreshExtractPlan(async () => [
         {
            ...planned,
            refusal: {
               code: "extract-origin-incompatible",
               message:
                  "duckdb could not describe geo_extract: IO Error: No files found that match the pattern /pkg/data/geo.parquet or /srv/secret/x.parquet",
            },
         },
      ]);
      const [w] = m.warnings([]).filter((x) => x.code === "extract-refused");
      expect(w.message).toContain("data/geo.parquet");
      expect(w.message).not.toContain("/pkg/");
      expect(w.message).not.toContain("/srv/secret");
   });
});

describe("an extract on a curated surface", () => {
   it("names a view extract on /status when its source is exported", async () => {
      const m = facade([{ modelPath: "a.malloy", names: ["orders"] }]);
      await m.refreshExtractPlan(async () => [
         {
            ...extract("ov"),
            queryName: "orders.v",
            targetKind: "view",
            sourceName: "orders",
            viewName: "v",
         } as PlannedExtract,
      ]);
      const summary = m.servingSummary([]);
      expect(summary?.hiddenItems).toBe(0);
      expect(summary?.items.map((i) => [i.name, i.source])).toEqual([
         ["orders.v", "orders"],
      ]);
   });
});
