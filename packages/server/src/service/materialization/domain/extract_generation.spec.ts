// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's builds as pure rules: which host instructions build one and
 * what makes one a 400, the generation a standalone run picks, its mode, and
 * the manifest entry it reports (docs/extracts.md, "Building a generation",
 * "Incremental extracts", "Manifest entries").
 */

import { describe, expect, it } from "bun:test";
import {
   autoGeneration,
   autoMode,
   chainedDataAsOf,
   checkExtractInstructions,
   extractFindingOf,
   extractManifestEntry,
   tableGeneration,
   type PlannedExtract,
} from "./extract_generation";
import type { BuildInstruction } from "./types";

const ADDRESS = "orders__x0123456789abcdef";

const planned = (over: Partial<PlannedExtract> = {}): PlannedExtract => ({
   sourceEntityId: ADDRESS,
   sourceID: "orders_extract@a.malloy",
   target: "credible.orders",
   connection: "credible",
   address: ADDRESS,
   queryName: "orders_extract",
   modelPath: "a.malloy",
   line: 3,
   destination: { name: "credible", schema: "extracts" },
   originConnection: "pg",
   originDialect: "postgres",
   sql: "SELECT 1",
   columns: [{ name: "id", type: "number" }],
   upstreams: [],
   upstreamAddresses: {},
   exactCompare: [],
   ...over,
});

const instruction = (over: Partial<BuildInstruction> = {}): BuildInstruction =>
   ({
      sourceEntityId: ADDRESS,
      materializedTableId: "m1",
      physicalTableName: `${ADDRESS}__g1`,
      destination: "credible",
      extract: { generation: 1 },
      ...over,
   }) as BuildInstruction;

describe("a host's instructions for an extract", () => {
   const incremental = planned({ incremental: { watermark: "id" } });

   it("splits an extract's from the rest, and leaves the rest as they are", () => {
      const other = {
         sourceEntityId: "other",
         materializedTableId: "m2",
         physicalTableName: "t",
      } as BuildInstruction;
      const { extracts, others, problems } = checkExtractInstructions(
         [instruction(), other],
         [planned()],
      );
      expect(problems).toEqual([]);
      expect(others).toEqual([other]);
      expect(extracts.map((e) => [e.generation, e.mode, e.table])).toEqual([
         [1, "full", `${ADDRESS}__g1`],
      ]);
   });

   it("takes an incremental generation onto its base's table", () => {
      const { extracts, problems } = checkExtractInstructions(
         [
            instruction({
               physicalTableName: `${ADDRESS}__g2`,
               extract: {
                  generation: 5,
                  mode: "incremental",
                  base: { generation: 2 },
               },
            }),
         ],
         [incremental],
      );
      expect(problems).toEqual([]);
      expect(
         extracts.map((e) => [e.generation, e.mode, e.base, e.table]),
      ).toEqual([[5, "incremental", 2, `${ADDRESS}__g2`]]);
   });

   it("refuses, with a 400's text, every instruction the contract does not admit", () => {
      const cases: [BuildInstruction, PlannedExtract, RegExp][] = [
         [instruction({ extract: undefined }), planned(), /carry no extract/],
         [
            instruction({ sourceEntityId: "other" }),
            planned(),
            /only an extract's instruction takes/,
         ],
         [
            instruction({ extract: { generation: 0 } }),
            planned(),
            /not an integer of 1 or more/,
         ],
         [
            instruction({ extract: { generation: 1.5 } }),
            planned(),
            /not an integer of 1 or more/,
         ],
         [
            instruction({ physicalTableName: `${ADDRESS}__g2` }),
            planned(),
            /generation 1 is written to orders__x0123456789abcdef__g1/,
         ],
         [
            instruction({ physicalTableName: `extracts.${ADDRESS}__g1` }),
            planned(),
            /bare/,
         ],
         [
            instruction({ destination: "elsewhere" }),
            planned(),
            /storage destination over credible's catalog/,
         ],
         [instruction({ destination: undefined }), planned(), /destination/],
         [
            instruction(),
            planned({ destination: undefined }),
            /no storage destination builds extracts/,
         ],
         [
            instruction(),
            planned({
               refusal: { code: "extract-type-unmapped", message: "x" },
            }),
            /refused when the package loaded \(extract-type-unmapped\)/,
         ],
         [
            instruction({
               extract: {
                  generation: 2,
                  mode: "incremental",
                  base: { generation: 1 },
               },
            }),
            planned(),
            /does not declare refresh="incremental"/,
         ],
         [
            instruction({ extract: { generation: 2, mode: "incremental" } }),
            incremental,
            /no base generation/,
         ],
         [
            instruction({
               physicalTableName: `${ADDRESS}__g2`,
               extract: {
                  generation: 2,
                  mode: "incremental",
                  base: { generation: 2 },
               },
            }),
            incremental,
            /not before generation 2/,
         ],
         [
            instruction({
               reseed: true,
               extract: {
                  generation: 2,
                  mode: "incremental",
                  base: { generation: 1 },
               },
            }),
            incremental,
            /a reseed builds a full generation/,
         ],
         [
            instruction({
               physicalTableName: `${ADDRESS}__g2`,
               extract: {
                  generation: 2,
                  mode: "incremental",
                  base: { generation: 1 },
               },
            }),
            incremental,
            /commits onto its base's table, orders__x0123456789abcdef__g1/,
         ],
         [
            instruction({
               extract: { generation: 2, base: { generation: 1 } },
            }),
            planned(),
            /only an incremental one has a base/,
         ],
         [
            instruction({
               extract: { generation: 1, mode: "append" as never },
            }),
            planned(),
            /full or incremental/,
         ],
      ];
      for (const [i, p, message] of cases) {
         const { extracts, problems } = checkExtractInstructions([i], [p]);
         expect([i, extracts.length]).toEqual([i, 0]);
         expect(problems.length).toBe(1);
         expect(problems[0]).toMatch(message);
      }
   });

   it("refuses two instructions for one extract in one run", () => {
      const { problems } = checkExtractInstructions(
         [
            instruction(),
            instruction({
               physicalTableName: `${ADDRESS}__g2`,
               extract: { generation: 2 },
            }),
         ],
         [planned()],
      );
      expect(problems).toEqual([
         `buildInstructions for extract credible.orders ('${ADDRESS}') appear more than once: a run builds one generation of an extract`,
      ]);
   });
});

describe("a standalone run's generation", () => {
   it("is one past the highest its store, the destination's tables and the catalog's snapshots know", () => {
      expect(
         autoGeneration(ADDRESS, { stored: [], listed: [], tagged: [] }),
      ).toBe(1);
      // A crashed run wrote generation 3 and never recorded it.
      expect(
         autoGeneration(ADDRESS, {
            stored: [1, 2],
            listed: [`${ADDRESS}__g1`, `${ADDRESS.toUpperCase()}__G3`],
            tagged: [],
         }),
      ).toBe(4);
      // An incremental generation adds no table: only its snapshot knows it.
      expect(
         autoGeneration(ADDRESS, {
            stored: [1],
            listed: [`${ADDRESS}__g1`],
            tagged: [1, 2, 7],
         }),
      ).toBe(8);
      // Another address's tables, and names that are not generations, count for nothing.
      expect(
         autoGeneration(ADDRESS, {
            stored: [],
            listed: [
               "orders__xfedcba9876543210__g9",
               `${ADDRESS}__g09`,
               `${ADDRESS}__g`,
               `${ADDRESS}__gx`,
            ],
            tagged: [],
         }),
      ).toBe(1);
   });

   it("names a table's generation only in its exact form", () => {
      expect(tableGeneration(`${ADDRESS}__g12`, ADDRESS)).toBe(12);
      for (const t of [
         `${ADDRESS}__g0`,
         `${ADDRESS}__g012`,
         `${ADDRESS}__g1x`,
         `x${ADDRESS}__g1`,
         undefined,
      ]) {
         expect(tableGeneration(t, ADDRESS)).toBeUndefined();
      }
   });

   it("commits a delta onto the prior generation's table only when every fact for one holds", () => {
      const inc = planned({ incremental: { watermark: "id" } });
      const prior = { generation: 3, table: `${ADDRESS}__g1`, watermark: "9" };
      const held = { reseed: false, tableHeld: () => true };
      expect(autoMode(inc, prior, held)).toEqual({
         mode: "incremental",
         base: 1,
      });
      expect(autoMode(planned(), prior, held)).toEqual({ mode: "full" });
      expect(autoMode(inc, undefined, held)).toEqual({ mode: "full" });
      expect(autoMode(inc, prior, { ...held, reseed: true })).toEqual({
         mode: "full",
      });
      expect(autoMode(inc, { ...prior, watermark: undefined }, held)).toEqual({
         mode: "full",
      });
      expect(
         autoMode(inc, prior, { reseed: false, tableHeld: () => false }),
      ).toEqual({ mode: "full" });
   });
});

describe("a chained extract's dataAsOf", () => {
   it("is its oldest upstream's, as written", () => {
      expect(
         chainedDataAsOf([
            "2026-12-03T10:00:00Z",
            "2026-12-03T09:00:00.000+00:00",
            "2026-12-03T11:00:00Z",
         ]),
      ).toBe("2026-12-03T09:00:00.000+00:00");
      expect(chainedDataAsOf([])).toBeUndefined();
      expect(chainedDataAsOf(["not a time"])).toBeUndefined();
   });
});

describe("a built generation's manifest entry", () => {
   it("carries extract and dataAsOf, the snapshot only on an incremental generation", () => {
      const [order] = checkExtractInstructions(
         [
            instruction({
               physicalTableName: `${ADDRESS}__g1`,
               extract: {
                  generation: 2,
                  mode: "incremental",
                  base: { generation: 1 },
               },
            }),
         ],
         [planned({ incremental: { watermark: "id" } })],
      ).extracts;
      const entry = extractManifestEntry({
         order,
         dataAsOf: "2026-12-03T10:00:00.000Z",
         builtAt: "2026-12-03T10:01:00.000Z",
         snapshot: 42,
         watermark: "9",
         upstreams: [{ target: "credible.up", generation: 4 }],
         schema: [{ name: "id", type: "BIGINT" }],
         rowCount: 3,
         buildDurationMs: 10,
      });
      expect(entry).toMatchObject({
         sourceEntityId: ADDRESS,
         physicalTableName: `${ADDRESS}__g1`,
         storageDestinationName: "credible",
         dataAsOf: "2026-12-03T10:00:00.000Z",
         extract: {
            target: "credible.orders",
            address: ADDRESS,
            generation: 2,
            snapshot: 42,
            watermark: "9",
            upstreams: [{ target: "credible.up", generation: 4 }],
         },
      });
      const [full] = checkExtractInstructions(
         [instruction()],
         [planned()],
      ).extracts;
      const fullEntry = extractManifestEntry({
         order: full,
         dataAsOf: "2026-12-03T10:00:00.000Z",
         builtAt: "2026-12-03T10:01:00.000Z",
         snapshot: 41,
         schema: [],
         rowCount: null,
         buildDurationMs: 1,
      });
      expect(fullEntry.extract).toEqual({
         target: "credible.orders",
         address: ADDRESS,
         generation: 1,
      });
   });
});

describe("a refused extract's finding", () => {
   it("is an error ExtractFinding in model names, with no fix edit", () => {
      expect(
         extractFindingOf(
            planned({
               refusal: {
                  code: "extract-origin-unsupported",
                  message: "m",
                  why: "w",
               },
            }),
         ),
      ).toEqual({
         code: "extract-origin-unsupported",
         severity: "error",
         location: { file: "a.malloy", line: 3, query: "orders_extract" },
         message: "m",
         why: "w",
         fix: [],
      });
      expect(extractFindingOf(planned())).toBeUndefined();
   });
});
