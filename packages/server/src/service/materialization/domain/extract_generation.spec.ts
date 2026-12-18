// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's builds as pure rules: which host instructions build one and
 * what makes one a 400 (its generation, table, destination, mode, and the
 * echoed base and upstream entries it starts from), the generation a
 * standalone run picks, its mode, and the manifest entry it reports
 * (docs/extracts.md, "Building a generation", "Incremental extracts",
 * "Manifest entries").
 */

import { describe, expect, it } from "bun:test";
import {
   autoGeneration,
   autoMode,
   chainedDataAsOf,
   extractFindingOf,
   extractManifestEntry,
   tableGeneration,
   type PlannedExtract,
} from "./extract_generation";
import { entryGeneration } from "./generation";
import {
   checkExtractInstructions,
   readEchoedGeneration,
} from "./extract_instructions";
import type { BuildInstruction, ManifestEntry } from "./types";

const ADDRESS = "orders__x0123456789abcdef";
const UP = "up__xfedcba9876543210";

const planned = (over: Partial<PlannedExtract> = {}): PlannedExtract => ({
   sourceEntityId: ADDRESS,
   sourceID: "orders_extract@a.malloy",
   target: "credible.orders",
   connection: "credible",
   table: "orders",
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

const upstream = planned({
   sourceEntityId: UP,
   sourceID: "up_extract@a.malloy",
   target: "credible.up",
   address: UP,
   queryName: "up_extract",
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

/** An entry of generation `generation`, as a build reported it. */
const entryOf = (
   generation: number,
   over: {
      address?: string;
      target?: string;
      table?: string;
      snapshot?: number;
      base?: number;
      destination?: string;
   } = {},
): ManifestEntry => {
   const address = over.address ?? ADDRESS;
   return {
      sourceEntityId: address,
      physicalTableName:
         over.table ??
         `${address}__g${over.base !== undefined ? 1 : generation}`,
      destination: over.destination ?? "credible",
      dataAsOf: "2026-12-03T10:00:00.000Z",
      extract: {
         target: over.target ?? "credible.orders",
         address,
         generation,
         snapshot: over.snapshot ?? 10 * generation,
         ...(over.base !== undefined
            ? { base: { generation: over.base } }
            : {}),
      },
   };
};

/** An incremental instruction writing `generation` onto generation `base`, whose entry is `entry`. */
const incrementalOf = (
   generation: number,
   base: number,
   entry: ManifestEntry,
   over: Partial<BuildInstruction> = {},
): BuildInstruction =>
   instruction({
      physicalTableName: `${ADDRESS}__g1`,
      extract: {
         generation,
         mode: "incremental",
         base: { generation: base, entry },
      },
      ...over,
   });

describe("a host's instructions for an extract", () => {
   const incremental = planned({ incremental: { watermark: "id" } });

   it("splits an extract's from the rest, and leaves the rest as they are", () => {
      const other = {
         sourceEntityId: "other",
         materializedTableId: "m2",
         physicalTableName: "t",
         generation: 1,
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

   it("takes an incremental generation onto its base's table, extending a full base or an incremental one", () => {
      for (const [base, entry] of [
         [1, entryOf(1)],
         [4, entryOf(4, { snapshot: 40, base: 3 })],
      ] as const) {
         const { extracts, problems } = checkExtractInstructions(
            [incrementalOf(5, base, entry)],
            [incremental],
         );
         expect(problems).toEqual([]);
         expect(
            extracts.map((e) => [
               e.generation,
               e.mode,
               e.base,
               e.table,
               e.baseEntry?.snapshot,
            ]),
         ).toEqual([
            [5, "incremental", base, `${ADDRESS}__g1`, base === 1 ? 10 : 40],
         ]);
      }
   });

   it("refuses, with a 400's text, every instruction the contract does not admit", () => {
      const cases: [BuildInstruction, PlannedExtract, RegExp][] = [
         [
            instruction({ extract: undefined }),
            planned(),
            /carry no generation/,
         ],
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
            incrementalOf(2, 1, entryOf(1)),
            planned(),
            /does not declare refresh="incremental"/,
         ],
         [
            instruction({ extract: { generation: 2, mode: "incremental" } }),
            incremental,
            /no base generation/,
         ],
         [
            incrementalOf(2, 2, entryOf(2)),
            incremental,
            /not before generation 2/,
         ],
         [
            incrementalOf(2, 1, entryOf(1), { reseed: true }),
            incremental,
            /a reseed builds a full generation/,
         ],
         [
            incrementalOf(2, 1, entryOf(1), {
               physicalTableName: `${ADDRESS}__g2`,
            }),
            incremental,
            /commits onto its base's table, orders__x0123456789abcdef__g1/,
         ],
         [
            instruction({
               extract: {
                  generation: 2,
                  base: { generation: 1, entry: entryOf(1) },
               },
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

   it("refuses a forged or stale base entry with a 400, never reading where it says the table starts", () => {
      const cases: [ManifestEntry, RegExp][] = [
         // Another generation than the base it names.
         [entryOf(2), /base.entry of generation 2, not base generation 1/],
         // Another version's address, or another target.
         [
            entryOf(1, { address: "orders__x1111111111111111" }),
            /extract.address orders__x1111111111111111 is not this version's plan's/,
         ],
         [
            entryOf(1, { target: "credible.other" }),
            /extract.target credible.other/,
         ],
         // The name rule: a full generation's own table, an incremental
         // one's base table no later than its base.
         [entryOf(1, { table: `${ADDRESS}__g2` }), /is written to/],
         [
            entryOf(1, { snapshot: 7, base: 1 }),
            /base.generation 1 is not a generation before 1/,
         ],
         [
            entryOf(1, { destination: "elsewhere" }),
            /names destination elsewhere/,
         ],
         // No snapshot: every generation names one.
         [
            {
               ...entryOf(1),
               extract: {
                  ...entryOf(1).extract!,
                  snapshot: undefined as never,
               },
            },
            /names no snapshot/,
         ],
         [
            {
               ...entryOf(1),
               extract: {
                  ...entryOf(1).extract!,
                  snapshot: -1,
                  base: { generation: 0 },
               },
            },
            /not a DuckLake snapshot id/,
         ],
         [{ ...entryOf(1), extract: undefined }, /no extract/],
      ];
      for (const [entry, message] of cases) {
         const { extracts, problems } = checkExtractInstructions(
            [incrementalOf(3, 1, entry)],
            [incremental],
         );
         expect([entry, extracts.length]).toEqual([entry, 0]);
         expect(problems.join("\n")).toMatch(message);
      }
   });

   it("reads a chained extract's echoed upstream entries, and refuses one this extract does not read or that does not hold", () => {
      const chained = planned({
         upstreams: ["credible.up"],
         upstreamAddresses: { "credible.up": UP },
      });
      const up = (over: Parameters<typeof entryOf>[1] = {}) =>
         entryOf(4, { address: UP, target: "credible.up", ...over });
      const ok = checkExtractInstructions(
         [instruction({ extract: { generation: 1, upstreams: [up()] } })],
         [chained, upstream],
      );
      expect(ok.problems).toEqual([]);
      expect(ok.extracts[0].upstreamEntries["credible.up"]).toMatchObject({
         generation: 4,
         table: `${UP}__g4`,
      });
      const cases: [ManifestEntry[], RegExp][] = [
         [[entryOf(4)], /credible.orders, which credible.orders does not read/],
         [
            [up({ address: "up__x1111111111111111" })],
            /is not this version's plan's/,
         ],
         [[up({ table: `${UP}__g5` })], /is written to/],
         [[up({ destination: "elsewhere" })], /names destination elsewhere/],
         [[up(), up()], /two upstreams entries for credible.up/],
      ];
      for (const [entries, message] of cases) {
         const { extracts, problems } = checkExtractInstructions(
            [instruction({ extract: { generation: 1, upstreams: entries } })],
            [chained, upstream],
         );
         expect(extracts.length).toBe(0);
         expect(problems.join("\n")).toMatch(message);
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

describe("an echoed entry", () => {
   it("names its generation's table, its snapshot and its base", () => {
      expect(
         readEchoedGeneration(entryOf(6, { snapshot: 60, base: 5 }), {
            target: "CREDIBLE.orders",
            address: ADDRESS,
            destination: "CREDIBLE",
         }),
      ).toEqual({
         target: "CREDIBLE.orders",
         address: ADDRESS,
         generation: 6,
         table: `${ADDRESS}__g1`,
         snapshot: 60,
         base: 5,
         dataAsOf: "2026-12-03T10:00:00.000Z",
      });
   });
});

describe("an echoed entry stamped with freshness", () => {
   it("reads the same generation whatever freshness fields a host still sends on it (divergence 5)", () => {
      const expected = {
         target: "credible.orders",
         address: ADDRESS,
         destination: "credible",
      };
      const plain = readEchoedGeneration(entryOf(4), expected);
      const stamped = readEchoedGeneration(
         {
            ...entryOf(4),
            freshnessWindowSeconds: 3600,
            freshnessFallback: "refuse",
            ...({ freshnessMaxSeconds: 7200 } as object),
         },
         expected,
      );
      expect("problem" in plain).toBe(false);
      expect(stamped).toEqual(plain);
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

   it("extends its newest generation by a delta only for an incremental extract whose table is still held, and says why it does not", () => {
      const inc = planned({ incremental: { watermark: "id" } });
      const prior = {
         target: "credible.orders",
         address: ADDRESS,
         generation: 3,
         table: `${ADDRESS}__g1`,
         snapshot: 30,
         base: 2,
      };
      const held = { reseed: false, tableHeld: () => true };
      expect(autoMode(inc, prior, held)).toEqual({
         mode: "incremental",
         base: 3,
      });
      // Not incremental: no step to count, so no reason.
      expect(autoMode(planned(), prior, held)).toEqual({ mode: "full" });
      expect(autoMode(inc, undefined, held)).toEqual({
         mode: "full",
         reason: "no_boundary",
      });
      // A prior generation the destination's head moved past.
      expect(autoMode(inc, prior, { ...held, notHead: true })).toEqual({
         mode: "full",
         reason: "head_mismatch",
      });
      // One whose table is gone: no head to read, so never head_mismatch.
      expect(
         autoMode(inc, prior, {
            reseed: false,
            tableHeld: () => false,
            notHead: true,
         }),
      ).toEqual({ mode: "full", reason: "base_snapshot_missing" });
      expect(autoMode(inc, prior, { ...held, reseed: true })).toEqual({
         mode: "full",
         reason: "forced",
      });
      expect(
         autoMode(inc, prior, { reseed: false, tableHeld: () => false }),
      ).toEqual({ mode: "full", reason: "base_snapshot_missing" });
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
   it("carries extract and dataAsOf, its snapshot on every generation, a base only on an incremental one", () => {
      const [order] = checkExtractInstructions(
         [incrementalOf(2, 1, entryOf(1))],
         [planned({ incremental: { watermark: "id" } })],
      ).extracts;
      const entry = extractManifestEntry({
         order,
         dataAsOf: "2026-12-03T10:00:00.000Z",
         builtAt: "2026-12-03T10:01:00.000Z",
         snapshot: 42,
         watermark: "9",
         markRule: "newest_value",
         upstreams: [{ kind: "extract", target: "credible.up", generation: 4 }],
         schema: [{ name: "id", type: "BIGINT" }],
         rowCount: 3,
         buildDurationMs: 10,
      });
      expect(entry).toMatchObject({
         sourceEntityId: ADDRESS,
         physicalTableName: `${ADDRESS}__g1`,
         destination: "credible",
         dataAsOf: "2026-12-03T10:00:00.000Z",
         extract: {
            target: "credible.orders",
            address: ADDRESS,
            generation: 2,
            snapshot: 42,
            base: { generation: 1 },
            watermark: "9",
            markRule: "newest_value",
            upstreams: [
               { kind: "extract", target: "credible.up", generation: 4 },
            ],
         },
      });
      // The entry it reports reads back as the entry a host echoes.
      expect(
         readEchoedGeneration(entry, {
            target: "credible.orders",
            address: ADDRESS,
            destination: "credible",
         }),
      ).toMatchObject({ generation: 2, snapshot: 42, base: 1 });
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
         snapshot: 41,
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
         location: { file: "a.malloy", line: 3, queryName: "orders_extract" },
         message: "m",
         why: "w",
         fix: [],
         into: { connection: "credible", table: "orders" },
      });
      expect(extractFindingOf(planned())).toBeUndefined();
   });
});

describe("the top-level generation, and extract.generation its deprecated alias", () => {
   const check = (i: BuildInstruction) =>
      checkExtractInstructions([i], [planned()]);
   const at = {
      target: "credible.orders",
      address: ADDRESS,
      destination: "credible",
   };

   it("takes a generation sent at the top level alone, with or without an extract block", () => {
      for (const i of [
         instruction({ generation: 1, extract: undefined }),
         instruction({ generation: 1, extract: {} as never }),
      ]) {
         const { extracts, problems, generationAliases } = check(i);
         expect(problems).toEqual([]);
         expect(generationAliases).toEqual([]);
         expect(extracts.map((e) => [e.generation, e.mode])).toEqual([
            [1, "full"],
         ]);
         // The order's instruction names it in both places.
         expect(extracts[0].instruction.generation).toBe(1);
         expect(extracts[0].instruction.extract?.generation).toBe(1);
      }
   });

   it("reads extract.generation alone as the alias, and counts it", () => {
      const { extracts, problems, generationAliases } = check(instruction());
      expect(problems).toEqual([]);
      expect(generationAliases).toEqual([ADDRESS]);
      expect(extracts[0].instruction.generation).toBe(1);
   });

   it("takes both when they agree, and refuses them when they differ", () => {
      expect(
         check(instruction({ generation: 1, extract: { generation: 1 } }))
            .problems,
      ).toEqual([]);
      const { problems } = check(
         instruction({ generation: 2, extract: { generation: 1 } }),
      );
      expect(problems.join()).toContain(
         "its generation 2 and its extract.generation 1 differ",
      );
   });

   it("refuses an extract's instruction that names no generation", () => {
      expect(
         check(instruction({ extract: undefined })).problems.join(),
      ).toContain("carry no generation");
   });

   it("passes a stored table's instruction through with its generation, and refuses one with none or one that is not a generation", () => {
      const stored = (generation?: unknown) =>
         ({
            sourceEntityId: "stored",
            materializedTableId: "m2",
            physicalTableName: "t",
            ...(generation !== undefined ? { generation } : {}),
         }) as BuildInstruction;
      for (const g of [1, 3]) {
         const { extracts, others, problems } = checkExtractInstructions(
            [stored(g)],
            [planned()],
         );
         expect(problems).toEqual([]);
         expect(extracts).toEqual([]);
         expect(others).toEqual([stored(g)]);
      }
      for (const g of [0, -1, 1.5, "3", null]) {
         const { problems } = checkExtractInstructions(
            [stored(g)],
            [planned()],
         );
         expect(problems).toEqual([
            `buildInstructions for 'stored' name generation ${String(g)}, which is not an integer of 1 or more`,
         ]);
      }
      expect(
         checkExtractInstructions([stored()], [planned()]).problems,
      ).toEqual([
         "buildInstructions for 'stored' carry no generation: a build instruction names the generation it builds, as generation: <n>",
      ]);
   });

   it("checks an extract's instruction as before, whatever stored instructions beside it carry", () => {
      const alone = check(instruction({ generation: 1 }));
      const beside = checkExtractInstructions(
         [
            instruction({ generation: 1 }),
            {
               sourceEntityId: "stored",
               materializedTableId: "m2",
               physicalTableName: "t",
               generation: 9,
            } as BuildInstruction,
         ],
         [planned()],
      );
      expect(alone.extracts).toHaveLength(1);
      expect(beside.problems).toEqual([]);
      expect(beside.extracts).toEqual(alone.extracts);
   });

   it("writes the entry's generation at the top level and in its deprecated mirror", () => {
      const [order] = check(instruction({ generation: 1 })).extracts;
      const entry = extractManifestEntry({
         order,
         dataAsOf: "2026-12-03T10:00:00.000Z",
         builtAt: "2026-12-03T10:01:00.000Z",
         snapshot: 7,
         schema: [{ name: "id", type: "BIGINT" }],
         rowCount: 1,
         buildDurationMs: 1,
      });
      expect([entry.generation, entry.extract?.generation]).toEqual([1, 1]);
   });

   it("reads an echoed entry's top-level generation first, its alias when it has none, and refuses two that differ", () => {
      const { generation: _g, ...bare } = entryOf(3).extract!;
      const topOnly = { ...entryOf(3), generation: 3, extract: bare };
      expect(readEchoedGeneration(topOnly, at)).toMatchObject({
         generation: 3,
      });
      expect(entryGeneration(topOnly)).toBe(3);
      expect(readEchoedGeneration(entryOf(3), at)).toMatchObject({
         generation: 3,
      });
      expect(entryGeneration(entryOf(3))).toBe(3);
      const differ = { ...entryOf(3), generation: 4 };
      expect(readEchoedGeneration(differ, at)).toEqual({
         problem:
            "its generation 4 and its extract.generation 3 differ: send generation alone (extract.generation is its deprecated alias)",
      });
      expect(entryGeneration(differ)).toBeUndefined();
   });

   it("reads an echoed entry the same when a stored upstream it read names its generation", () => {
      const over = (generation?: number) => {
         const e = entryOf(3);
         return {
            ...e,
            extract: {
               ...e.extract!,
               upstreams: [
                  {
                     kind: "stored" as const,
                     sourceEntityId: "m_address",
                     physicalTableName: "stored_m",
                     builtAt: "2026-12-05T10:05:00.000Z",
                     ...(generation !== undefined ? { generation } : {}),
                  },
               ],
            },
         };
      };
      const plain = readEchoedGeneration(over(), at);
      expect("problem" in plain).toBe(false);
      expect(readEchoedGeneration(over(4), at)).toEqual(plain);
      expect(entryGeneration(over(4))).toBe(3);
   });
});
