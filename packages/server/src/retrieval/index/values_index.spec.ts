// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { beforeAll, describe, expect, it } from "bun:test";
import {
   DuckDBInstanceReplacingError,
   DuckDBInstanceUnrecoverableError,
   QueryTimeoutError,
   ServiceUnavailableError,
   SourceRefusedError,
} from "../../errors";
import type { LoadFinding } from "../../service/inputs/binding_check";
import { createCatalogTables } from "../../storage/duckdb/schema";
import {
   compileFcjFixture,
   openTempDb,
   type FcjFixture,
} from "../../test_helpers/fcj_fixture";
import { readDefinitionOf } from "../model/catalog";
import { compileModelFiles } from "../../test_helpers/get_context_join_fixture";
import embeddings from "../../test_helpers/value_embeddings_fixture.json";
import { normalizeText } from "../search/value_match";
import type { DocParts } from "./doc_parts";
import { toUnit } from "./vectors";
import {
   buildValueIndex,
   callerKeyOf,
   combinationsOf,
   MEANING_SHORT_FLOOR,
   partitionKeyPart,
   ValueIndex,
   type IndexValueFetcher,
   type IndexValueRequest,
} from "./values_index";

const CITY = "dimension:cities@travel.malloy:city";
const ARRIVES = "dimension:flights@travel.malloy:arrives_at";

/** Stands in for the warehouse: the two #(index) dimensions of the fixture. */
const DATA: Record<string, Array<{ value: string; count: number }>> = {
   "cities.city": [
      { value: "Denver", count: 3 },
      { value: "Boulder", count: 1 },
   ],
   "flights.arrives_at": [
      { value: "Denver International (DIA)", count: 10 },
      { value: "Chicago O'Hare (ORD)", count: 5 },
      { value: "N/A", count: 1 },
   ],
};

let fixture: FcjFixture;
const asked: IndexValueRequest[] = [];
const fetcher: IndexValueFetcher = async (req) => {
   asked.push(req);
   const all = DATA[`${req.source}.${req.dimension}`] ?? [];
   return {
      values: all.slice(0, req.limit),
      truncated: all.length > req.limit,
   };
};

beforeAll(async () => {
   fixture = await compileFcjFixture();
});

const noParts = new Map<string, DocParts>();
/** The environment's connections, as the read key sees them. */
let connections: unknown[] = [{ name: "duckdb", type: "duckdb" }];
const read = (f = fetcher) => ({
   environmentStore: {
      getEnvironment: async () => ({ listApiConnections: () => connections }),
   } as never,
   environmentName: "env",
   packageName: "fixture",
   fetcher: f,
});

describe("value index build", () => {
   it("reads #(index) dimensions of ungated sources, most frequent first, through the query path", async () => {
      asked.length = 0;
      const { index, report } = await buildValueIndex({
         catalog: fixture.catalog,
         parts: noParts,
         cap: 50_000,
         read: read(),
      });
      expect(
         asked.map((r) => [r.modelPath, r.source, r.dimension, r.limit]),
      ).toEqual([
         ["travel.malloy", "cities", "city", 50_000],
         ["travel.malloy", "flights", "arrives_at", 50_000],
      ]);
      expect(index.size).toBe(5);
      expect(report).toMatchObject({
         dimensionsRead: 2,
         dimensionsReused: 0,
         valuesFromData: 5,
         valuesFromDocs: 0,
         cut: [],
         skipped: [],
         failed: [],
      });
   });

   it("keeps the most frequent values up to the cap and says which dimension was cut", async () => {
      const { report, index } = await buildValueIndex({
         catalog: fixture.catalog,
         parts: noParts,
         cap: 2,
         read: read(),
      });
      expect(report.cut).toEqual([{ dimension: ARRIVES, kept: 2 }]);
      expect(index.values.map((v) => v.value)).toEqual([
         "Denver",
         "Boulder",
         "Denver International (DIA)",
         "Chicago O'Hare (ORD)",
      ]);
   });

   it("never reads a gated source, and seeds a dimension from its doc's value list", async () => {
      asked.length = 0;
      const cities = fixture.catalog.sources.get("cities@travel.malloy")!;
      cities.gated = true;
      try {
         const parts = new Map<string, DocParts>([
            [
               "dimension:cities@travel.malloy:state",
               {
                  what: "State code.",
                  values: ["CO", "IL"],
                  rules: [],
                  examples: [],
               },
            ],
         ]);
         const { report, index } = await buildValueIndex({
            catalog: fixture.catalog,
            parts,
            cap: 100,
            read: read(),
         });
         expect(asked.map((r) => r.source)).toEqual(["flights"]);
         expect(report.skipped).toEqual([
            {
               dimension: CITY,
               reason:
                  "its source has an access gate; values are read only through a query with the caller's givens",
            },
         ]);
         expect(report.valuesFromDocs).toBe(2);
         expect(
            index.search("CO").map((m) => [m.dimension, m.value, m.how]),
         ).toEqual([["dimension:cities@travel.malloy:state", "CO", "exact"]]);
      } finally {
         cities.gated = false;
      }
   });

   it("stops reading when the build's read budget is spent, and names the rest as failed", async () => {
      asked.length = 0;
      const { report } = await buildValueIndex({
         catalog: fixture.catalog,
         parts: noParts,
         cap: 100,
         read: read(),
         readBudgetMs: 0,
      });
      expect(asked).toEqual([]);
      expect(report.failed).toEqual(
         [CITY, ARRIVES].map((dimension) => ({
            dimension,
            reason: "not read: this build's value reads used their 0 s budget",
         })),
      );
   });

   it("reports a failed read and goes on", async () => {
      const failing: IndexValueFetcher = async (req) => {
         if (req.source === "cities")
            throw new Error("table not found at postgres://u:FAKEPW9@h/db");
         return fetcher(req);
      };
      const { report } = await buildValueIndex({
         catalog: fixture.catalog,
         parts: noParts,
         cap: 100,
         read: read(failing),
      });
      expect(report.dimensionsRead).toBe(1);
      expect(report.skipped).toEqual([
         {
            dimension: CITY,
            reason: "the read failed: table not found at postgres://u:***@h/db",
         },
      ]);
   });

   it("names a read refused at the query cap or timed out as failed, apart from a read that cannot succeed", async () => {
      const refusing: IndexValueFetcher = async (req) => {
         if (req.source === "cities") {
            throw new ServiceUnavailableError("at the query cap");
         }
         throw new QueryTimeoutError("timed out after 60000ms");
      };
      const { report, index } = await buildValueIndex({
         catalog: fixture.catalog,
         parts: noParts,
         cap: 100,
         read: read(refusing),
      });
      expect(report.dimensionsRead).toBe(0);
      expect(report.skipped).toEqual([]);
      expect(report.failed).toEqual([
         { dimension: CITY, reason: "the read failed: at the query cap" },
         {
            dimension: ARRIVES,
            reason: "the read failed: timed out after 60000ms",
         },
      ]);
      expect(index.size).toBe(0);
   });
});

describe("value index build over a refused source", () => {
   const refusedWith = async (code: string) =>
      (
         await buildValueIndex({
            catalog: fixture.catalog,
            parts: noParts,
            cap: 100,
            read: read(async (req) => {
               throw new SourceRefusedError(req.source, {
                  code,
                  message: "",
                  why: "",
               } as LoadFinding);
            }),
         })
      ).report;

   it("reads again a source whose input is not checked yet, and not one its check refused", async () => {
      const held = await refusedWith("load-check-incomplete");
      expect(held.skipped).toEqual([]);
      expect(held.failed.map((f) => f.dimension)).toEqual([CITY, ARRIVES]);
      const refused = await refusedWith("load-type-field-mismatch");
      expect(refused.failed).toEqual([]);
      expect(refused.skipped.map((f) => f.dimension)).toEqual([CITY, ARRIVES]);
   });
});

describe("value index build with a DuckDB instance being replaced", () => {
   it("names a replaced refusal as failed, so it is read again, and an invalidated one as skipped", async () => {
      const refusing: IndexValueFetcher = async () => {
         throw new DuckDBInstanceReplacingError();
      };
      const transient = await buildValueIndex({
         catalog: fixture.catalog,
         parts: noParts,
         cap: 100,
         read: read(refusing),
      });
      expect(transient.report.skipped).toEqual([]);
      expect(transient.report.failed.map((f) => f.dimension)).toEqual([
         CITY,
         ARRIVES,
      ]);

      const invalidated = await buildValueIndex({
         catalog: fixture.catalog,
         parts: noParts,
         cap: 100,
         read: read(async () => {
            throw new DuckDBInstanceUnrecoverableError();
         }),
      });
      expect(invalidated.report.failed).toEqual([]);
      expect(invalidated.report.skipped).toHaveLength(2);
   });
});

describe("value index build with stored reads", () => {
   const ALL = [
      "Boulder",
      "Chicago O'Hare (ORD)",
      "Denver",
      "Denver International (DIA)",
      "N/A",
   ];
   const build = (
      derived: Parameters<typeof buildValueIndex>[0]["derived"],
      f = fetcher,
      extra: Partial<Parameters<typeof buildValueIndex>[0]> = {},
   ) =>
      buildValueIndex({
         catalog: fixture.catalog,
         parts: noParts,
         cap: 100,
         read: read(f),
         derived,
         ...extra,
      });
   const sorted = (index: ValueIndex) =>
      index.values.map((v) => v.value).sort();

   it("reuses a stored read, and reads again only what failed", async () => {
      const { derived, close } = await openTempDb(createCatalogTables);
      try {
         await build(derived, async (req) => {
            if (req.source === "cities")
               throw new ServiceUnavailableError("busy");
            return fetcher(req);
         });
         asked.length = 0;
         const second = await build(derived);
         expect(asked.map((r) => r.source)).toEqual(["cities"]);
         expect(second.report).toMatchObject({
            dimensionsRead: 1,
            dimensionsReused: 1,
            valuesFromData: 5,
         });
         expect(sorted(second.index)).toEqual(ALL);

         asked.length = 0;
         const third = await build(derived);
         expect(asked).toEqual([]);
         expect(third.report).toMatchObject({
            dimensionsRead: 0,
            dimensionsReused: 2,
         });
         expect(sorted(third.index)).toEqual(ALL);
      } finally {
         await close();
      }
   });

   it("reads again when the source's definition, the cap or the age no longer match", async () => {
      const { derived, close } = await openTempDb(createCatalogTables);
      const cities = fixture.catalog.sources.get("cities@travel.malloy")!;
      const definition = cities.readDefinition;
      try {
         await build(derived);
         cities.readDefinition = "edited";
         asked.length = 0;
         await build(derived);
         expect(asked.map((r) => r.source)).toEqual(["cities"]);

         asked.length = 0;
         const cut = await build(derived, fetcher, { cap: 2 });
         expect(asked.map((r) => r.source)).toEqual(["cities", "flights"]);
         expect(cut.report.cut).toEqual([{ dimension: ARRIVES, kept: 2 }]);
         // The cut is stored with the read, so a reuse still reports it.
         asked.length = 0;
         const again = await build(derived, fetcher, { cap: 2 });
         expect(asked).toEqual([]);
         expect(again.report.cut).toEqual([{ dimension: ARRIVES, kept: 2 }]);

         asked.length = 0;
         await build(derived, fetcher, { cap: 2, reuseMaxAgeMs: 0 });
         expect(asked.map((r) => r.source)).toEqual(["cities", "flights"]);

         // A rotated credential keeps the reads; a connection pointed
         // elsewhere reads again.
         const before = connections;
         try {
            connections = [{ name: "duckdb", type: "duckdb", password: "new" }];
            asked.length = 0;
            await build(derived, fetcher, { cap: 2 });
            expect(asked).toEqual([]);
            connections = [{ name: "duckdb", type: "duckdb", role: "other" }];
            await build(derived, fetcher, { cap: 2 });
            expect(asked.map((r) => r.source)).toEqual(["cities", "flights"]);
         } finally {
            connections = before;
         }
      } finally {
         if (definition) cities.readDefinition = definition;
         await close();
      }
   });

   it("reads again only the dimensions whose bound data changed, and keeps a read of one that reads none", async () => {
      const { derived, close } = await openTempDb(createCatalogTables);
      // The extract generation `cities` reads; `flights` reads no bound table.
      let generation = "g1";
      const bound = (f = fetcher) => ({
         ...read(f),
         boundData: (node: { source: string }) =>
            node.source === "cities" ? `orders__x1:${generation}` : "",
      });
      const buildBound = () =>
         buildValueIndex({
            catalog: fixture.catalog,
            parts: noParts,
            cap: 100,
            read: bound(),
            derived,
         });
      try {
         // Stored with no boundData: one that reads none keeps that key.
         await build(derived);
         asked.length = 0;
         await buildBound();
         expect(asked.map((r) => r.source)).toEqual(["cities"]);
         // The same generation bound: every read is reused.
         asked.length = 0;
         const same = await buildBound();
         expect(asked).toEqual([]);
         expect(same.report).toMatchObject({
            dimensionsRead: 0,
            dimensionsReused: 2,
         });
         // A run bound a new generation: only its reader is read again.
         generation = "g2";
         asked.length = 0;
         const next = await buildBound();
         expect(asked.map((r) => r.source)).toEqual(["cities"]);
         expect(next.report).toMatchObject({
            dimensionsRead: 1,
            dimensionsReused: 1,
         });
      } finally {
         await close();
      }
   });

   it("checks the read budget before every read, and stores the reads it made", async () => {
      const { derived, close } = await openTempDb(createCatalogTables);
      const cities = fixture.catalog.sources.get("cities@travel.malloy")!;
      cities.gated = true;
      cities.partitionKey = [
         { column: "tenant", given: "TENANT", type: "string" },
      ];
      let clock = 0;
      const slow: IndexValueFetcher = async (req) => {
         asked.push(req);
         clock += 100;
         return { values: [], truncated: false };
      };
      // The build's clock is this one alone, frozen between reads: real time
      // spent around the reads (the store's own queries) would otherwise
      // count against the budget, and a slow host spends it before the
      // second read.
      const realNow = Date.now;
      const start = realNow();
      Date.now = () => start + clock;
      try {
         asked.length = 0;
         const first = await build(derived, slow, {
            givens: { TENANT: ["a", "b", "c", "d"] },
            readBudgetMs: 150,
         });
         // Two reads fit; the rest of the dimension waits for the retry.
         expect(asked.filter((r) => r.source === "cities").length).toBe(2);
         expect(first.report.failed.map((f) => f.dimension)).toContain(CITY);
         asked.length = 0;
         await build(derived, slow, {
            givens: { TENANT: ["a", "b", "c", "d"] },
         });
         expect(
            asked.filter((r) => r.source === "cities").map((r) => r.givens),
         ).toEqual([{ TENANT: "c" }, { TENANT: "d" }]);
      } finally {
         Date.now = realNow;
         cities.gated = false;
         delete cities.partitionKey;
         await close();
      }
   });

   it("keeps a keyed value's key, and reads only a combination it has not stored", async () => {
      const { derived, close } = await openTempDb(createCatalogTables);
      const cities = fixture.catalog.sources.get("cities@travel.malloy")!;
      cities.gated = true;
      cities.partitionKey = [
         { column: "tenant", given: "TENANT", type: "string" },
      ];
      const keyed: IndexValueFetcher = async (req) => {
         if (req.source !== "cities") return fetcher(req);
         asked.push(req);
         const tenant = String(req.givens?.TENANT);
         return {
            values: [{ value: `${tenant} city`, count: 1, key: tenant }],
            truncated: false,
         };
      };
      try {
         await build(derived, keyed, { givens: { TENANT: ["acme"] } });
         asked.length = 0;
         const { index, report } = await build(derived, keyed, {
            givens: { TENANT: ["acme", "globex"] },
         });
         // flights reads no given, so its one read is reused.
         expect(asked.map((r) => [r.source, r.givens?.TENANT])).toEqual([
            ["cities", "globex"],
         ]);
         expect(report).toMatchObject({
            dimensionsRead: 1,
            dimensionsReused: 1,
         });
         expect(
            index.values
               .filter((v) => v.dimension === CITY)
               .map((v) => `${v.key}:${v.value}`),
         ).toEqual(["acme:acme city", "globex:globex city"]);
      } finally {
         cities.gated = false;
         delete cities.partitionKey;
         await close();
      }
   });
});

describe("a source's read definition", () => {
   const hashOf = async (text: string) => {
      const { pkg } = await compileModelFiles({ "m.malloy": text });
      const model = (
         pkg as { getModel: (p: string) => { getModelDef: () => never } }
      ).getModel("m.malloy");
      return readDefinitionOf(model.getModelDef(), "s");
   };
   const base = (doc: string, where = "", gate = "") => `##! experimental.givens
given: TENANT :: string
${gate}
#(doc) ${doc}
source: s is duckdb.sql("select 'a' as tenant, 'x' as city") extend {
  ${where}
  #(doc) The city. ${doc}
  dimension: town is city
}`;

   it("is the same for two compiles of a source that joins a query", async () => {
      const text = `${base("One row per city.")}
source: t is s extend {
  join_one: q is s -> { group_by: tenant } on tenant = q.tenant
}`;
      const hash = async () => {
         const { pkg } = await compileModelFiles({ "m.malloy": text });
         const model = (
            pkg as { getModel: (p: string) => { getModelDef: () => never } }
         ).getModel("m.malloy");
         return readDefinitionOf(model.getModelDef(), "t");
      };
      const first = await hash();
      expect(first).toBeDefined();
      expect(await hash()).toBe(first);
   });

   it("ignores a table column's inferred type, but not a dimension's expression", async () => {
      const { pkg } = await compileModelFiles({
         "m.malloy": base("One row per city."),
      });
      const def = (
         pkg as {
            getModel: (p: string) => {
               getModelDef: () => Record<string, never>;
            };
         }
      )
         .getModel("m.malloy")
         .getModelDef();
      const plain = await readDefinitionOf(def as never, "s");
      const source = (
         def as unknown as { contents: Record<string, { fields: unknown[] }> }
      ).contents.s;
      const fields = source.fields as Array<Record<string, unknown>>;
      const column = fields.find((f) => f.name === "city")!;
      const town = fields.find((f) => f.name === "town")!;
      const [type, e] = [column.type, town.e];
      try {
         // A Snowflake VARIANT column can come back typed differently.
         column.type = "sql native";
         expect(await readDefinitionOf(def as never, "s")).toBe(plain);
         town.e = { node: "stringLiteral", literal: "y" };
         expect(await readDefinitionOf(def as never, "s")).not.toBe(plain);
      } finally {
         column.type = type;
         town.e = e;
      }
   });

   it("ignores the order a warehouse lists a table's columns in", async () => {
      const { pkg } = await compileModelFiles({
         "m.malloy": base("One row per city."),
      });
      const def = (
         pkg as {
            getModel: (p: string) => {
               getModelDef: () => Record<string, never>;
            };
         }
      )
         .getModel("m.malloy")
         .getModelDef();
      const plain = await readDefinitionOf(def as never, "s");
      const source = (
         def as unknown as { contents: Record<string, { fields: unknown[] }> }
      ).contents.s;
      expect(source.fields.length).toBeGreaterThan(1);
      source.fields.reverse();
      try {
         expect(await readDefinitionOf(def as never, "s")).toBe(plain);
      } finally {
         source.fields.reverse();
      }
   });

   it("ignores docs and moved lines, and changes with the rows or the gate", async () => {
      const plain = await hashOf(base("One row per city."));
      expect(plain).toBeDefined();
      expect(await hashOf(base("Another doc."))).toBe(plain);
      expect(await hashOf(`\n\n${base("One row per city.")}`)).toBe(plain);
      expect(
         await hashOf(base("One row per city.", "where: city != 'y'")),
      ).not.toBe(plain);
      expect(
         await hashOf(
            base("One row per city.", "", "#(access_filter) tenant = $TENANT"),
         ),
      ).not.toBe(plain);
   });

   it("sees a gate in any bracket the annotation reader accepts", async () => {
      for (const [open, close] of [
         ["[", "]"],
         ["{", "}"],
         ["<", ">"],
      ]) {
         const gate = (g: string) =>
            hashOf(
               base(
                  "One row per city.",
                  "",
                  `#${open}access_filter${close} tenant = ${g}`,
               ),
            );
         expect(await gate("$TENANT")).not.toBe(await gate("'acme'"));
      }
   });
});

describe("a partition key part", () => {
   it("reads only a number given as a number", () => {
      expect(partitionKeyPart("001", "string")).toBe("001");
      expect(partitionKeyPart("1", "string")).toBe("1");
      expect(partitionKeyPart("362023.0", "number")).toBe("362023");
      expect(partitionKeyPart(362023, "number")).toBe("362023");
      expect(partitionKeyPart("001", "number")).toBe("1");
      expect(partitionKeyPart(["7"], "number")).toBe("7");
      // Past 2^53 every digit is kept, so two IDs never fold together.
      expect(partitionKeyPart("9007199254740993", "number")).toBe(
         "9007199254740993",
      );
      expect(partitionKeyPart(9007199254740993n, "number")).toBe(
         "9007199254740993",
      );
      expect(partitionKeyPart(null, "number")).toBeUndefined();
   });
});

describe("value index build over a source whose gate splits its rows", () => {
   /** A keyed read: each tenant's cities, under the tenant's key. */
   const keyed: IndexValueFetcher = async (req) => {
      if (req.source !== "cities") return fetcher(req);
      asked.push(req);
      const rows = [
         { value: "Denver", count: 3, key: "acme" },
         { value: "Boulder", count: 1, key: "acme" },
         { value: "Paris", count: 2, key: "globex" },
      ];
      const tenant = req.givens?.TENANT;
      return {
         values: rows.filter((r) => tenant === undefined || r.key === tenant),
         truncated: false,
      };
   };
   const withKey = async <T>(run: () => Promise<T>): Promise<T> => {
      const cities = fixture.catalog.sources.get("cities@travel.malloy")!;
      cities.gated = true;
      cities.partitionKey = [
         { column: "tenant", given: "TENANT", type: "string" },
      ];
      try {
         return await run();
      } finally {
         cities.gated = false;
         delete cities.partitionKey;
      }
   };

   it("skips a keyed source no configured givens name, saying how to list them", async () => {
      asked.length = 0;
      await withKey(async () => {
         const { report } = await buildValueIndex({
            catalog: fixture.catalog,
            parts: noParts,
            cap: 100,
            read: read(keyed),
         });
         expect(asked.map((r) => r.source)).toEqual(["flights"]);
         expect(report.skipped).toEqual([
            {
               dimension: CITY,
               reason:
                  'its source\'s rows are split by TENANT, and reading every value of it scans the whole table. Fix: list the ones to index in publisher.config.json, "retrieval": { "dimensionValues": { "givens": { "fixture": { "TENANT": [...] } } } }',
            },
         ]);
      });
   });

   it("with configured givens, reads once per listed value and keeps each value under its key", async () => {
      asked.length = 0;
      await withKey(async () => {
         const { index, report } = await buildValueIndex({
            catalog: fixture.catalog,
            parts: noParts,
            cap: 100,
            read: read(keyed),
            givens: { TENANT: ["acme", "globex"] },
         });
         expect(
            asked.map((r) => [r.source, r.givens?.TENANT, r.partitionColumns]),
         ).toEqual([
            ["cities", "acme", ["tenant"]],
            ["cities", "globex", ["tenant"]],
            // flights reads no given: read once, with none.
            ["flights", undefined, undefined],
         ]);
         expect(
            index.values
               .filter((v) => v.dimension === CITY)
               .map((v) => `${v.key}:${v.value}`),
         ).toEqual(["acme:Denver", "acme:Boulder", "globex:Paris"]);
         // Read once, so its count is not summed across the combinations.
         expect(
            index.values.find((v) => v.value === "Denver International (DIA)")
               ?.count,
         ).toBe(10);
         expect(report.dimensionsRead).toBe(2);
         const searchAs = (givens?: Record<string, unknown>) => {
            const key = callerKeyOf(fixture.catalog, givens);
            return index
               .search("Paris", (d, k) => k === undefined || key(d) === k)
               .map((m) => m.value);
         };
         expect(searchAs({ TENANT: "globex" })).toEqual(["Paris"]);
         expect(searchAs({ TENANT: "acme" })).toEqual([]);
         expect(searchAs()).toEqual([]);
      });
   });

   it("names the config fix when a read needs a given nobody set", async () => {
      const { report } = await buildValueIndex({
         catalog: fixture.catalog,
         parts: noParts,
         cap: 100,
         read: read(async (req) => {
            if (req.source === "cities")
               throw new Error(
                  "Given 'TENANT' has no value and no default. To fix: ...",
               );
            return fetcher(req);
         }),
      });
      expect(report.skipped).toEqual([
         {
            dimension: CITY,
            reason:
               'the read needs the given TENANT, which has no default. Fix: name its values for this package in publisher.config.json, "retrieval": { "dimensionValues": { "givens": { "fixture": { "TENANT": [...] } } } }',
         },
      ]);
   });

   it("makes one combination per pairing of the listed values, and one read with none when nothing is set", () => {
      expect(combinationsOf(undefined)).toEqual([undefined]);
      expect(combinationsOf({ A: [1, 2], B: ["x"] })).toEqual([
         { A: 1, B: "x" },
         { A: 2, B: "x" },
      ]);
   });
});

describe("value matching", () => {
   let index: ValueIndex;
   beforeAll(async () => {
      ({ index } = await buildValueIndex({
         catalog: fixture.catalog,
         parts: noParts,
         cap: 100,
         read: read(),
      }));
   });

   it("matches exactly in one dimension and by word in another: Denver against DIA", () => {
      expect(
         index
            .search("Denver")
            .map((m) => [m.dimension, m.value, m.score, m.how]),
      ).toEqual([
         [CITY, "Denver", 1, "exact"],
         [ARRIVES, "Denver International (DIA)", 0.85, "words"],
      ]);
   });

   it("tolerates case, punctuation and a typo", () => {
      expect(index.search("denver.")[0]).toMatchObject({
         value: "Denver",
         score: 0.98,
      });
      expect(index.search("Chicgo")[0]).toMatchObject({
         value: "Chicago O'Hare (ORD)",
         how: "words",
      });
   });

   it("weighs a value found in many dimensions down", () => {
      const spread = new ValueIndex([
         {
            value: "N/A",
            normalized: "n a",
            count: 1,
            dimension: "d1",
            origin: "data",
         },
         {
            value: "N/A",
            normalized: "n a",
            count: 1,
            dimension: "d2",
            origin: "data",
         },
         {
            value: "Gold",
            normalized: "gold",
            count: 1,
            dimension: "d3",
            origin: "data",
         },
      ]);
      expect(spread.nominate(["N/A", "Gold"])).toEqual([
         {
            dimension: "d3",
            score: 1,
            matches: [
               {
                  value: "Gold",
                  dimension: "d3",
                  score: 1,
                  how: "exact",
                  phrase: "Gold",
               },
            ],
         },
         {
            dimension: "d1",
            score: 0.5,
            matches: [
               {
                  value: "N/A",
                  dimension: "d1",
                  score: 1,
                  how: "exact",
                  phrase: "N/A",
               },
            ],
         },
         {
            dimension: "d2",
            score: 0.5,
            matches: [
               {
                  value: "N/A",
                  dimension: "d2",
                  score: 1,
                  how: "exact",
                  phrase: "N/A",
               },
            ],
         },
      ]);
   });
});

describe("value matching by meaning", () => {
   // Real text-embedding-3-small vectors at 512 dimensions, recorded once
   // (test_helpers/value_embeddings_fixture.json), so the thresholds are
   // tested against the embedder they were set for.
   const recorded = (
      embeddings as unknown as { vectors: Record<string, number[]> }
   ).vectors;
   const vec = (text: string) => toUnit(recorded[text]);
   const rows: Array<[string, string]> = [
      ["state", "California"],
      ["state", "Colorado"],
      ["state", "Connecticut"],
      ["state", "New York"],
      ["state", "New Jersey"],
      ["city", "New York"],
      ["city", "Newark"],
      ["city", "Denver"],
      ["category", "Athletic Shoes"],
      ["category", "Sandals"],
      ["category", "Boots"],
      ["category", "Accessories"],
      ["code", "CO2"],
      ["code", "COD"],
      ["code", "Co-op"],
      ["org", "Company"],
   ];
   let index: ValueIndex;
   beforeAll(() => {
      index = new ValueIndex(
         rows.map(([dimension, value]) => ({
            value,
            normalized: normalizeText(value),
            count: 1,
            dimension,
            origin: "data",
         })),
      );
      index.setVectors(new Map(index.distinctValues().map((v) => [v, vec(v)])));
   });
   const meaning = (phrase: string) =>
      index
         .searchByMeaning(phrase, vec(phrase))
         .map((m) => [m.dimension, m.value, m.score, m.how]);

   it("embeds each distinct value once", () => {
      expect(index.embedded).toBe(15);
   });

   it("matches an exact value at 1, and nothing more than MEANING_MARGIN below it", () => {
      // Colorado is 0.64 from Denver: a close meaning, but below 1 - 0.15.
      expect(meaning("Denver")).toEqual([["city", "Denver", 1, "meaning"]]);
   });

   it("matches a typo by meaning as well as by spelling", () => {
      expect(meaning("Calfornia")).toEqual([
         ["state", "California", 0.6347, "meaning"],
      ]);
   });

   it("matches a value with other words: NYC to New York, sneakers to Athletic Shoes", () => {
      // Neither shares a word or a three-letter run with the value.
      expect(index.search("NYC")).toEqual([]);
      expect(index.search("sneakers")).toEqual([]);
      expect(meaning("NYC")).toEqual([
         ["city", "New York", 0.8014, "meaning"],
         ["state", "New York", 0.8014, "meaning"],
      ]);
      expect(meaning("sneakers")).toEqual([
         ["category", "Athletic Shoes", 0.5839, "meaning"],
         ["category", "Sandals", 0.501, "meaning"],
      ]);
   });

   it("holds a short code to the higher floor: CO matches none of CO2, COD, Co-op or Colorado", () => {
      // Their cosines (0.61, 0.57, 0.54, 0.45) clear MEANING_FLOOR but not
      // MEANING_SHORT_FLOOR.
      expect(MEANING_SHORT_FLOOR).toBe(0.7);
      expect(meaning("CO")).toEqual([]);
   });

   it("nominates dimensions with the value's spread dividing its cosine, and respects allow", () => {
      expect(
         index.nominateByMeaning([{ phrase: "NYC", vec: vec("NYC") }]),
      ).toEqual([
         {
            dimension: "city",
            score: 0.4007,
            matches: [
               {
                  value: "New York",
                  dimension: "city",
                  score: 0.8014,
                  how: "meaning",
                  phrase: "NYC",
               },
            ],
         },
         {
            dimension: "state",
            score: 0.4007,
            matches: [
               {
                  value: "New York",
                  dimension: "state",
                  score: 0.8014,
                  how: "meaning",
                  phrase: "NYC",
               },
            ],
         },
      ]);
      expect(
         index
            .nominateByMeaning(
               [{ phrase: "NYC", vec: vec("NYC") }],
               (d) => d === "state",
            )
            .map((n) => n.dimension),
      ).toEqual(["state"]);
   });

   it("matches nothing without vectors or with a vector of another length", () => {
      const bare = new ValueIndex([
         {
            value: "New York",
            normalized: "new york",
            count: 1,
            dimension: "state",
            origin: "data",
         },
      ]);
      expect(bare.searchByMeaning("NYC", vec("NYC"))).toEqual([]);
      expect(index.searchByMeaning("NYC", new Float32Array(8))).toEqual([]);
   });
});

describe("value index build over a joined copy", () => {
   // `species` is locked and not exported; `obs` joins it and is served, so
   // the catalog holds `species.species_name` as a joined copy on `obs`.
   const FILES = {
      "m.malloy": `##! experimental { access_modifiers givens }
given: ROLE :: string

#(authorize) 'admin' = $ROLE
source: species is duckdb.sql("select 1 as sid, 'Pine Siskin' as name") extend {
  #(index)
  #" The bird's common name.
  dimension: species_name is name
}

source: obs is duckdb.sql("select 1 as sid") extend {
  join_one: species on sid = species.sid
}

export { obs }
`,
   };
   const COPY = "dimension:obs@m.malloy:species.species_name";

   it("reads it through the source that joins it, under that source's gate only", async () => {
      const joined = await compileFcjFixture(FILES, {});
      expect(joined.catalog.nodes.get(COPY)).toMatchObject({
         indexed: true,
         joinPath: "species",
      });
      const got: IndexValueRequest[] = [];
      const { index, report } = await buildValueIndex({
         catalog: joined.catalog,
         parts: noParts,
         cap: 100,
         read: read(async (req) => {
            got.push(req);
            return {
               values: [{ value: "Pine Siskin", count: 4 }],
               truncated: false,
            };
         }),
      });
      expect(got.map((r) => [r.source, r.dimension, r.givens])).toEqual([
         ["obs", ["species", "species_name"], undefined],
      ]);
      expect(report.skipped).toEqual([]);
      expect(index.search("Pine Siskin").map((m) => m.dimension)).toEqual([
         COPY,
      ]);
   });

   it("reads it the same way when the join is renamed", async () => {
      const renamed = await compileFcjFixture(
         {
            "m.malloy": FILES["m.malloy"].replace(
               "join_one: species on sid = species.sid",
               "join_one: sp is species on sid = sp.sid",
            ),
         },
         {},
      );
      const got: IndexValueRequest[] = [];
      const { index } = await buildValueIndex({
         catalog: renamed.catalog,
         parts: noParts,
         cap: 100,
         read: read(async (req) => {
            got.push(req);
            return {
               values: [{ value: "Pine Siskin", count: 4 }],
               truncated: false,
            };
         }),
      });
      expect(got.map((r) => [r.source, r.dimension])).toEqual([
         ["obs", ["sp", "species_name"]],
      ]);
      expect(index.search("Pine Siskin").map((m) => m.dimension)).toEqual([
         "dimension:obs@m.malloy:sp.species_name",
      ]);
   });

   it("reads a join name that holds a dot as one segment", async () => {
      const dotted = await compileFcjFixture(
         {
            "m.malloy": FILES["m.malloy"].replace(
               "join_one: species on sid = species.sid",
               "join_one: `sp.x` is species on sid = `sp.x`.sid",
            ),
         },
         {},
      );
      const got: IndexValueRequest[] = [];
      await buildValueIndex({
         catalog: dotted.catalog,
         parts: noParts,
         cap: 100,
         read: read(async (req) => {
            got.push(req);
            return { values: [], truncated: false };
         }),
      });
      expect(got.map((r) => r.dimension)).toEqual([["sp.x", "species_name"]]);
   });

   /** Build the index over `files` and say what it read and skipped. */
   const buildOver = async (files: Record<string, string>) => {
      const fixture = await compileFcjFixture(files, {});
      const got: IndexValueRequest[] = [];
      const { index, report } = await buildValueIndex({
         catalog: fixture.catalog,
         parts: noParts,
         cap: 100,
         read: read(async (req) => {
            got.push(req);
            return {
               values: [{ value: "Pine Siskin", count: 4 }],
               truncated: false,
            };
         }),
      });
      return { catalog: fixture.catalog, got, index, report };
   };
   const DENY_ALL_SKIP = [
      {
         dimension: COPY,
         reason:
            "a field reached through a join to a source whose gate denies every caller; its values are not read",
      },
   ];
   const denyAll = FILES["m.malloy"].replace(
      "#(authorize) 'admin' = $ROLE",
      "#(authorize) false",
   );

   it("skips a copy whose join path passes a deny-all source the file does not export", async () => {
      const { catalog, got, index, report } = await buildOver({
         "m.malloy": denyAll,
      });
      expect(catalog.nodes.get(COPY)).toMatchObject({
         indexed: true,
         passesDenyAll: true,
         doc: "",
         displayDoc: "",
      });
      expect(
         catalog.nodes
            .get(COPY)
            ?.entities.map((e) => [e.doc, e.embedDoc, e.docSource]),
      ).toEqual([["", "", undefined]]);
      expect(got).toEqual([]);
      expect(report.skipped).toEqual(DENY_ALL_SKIP);
      expect(index.search("Pine Siskin")).toEqual([]);
   });

   it("skips a copy whose join path passes a deny-all source the file exports", async () => {
      // The deny-all gate drops `species` from the catalog, so `obs` holds
      // the copy.
      const { catalog, got, index, report } = await buildOver({
         "m.malloy": denyAll.replace(
            "export { obs }",
            "export { obs, species }",
         ),
      });
      expect(catalog.nodes.get(COPY)).toMatchObject({
         indexed: true,
         passesDenyAll: true,
      });
      expect(got).toEqual([]);
      expect(report.skipped).toEqual(DENY_ALL_SKIP);
      expect(index.search("Pine Siskin")).toEqual([]);
   });

   // `obs` joins an extension of the deny-all `species`. An extension's own
   // gate replaces its base's (docs/authorize.md); one with no gate of its
   // own inherits the deny-all.
   const joinExtension = (gate: string) =>
      denyAll
         .replace(
            "source: obs is",
            `${gate}source: species_ext is species extend {}

source: obs is`,
         )
         .replace(
            "join_one: species on sid = species.sid",
            "join_one: species is species_ext on sid = species.sid",
         );

   it("reads a copy through an extension of a deny-all source that declares its own gate", async () => {
      const { catalog, got, index, report } = await buildOver({
         "m.malloy": joinExtension("#(authorize) 'admin' = $ROLE\n"),
      });
      expect(catalog.nodes.get(COPY)?.passesDenyAll).toBeUndefined();
      expect(got.map((r) => [r.source, r.dimension])).toEqual([
         ["obs", ["species", "species_name"]],
      ]);
      expect(report.skipped).toEqual([]);
      expect(index.search("Pine Siskin").map((m) => m.dimension)).toEqual([
         COPY,
      ]);
   });

   it("skips a copy through an extension of a deny-all source that declares no gate", async () => {
      const { got, report } = await buildOver({
         "m.malloy": joinExtension(""),
      });
      expect(got).toEqual([]);
      expect(report.skipped).toEqual(DENY_ALL_SKIP);
   });

   it("keeps the joining source's own gate rule", async () => {
      const joined = await compileFcjFixture(FILES, {});
      joined.catalog.sources.get("obs@m.malloy")!.gated = true;
      const { report } = await buildValueIndex({
         catalog: joined.catalog,
         parts: noParts,
         cap: 100,
         read: read(),
      });
      expect(report.skipped).toEqual([
         {
            dimension: COPY,
            reason:
               "its source has an access gate; values are read only through a query with the caller's givens",
         },
      ]);
   });
});
