// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   buildPerSourceIndexFixture,
   type PerSourceIndexFixture,
} from "../../test_helpers/per_source_index_fixture";
import { embedText } from "../../test_helpers/get_context_llm_harness";
import { toUnit } from "../index/vectors";
import { KINDS_BY_TARGET, search, type Target } from "./find";
import {
   groupBySource,
   JOIN_REACH_DEPTH,
   KEPT_SOURCES,
   keepSources,
   namesPeriod,
} from "./group";
import { fieldOf, joinedKey } from "./fields";
import type { Hits } from "./find";
import { inScope } from "./authorize";
import { sourceContextKey } from "../model/package_entities";
import { DEFAULT_PER_SOURCE_SETTINGS } from "../../service/package/package_retrieval_settings";

const pairs = (...xs: Array<[string, number]>) =>
   xs.map(([source, rank]) => ({ source, rank }));

describe("keepSources (box 4's keep rule)", () => {
   it("keeps each target's top source first, then the rest by the sum of 1 / rank", () => {
      // c is no target's top, but scores 1/2 + 1/2 = 1, above b's 1/3.
      expect(
         keepSources(
            [pairs(["a", 1], ["c", 2], ["b", 3]), pairs(["d", 1], ["c", 2])],
            3,
         ),
      ).toEqual(["a", "d", "c"]);
   });

   it("keeps every target's top source even when others score more", () => {
      // x is on both lists high, but y and z are each a target's top.
      expect(
         keepSources(
            [
               pairs(["y", 1], ["x", 2]),
               pairs(["z", 1], ["x", 2]),
               pairs(["w", 1], ["x", 2]),
            ],
            2,
         ),
      ).toEqual(["y", "z"]);
   });

   it("keeps at most seven by default", () => {
      expect(KEPT_SOURCES).toBe(7);
      const many = Array.from({ length: 12 }, (_, i): [string, number] => [
         `s${i}`,
         i + 1,
      ]);
      const kept = keepSources([pairs(...many)]);
      expect(kept).toEqual(["s0", "s1", "s2", "s3", "s4", "s5", "s6"]);
   });

   it("breaks a score tie by the rank where a source is first seen, before its key", () => {
      // a scores 1/4 + 1/4 and b 1/2, both first seen under target 0; b at
      // rank 2 comes before a at rank 4, though "a" < "b".
      expect(
         keepSources(
            [pairs(["t", 1], ["a", 4], ["b", 2]), pairs(["u", 1], ["a", 4])],
            4,
         ),
      ).toEqual(["t", "u", "b", "a"]);
   });

   it("breaks ties by the first target that names the source, then its rank there, then the key", () => {
      // b and a tie at 1/2; b is seen first (target 0), so it comes first.
      expect(
         keepSources([pairs(["t", 1], ["b", 2]), pairs(["t", 1], ["a", 2])], 3),
      ).toEqual(["t", "b", "a"]);
      // Same target and rank: by key.
      expect(keepSources([pairs(["t", 1], ["z", 3], ["m", 3])], 3)).toEqual([
         "t",
         "m",
         "z",
      ]);
      // Two tops tied on score: the one seen first.
      expect(keepSources([pairs(["q", 1]), pairs(["p", 1])], 2)).toEqual([
         "q",
         "p",
      ]);
   });

   it("keeps nothing for no hits, or a keep of 0", () => {
      expect(keepSources([[], []])).toEqual([]);
      expect(keepSources([pairs(["a", 1])], 0)).toEqual([]);
   });
});

describe("groupBySource over the fixture", () => {
   let f: PerSourceIndexFixture;
   beforeAll(async () => {
      f = await buildPerSourceIndexFixture();
   });
   afterAll(async () => f.close());

   const t = (index: number, type: Target["type"], text: string): Target => ({
      index,
      type,
      text,
      kinds: KINDS_BY_TARGET[type],
   });
   const run = (
      targets: Target[],
      allow: (n: { source: string }) => boolean = () => true,
   ) =>
      groupBySource({
         index: f.index,
         allow,
         hits: search({
            index: f.index,
            queries: targets.map((x) => ({
               target: x,
               vector: toUnit(embedText(x.text)),
            })),
            values: true,
            valueMeaning: false,
            allow,
         }),
      });

   it("puts each hit under the source that holds it, in search order, with its rank in its target's list", () => {
      const grouped = run([t(0, "measure", "number of flights")]);
      expect(grouped.sources.length).toBeGreaterThan(0);
      expect(grouped.sources.length).toBeLessThanOrEqual(KEPT_SOURCES);
      expect(grouped.sources[0].source).toBe("flights@travel.malloy");
      for (const g of grouped.sources) {
         const offers = g.offers.get(0) ?? [];
         for (const o of offers) {
            expect(f.index.catalog.nodes.get(o.hit.key)?.sourceKey).toBe(
               g.source,
            );
         }
         expect(offers.map((o) => o.rank)).toEqual(
            [...offers.map((o) => o.rank)].sort((a, b) => a - b),
         );
      }
      expect(grouped.unresolved).toEqual([]);
   });

   it("keeps only the scoped source: nothing to rank", () => {
      const grouped = run(
         [t(0, "measure", "number of flights"), t(1, "dimension", "city")],
         (n: { source: string }) => n.source === "races",
      );
      expect(grouped.sources.map((g) => g.source)).toEqual([
         "races@reports.malloy",
      ]);
   });

   const offered = (
      grouped: ReturnType<typeof run>,
      source: string,
      target: number,
   ) =>
      (
         grouped.sources.find((g) => g.source === source)?.offers.get(target) ??
         []
      ).map((o) => fieldOf(f.index.catalog, o.hit.key)?.name);

   it("offers a field search found on a joined source to the source that joins it, under its join path", () => {
      expect(JOIN_REACH_DEPTH).toBe(3);
      const grouped = run([
         t(0, "measure", "number of flights"),
         t(1, "dimension", "airport name"),
      ]);
      // flights holds no airport name of its own: it offers airports' through
      // both of its joins to airports, each a field of flights.
      const names = offered(grouped, "flights@travel.malloy", 1);
      expect(names).toContain("arrival.airport_name");
      expect(names).toContain("origin.airport_name");
      const joined = grouped.sources
         .find((g) => g.source === "flights@travel.malloy")!
         .offers.get(1)!
         .find(
            (o) =>
               fieldOf(f.index.catalog, o.hit.key)?.name ===
               "origin.airport_name",
         )!;
      expect(joined.via).toBe("dimension:airports@travel.malloy:airport_name");
      expect(fieldOf(f.index.catalog, joined.hit.key)).toMatchObject({
         sourceKey: "flights@travel.malloy",
         id: "dimension:flights:origin.airport_name",
         joinPath: "origin",
      });
      // The keep rule reads only each source's own hits: the joined offers
      // add no score.
      const plain = run([t(0, "measure", "number of flights")]);
      expect(
         grouped.sources.find((g) => g.source === "flights@travel.malloy")!
            .score,
      ).toBeGreaterThanOrEqual(
         plain.sources.find((g) => g.source === "flights@travel.malloy")!.score,
      );
   });

   it("offers nothing through a join to a source the scope leaves out", () => {
      const grouped = run(
         [
            t(0, "measure", "number of flights"),
            t(1, "dimension", "airport name"),
         ],
         (n: { source: string }) => n.source !== "airports",
      );
      expect(offered(grouped, "flights@travel.malloy", 1)).not.toContain(
         "origin.airport_name",
      );
   });

   it("offers a kept source's own date fields only when a period is named", () => {
      const hits = (targets: Target[]) =>
         search({
            index: f.index,
            queries: targets.map((x) => ({
               target: x,
               vector: toUnit(embedText(x.text)),
            })),
            values: true,
            valueMeaning: false,
            allow: () => true,
         });
      const targets = [t(0, "measure", "number of flights")];
      const none = groupBySource({
         index: f.index,
         allow: () => true,
         hits: hits(targets),
         question: "How many flights?",
      });
      expect(none.sources.every((g) => g.periodDates === undefined)).toBe(true);
      const monthly = groupBySource({
         index: f.index,
         allow: () => true,
         hits: hits(targets),
         question: "How many flights each month in 2024?",
      });
      expect(
         monthly.sources.find((g) => g.source === "flights@travel.malloy")
            ?.periodDates,
      ).toEqual(["dimension:flights@travel.malloy:start_date"]);
      // A target's own text names one as well.
      const byTarget = groupBySource({
         index: f.index,
         allow: () => true,
         hits: hits([t(0, "measure", "flights per month")]),
      });
      expect(byTarget.sources.some((g) => g.periodDates?.length)).toBe(true);
   });

   it("reads a period from a period word or a year, and nothing else", () => {
      for (const yes of [
         "month by month",
         "sales in 2025",
         "Daily orders",
         "YTD revenue",
         "per quarter",
         "in March",
      ]) {
         expect(namesPeriod(yes)).toBe(true);
      }
      for (const no of [
         "total revenue",
         "orders over 100",
         "the last customer",
         "when shipped",
         "",
         "2025abc units",
      ]) {
         expect(namesPeriod(no)).toBe(false);
      }
   });
});

describe("groupBySource, a field through a join that the scope refuses", () => {
   let p: PerSourceIndexFixture;
   beforeAll(async () => {
      p = await buildPerSourceIndexFixture();
   });
   afterAll(async () => p.close());

   it("offers it only when the scope admits it as a field of the joining source", () => {
      const name = "dimension:airports@travel.malloy:airport_name";
      const count = "measure:flights@travel.malloy:flight_count";
      const target = (index: number, type: "dimension" | "measure") => ({
         index,
         type,
         text: "x",
         kinds: [type],
      });
      const hit = (
         index: number,
         type: "dimension" | "measure",
         key: string,
      ): Hits => ({
         target: target(index, type),
         candidates: [{ key, score: 1, ranks: {} }],
         lists: { close: 0, keyword: 0, value: 0, valueMeaning: 0 },
         valuePhrases: [],
         meaningPhrases: [],
      });
      const hits = [hit(0, "measure", count), hit(1, "dimension", name)];
      const offersOf = (
         allow: (n: { name: string; kind: string }) => boolean,
      ) =>
         (
            groupBySource({ index: p.index, hits, allow })
               .sources.find((g) => g.source === "flights@travel.malloy")
               ?.offers.get(1) ?? []
         ).map((o) => o.hit.key);
      expect(offersOf(() => true)).toEqual([
         joinedKey("flights@travel.malloy", ["arrival"], name),
         joinedKey("flights@travel.malloy", ["origin"], name),
      ]);
      // A scope pinned to the field's own name (entity_name) admits the
      // airports field, not flights' arrival.airport_name.
      expect(
         offersOf((n) => n.kind === "measure" || n.name === "airport_name"),
      ).toEqual([]);
   });
});

describe("groupBySource, a field through a join that passes a dropped source", () => {
   // Gates are edge controls (docs/authorize.md): a query entering legs reads
   // through a join to a source dropped for the caller, so search offers it.
   let p: PerSourceIndexFixture;
   beforeAll(async () => {
      p = await buildPerSourceIndexFixture();
   });
   afterAll(async () => p.close());

   const LEGS = "legs@travel.malloy";
   const NAME = "dimension:airports@travel.malloy:airport_name";
   const legField = "dimension:legs@travel.malloy:flight_id";
   const hit = (index: number, key: string): Hits => ({
      target: { index, type: "dimension", text: "x", kinds: ["dimension"] },
      candidates: [{ key, score: 1, ranks: {} }],
      lists: { close: 0, keyword: 0, value: 0, valueMeaning: 0 },
      valuePhrases: [],
      meaningPhrases: [],
   });
   const request = {
      environmentName: "env",
      packageName: "fixture",
      searches: [],
      valueSearches: [],
   } as unknown as Parameters<typeof inScope>[0];
   /** What legs offers for airport_name with `dropped` dropped for the caller. */
   const offeredOnLegs = (dropped: string[]) => {
      const allow = inScope(request, {
         droppedSources: new Set(
            dropped.map((s) => sourceContextKey("travel.malloy", s)),
         ),
      });
      const g = groupBySource({
         index: p.index,
         hits: [hit(0, legField), hit(1, NAME)],
         allow,
      });
      return (
         g.sources.find((s) => s.source === LEGS)?.offers.get(1) ?? []
      ).map((o) => fieldOf(p.index.catalog, o.hit.key)!.name);
   };

   it("offers it through flights when nothing is dropped", () => {
      expect(offeredOnLegs([])).toEqual([
         "flight.arrival.airport_name",
         "flight.origin.airport_name",
      ]);
   });

   it("still offers it when flights, on the path, is locked or denied for the caller", () => {
      expect(offeredOnLegs(["flights"])).toEqual([
         "flight.arrival.airport_name",
         "flight.origin.airport_name",
      ]);
   });

   it("never sees it when the source that holds the field is dropped: search does not find that field", () => {
      // inScope judges a field by its own source, and search (rankTarget)
      // applies it before grouping, so no hit for airport_name reaches
      // groupBySource for legs to offer.
      const allow = inScope(request, {
         droppedSources: new Set([
            sourceContextKey("travel.malloy", "airports"),
         ]),
      });
      expect(allow(p.index.catalog.nodes.get(NAME)!)).toBe(false);
   });

   it("still offers it when a source past the field is dropped", () => {
      // regions sits past airports on flight.arrival.region: not on the path.
      expect(offeredOnLegs(["regions"])).toEqual([
         "flight.arrival.airport_name",
         "flight.origin.airport_name",
      ]);
   });
});

describe("groupBySource, a field through a joined source", () => {
   it("is offered, and still offered when that source is dropped", async () => {
      const f = await buildPerSourceIndexFixture(DEFAULT_PER_SOURCE_SETTINGS, {
         "m.malloy": `
source: c_src is duckdb.sql("select 1 as id, 'x' as colour_name") extend {
  primary_key: id
}

source: d_src is duckdb.sql("select 1 as id, 1 as c_id") extend {
  join_one: cc is c_src on cc.id = c_id
}

source: a_src is duckdb.sql("select 1 as id, 1 as d_id, 5 as amt") extend {
  join_one: dd is d_src on dd.id = d_id
  measure: total_amt is amt.sum()
}
`,
      });
      try {
         const cat = f.index.catalog;
         const colour = "dimension:c_src@m.malloy:colour_name";
         const total = "measure:a_src@m.malloy:total_amt";
         expect(cat.nodes.has(colour) && cat.nodes.has(total)).toBe(true);
         const offered = (dropped: string[]) => {
            const allow = inScope(
               { searches: [], valueSearches: [] } as unknown as Parameters<
                  typeof inScope
               >[0],
               {
                  droppedSources: new Set(
                     dropped.map((s) => sourceContextKey("m.malloy", s)),
                  ),
               },
            );
            const g = groupBySource({
               index: f.index,
               hits: [
                  {
                     ...hit(0, total),
                     target: {
                        ...hit(0, total).target,
                        type: "measure",
                        kinds: ["measure"],
                     },
                  },
                  hit(1, colour),
               ],
               allow,
            });
            return (
               g.sources
                  .find((s) => s.source === "a_src@m.malloy")
                  ?.offers.get(1) ?? []
            ).map((o) => fieldOf(cat, o.hit.key)!.name);
         };
         expect(offered([])).toEqual(["dd.cc.colour_name"]);
         // The same path with d_src dropped (denied, or locked for the
         // caller) still offers it: a query entering a_src reads it.
         expect(offered(["d_src"])).toEqual(["dd.cc.colour_name"]);
      } finally {
         await f.close();
      }
   });

   const hit = (index: number, key: string): Hits => ({
      target: { index, type: "dimension", text: "x", kinds: ["dimension"] },
      candidates: [{ key, score: 1, ranks: {} }],
      lists: { close: 0, keyword: 0, value: 0, valueMeaning: 0 },
      valuePhrases: [],
      meaningPhrases: [],
   });
});

describe("groupBySource, a field through a deny-all source", () => {
   it("is offered, as a query entering a_src reads it: gates are edge controls", async () => {
      const f = await buildPerSourceIndexFixture(DEFAULT_PER_SOURCE_SETTINGS, {
         "m.malloy": `##! experimental { givens }
source: c_src is duckdb.sql("select 1 as id, 'x' as colour_name") extend {
  primary_key: id
}

#(authorize) false
source: d_src is duckdb.sql("select 1 as id, 1 as c_id, 'k' as secret_code") extend {
  join_one: cc is c_src on cc.id = c_id
}

source: a_src is duckdb.sql("select 1 as id, 1 as d_id, 5 as amt") extend {
  join_one: dd is d_src on dd.id = d_id
  measure: total_amt is amt.sum()
}
`,
      });
      try {
         const cat = f.index.catalog;
         const colour = "dimension:c_src@m.malloy:colour_name";
         const total = "measure:a_src@m.malloy:total_amt";
         expect(cat.nodes.has(colour) && cat.nodes.has(total)).toBe(true);
         // d_src's own columns, as a_src reaches them, are searchable, with
         // none of d_src's docs.
         const throughDenyAll = [...cat.nodes.values()].filter(
            (n) => n.source === "a_src" && n.joinPath === "dd",
         );
         expect(throughDenyAll.map((n) => n.name).sort()).toEqual([
            "dd.c_id",
            "dd.id",
            "dd.secret_code",
         ]);
         expect(
            f.pkgIndex.droppedSources.has(
               sourceContextKey("m.malloy", "d_src"),
            ),
         ).toBe(true);
         const allow = inScope(
            { searches: [], valueSearches: [] } as unknown as Parameters<
               typeof inScope
            >[0],
            f.pkgIndex,
         );
         const target = (index: number, type: "measure" | "dimension") => ({
            index,
            type,
            text: "x",
            kinds: [type],
         });
         const g = groupBySource({
            index: f.index,
            hits: [total, colour].map((key, i) => ({
               target: target(i, i === 0 ? "measure" : "dimension"),
               candidates: [{ key, score: 1, ranks: {} }],
               lists: { close: 0, keyword: 0, value: 0, valueMeaning: 0 },
               valuePhrases: [],
               meaningPhrases: [],
            })),
            allow,
         });
         const offered = (
            g.sources
               .find((s) => s.source === "a_src@m.malloy")
               ?.offers.get(1) ?? []
         ).map((o) => fieldOf(cat, o.hit.key)!.name);
         expect(offered).toEqual(["dd.cc.colour_name"]);
      } finally {
         await f.close();
      }
   });
});

describe("groupBySource: targets the kept sources do not hold", () => {
   let g: PerSourceIndexFixture;
   beforeAll(async () => {
      g = await buildPerSourceIndexFixture();
   });
   afterAll(async () => g.close());

   const hit = (index: number, keys: string[]): Hits => ({
      target: {
         index,
         type: "measure",
         text: `t${index}`,
         kinds: KINDS_BY_TARGET.measure,
      },
      candidates: keys.map((key) => ({ key, score: 1, ranks: {} })),
      lists: { close: 0, keyword: 0, value: 0, valueMeaning: 0 },
      valuePhrases: [],
      meaningPhrases: [],
   });
   const FLIGHTS = "measure:flights@travel.malloy:flight_count";
   const RACES = "measure:races@reports.malloy:race_count";
   const SALES = "measure:orders@shop.malloy:sales";

   it("names a target whose hits are all on sources not kept, and every target with a hit on one", () => {
      const out = groupBySource({
         index: g.index,
         hits: [hit(0, [FLIGHTS]), hit(1, [RACES]), hit(2, [SALES, FLIGHTS])],
         allow: () => true,
         keep: 2,
      });
      expect(out.sources.map((s) => s.source)).toEqual([
         "flights@travel.malloy",
         "races@reports.malloy",
      ]);
      // Target 2's top source (orders) is not kept, but flights holds a hit.
      expect(out.unresolved).toEqual([]);
      expect(out.notKept).toBeUndefined();
      expect(out.elsewhere).toEqual([2]);
      const one = groupBySource({
         index: g.index,
         hits: [hit(0, [FLIGHTS]), hit(1, [RACES]), hit(2, [])],
         allow: () => true,
         keep: 1,
      });
      expect(one.unresolved).toEqual([1, 2]);
      // Target 1 has hits, all on a source not kept; target 2 has none.
      expect(one.notKept).toEqual([1]);
      expect(one.elsewhere).toEqual([1]);
   });
});

describe("groupBySource: fields offered through a join", () => {
   let g: PerSourceIndexFixture;
   beforeAll(async () => {
      g = await buildPerSourceIndexFixture();
   });
   afterAll(async () => g.close());

   const ARRIVES = "dimension:flights@travel.malloy:arrives_at";
   const LEGS = "legs@travel.malloy";
   const FLIGHTS = "flights@travel.malloy";
   const hits = (): Hits[] => [
      {
         target: {
            index: 0,
            type: "dimensional_value",
            text: "Denver",
            kinds: KINDS_BY_TARGET.dimensional_value,
         },
         candidates: [
            {
               key: ARRIVES,
               score: 1,
               ranks: { value: 1 },
               values: [
                  {
                     value: "Denver International (DIA)",
                     dimension: ARRIVES,
                     how: "words",
                     score: 0.9,
                  },
               ],
            },
         ],
         lists: { close: 0, keyword: 0, value: 1, valueMeaning: 0 },
         valuePhrases: ["Denver"],
         meaningPhrases: [],
      },
      {
         target: {
            index: 1,
            type: "source",
            text: "legs",
            kinds: KINDS_BY_TARGET.source,
         },
         candidates: [
            {
               key: g.index.catalog.sources.get(LEGS)!.node.key,
               score: 1,
               ranks: {},
            },
         ],
         lists: { close: 0, keyword: 0, value: 0, valueMeaning: 0 },
         valuePhrases: [],
         meaningPhrases: [],
      },
   ];

   it("offers a field through a join only when its own source is kept, with the stored values it matched", () => {
      const both = groupBySource({
         index: g.index,
         hits: hits(),
         allow: () => true,
      });
      expect(both.sources.map((s) => s.source).sort()).toEqual([FLIGHTS, LEGS]);
      const offered = both.sources
         .find((s) => s.source === LEGS)!
         .offers.get(0)!;
      expect(offered).toHaveLength(1);
      expect(offered[0].via).toBe(ARRIVES);
      expect(fieldOf(g.index.catalog, offered[0].hit.key)?.name).toBe(
         "flight.arrives_at",
      );
      expect(offered[0].hit.values?.map((v) => v.value)).toEqual([
         "Denver International (DIA)",
      ]);
      // flights is not kept: legs offers nothing through its join.
      const one = groupBySource({
         index: g.index,
         hits: hits().reverse(),
         allow: () => true,
         keep: 1,
      });
      expect(one.sources.map((s) => s.source)).toEqual([LEGS]);
      expect(one.sources[0].offers.has(0)).toBe(false);
   });

   it("never offers a field through a join under a name the index already holds on the joining source", async () => {
      // `c` extends customers in the join, so the index keeps its joined
      // copies (c.tier, ...) as orders' own fields; `cust` is a plain join,
      // through which box 4 offers customers' fields.
      const MODEL = `
source: customers is duckdb.sql("select 1 as id, 'gold' as tier, 'CO' as state") extend {
  primary_key: id
  dimension: tier_upper is upper(tier)
}
source: orders is duckdb.sql("select 1 as id, 1 as customer_id") extend {
  join_one: c is customers extend { dimension: tier_lower is lower(tier) } on c.id = customer_id
  join_one: cust is customers on cust.id = customer_id
  measure: n is count()
}
`;
      const m = await buildPerSourceIndexFixture(undefined, {
         "m.malloy": MODEL,
      });
      try {
         const nodes = [...m.index.catalog.nodes.values()];
         const customers = m.index.catalog.sources.get("customers@m.malloy")!;
         const fieldHits: Hits = {
            target: {
               index: 0,
               type: "dimension",
               text: "tier",
               kinds: KINDS_BY_TARGET.dimension,
            },
            candidates: customers.fields.map((key, i) => ({
               key,
               score: 1 / (i + 1),
               ranks: {},
            })),
            lists: { close: 0, keyword: 0, value: 0, valueMeaning: 0 },
            valuePhrases: [],
            meaningPhrases: [],
         };
         const ownHits: Hits = {
            ...fieldHits,
            target: { ...fieldHits.target, index: 1 },
            candidates: nodes
               .filter((n) => n.source === "orders" && n.kind !== "source")
               .map((n, i) => ({ key: n.key, score: 1 / (i + 1), ranks: {} })),
         };
         const out = groupBySource({
            index: m.index,
            hits: [fieldHits, ownHits],
            allow: () => true,
         });
         const orders = out.sources.find(
            (s) => s.source === "orders@m.malloy",
         )!;
         const joinedNames = (orders.offers.get(0) ?? [])
            .filter((o) => o.via)
            .map((o) => fieldOf(m.index.catalog, o.hit.key)!.name);
         expect(joinedNames.length).toBeGreaterThan(0);
         const held = new Set(
            nodes
               .filter((n) => n.sourceKey === "orders@m.malloy")
               .map((n) => n.name),
         );
         // The index does hold joined copies under orders (through `c`)...
         expect([...held].some((n) => n.startsWith("c."))).toBe(true);
         // ...and none shares a name with a field offered through a join.
         expect(joinedNames.filter((n) => held.has(n))).toEqual([]);
      } finally {
         await m.close();
      }
   });
});
