// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   buildFcjIndexFixture,
   type FcjIndexFixture,
} from "../../test_helpers/fcj_index_fixture";
import { embedText } from "../../test_helpers/get_context_llm_harness";
import type { ResolvedRequest } from "../model/types";
import type { CatalogNode } from "../model/catalog";
import { gatedValueWarning } from "./authorize";
import { KINDS_BY_TARGET, search, type Target } from "./find";
import { groupBySource } from "./group";
import type { JudgePick } from "./judge";
import { unjudged, type RankedSource } from "./rerank";
import {
   FIELDS_PER_PICK_AFTER_FIRST,
   FIELDS_PER_TARGET,
   format,
   joinedDescription,
   droppedPicks,
   limitPicks,
   PERIOD_FIELD_REASON,
   type FormatArgs,
} from "./format";
import { joinedKey } from "./fields";
import { PERIOD_TARGET } from "./group";
import { ValueIndex } from "../index/values_index";
import { toUnit } from "../index/vectors";
import { RetrievalRegistry } from "../registry";
import { valueFetcherFor } from "./values";

let f: FcjIndexFixture;
beforeAll(async () => {
   f = await buildFcjIndexFixture();
});
afterAll(async () => f.close());

const t = (index: number, type: Target["type"], text: string): Target => ({
   index,
   type,
   text,
   kinds: KINDS_BY_TARGET[type],
});

const request: ResolvedRequest = {
   pureSourceListing: false,
   environmentName: "env",
   packageName: "fixture",
   kinds: new Set(),
   searches: [],
   valueSearches: [],
   listingOnly: false,
   includeCode: false,
   unsupported: [],
   limit: 20,
   offset: 0,
   entityOffset: 0,
};

/**
 * Boxes 3 to 6 over the fixture. `pickFor` stands in for each kept source's
 * pick call (by source key); without it, every source answers unjudged.
 */
async function answer(
   targets: Target[],
   pickFor?: (source: string) => JudgePick[],
   allow: (n: CatalogNode) => boolean = () => true,
   extra: Partial<FormatArgs> = {},
) {
   const req = (extra.request as ResolvedRequest | undefined) ?? request;
   const hits = search({
      index: f.index,
      queries: targets.map((x) => ({
         target: x,
         vector: toUnit(embedText(x.text)),
      })),
      values: true,
      valueMeaning: false,
      allow,
      pinned: req.entityName !== undefined,
   });
   const grouped = groupBySource({ index: f.index, hits, allow: () => true });
   const ranked: RankedSource[] = pickFor
      ? grouped.sources.map((g) => ({
           source: g.source,
           picks: pickFor(g.source),
        }))
      : unjudged(grouped, targets);
   return format({
      index: f.index,
      request,
      pkgIndex: f.pkgIndex,
      targets,
      grouped,
      ranked,
      environmentStore: {} as never,
      valueFetcher: valueFetcherFor(new RetrievalRegistry()),
      ...extra,
   });
}

type Card = {
   source_info: {
      resource_id: { source: string; model_path: string };
      docs?: string;
   };
   entities?: Array<{
      entity_id: string;
      name?: string;
      join_path?: string;
      description?: string;
      description_inherited_from?: string;
      values?: unknown[];
      matched_targets?: Array<{ search_text: string; match_reason?: string }>;
      also_likely?: boolean;
      also_likely_reason?: string;
   }>;
};
const ids = (sources: unknown[]) =>
   (sources as Card[]).flatMap((s) =>
      (s.entities ?? []).map((e) => e.entity_id),
   );

describe("format (box 6)", () => {
   it("counts in a warning each picked field the limits leave out, naming its source and target, not the field", async () => {
      const targets = [t(0, "dimension", "name")];
      // Every source's call picks every dimension of its own.
      const own = (source: string) =>
         [...f.index.catalog.nodes.values()]
            .filter(
               (n) =>
                  n.sourceKey === source &&
                  n.kind === "dimension" &&
                  !n.joinPath,
            )
            .map((n) => n.key);
      const out = await answer(targets, (source) => [
         { target: 0, keys: own(source) },
      ]);
      const cut = out.warnings.filter((w) => w.includes(" left out "));
      expect(cut.length).toBeGreaterThan(0);
      for (const w of cut) {
         expect(w).toMatch(
            /^\d+ more fields? of (\w+) matched the dimension target "name" and (was|were) left out to keep the response short\. To see (it|them), call get_context again with `scopes` set to \1 and that target, or list \1's dimensions with `scopes` set to it and a dimension target with no `search_text`\.$/,
         );
      }
   });

   it("carries each served field's definition with include_code on a ranked answer, and none without it", async () => {
      const targets = [t(0, "measure", "number of flights")];
      const pick = (source: string) =>
         source === "flights@travel.malloy"
            ? [
                 {
                    target: 0,
                    keys: ["measure:flights@travel.malloy:flight_count"],
                 },
              ]
            : [];
      const field = async (includeCode: boolean) => {
         const out = await answer(targets, pick, undefined, {
            request: { ...request, includeCode },
         });
         return (out.sources as Card[])[0].entities![0] as {
            entity_id: string;
            code?: string;
         };
      };
      const withCode = await field(true);
      expect(withCode.entity_id).toBe("measure:flights:flight_count");
      expect(withCode.code).toContain("count()");
      expect((await field(false)).code).toBeUndefined();
   });

   it("gives one card per source in box 5's order, each field naming its targets, and one clusters entry per card", async () => {
      const FLIGHTS = "measure:flights@travel.malloy:flight_count";
      const RACES = "measure:races@reports.malloy:race_count";
      const out = await format({
         index: f.index,
         request,
         pkgIndex: f.pkgIndex,
         targets: [
            t(0, "measure", "number of flights"),
            t(1, "measure", "number of races"),
         ],
         grouped: { sources: [], unresolved: [] },
         ranked: [
            {
               source: "races@reports.malloy",
               picks: [{ target: 1, keys: [RACES] }],
            },
            {
               source: "flights@travel.malloy",
               picks: [{ target: 0, keys: [FLIGHTS] }],
            },
         ],
         environmentStore: {} as never,
         valueFetcher: valueFetcherFor(new RetrievalRegistry()),
      });
      expect(
         (out.sources as Card[]).map((c) => c.source_info.resource_id.source),
      ).toEqual(["races", "flights"]);
      expect(
         (out.sources as Card[])[0].entities![0].matched_targets as unknown[],
      ).toEqual([{ search_text: "number of races" }]);
      expect(out.clusters).toEqual([
         {
            query_from: { source: "races", model_path: "reports.malloy" },
            sources: [{ source: "races", joins: [] }],
            covers: [1],
            picks: { 1: ["measure:races:race_count"] },
         },
         {
            query_from: { source: "flights", model_path: "travel.malloy" },
            sources: [{ source: "flights", joins: [] }],
            covers: [0],
            picks: { 0: ["measure:flights:flight_count"] },
         },
      ]);
      expect(out.coverage).toEqual([
         {
            target_index: 0,
            search_text: "number of flights",
            clusters: [false, true],
         },
         {
            target_index: 1,
            search_text: "number of races",
            clusters: [true, false],
         },
      ]);
      expect(out.unresolved_targets).toEqual([]);
   });

   it("names a target no card answers as unresolved", async () => {
      const out = await answer(
         [t(0, "measure", "number of flights")],
         () => [],
      );
      expect(out.sources).toEqual([]);
      expect(out.unresolved_targets).toEqual([
         {
            target_index: 0,
            target_type: "measure",
            search_text: "number of flights",
         },
      ]);
   });

   it("nests matched values under their dimension", async () => {
      const out = await answer([
         t(0, "measure", "how many flights"),
         t(1, "dimensional_value", "Denver"),
      ]);
      const arrives = (out.sources as Card[])[0].entities!.find(
         (e) => e.entity_id === "dimension:flights:arrives_at",
      )!;
      expect(arrives.values).toEqual([
         { value: "Denver International (DIA)", search_text: "Denver" },
      ]);
   });

   it("keeps only the stored values the judge named for a value target", async () => {
      const targets = [
         t(0, "measure", "how many flights"),
         t(1, "dimensional_value", "Denver"),
      ];
      const ARRIVES = "dimension:flights@travel.malloy:arrives_at";
      const valuesOf = async (named: string[] | undefined) => {
         const out = await answer(targets, (source) =>
            source === "flights@travel.malloy"
               ? [
                    {
                       target: 1,
                       keys: [ARRIVES],
                       ...(named ? { values: { [ARRIVES]: named } } : {}),
                    },
                 ]
               : [],
         );
         return (out.sources as Card[])[0].entities!.find(
            (e) => e.entity_id === "dimension:flights:arrives_at",
         )!.values;
      };
      expect(await valuesOf(["Denver International (DIA)"])).toHaveLength(1);
      expect(await valuesOf(undefined)).toHaveLength(1);
      // Shown and passed over: the field stays, the value does not.
      expect(await valuesOf([])).toBeUndefined();
   });

   it("keeps every target's values when several targets pick one field, in either order", async () => {
      const ARRIVES = "dimension:flights@travel.malloy:arrives_at";
      const valuesFor = async (targets: Target[]) => {
         const out = await answer(targets, (source) =>
            source === "flights@travel.malloy"
               ? targets
                    .filter((x) => x.type !== "measure")
                    .map((x) => ({ target: x.index, keys: [ARRIVES] }))
               : [],
         );
         const arrives = (out.sources as Card[])
            .flatMap((c) => c.entities ?? [])
            .find((e) => e.entity_id === "dimension:flights:arrives_at")!;
         return (
            (arrives.values ?? []) as Array<{
               value: string;
               search_text: string;
            }>
         )
            .map((v) => `${v.search_text} -> ${v.value}`)
            .sort();
      };
      const both = [
         "Chicago -> Chicago O'Hare (ORD)",
         "Denver -> Denver International (DIA)",
      ];
      const measure = t(0, "measure", "how many flights");
      // A dimension target first, then a value target for the same field.
      expect(
         await valuesFor([
            measure,
            t(1, "dimension", "arrival airport"),
            t(2, "dimensional_value", "Denver"),
            t(3, "dimensional_value", "Chicago"),
         ]),
      ).toEqual(both);
      // The value targets first.
      expect(
         await valuesFor([
            measure,
            t(1, "dimensional_value", "Chicago"),
            t(2, "dimensional_value", "Denver"),
            t(3, "dimension", "arrival airport"),
         ]),
      ).toEqual(both);
   });

   it("says a field picked for a value has no values indexed, without saying why it was picked", async () => {
      const out = await answer([t(0, "dimensional_value", "DIA")], (source) =>
         source === "flights@travel.malloy"
            ? [
                 {
                    target: 0,
                    keys: ["dimension:flights@travel.malloy:origin_code"],
                 },
              ]
            : [],
      );
      expect(ids(out.sources)).toContain("dimension:flights:origin_code");
      // It says nothing of why the field was picked: nothing checked that.
      expect(out.warnings).toContain(
         'flights.origin_code was picked for "DIA", but its values are not indexed (it is not tagged #(index)), so it is not confirmed to hold that value. Check its values with execute_query.',
      );
   });

   it("asks the query path, with the caller's givens, for a value on a gated source", async () => {
      const cities = f.index.catalog.sources.get("cities@travel.malloy")!;
      const values = f.index.values;
      cities.gated = true;
      // A gated source's values are never in the shared index.
      f.index.values = new ValueIndex(
         values.values.filter((v) => !v.dimension.includes("cities@")),
      );
      const asked: unknown[] = [];
      try {
         const out = await answer(
            [t(0, "dimensional_value", "denver")],
            () => [
               { target: 0, keys: ["dimension:cities@travel.malloy:city"] },
            ],
            (n) =>
               n.source === "cities" &&
               (n.kind === "source" || n.name === "city"),
            {
               request: {
                  ...request,
                  sourceName: "cities",
                  entityName: "city",
                  givens: { TENANT: "a" },
               },
               identity: { caller: "alice", traceId: "trace-1" },
               valueFetcher: async (req) => {
                  asked.push([
                     req.source,
                     req.dimension,
                     req.givens,
                     req.identity,
                  ]);
                  return { values: ["Denver", "Boulder"], truncated: false };
               },
            },
         );
         expect(asked).toEqual([
            [
               "cities",
               "city",
               { TENANT: "a" },
               { caller: "alice", traceId: "trace-1" },
            ],
         ]);
         const city = (out.sources as Card[])[0].entities![0];
         expect(city.values).toEqual([
            { value: "Denver", search_text: "denver" },
         ]);
      } finally {
         cities.gated = false;
         f.index.values = values;
      }
   });

   it("reads a joined field of a gated source through the card's source and join path, under the card's gate", async () => {
      const airports = f.index.catalog.sources.get("airports@travel.malloy")!;
      const values = f.index.values;
      airports.gated = true;
      f.index.values = new ValueIndex(
         values.values.filter((v) => !v.dimension.includes("airports@")),
      );
      const NAME = "dimension:airports@travel.malloy:airport_name";
      const asked: unknown[] = [];
      try {
         const out = await format({
            index: f.index,
            request,
            pkgIndex: f.pkgIndex,
            targets: [t(0, "dimensional_value", "denver")],
            grouped: { sources: [], unresolved: [] },
            ranked: [
               {
                  source: "flights@travel.malloy",
                  picks: [
                     {
                        target: 0,
                        keys: [
                           joinedKey("flights@travel.malloy", ["origin"], NAME),
                        ],
                     },
                  ],
               },
            ],
            environmentStore: {} as never,
            valueFetcher: async (req) => {
               asked.push([req.source, req.modelPath, req.dimension]);
               return { values: ["Denver International"], truncated: false };
            },
         });
         // The query execute_query would run on this card: flights, then
         // the join, not the airports source and its gate.
         expect(asked).toEqual([
            ["flights", "travel.malloy", ["origin", "airport_name"]],
         ]);
         const field = (out.sources as Card[])[0].entities![0];
         expect(field.values).toEqual([
            { value: "Denver International", search_text: "denver" },
         ]);
         expect(out.warnings).toEqual([]);
      } finally {
         airports.gated = false;
         f.index.values = values;
      }
   });

   it("says which gated sources a value search with no pinned dimension skipped", () => {
      const cities = f.index.catalog.sources.get("cities@travel.malloy")!;
      cities.gated = true;
      try {
         const targets = [t(0, "dimensional_value", "Denver")];
         expect(gatedValueWarning(f.index, request, targets, () => true)).toBe(
            "The values of 1 source(s) with an access gate were not searched (cities). To search one, scope the target to its dimension (scopes[].source and entity_name) and send the givens its gate needs.",
         );
         expect(
            gatedValueWarning(
               f.index,
               { ...request, sourceName: "cities", entityName: "city" },
               targets,
               () => true,
            ),
         ).toBeUndefined();
         expect(
            gatedValueWarning(
               f.index,
               request,
               [t(0, "dimension", "city")],
               () => true,
            ),
         ).toBeUndefined();
      } finally {
         cities.gated = false;
      }
   });
});

describe("limitPicks", () => {
   /** `a|f1` is a field of a; `a|j1` a field a reaches through a join. */
   const owner = (k: string) => ({
      sourceKey: k.split("|")[0],
      joined: k.split("|")[1].startsWith("j"),
   });
   const keys = (source: string, n: number) =>
      Array.from({ length: n }, (_, i) => `${source}|f${i + 1}`);
   const joined = (source: string, n: number) =>
      Array.from({ length: n }, (_, i) => `${source}|j${i + 1}`);
   it("keeps every pick of the main card, two per pick on the others, eight per target", () => {
      expect(FIELDS_PER_PICK_AFTER_FIRST).toBe(2);
      expect(FIELDS_PER_TARGET).toBe(8);
      const out = limitPicks(
         [
            {
               source: "a",
               picks: [{ target: 0, keys: keys("a", 5) }],
            },
            {
               source: "b",
               picks: [{ target: 0, keys: keys("b", 4) }],
            },
            {
               source: "c",
               picks: [{ target: 0, keys: keys("c", 3) }],
            },
         ],
         owner,
      );
      expect(out.map((r) => r.picks.map((p) => p.keys))).toEqual([
         [keys("a", 5)],
         [keys("b", 2)],
         // Target 0 already holds 7: one more fills it to 8.
         [keys("c", 1)],
      ]);
   });

   it("makes the card with fields for the most targets the main card, not the first served one", () => {
      // The question needs density, birds counted and season. The ordering
      // call put sites first, but only observations holds a field for all
      // three targets: it keeps every season field it picked.
      const ranked = [
         {
            source: "sites",
            picks: [
               { target: 0, keys: ["sites|f1"] },
               { target: 2, keys: ["sites|f2", "sites|f3"] },
            ],
         },
         {
            source: "observations",
            picks: [
               { target: 0, keys: ["observations|j1"] },
               { target: 1, keys: ["observations|f1"] },
               {
                  target: 2,
                  keys: [
                     "observations|f2",
                     "observations|f3",
                     "observations|j2",
                  ],
               },
            ],
         },
      ];
      const out = limitPicks(ranked, owner);
      expect(out.map((r) => r.source)).toEqual(["sites", "observations"]);
      expect(out[1].picks.map((p) => p.keys)).toEqual(
         ranked[1].picks.map((p) => p.keys),
      );
      expect(droppedPicks(ranked, out, owner)).toEqual([]);
   });

   it("breaks a tie on targets by the most fields picked, whatever the served order, and fills the limit from the main card first", () => {
      // Two runs of one request: the ordering call put checklists first in
      // one and observations first in the other. Both cover all three
      // targets; observations, with the most picks, is the main card both
      // times and keeps the season field its call picked third.
      const checklists = {
         source: "checklists",
         picks: [
            { target: 0, keys: ["checklists|f1"] },
            { target: 1, keys: ["checklists|j1"] },
            { target: 2, keys: ["checklists|j2", "checklists|j3"] },
         ],
      };
      const season = [
         "observations|j1",
         "observations|j2",
         "observations|f1",
         ...joined("observations", 9).slice(2),
      ];
      const observations = {
         source: "observations",
         picks: [
            { target: 0, keys: ["observations|f2"] },
            { target: 1, keys: ["observations|j9"] },
            { target: 2, keys: season },
         ],
      };
      for (const ranked of [
         [checklists, observations],
         [observations, checklists],
      ]) {
         const out = limitPicks(ranked, owner);
         const obs = out.find((r) => r.source === "observations")!;
         const chk = out.find((r) => r.source === "checklists")!;
         expect(out.map((r) => r.source)).toEqual(ranked.map((r) => r.source));
         // Ten picks for target 2: the main card fills the limit of eight
         // first, and nothing is left for checklists.
         expect(obs.picks[2].keys).toEqual(season.slice(0, FIELDS_PER_TARGET));
         expect(obs.picks[2].keys).toContain("observations|f1");
         expect(chk.picks[2].keys).toEqual([]);
         expect(chk.picks[0].keys).toEqual(["checklists|f1"]);
      }
   });

   it("does not count a field the card serves, for a target listed twice or under another target", () => {
      // A reply that lists target 0 twice: both picks are served.
      const twice = [
         {
            source: "a",
            picks: [
               { target: 0, keys: ["a|f1"] },
               { target: 0, keys: ["a|f2"] },
            ],
         },
      ];
      expect(droppedPicks(twice, limitPicks(twice, owner), owner)).toEqual([]);
      // a is the main card (six picks to b's four). b keeps two per pick:
      // b.f1, third for target 0, is cut there but served for target 1, so
      // it is on the card and not left out.
      const ranked = [
         {
            source: "a",
            picks: [
               { target: 0, keys: keys("a", 3) },
               { target: 1, keys: keys("a", 3) },
            ],
         },
         {
            source: "b",
            picks: [
               { target: 0, keys: ["b|f2", "b|f3", "b|f1"] },
               { target: 1, keys: ["b|f1"] },
            ],
         },
      ];
      const out = limitPicks(ranked, owner);
      expect(out[1].picks.map((p) => p.keys)).toEqual([
         ["b|f2", "b|f3"],
         ["b|f1"],
      ]);
      expect(droppedPicks(ranked, out, owner)).toEqual([]);
   });

   it("counts a date field kept only for the period as left out when its card is not served", () => {
      // b's date field d is picked for target 0 and for the period. a, the
      // main card, uses target 0's limit of eight, so b keeps only its
      // period pick, and a card with no field for a target is not served.
      const ranked = [
         { source: "a", picks: [{ target: 0, keys: keys("a", 8) }] },
         {
            source: "b",
            picks: [
               { target: 0, keys: ["b|f1"] },
               { target: PERIOD_TARGET, keys: ["b|f1"] },
            ],
         },
      ];
      const out = limitPicks(ranked, owner);
      const keptFor = (target: number) =>
         out[1].picks.find((p) => p.target === target)?.keys;
      expect(keptFor(0)).toEqual([]);
      expect(keptFor(PERIOD_TARGET)).toEqual(["b|f1"]);
      expect(droppedPicks(ranked, out, owner)).toEqual([
         { source: "b", target: 0, keys: ["b|f1"] },
      ]);
      // A source target found b, so its card is served with the date field.
      expect(droppedPicks(ranked, out, owner, new Set(["b"]))).toEqual([]);
   });

   it("lists each picked field the cut left out, by source and target", () => {
      const ranked = [
         { source: "a", picks: [{ target: 0, keys: keys("a", 3) }] },
         {
            source: "b",
            picks: [
               { target: 0, keys: [...keys("b", 3), "a|f9"] },
               { target: PERIOD_TARGET, keys: keys("b", 2) },
            ],
         },
      ];
      const out = limitPicks(ranked, owner);
      // a and b tie on one target and three fields each: a, served first,
      // is the main card.
      // b's third pick is cut; a's field on b's list and b's second date
      // field are not listed.
      expect(droppedPicks(ranked, out, owner)).toEqual([
         { source: "b", target: 0, keys: ["b|f3"] },
      ]);
   });

   it("does not count a source whose only picks are a period's date field, or fields of other sources, as the first card", () => {
      const out = limitPicks(
         [
            {
               source: "a",
               picks: [{ target: PERIOD_TARGET, keys: keys("a", 2) }],
            },
            {
               source: "x",
               picks: [{ target: 0, keys: ["b|f1", "b|f2"] }],
            },
            {
               source: "b",
               picks: [{ target: 0, keys: keys("b", 4) }],
            },
         ],
         owner,
      );
      // At most one date field per source.
      expect(out[0].picks[0].keys).toEqual(keys("a", 1));
      expect(out[1].picks[0].keys).toEqual([]);
      // b is the first card: it keeps all four.
      expect(out[2].picks[0].keys).toEqual(keys("b", 4));
   });

   it("serves joined picks like the source's own: every pick on the first card, best + 1 on a later one, eight per target in all", () => {
      const out = limitPicks(
         [
            {
               source: "a",
               picks: [
                  // Own and joined picks for target 0, in the call's order.
                  { target: 0, keys: [...joined("a", 2), ...keys("a", 3)] },
                  { target: 1, keys: joined("a", 3) },
               ],
            },
            {
               source: "b",
               picks: [
                  { target: 0, keys: [...joined("b", 2), ...keys("b", 1)] },
               ],
            },
            {
               source: "c",
               picks: [{ target: 0, keys: joined("c", 4) }],
            },
         ],
         owner,
      );
      expect(out.map((r) => r.picks.map((p) => p.keys))).toEqual([
         [[...joined("a", 2), ...keys("a", 3)], joined("a", 3)],
         // A later card: its best two, joined or not.
         [joined("b", 2)],
         // Target 0 holds 7: one more fills it to 8.
         [joined("c", 1)],
      ]);
   });

   it("counts the first source with a pick as first, and drops a field of another source", () => {
      const out = limitPicks(
         [
            { source: "a", picks: [{ target: 0, keys: [] }] },
            {
               source: "b",
               picks: [{ target: 0, keys: [...keys("b", 3), "x|f1"] }],
            },
         ],
         owner,
      );
      expect(out[1].picks[0].keys).toEqual(keys("b", 3));
   });
});

describe("format: joined fields and period fields", () => {
   const base = () => ({
      index: f.index,
      request,
      pkgIndex: f.pkgIndex,
      grouped: { sources: [], unresolved: [] },
      environmentStore: {} as never,
      valueFetcher: valueFetcherFor(new RetrievalRegistry()),
   });
   const FLIGHTS = "measure:flights@travel.malloy:flight_count";
   const NAME = "dimension:airports@travel.malloy:airport_name";

   it("writes a field reached through a join under its path on the joining source's card", async () => {
      const out = await format({
         ...base(),
         targets: [
            t(0, "measure", "flights"),
            t(1, "dimension", "airport name"),
         ],
         ranked: [
            {
               source: "flights@travel.malloy",
               picks: [
                  { target: 0, keys: [FLIGHTS] },
                  {
                     target: 1,
                     keys: [
                        joinedKey("flights@travel.malloy", ["origin"], NAME),
                     ],
                  },
               ],
            },
         ],
      });
      const card = (out.sources as Card[])[0];
      const field = card.entities!.find(
         (e) => e.entity_id === "dimension:flights:origin.airport_name",
      )!;
      expect(field.join_path).toBe("origin");
      expect(field.description).toContain(
         "Reached from flights through origin, a left join: a row of flights with no match keeps a null here",
      );
      expect(field.values).toBeUndefined();
      expect(out.clusters).toEqual([
         expect.objectContaining({
            sources: [{ source: "flights", joins: ["origin"] }],
            picks: {
               0: ["measure:flights:flight_count"],
               1: ["dimension:flights:origin.airport_name"],
            },
         }),
      ]);
   });

   it("says a joined field picked for a value has no values indexed, named as the card shows it", async () => {
      const out = await format({
         ...base(),
         targets: [t(0, "dimensional_value", "Denver")],
         ranked: [
            {
               source: "flights@travel.malloy",
               picks: [
                  {
                     target: 0,
                     keys: [
                        joinedKey("flights@travel.malloy", ["origin"], NAME),
                     ],
                  },
               ],
            },
         ],
      });
      expect(out.warnings).toContain(
         'flights.origin.airport_name was picked for "Denver", but its values are not indexed (it is not tagged #(index)), so it is not confirmed to hold that value. Check its values with execute_query.',
      );
   });

   it("writes a joined field's description with no article that depends on the source's name, and ends its own doc as a sentence", () => {
      expect(joinedDescription(undefined, "order_items", "products")).toBe(
         "Reached from order_items through products, a left join: a row of order_items with no match keeps a null here, so grouping or counting by it follows order_items's rows.",
      );
      expect(
         joinedDescription("Distinct customers", "overview", "customers"),
      ).toStartWith(
         "Distinct customers. Reached from overview through customers, a left join: a row of overview",
      );
      expect(
         joinedDescription("Name of the airport.", "flights", "origin"),
      ).toStartWith("Name of the airport. Reached from flights");
      expect(joinedDescription("  ", "flights", "origin")).toStartWith(
         "Reached from flights",
      );
   });

   it("shows one date field for a named period, marked, on a card that answers a target, and none on one that does not", async () => {
      const START = "dimension:flights@travel.malloy:start_date";
      const out = await format({
         ...base(),
         targets: [t(0, "measure", "flights")],
         ranked: [
            {
               source: "flights@travel.malloy",
               picks: [
                  { target: 0, keys: [FLIGHTS] },
                  {
                     target: PERIOD_TARGET,
                     keys: [START, "dimension:flights@travel.malloy:id"],
                  },
               ],
            },
            {
               source: "races@reports.malloy",
               picks: [
                  {
                     target: PERIOD_TARGET,
                     keys: ["dimension:races@reports.malloy:start_date"],
                  },
               ],
            },
         ],
      });
      const cards = out.sources as Array<
         Card & {
            entities?: Array<{
               also_likely?: boolean;
               also_likely_reason?: string;
            }>;
         }
      >;
      expect(cards.map((c) => c.source_info.resource_id.source)).toEqual([
         "flights",
      ]);
      const dates = cards[0].entities!.filter((e) => e.also_likely);
      expect(dates.map((e) => e.entity_id)).toEqual([
         "dimension:flights:start_date",
      ]);
      expect(dates[0].also_likely_reason).toBe(PERIOD_FIELD_REASON);
      // A date field is no target's pick.
      expect(out.clusters).toEqual([
         expect.objectContaining({
            covers: [0],
            picks: { 0: ["measure:flights:flight_count"] },
         }),
      ]);
   });

   it("sends no score, reason or caveat anywhere in a ranked answer: the order is the ranking", async () => {
      const out = await answer(
         [
            t(0, "measure", "how many flights"),
            t(1, "dimensional_value", "Denver"),
         ],
         undefined,
      );
      const text = JSON.stringify(out);
      expect(out.sources.length).toBeGreaterThan(0);
      expect(text).toContain('"matched_targets"');
      expect(text).toContain('"values"');
      for (const key of ["relevance", "match_reason", "caveats", "score"]) {
         expect(text).not.toContain(`"${key}"`);
      }
   });
});

describe("format: a joined field's inherited doc", () => {
   // #2048 on main: a dimension defined as exactly a one-hop join path, with
   // no doc of its own, reports the joined field's doc and marks where it
   // came from. Box 6 writes a field reached through a join from its catalog
   // node, so the mark must travel there too, as the old engine's route rows
   // carried it.
   const REGION_DOC = "The sales region the account belongs to.";
   const MODEL = `
source: accounts is duckdb.sql("select 1 as account_id, 'EU' as region") extend {
  primary_key: account_id
  #(doc) ${REGION_DOC}
  dimension: sales_region is region
}
source: subs is duckdb.sql("select 10 as sub_id, 1 as account_id") extend {
  primary_key: sub_id
  join_one: account is accounts with account_id
  dimension: region is account.sales_region
}
#(doc) One row per order.
source: orders is duckdb.sql("select 100 as order_id, 10 as sub_id") extend {
  primary_key: order_id
  join_one: sub is subs with sub_id
  measure: order_count is count()
}
`;

   it("carries description_inherited_from onto a field reached through a join", async () => {
      const g = await buildFcjIndexFixture(undefined, { "m.malloy": MODEL });
      try {
         const REGION = "dimension:subs@m.malloy:region";
         expect(g.index.catalog.nodes.get(REGION)?.docInheritedFrom).toBe(
            "account.sales_region",
         );
         const out = await format({
            index: g.index,
            request,
            pkgIndex: g.pkgIndex,
            grouped: { sources: [], unresolved: [] },
            environmentStore: {} as never,
            valueFetcher: valueFetcherFor(new RetrievalRegistry()),
            targets: [t(0, "dimension", "region")],
            ranked: [
               {
                  source: "orders@m.malloy",
                  picks: [
                     {
                        target: 0,
                        keys: [joinedKey("orders@m.malloy", ["sub"], REGION)],
                     },
                  ],
               },
            ],
         });
         const field = (out.sources as Card[])[0].entities!.find(
            (e) => e.entity_id === "dimension:orders:sub.region",
         )!;
         expect(field.join_path).toBe("sub");
         expect(field.description).toContain(REGION_DOC);
         expect(field.description_inherited_from).toBe("account.sales_region");
      } finally {
         await g.close();
      }
   });
});

describe("format: a source target", () => {
   const SOURCE = t(0, "source", "flights between airports");
   const RACES = t(1, "measure", "number of races");

   it("is answered by every served card its search found, in served order, each naming it in matched_targets", async () => {
      const targets = [SOURCE, RACES];
      const hits = search({
         index: f.index,
         queries: targets.map((x) => ({
            target: x,
            vector: toUnit(embedText(x.text)),
         })),
         values: true,
         valueMeaning: false,
         allow: () => true,
      });
      const grouped = groupBySource({
         index: f.index,
         hits,
         allow: () => true,
      });
      const found = grouped.sources
         .filter((g) =>
            (g.offers.get(0) ?? []).some(
               (o) => f.index.catalog.nodes.get(o.hit.key)?.kind === "source",
            ),
         )
         .map((g) => g.source);
      expect(found.length).toBeGreaterThan(1);
      // Box 5's order: box 4's, reversed; no call picked a field for the
      // source target (none is asked).
      const ranked = unjudged(grouped, targets).reverse();
      expect(
         ranked.every((r) => r.picks.every((p) => p.target !== SOURCE.index)),
      ).toBe(true);
      const out = await format({
         index: f.index,
         request,
         pkgIndex: f.pkgIndex,
         targets,
         grouped,
         ranked,
         environmentStore: {} as never,
         valueFetcher: valueFetcherFor(new RetrievalRegistry()),
      });
      const cards = out.sources as Array<
         Card & { matched_targets?: Array<{ search_text: string }> }
      >;
      const named = cards.filter((c) => c.matched_targets);
      const nameOf = (key: string) => f.index.catalog.sources.get(key)!.name;
      // Served order, every one of them: a source with no field is served
      // because the source target found it.
      expect(named.map((c) => c.source_info.resource_id.source)).toEqual(
         ranked
            .map((r) => r.source)
            .filter((s) => found.includes(s))
            .map(nameOf),
      );
      for (const c of named) {
         expect(c.matched_targets).toEqual([{ search_text: SOURCE.text }]);
      }
      // No card is marked as the answer, and the source is no entity.
      expect(JSON.stringify(out)).not.toContain('"entity_type":"source"');
      expect(out.unresolved_targets).toEqual([]);
      const covered = (out.clusters as Array<{ covers: number[] }>).filter(
         (c) => c.covers.includes(SOURCE.index),
      );
      expect(covered).toHaveLength(found.length);
   });

   it("is unresolved only when no source its search found is served", async () => {
      const out = await format({
         index: f.index,
         request,
         pkgIndex: f.pkgIndex,
         targets: [SOURCE],
         grouped: { sources: [], unresolved: [] },
         ranked: [{ source: "flights@travel.malloy", picks: [] }],
         environmentStore: {} as never,
         valueFetcher: valueFetcherFor(new RetrievalRegistry()),
      });
      expect(out.sources).toEqual([]);
      expect(out.unresolved_targets).toEqual([
         {
            target_index: 0,
            target_type: "source",
            search_text: SOURCE.text,
         },
      ]);
   });
});

describe("format: a field served without the ranking step's check", () => {
   it("says so in that target's matched_targets entry, with one fixed reason, and nowhere else", async () => {
      const FLIGHTS = "measure:flights@travel.malloy:flight_count";
      const RACES = "measure:races@reports.malloy:race_count";
      const out = await format({
         index: f.index,
         request,
         pkgIndex: f.pkgIndex,
         targets: [
            t(0, "measure", "count of flights"),
            t(1, "measure", "races"),
         ],
         grouped: { sources: [], unresolved: [] },
         ranked: [
            {
               source: "races@reports.malloy",
               picks: [{ target: 1, keys: [RACES] }],
            },
            {
               source: "flights@travel.malloy",
               picks: [{ target: 0, keys: [FLIGHTS] }],
               unchecked: [0],
            },
         ],
         environmentStore: {} as never,
         valueFetcher: valueFetcherFor(new RetrievalRegistry()),
      });
      const matched = (out.sources as Card[]).map(
         (c) => c.entities![0].matched_targets,
      );
      expect(matched).toEqual([
         [{ search_text: "races" }],
         [
            {
               search_text: "count of flights",
               match_reason:
                  'A top search match for "count of flights", served without the final ranking step\'s check.',
            },
         ],
      ]);
   });
});

describe("format: a joined pick's stored values", () => {
   it("carries the values its field matched, cut to the ones the call named", async () => {
      const ARRIVES = "dimension:flights@travel.malloy:arrives_at";
      const VIA = joinedKey("legs@travel.malloy", ["flight"], ARRIVES);
      const match = (value: string) => ({
         value,
         dimension: ARRIVES,
         how: "words" as const,
         score: 0.9,
      });
      const out = await format({
         index: f.index,
         request,
         pkgIndex: f.pkgIndex,
         targets: [t(0, "dimensional_value", "Denver")],
         grouped: {
            sources: [
               {
                  source: "legs@travel.malloy",
                  score: 1,
                  offers: new Map([
                     [
                        0,
                        [
                           {
                              hit: {
                                 key: VIA,
                                 score: 1,
                                 ranks: {},
                                 values: [
                                    match("Denver International (DIA)"),
                                    match("Denver Mile High"),
                                 ],
                              },
                              rank: 1,
                              via: ARRIVES,
                           },
                        ],
                     ],
                  ]),
               },
            ],
            unresolved: [],
         },
         ranked: [
            {
               source: "legs@travel.malloy",
               picks: [
                  {
                     target: 0,
                     keys: [VIA],
                     values: { [VIA]: ["Denver International (DIA)"] },
                  },
               ],
            },
         ],
         environmentStore: {} as never,
         valueFetcher: valueFetcherFor(new RetrievalRegistry()),
      });
      const [field] = (out.sources as Card[])[0].entities!;
      expect(field.entity_id).toBe("dimension:legs:flight.arrives_at");
      expect(field.values).toEqual([
         { value: "Denver International (DIA)", search_text: "Denver" },
      ]);
   });
});

describe("format: a dimension target's example values", () => {
   const ARRIVES = "dimension:flights@travel.malloy:arrives_at";
   const ORIGIN = "dimension:flights@travel.malloy:origin_code";

   it("returns on the picked dimension only the stored values an example matched, each with its example as search_text", async () => {
      const target: Target = {
         ...t(0, "dimension", "where the flight lands"),
         exampleValues: ["Denver", "Chicago"],
      };
      const out = await answer([target], (source) =>
         source === "flights@travel.malloy"
            ? [{ target: 0, keys: [ARRIVES] }]
            : [],
      );
      const arrives = (out.sources as Card[])[0].entities!.find(
         (e) => e.entity_id === "dimension:flights:arrives_at",
      )!;
      expect(
         (arrives.values as Array<{ value: string; search_text: string }>)
            .map((v) => `${v.search_text} -> ${v.value}`)
            .sort(),
      ).toEqual([
         "Chicago -> Chicago O'Hare (ORD)",
         "Denver -> Denver International (DIA)",
      ]);
      expect(out.warnings).toEqual([]);
   });

   it("warns once per target naming each picked dimension whose values were not checked against the examples", async () => {
      const target: Target = {
         ...t(0, "dimension", "airport code"),
         exampleValues: ["DIA"],
      };
      const out = await answer([target], (source) =>
         source === "flights@travel.malloy"
            ? [
                 {
                    target: 0,
                    keys: [
                       ORIGIN,
                       "dimension:flights@travel.malloy:arrival_code",
                    ],
                 },
              ]
            : [],
      );
      expect(out.warnings).toEqual([
         'flights.origin_code was picked for "airport code", but its values are not indexed for search, so the example value "DIA" was not checked against it. Check with execute_query.',
         'flights.arrival_code was picked for "airport code", but its values are not indexed for search, so the example value "DIA" was not checked against it. Check with execute_query.',
      ]);
   });

   it("names a joined field in that warning as the response shows it: the card's source, then the field's name on that card", async () => {
      const target: Target = {
         ...t(0, "dimension", "airport name"),
         exampleValues: ["Denver International"],
      };
      const NAME = "dimension:airports@travel.malloy:airport_name";
      const out = await format({
         index: f.index,
         request,
         pkgIndex: f.pkgIndex,
         targets: [target],
         grouped: { sources: [], unresolved: [] },
         ranked: [
            {
               source: "flights@travel.malloy",
               picks: [
                  {
                     target: 0,
                     keys: [
                        joinedKey("flights@travel.malloy", ["origin"], NAME),
                     ],
                  },
               ],
            },
         ],
         environmentStore: {} as never,
         valueFetcher: valueFetcherFor(new RetrievalRegistry()),
      });
      const card = (out.sources as Card[])[0];
      const field = card.entities![0];
      expect(field.entity_id).toBe("dimension:flights:origin.airport_name");
      expect(field.name).toBe("origin.airport_name");
      expect(field.join_path).toBe("origin");
      // The same `source.field` form as a source's own field
      // (flights.origin_code above), and the entity_id's last two parts, so
      // a caller finds it on the flights card, and a page that drops it
      // drops the warning too (pages.ts, withoutDropped).
      expect(out.warnings).toEqual([
         'flights.origin.airport_name was picked for "airport name", but its values are not indexed for search, so the example value "Denver International" was not checked against it. Check with execute_query.',
      ]);
   });
});
