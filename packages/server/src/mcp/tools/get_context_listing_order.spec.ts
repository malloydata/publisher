// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every get_context listing is alphabetical, ignoring case, at every level:
 * environments, packages, sources, and a source's fields, with the source's
 * own fields, then its record members, then those reached through a join,
 * and a limit cuts from the end of that order. The model below declares
 * everything out of order and in mixed case, so declaration order and
 * code-unit order (`Z` before `a`) both fail these tests.
 */

import { describe, expect, it } from "bun:test";
import { registerGetContextTool } from "./get_context_tool";
import { compareNamesIgnoringCase } from "../../compare_text";
import {
   compileJoinFixture,
   compileModelFiles,
   storeServing,
} from "../../test_helpers/get_context_join_fixture";
import { fakeOf } from "../../test_helpers/store_fakes";
import type { EnvironmentCatalog } from "../../service/server_root/environment_ports";
import { testRetrieval } from "../../test_helpers/test_retrieval";

const MODEL = `
source: zones is duckdb.sql("select 1 as id, 'n' as nm") extend {
  dimension: zone_name is nm
}

source: Customers is duckdb.sql("select 1 as id, 30 as age, 'a' as nm") extend {
  dimension: name is nm
  dimension: Age is age
  join_one: zone is zones on zone.id = id
}

source: orders is duckdb.sql("select 1 as id, 1 as customer_id, 's' as st, 2 as amt, '8' as zp, {'city': 'Denver', 'country': 'US'} as delivery") extend {
  dimension: Zip is zp
  dimension: status is st
  measure: Amount is amt.sum()
  measure: count_all is count()
  view: by_status is { group_by: status; aggregate: count_all }
  join_one: Customer is Customers on Customer.id = customer_id
}

source: bills is duckdb.sql("select 1 as id") extend {
  dimension: bill_id is id
}
`;

type Handler = (p: Record<string, unknown>) => Promise<{
   isError?: boolean;
   content: Array<{ resource?: { text: string } }>;
}>;

function handlerOver(store: unknown): Handler {
   let handler: Handler | undefined;
   registerGetContextTool(
      {
         registerTool: (name: string, _config: unknown, h: Handler) => {
            if (name === "get_context") handler = h;
         },
      } as never,
      store as EnvironmentCatalog,
      testRetrieval(store),
   );
   return handler!;
}

async function payloadOf(handler: Handler, params: Record<string, unknown>) {
   const out = await handler(params);
   expect(out.isError ?? false).toBe(false);
   return JSON.parse(out.content[0].resource!.text);
}

type Card = {
   source_info: { resource_id: { source: string } };
   entities?: Array<{ name: string; entity_type: string; join_path?: string }>;
};

describe("compareNamesIgnoringCase", () => {
   it("orders names alphabetically ignoring case, and breaks a case-only tie by code unit", () => {
      expect(
         ["b", "Sales", "apple", "sales", "Banana", "a"].sort(
            compareNamesIgnoringCase,
         ),
      ).toEqual(["a", "apple", "b", "Banana", "Sales", "sales"]);
   });
});

describe("get_context listings are alphabetical, ignoring case", () => {
   it("lists environments alphabetically", async () => {
      const store = fakeOf<EnvironmentCatalog>({
         listEnvironments: async () =>
            ["prod", "Analytics", "dev", "Beta"].map((name) => ({
               name,
            })) as never,
         getEnvironment: async () =>
            ({
               listPackages: async () => [{ name: "a" }, { name: "b" }],
               getFailedPackages: () => new Map(),
               getStaleCompileErrors: () => new Map(),
            }) as never,
      });
      const payload = await payloadOf(handlerOver(store), {});
      expect(payload.listing).toBe("environments");
      expect(
         payload.environments.map(
            (e: { environment: string }) => e.environment,
         ),
      ).toEqual(["Analytics", "Beta", "dev", "prod"]);
   });

   it("lists packages alphabetically, a case-only tie in a fixed order", async () => {
      const store = fakeOf<EnvironmentCatalog>({
         listEnvironments: async () => [{ name: "prod" }] as never,
         getEnvironment: async () =>
            ({
               listPackages: async () =>
                  ["sales", "Zebra", "apps", "Sales", "Finance"].map(
                     (name) => ({ name }),
                  ),
               getFailedPackages: () => new Map(),
               getStaleCompileErrors: () => new Map(),
            }) as never,
      });
      const payload = await payloadOf(handlerOver(store), {
         environment: "prod",
      });
      expect(payload.listing).toBe("packages");
      expect(
         payload.packages.map((p: { package: string }) => p.package),
      ).toEqual(["apps", "Finance", "Sales", "sales", "Zebra"]);
   });

   it("lists a package's sources alphabetically, not in declaration order", async () => {
      const { pkg } = await compileJoinFixture("m.malloy", {
         modelText: MODEL,
      });
      const payload = await payloadOf(handlerOver(storeServing(pkg)), {
         scopes: [{ environment: "env", package: "pkg" }],
      });
      expect(
         payload.sources.map((c: Card) => c.source_info.resource_id.source),
      ).toEqual(["bills", "Customers", "orders", "zones"]);
   });

   it("lists a source's own fields alphabetically, then its record members, then the fields reached through its joins", async () => {
      const { pkg } = await compileJoinFixture("m.malloy", {
         modelText: MODEL,
      });
      const payload = await payloadOf(handlerOver(storeServing(pkg)), {
         scopes: [{ environment: "env", package: "pkg", source: "orders" }],
      });
      expect(payload.sources).toHaveLength(1);
      const entities = (payload.sources[0] as Card).entities!;
      const own = entities.filter((e) => !e.join_path).map((e) => e.name);
      const joined = entities.filter((e) => e.join_path).map((e) => e.name);
      // Every own field comes before the first joined one.
      expect(entities.map((e) => e.name)).toEqual([...own, ...joined]);
      // Own fields, whatever their kind, raw columns included (`st` and `zp`
      // fold into the dimensions declared over them), then the record's
      // members, which are own fields too.
      expect(own).toEqual([
         "Amount",
         "amt",
         "by_status",
         "count_all",
         "Customer",
         "customer_id",
         "delivery",
         "id",
         "status",
         "Zip",
         "delivery.city",
         "delivery.country",
      ]);
      // Reached through the join: alphabetical too, deeper paths included.
      expect(joined.length).toBeGreaterThan(0);
      expect(joined).toEqual([...joined].sort(compareNamesIgnoringCase));
      expect(joined).toContain("Customer.Age");
      expect(joined).toContain("Customer.name");
   });

   it("cuts a listing from its end: joined fields first, then record members, so what is shown is a prefix of the full listing", async () => {
      const { pkg } = await compileJoinFixture("m.malloy", {
         modelText: MODEL,
      });
      const handler = handlerOver(storeServing(pkg));
      const fieldsOf = async (limit?: number, entityOffset?: number) => {
         const payload = await payloadOf(handler, {
            scopes: [{ environment: "env", package: "pkg", source: "orders" }],
            ...(limit !== undefined ? { limit } : {}),
            ...(entityOffset !== undefined
               ? { entity_offset: entityOffset }
               : {}),
         });
         return {
            names: (payload.sources[0] as Card).entities!.map((e) => e.name),
            warnings: (payload.warnings ?? []) as string[],
            next: payload.next_entity_offset as number | undefined,
         };
      };
      const full = (await fieldsOf()).names;
      const ownCount = full.indexOf("delivery.city");
      const joinedFrom = full.indexOf("delivery.country") + 1;
      expect(ownCount).toBe(10);
      // 10 own fields, 2 record members, 8 reached through the join.
      expect(joinedFrom).toBe(12);
      expect(full).toHaveLength(20);
      expect(
         full.slice(joinedFrom).every((n) => n.startsWith("Customer.")),
      ).toBe(true);

      // Under every limit the fields shown are the first ones of the full
      // listing, the warning counts them against every field, and the next
      // page (entity_offset) goes on in the same order, so the pages joined
      // are the full listing.
      for (const limit of [
         ownCount - 1,
         ownCount,
         ownCount + 1,
         joinedFrom,
         joinedFrom + 1,
      ]) {
         const { names, warnings, next } = await fieldsOf(limit);
         expect(names).toEqual(full.slice(0, limit));
         expect(warnings).toContain(
            `Returned ${limit} of ${full.length} entities in scope. Pass next_entity_offset back as entity_offset, with every other argument unchanged, for the next page, or narrow with search_text or more targeted scopes.`,
         );
         expect(next).toBe(limit);
         const pages = [...names];
         for (let at = next; at !== undefined; ) {
            const page = await fieldsOf(limit, at);
            pages.push(...page.names);
            at = page.next;
         }
         expect(pages).toEqual(full);
      }
      // A limit that holds the own fields but not the record keeps no
      // joined field: the record's members are cut before the source's
      // other own fields, and the joined fields before either.
      const { names } = await fieldsOf(ownCount + 1);
      expect(names).toContain("Zip");
      expect(names).toContain("delivery.city");
      expect(names).not.toContain("delivery.country");
      expect(names.some((n) => n.startsWith("Customer."))).toBe(false);
   });

   it("spends the limit on every source's own fields before any record member or joined field", async () => {
      const { pkg } = await compileJoinFixture("m.malloy", {
         modelText: MODEL,
      });
      const handler = handlerOver(storeServing(pkg));
      const dimensions = async (limit?: number) =>
         (
            await payloadOf(handler, {
               scopes: [{ environment: "env", package: "pkg" }],
               search_targets: [{ target_type: "dimension" }],
               ...(limit !== undefined ? { limit } : {}),
            })
         ).sources.map((c: Card) => [
            c.source_info.resource_id.source,
            c.entities!.map((e) => e.name),
         ]) as Array<[string, string[]]>;
      const full = await dimensions();
      const ownOnly = full.map(
         ([source, names]) =>
            [source, names.filter((n) => !n.includes("."))] as [
               string,
               string[],
            ],
      );
      const ownCount = ownOnly.reduce((n, [, names]) => n + names.length, 0);
      // Exactly every own dimension: each source keeps its own, in order,
      // and a later source is not crowded out by an earlier one's record
      // members or joined fields.
      expect(await dimensions(ownCount)).toEqual(ownOnly);
      // In every source, what is shown is a prefix of its full listing.
      const cut = await dimensions(ownCount + 1);
      for (const [source, names] of cut) {
         const all = full.find(([s]) => s === source)![1];
         expect(names).toEqual(all.slice(0, names.length));
      }
   });

   it("orders a listing of one kind across sources by source, then name", async () => {
      const { pkg } = await compileJoinFixture("m.malloy", {
         modelText: MODEL,
      });
      const payload = await payloadOf(handlerOver(storeServing(pkg)), {
         scopes: [{ environment: "env", package: "pkg" }],
         search_targets: [{ target_type: "measure" }],
      });
      expect(
         payload.sources.map((c: Card) => [
            c.source_info.resource_id.source,
            c.entities?.map((e) => e.name),
         ]),
      ).toEqual([["orders", ["Amount", "count_all"]]]);
   });
});

describe("a deny-all source the package does not export", () => {
   // The value index reads every source's gate, exported or not, to skip a
   // joined copy that passes a deny-all source. Discovery still reads only
   // the exported sources, so this listing is what it was before.
   const DENY_ALL = `##! experimental { access_modifiers givens }
given: ROLE :: string

#(authorize) false
source: species is duckdb.sql("select 1 as sid, 'Pine Siskin' as name") extend {
  #(index)
  dimension: species_name is name
}

source: obs is duckdb.sql("select 1 as sid") extend {
  dimension: obs_id is sid
  join_one: species on sid = species.sid
}

export { obs }
`;

   it("leaves the package's sources and the joining source's fields as they were", async () => {
      const { pkg } = await compileModelFiles({ "m.malloy": DENY_ALL });
      const handler = handlerOver(storeServing(pkg));
      const listing = await payloadOf(handler, {
         scopes: [{ environment: "env", package: "pkg" }],
      });
      expect(
         listing.sources.map((c: Card) => c.source_info.resource_id.source),
      ).toEqual(["obs"]);
      const fields = await payloadOf(handler, {
         scopes: [{ environment: "env", package: "pkg", source: "obs" }],
      });
      expect(
         fields.sources.map((c: Card) => [
            c.source_info.resource_id.source,
            c.entities?.map((e) => e.name),
         ]),
      ).toEqual([
         [
            "obs",
            [
               "obs_id",
               "species",
               "species.name",
               "species.sid",
               "species.species_name",
            ],
         ],
      ]);
   });
});
