// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { resolveLevel } from "./get_context_levels";
import { oneLineSummary } from "../../retrieval/model/package_entities";
import { registerGetContextTool } from "./get_context_tool";
import { fakeOf } from "../../test_helpers/store_fakes";
import type { EnvironmentCatalog } from "../../service/environment_ports";
import { testRetrieval } from "../../test_helpers/test_retrieval";
import type { RetrievalService } from "../../retrieval/service";
import { z } from "zod/v3";
import { convergedContextShape } from "./get_context_request";

type Pkg = { name: string; description?: string };
type EnvSpec = {
   packages: Pkg[];
   failed?: Record<string, string>;
   stale?: Record<string, string>;
   /** Packages on their first load: listed only under includeLoading. */
   loading?: string[];
   /** The environment's packages cannot be listed: listPackages throws this. */
   throws?: string;
};

/** One package with a source, two fields, and a join, enough to list. */
const servedPackage = {
   defaultSkills: () => ({ skills: [], overrides: [] }),
   getVersionId: () => undefined,
   listModels: async () => [{ path: "shop.malloy" }],
   getModel: () => ({
      getSourceInfos: () => [
         {
            name: "orders",
            annotations: ["#(doc) One row per order."],
            schema: {
               fields: [
                  {
                     kind: "dimension",
                     name: "status",
                     annotations: ["#(doc) Order status."],
                  },
                  { kind: "measure", name: "order_count", annotations: [] },
               ],
            },
         },
      ],
      getQueries: () => [],
   }),
};

function storeOf(
   envs: Record<string, EnvSpec>,
   { catalogThrows = false }: { catalogThrows?: boolean } = {},
): EnvironmentCatalog {
   return fakeOf<EnvironmentCatalog>({
      listEnvironments: async () => {
         if (catalogThrows) throw new Error("the catalog was read");
         return Object.keys(envs).map((name) => ({ name })) as never;
      },
      getEnvironment: async (name: string) => {
         const spec = envs[name];
         return {
            listPackages: async (options?: { includeLoading?: boolean }) => {
               if (spec.throws) throw new Error(spec.throws);
               return [
                  ...spec.packages,
                  ...(options?.includeLoading
                     ? (spec.loading ?? []).map((n) => ({
                          name: n,
                          status: { serving: false, loading: true },
                       }))
                     : []),
               ];
            },
            getFailedPackages: () => new Map(Object.entries(spec.failed ?? {})),
            getStaleCompileErrors: () =>
               new Map(
                  Object.entries(spec.stale ?? {}).map(([k, message]) => [
                     k,
                     { message, failedAt: "2026-11-04T00:00:00Z" },
                  ]),
               ),
            getPackage: async (pkgName: string) => ({
               ...servedPackage,
               getPackageMetadata: () => ({
                  name: pkgName,
                  description: spec.packages.find((p) => p.name === pkgName)
                     ?.description,
               }),
            }),
         } as never;
      },
   });
}

type Handler = (p: Record<string, unknown>) => Promise<{
   isError?: boolean;
   content: Array<{ resource?: { text: string } }>;
}>;

function handlerFor(
   store: EnvironmentCatalog,
   retrieval: RetrievalService = testRetrieval(store),
): Handler {
   let handler: Handler | undefined;
   registerGetContextTool(
      {
         registerTool: (name: string, _config: unknown, h: Handler) => {
            if (name === "get_context") handler = h;
         },
      } as never,
      store,
      retrieval,
   );
   return handler!;
}

/**
 * A RetrievalService that counts what a call reads: `search` is the only path
 * to an embedding or judge call, and `packageIndex` the only way into a
 * package's entities. A search answers an empty result without running.
 */
function spiedRetrieval(store: EnvironmentCatalog) {
   const retrieval = testRetrieval(store);
   const spy = {
      retrieval,
      searches: 0,
      indexReads: 0,
      searched: [] as Array<[string, string]>,
   };
   const realIndex = retrieval.packageIndex.bind(retrieval);
   retrieval.packageIndex = (env: string, pkg: string) => {
      spy.indexReads += 1;
      return realIndex(env, pkg);
   };
   retrieval.search = async (args) => {
      spy.searches += 1;
      spy.searched.push([
         args.request.environmentName,
         args.request.packageName,
      ]);
      return { ok: true, payload: { sources: [] } } as never;
   };
   return spy;
}

async function call(
   store: EnvironmentCatalog,
   params: Record<string, unknown>,
) {
   const out = await handlerFor(store)(params);
   return {
      isError: out.isError === true,
      payload: JSON.parse(out.content[0].resource!.text),
   };
}

const TWO_ENVS = storeOf({
   prod: {
      packages: [
         { name: "sales", description: "Orders and revenue.\nMore detail." },
         { name: "finance" },
      ],
      failed: { broken: "Compile failed: unexpected token" },
   },
   dev: { packages: [{ name: "scratch" }] },
   empty: { packages: [] },
});

describe("get_context with no package named", () => {
   it("lists the environments that hold packages, with how many each serves", async () => {
      const { isError, payload } = await call(TWO_ENVS, {});
      expect(isError).toBe(false);
      expect(payload).toMatchObject({
         sources: [],
         listing: "environments",
         environments: [
            { environment: "dev", packages: 1 },
            { environment: "prod", packages: 2 },
         ],
         total_available: 2,
         returned: 2,
      });
      // A package that failed to load is not counted, and is named instead.
      expect(payload.warnings).toEqual([
         "A package failed to load and is not listed: prod/broken. list_packages and get_status say why.",
      ]);
   });

   it("lists one environment's packages, by name, with each description's first line", async () => {
      const { payload } = await call(TWO_ENVS, { environment: "prod" });
      expect(payload).toMatchObject({
         sources: [],
         listing: "packages",
         packages: [
            { environment: "prod", package: "finance" },
            {
               environment: "prod",
               package: "sales",
               one_line_summary: "Orders and revenue.",
            },
         ],
      });
      expect(payload.packages[0].one_line_summary).toBeUndefined();
   });

   it("lists the packages directly when only one environment holds any, and says it skipped a level", async () => {
      const store = storeOf({
         prod: { packages: [{ name: "a" }, { name: "b" }] },
         empty: { packages: [] },
      });
      const { payload } = await call(store, {});
      expect(payload.listing).toBe("packages");
      expect(
         payload.packages.map((p: { package: string }) => p.package),
      ).toEqual(["a", "b"]);
      expect(payload.warnings).toEqual([
         "Only environment prod has packages that loaded, so this lists its packages. Name it in environment from now on.",
      ]);
   });

   it("cuts a listing to one response's budget, and says how many it left out", async () => {
      const many = Array.from({ length: 400 }, (_, i) => ({
         name: `pkg${String(i).padStart(3, "0")}`,
         description: `Package ${i}: ${"a description long enough to count. ".repeat(3)}`,
      }));
      const { payload } = await call(storeOf({ prod: { packages: many } }), {
         environment: "prod",
      });
      expect(payload.total_available).toBe(400);
      expect(payload.returned).toBeLessThan(400);
      expect(payload.packages).toHaveLength(payload.returned);
      expect(JSON.stringify(payload.packages).length).toBeLessThanOrEqual(
         35_000,
      );
      expect(payload.warnings).toEqual([
         `Returned ${payload.returned} of 400 packages: the rest do not fit in one response. Name a package in scopes to list its sources, or call list_packages for every package.`,
      ]);
   });

   it("enters the only package served, and lists its sources with package_info", async () => {
      const store = storeOf({
         prod: { packages: [{ name: "sales", description: "Orders." }] },
      });
      const { isError, payload } = await call(store, {});
      expect(isError).toBe(false);
      expect(payload.listing).toBeUndefined();
      expect(
         payload.sources.map(
            (s: { source_info: { resource_id: { source: string } } }) =>
               s.source_info.resource_id.source,
         ),
      ).toEqual(["orders"]);
      expect(payload.package_info).toEqual({
         environment: "prod",
         package: "sales",
         description: "Orders.",
      });
      expect(payload.warnings[0]).toBe(
         "This server serves one package, so this call entered prod/sales, and lists its sources. Name it in scopes from now on.",
      );
   });

   it("enters an environment's lone package", async () => {
      const outcome = await resolveLevel({ environment: "dev" }, TWO_ENVS);
      expect(outcome.kind).toBe("scoped");
      if (outcome.kind !== "scoped") return;
      expect(outcome.params.scopes).toEqual([
         { environment: "dev", package: "scratch" },
      ]);
      expect(outcome.params.search_targets).toEqual([
         { target_type: "source" },
      ]);
   });

   it("searches the only package when a call sends targets and no scope", async () => {
      const store = storeOf({ prod: { packages: [{ name: "sales" }] } });
      const targets = [{ target_type: "measure", search_text: "revenue" }];
      const outcome = await resolveLevel(
         { search_targets: targets as never },
         store,
      );
      expect(outcome.kind).toBe("scoped");
      if (outcome.kind !== "scoped") return;
      expect(outcome.params.search_targets).toEqual(targets as never);
      expect(outcome.withPackageInfo).toBeUndefined();
      expect(outcome.warnings[0]).toContain(
         "entered prod/sales and searched it",
      );
   });

   it("answers a search naming no package, with several in reach, with every package and nothing searched", async () => {
      const spy = spiedRetrieval(TWO_ENVS);
      const targets = [{ target_type: "measure", search_text: "revenue" }];
      const out = await handlerFor(
         TWO_ENVS,
         spy.retrieval,
      )({
         search_targets: targets,
      });
      expect(out.isError ?? false).toBe(false);
      const payload = JSON.parse(out.content[0].resource!.text);
      // The listing a call with no targets returns, across every environment.
      expect(payload).toMatchObject({
         sources: [],
         listing: "packages",
         packages: [
            { environment: "dev", package: "scratch" },
            { environment: "prod", package: "finance" },
            {
               environment: "prod",
               package: "sales",
               one_line_summary: "Orders and revenue.",
            },
         ],
         total_available: 3,
         returned: 3,
      });
      expect(payload.warnings[0]).toBe(
         'Search requires a package scope. Call get_context again with the same search_targets and `scopes` set to the package from this list that holds the data, e.g. [{"environment": "<environment>", "package": "<package>"}]. Nothing was searched: this server serves 3 packages.',
      );
      // A failed package is still named, as on any listing.
      expect(payload.warnings.slice(1)).toEqual([
         "A package failed to load and is not listed: prod/broken. list_packages and get_status say why.",
      ]);
      // Nothing was searched: no index was read, so no embedding or judge
      // call could have been made.
      expect(spy.searches).toBe(0);
      expect(spy.indexReads).toBe(0);
   });

   it("answers a search naming an environment with several packages with that environment's packages", async () => {
      const spy = spiedRetrieval(TWO_ENVS);
      const out = await handlerFor(
         TWO_ENVS,
         spy.retrieval,
      )({
         environment: "prod",
         search_targets: [{ target_type: "measure", search_text: "revenue" }],
         // An offset meant for search results is not a listing's offset.
         offset: 20,
      });
      expect(out.isError ?? false).toBe(false);
      const payload = JSON.parse(out.content[0].resource!.text);
      expect(payload.listing).toBe("packages");
      expect(
         payload.packages.map(
            (p: { environment: string; package: string }) =>
               `${p.environment}/${p.package}`,
         ),
      ).toEqual(["prod/finance", "prod/sales"]);
      expect(payload.warnings[0]).toBe(
         'Search requires a package scope. Call get_context again with the same search_targets and `scopes` set to the package from this list that holds the data, e.g. [{"environment": "prod", "package": "<package>"}]. Nothing was searched: environment "prod" serves 2 packages.',
      );
      expect(spy.searches).toBe(0);
      expect(spy.indexReads).toBe(0);
   });

   it("ignores an offset on a whole-server search naming no package, which has no results to page", async () => {
      const spy = spiedRetrieval(TWO_ENVS);
      const out = await handlerFor(
         TWO_ENVS,
         spy.retrieval,
      )({
         search_targets: [{ target_type: "measure", search_text: "revenue" }],
         // Meant for search results, which were never produced; a listing of
         // packages with no search would refuse it.
         offset: 20,
      });
      expect(out.isError ?? false).toBe(false);
      const payload = JSON.parse(out.content[0].resource!.text);
      expect(payload.listing).toBe("packages");
      expect(payload.total_available).toBe(3);
      expect(payload.returned).toBe(3);
      expect(payload.warnings[0]).toStartWith(
         "Search requires a package scope.",
      );
      expect(spy.searches).toBe(0);
      expect(spy.indexReads).toBe(0);
   });

   it("keeps an unscoped search's package listing within the response budget", async () => {
      const many = Array.from({ length: 400 }, (_, i) => ({
         name: `pkg${String(i).padStart(3, "0")}`,
         description: `Package ${i}: ${"a description long enough to count. ".repeat(3)}`,
      }));
      const { isError, payload } = await call(
         storeOf({ prod: { packages: many } }),
         {
            search_targets: [{ target_type: "measure", search_text: "x" }],
         },
      );
      expect(isError).toBe(false);
      expect(payload.total_available).toBe(400);
      expect(payload.returned).toBeLessThan(400);
      expect(JSON.stringify(payload.packages).length).toBeLessThanOrEqual(
         35_000,
      );
      // The list was cut, so the first warning does not point into it as
      // if the package meant must be there.
      expect(payload.warnings[0]).toBe(
         'Search requires a package scope. Call get_context again with the same search_targets and `scopes` set to the package that holds the data, e.g. [{"environment": "prod", "package": "<package>"}]. Nothing was searched: this server serves 400 packages, more than fit in this list, so the one you need may not be in it; list_packages names every package.',
      );
      expect(payload.warnings).toHaveLength(2);
      expect(payload.warnings.at(-1)).toBe(
         `Returned ${payload.returned} of 400 packages: the rest do not fit in one response. Name a package in scopes to list its sources, or call list_packages for every package.`,
      );
   });

   it("searches the only package in reach when a search names none", async () => {
      const store = storeOf({
         prod: { packages: [{ name: "sales" }] },
         empty: { packages: [] },
      });
      const spy = spiedRetrieval(store);
      const out = await handlerFor(
         store,
         spy.retrieval,
      )({
         search_targets: [{ target_type: "measure", search_text: "revenue" }],
      });
      expect(out.isError ?? false).toBe(false);
      expect(spy.searches).toBe(1);
      expect(spy.searched).toEqual([["prod", "sales"]]);
   });

   it("searches a named package as before, never reading the rest of the server", async () => {
      const store = storeOf(
         { prod: { packages: [{ name: "sales" }, { name: "finance" }] } },
         { catalogThrows: true },
      );
      const spy = spiedRetrieval(store);
      const out = await handlerFor(
         store,
         spy.retrieval,
      )({
         search_targets: [{ target_type: "measure", search_text: "revenue" }],
         scopes: [{ environment: "prod", package: "sales" }],
      });
      expect(out.isError ?? false).toBe(false);
      expect(spy.searched).toEqual([["prod", "sales"]]);
   });

   it("answers a search whose scopes name several packages with those packages and the package-scope warning, searching nothing", async () => {
      const params = {
         search_targets: [{ target_type: "measure", search_text: "revenue" }],
         scopes: [
            { environment: "prod", package: "sales" },
            { environment: "dev", package: "scratch" },
         ],
      };
      // The input schema takes them; the handler answers.
      expect(z.object(convergedContextShape).safeParse(params).success).toBe(
         true,
      );
      const spy = spiedRetrieval(TWO_ENVS);
      const out = await handlerFor(TWO_ENVS, spy.retrieval)(params);
      expect(out.isError ?? false).toBe(false);
      expect(spy.searched).toEqual([]);
      const payload = JSON.parse(out.content[0].resource!.text);
      expect(payload).toMatchObject({
         sources: [],
         listing: "packages",
         packages: [
            { environment: "dev", package: "scratch" },
            { environment: "prod", package: "sales" },
         ],
         total_available: 2,
      });
      expect(payload.warnings[0]).toBe(
         'Search requires a package scope. A search covers one package, and scopes named 2 packages that this server serves. Call get_context again with the same search_targets and `scopes` set to the one that holds the data, e.g. [{"environment": "<environment>", "package": "<package>"}], and search each other package in a call of its own. Nothing was searched.',
      );
   });

   it("checks several scopes as it checks one: an unknown package or a contradicting environment is an error, and a failed one is named", async () => {
      const search = [{ target_type: "measure", search_text: "revenue" }];
      const unknown = await call(TWO_ENVS, {
         search_targets: search,
         scopes: [
            { environment: "prod", package: "sales" },
            { environment: "prod", package: "nope" },
         ],
      });
      expect(unknown.isError).toBe(true);
      expect(unknown.payload.error).toContain(
         "Invalid scopes: prod/nope is not served here.",
      );
      const contradicting = await call(TWO_ENVS, {
         search_targets: search,
         environment: "prod",
         scopes: [
            { environment: "prod", package: "sales" },
            { environment: "dev", package: "scratch" },
         ],
      });
      expect(contradicting.isError).toBe(true);
      expect(contradicting.payload.error).toContain(
         'Invalid environment: "prod" contradicts scopes[1].environment "dev".',
      );
      const failed = await call(TWO_ENVS, {
         search_targets: search,
         scopes: [
            { environment: "prod", package: "sales" },
            { environment: "prod", package: "broken" },
         ],
      });
      expect(failed.isError).toBe(false);
      expect(failed.payload.packages).toEqual([
         expect.objectContaining({ environment: "prod", package: "sales" }),
      ]);
      expect(failed.payload.warnings).toContain(
         "A package failed to load and is not listed: prod/broken. list_packages and get_status say why.",
      );
   });

   it("refuses several scopes when none of the packages they name is serving, as it refuses one", async () => {
      const store = storeOf({
         prod: {
            packages: [{ name: "sales" }],
            failed: { broken: "Compile failed" },
            loading: ["warming"],
         },
      });
      const out = await call(store, {
         search_targets: [{ target_type: "measure", search_text: "revenue" }],
         scopes: [
            { environment: "prod", package: "broken" },
            { environment: "prod", package: "warming" },
         ],
      });
      expect(out.isError).toBe(true);
      expect(out.payload.error).toBe(
         'Invalid scopes: no package these scopes name is serving: prod/broken failed to load; prod/warming is still loading. list_packages and get_status say why. Fix: name one package list_packages lists as loaded, e.g. [{"environment": "<environment>", "package": "<package>"}].',
      );
   });

   it("refuses several scopes on a listing, or several entries for one package", async () => {
      const listing = await call(TWO_ENVS, {
         scopes: [
            { environment: "prod", package: "sales" },
            { environment: "prod", package: "finance" },
         ],
      });
      expect(listing.isError).toBe(true);
      expect(listing.payload.error).toContain(
         "Invalid scopes: a listing takes one scopes entry, and this call sends 2.",
      );
      const onePackage = await call(TWO_ENVS, {
         search_targets: [{ target_type: "measure", search_text: "revenue" }],
         scopes: [
            { environment: "prod", package: "sales", source: "orders" },
            { environment: "prod", package: "sales", source: "refunds" },
         ],
      });
      expect(onePackage.isError).toBe(true);
      expect(onePackage.payload.error).toContain(
         "Invalid scopes: a search takes one scopes entry for its package, and this call sends 2.",
      );
   });

   it("still refuses a search when no package is in reach", async () => {
      const { isError, payload } = await call(
         storeOf({ empty: { packages: [] } }),
         { search_targets: [{ target_type: "measure", search_text: "x" }] },
      );
      expect(isError).toBe(true);
      expect(payload.error).toContain(
         "A search needs one package, and this server serves none.",
      );
   });

   it("refuses an environment that is not served, naming those that are", async () => {
      const { isError, payload } = await call(TWO_ENVS, {
         environment: "staging",
      });
      expect(isError).toBe(true);
      expect(payload.error).toContain(
         'Invalid environment: "staging" is not served here. Fix: use one of prod, dev, empty, or omit environment to list them.',
      );
   });

   it("refuses an offset on a listing of environments, and on a listing of packages", async () => {
      expect((await call(TWO_ENVS, { offset: 5 })).payload.error).toContain(
         "Invalid offset: a listing of environments is not paged",
      );
      expect(
         (await call(TWO_ENVS, { environment: "prod", offset: 5 })).payload
            .error,
      ).toContain("Invalid offset: a listing of packages is not paged");
      // entity_offset too: refused, not silently ignored.
      expect(
         (await call(TWO_ENVS, { entity_offset: 5 })).payload.error,
      ).toContain(
         "Invalid entity_offset: a listing of environments is not paged",
      );
      expect(
         (await call(TWO_ENVS, { environment: "prod", entity_offset: 5 }))
            .payload.error,
      ).toContain("Invalid entity_offset: a listing of packages is not paged");
   });

   it("keeps offset when it enters the lone package, so its pages can be read", async () => {
      // One package with more sources than a page.
      const store = storeOf({ prod: { packages: [{ name: "sales" }] } });
      const page = async (offset?: number) =>
         (
            await call(store, {
               search_targets: [{ target_type: "source" }],
               limit: 1,
               ...(offset !== undefined ? { offset } : {}),
            })
         ).payload;
      const first = await page();
      expect(first.returned).toBe(1);
      expect(first.warnings[0]).toBe(
         "This server serves one package, so this call entered prod/sales, and lists what the targets name in it. Name it in scopes from now on.",
      );
      // The response's next_offset, sent back, reads past the first page.
      const second = await page(1);
      expect(second.returned).toBe(0);
      expect(second.next_offset).toBeUndefined();
   });

   it("names failed packages when it enters the lone package", async () => {
      const store = storeOf({
         prod: {
            packages: [{ name: "sales" }],
            failed: { broken: "Compile failed" },
         },
      });
      const outcome = await resolveLevel({}, store);
      expect(outcome.kind === "scoped" && outcome.warnings).toEqual([
         "This server serves one package, so this call entered prod/sales, and lists its sources. Name it in scopes from now on.",
         "A package failed to load and is not listed: prod/broken. list_packages and get_status say why.",
      ]);
   });

   it("enters the lone package for a listing when the rest of the server could not be read, and names what is missing", async () => {
      const store = storeOf({
         prod: { packages: [{ name: "sales" }], loading: ["fresh"] },
         bad: { packages: [], throws: "bucket unreachable" },
      });
      const outcome = await resolveLevel({}, store);
      expect(outcome.kind === "scoped" && outcome.warnings).toEqual([
         "This server serves one package, so this call entered prod/sales, and lists its sources. Name it in scopes from now on.",
         "Environment bad's packages could not be listed: bucket unreachable. Its packages are not missing; the read failed.",
         "prod/fresh is still loading and not listed yet. Ask again in a moment.",
      ]);
   });

   it("does not search the lone package that loaded while the rest of the server is unread or loading: it lists it, searching nothing", async () => {
      const search = {
         search_targets: [{ target_type: "measure", search_text: "revenue" }],
      };
      const answer = async (
         store: EnvironmentCatalog,
         params: Record<string, unknown>,
      ) => {
         const spy = spiedRetrieval(store);
         const out = await handlerFor(store, spy.retrieval)(params);
         expect(out.isError ?? false).toBe(false);
         expect(spy.searches).toBe(0);
         expect(spy.indexReads).toBe(0);
         return JSON.parse(out.content[0].resource!.text);
      };
      // Another environment could not be read: the same answer as a search
      // with several packages in reach, with the one that loaded.
      const unreadable = await answer(
         storeOf({
            prod: { packages: [{ name: "sales" }] },
            bad: { packages: [], throws: "bucket unreachable" },
         }),
         search,
      );
      expect(unreadable).toMatchObject({
         sources: [],
         listing: "packages",
         packages: [{ environment: "prod", package: "sales" }],
         total_available: 1,
         returned: 1,
      });
      expect(unreadable.warnings).toEqual([
         'Search requires a package scope. Call get_context again with the same search_targets and `scopes` set to the package from this list that holds the data, e.g. [{"environment": "prod", "package": "sales"}]. Nothing was searched: this server serves 1 package.',
         "Environment bad's packages could not be listed: bucket unreachable. Its packages are not missing; the read failed.",
      ]);
      // A package still on its first load, server-wide and in a named
      // environment.
      const loadingStore = () =>
         storeOf({
            prod: { packages: [{ name: "sales" }], loading: ["fresh"] },
         });
      const loading = await answer(loadingStore(), search);
      expect(loading.listing).toBe("packages");
      expect(loading.warnings).toEqual([
         'Search requires a package scope. Call get_context again with the same search_targets and `scopes` set to the package from this list that holds the data, e.g. [{"environment": "prod", "package": "sales"}]. Nothing was searched: this server serves 1 package.',
         "prod/fresh is still loading and not listed yet. Ask again in a moment.",
      ]);
      const inEnvironment = await answer(loadingStore(), {
         ...search,
         environment: "prod",
      });
      expect(inEnvironment.listing).toBe("packages");
      expect(inEnvironment.warnings[0]).toEndWith(
         'Nothing was searched: environment "prod" serves 1 package.',
      );
      // The same answer as with two packages loaded and one loading.
      const two = await answer(
         storeOf({
            prod: {
               packages: [{ name: "sales" }, { name: "finance" }],
               loading: ["fresh"],
            },
         }),
         search,
      );
      expect(two.listing).toBe("packages");
      expect(two.warnings.slice(1)).toEqual([
         "prod/fresh is still loading and not listed yet. Ask again in a moment.",
      ]);
      // Named in scopes, the same search runs.
      const named = await resolveLevel(
         {
            ...search,
            scopes: [{ environment: "prod", package: "sales" }],
         } as never,
         loadingStore(),
      );
      expect(named.kind).toBe("scoped");
   });

   it("refuses a search on an environment whose packages could not be listed, saying so", async () => {
      const { isError, payload } = await call(
         storeOf({
            prod: { packages: [{ name: "a" }, { name: "b" }] },
            bad: { packages: [], throws: "bucket unreachable" },
         }),
         {
            environment: "bad",
            search_targets: [{ target_type: "measure", search_text: "x" }],
         },
      );
      expect(isError).toBe(true);
      expect(payload.error).toContain(
         'environment "bad" has none to search: its packages could not be listed: bucket unreachable.',
      );
   });

   it("does not repeat the stale note for the package it entered", async () => {
      const store = storeOf({
         prod: { packages: [{ name: "sales" }], stale: { sales: "boom" } },
         dev: { packages: [], stale: {} },
      });
      const outcome = await resolveLevel({}, store);
      expect(outcome.kind === "scoped" && outcome.warnings).toEqual([
         "This server serves one package, so this call entered prod/sales, and lists its sources. Name it in scopes from now on.",
      ]);
   });

   it("names other environments' failures when one environment holds every package", async () => {
      const store = storeOf({
         prod: { packages: [{ name: "a" }, { name: "b" }] },
         other: { packages: [], failed: { gone: "Compile failed" } },
      });
      const { payload } = await call(store, {});
      expect(payload.listing).toBe("packages");
      expect(payload.warnings).toEqual([
         "Only environment prod has packages that loaded, so this lists its packages. Name it in environment from now on.",
         "A package failed to load and is not listed: other/gone. list_packages and get_status say why.",
      ]);
   });

   it("refuses a search naming an environment with no package that loaded, rather than listing it", async () => {
      const { isError, payload } = await call(TWO_ENVS, {
         environment: "empty",
         search_targets: [{ target_type: "measure", search_text: "revenue" }],
      });
      expect(isError).toBe(true);
      expect(payload.error).toContain(
         'A search needs one package, and environment "empty" has none to search: it serves no package that loaded.',
      );
   });
});

describe("get_context naming a package with no targets", () => {
   it("lists the package's sources, with package_info, without reading the rest of the server", async () => {
      // Listing environments throws: a call that names its package never asks.
      const store = storeOf(
         {
            prod: {
               packages: [
                  {
                     name: "sales",
                     description: "Orders and revenue.\nMore detail.",
                  },
               ],
            },
         },
         { catalogThrows: true },
      );
      const { isError, payload } = await call(store, {
         scopes: [{ environment: "prod", package: "sales" }],
      });
      expect(isError).toBe(false);
      expect(payload.package_info).toEqual({
         environment: "prod",
         package: "sales",
         description: "Orders and revenue.\nMore detail.",
      });
      expect(payload.sources).toHaveLength(1);
   });

   it("lists a source's fields, without package_info", async () => {
      const { payload } = await call(TWO_ENVS, {
         scopes: [{ environment: "prod", package: "sales", source: "orders" }],
      });
      expect(payload.package_info).toBeUndefined();
      expect(
         payload.sources[0].entities.map((e: { name: string }) => e.name),
      ).toEqual(["order_count", "status"]);
   });

   it("cuts a description too long to send beside the sources to its one-line summary", async () => {
      const long = `Line one.\n${"x".repeat(20_000)}`;
      const store = storeOf({
         prod: {
            packages: [{ name: "sales", description: long }, { name: "b" }],
         },
      });
      const { payload } = await call(store, {
         scopes: [{ environment: "prod", package: "sales" }],
      });
      expect(payload.package_info).toEqual({
         environment: "prod",
         package: "sales",
         one_line_summary: "Line one.",
      });
      expect(payload.warnings.join(" ")).toContain(
         "too long to send beside its sources",
      );
   });

   it("refuses an environment that contradicts the scope", async () => {
      const { isError, payload } = await call(TWO_ENVS, {
         environment: "dev",
         scopes: [{ environment: "prod", package: "sales" }],
      });
      expect(isError).toBe(true);
      expect(payload.error).toContain(
         'Invalid environment: "dev" contradicts scopes[0].environment "prod".',
      );
   });
});

describe("oneLineSummary, shared with a source's card", () => {
   it("takes the first sentence of the first non-empty line, and cuts a long one", () => {
      expect(oneLineSummary("\n  First line.  \nSecond.")).toBe("First line.");
      expect(oneLineSummary("Orders and revenue. Covers 2020 onward.")).toBe(
         "Orders and revenue.",
      );
      expect(oneLineSummary("")).toBeUndefined();
      const long = `${"word ".repeat(30)}end`;
      const cut = oneLineSummary(long)!;
      expect(cut.endsWith("word…")).toBe(true);
      expect(cut.length).toBeLessThanOrEqual(121);
   });
});
