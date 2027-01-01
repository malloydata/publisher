// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's extract plan carries, on each extract, the `## query_metadata`
 * of the file that declares it, as a query against that file reads it, and
 * never another file's: its build's origin reads layer it over the
 * package's (run/extract_build.ts).
 */
import { describe, expect, it } from "bun:test";
import type { PlannedExtract } from "../materialization/domain/extract_generation";
import { registerExtractRerooter } from "../extracts/extract_rerooter";
import { Package } from "./package";

function plannedIn(
   modelPath: string,
   queryName: string,
   names: { sourceName?: string; runTargetSource?: string } = {},
): PlannedExtract {
   return { modelPath, queryName, ...names } as PlannedExtract;
}

interface Declared {
   model: Record<string, string> | null;
   sources?: Record<string, Record<string, string>>;
}

/** The plan `refreshExtracts` makes over these files' declarations. */
async function planOver(
   declared: Record<string, Declared>,
   planned: PlannedExtract[],
): Promise<readonly PlannedExtract[]> {
   const config = {};
   registerExtractRerooter(config, {
      planExtracts: async () => planned,
      // What a planning is made over (`Package.refreshExtracts`).
      configuredConnections: () => [],
   } as never);
   let plan: readonly PlannedExtract[] = [];
   const pkg = Object.create(Package.prototype) as Package;
   Object.assign(pkg, {
      malloyConfig: config,
      models: new Map(
         Object.entries(declared).map(([modelPath, d]) => [
            modelPath,
            {
               getPath: () => modelPath,
               getDeclaredQueryMetadata: () => d.model,
               getDeclaredSourceQueryMetadata: () =>
                  Object.entries(d.sources ?? {}).map(
                     ([sourceName, queryMetadata]) => ({
                        sourceName,
                        queryMetadata,
                     }),
                  ),
            },
         ]),
      ),
      packageMetadata: {},
      allMaterialization: {
         plan: {
            refreshExtractPlan: async (
               make: () => Promise<readonly PlannedExtract[]>,
            ) => {
               plan = await make();
            },
         },
      },
      refreshExtractStatuses: async () => {},
   });
   await pkg.refreshExtracts();
   return plan;
}

describe("a package's extract plan", () => {
   it("carries each extract's own file's ## query_metadata, and no other file's", async () => {
      const plan = await planOver(
         {
            "a.malloy": { model: { team: "a", surface: "marts" } },
            "b.malloy": { model: { team: "b" } },
            "c.malloy": { model: null },
         },
         [
            plannedIn("a.malloy", "a_extract"),
            plannedIn("b.malloy", "b_extract"),
            plannedIn("c.malloy", "c_extract"),
         ],
      );
      expect(
         plan.map((p) => [p.queryName, p.modelQueryMetadata ?? null]),
      ).toEqual([
         ["a_extract", { team: "a", surface: "marts" }],
         ["b_extract", { team: "b" }],
         ["c_extract", null],
      ]);
   });

   it("carries the #@ query_metadata of the source it reads, a named query's run-target source included, and no other source's", async () => {
      const plan = await planOver(
         {
            "a.malloy": {
               model: null,
               sources: { orders: { tier: "gold" }, users: { tier: "pii" } },
            },
            "b.malloy": { model: null, sources: { orders: { tier: "b" } } },
         },
         [
            plannedIn("a.malloy", "orders", { sourceName: "orders" }),
            plannedIn("a.malloy", "orders.by_day", { sourceName: "orders" }),
            // `query: q is orders -> { … }` and `query: q2 is users -> v`:
            // the source each compiled query reads, as a queryName run's.
            plannedIn("a.malloy", "q", { runTargetSource: "orders" }),
            plannedIn("a.malloy", "q2", { runTargetSource: "users" }),
            plannedIn("a.malloy", "sql_query"),
            plannedIn("b.malloy", "events", { sourceName: "events" }),
         ],
      );
      expect(
         plan.map((p) => [p.queryName, p.sourceQueryMetadata ?? null]),
      ).toEqual([
         ["orders", { tier: "gold" }],
         ["orders.by_day", { tier: "gold" }],
         ["q", { tier: "gold" }],
         ["q2", { tier: "pii" }],
         ["sql_query", null],
         ["events", null],
      ]);
   });

   it("carries none for an extract whose file serves no model", async () => {
      const plan = await planOver({ "a.malloy": { model: { team: "a" } } }, [
         plannedIn("gone.malloy", "orphan"),
      ]);
      expect(plan[0].modelQueryMetadata).toBeUndefined();
   });
});
