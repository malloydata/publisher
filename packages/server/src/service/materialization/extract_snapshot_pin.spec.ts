// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Extract generations are pinned with the database tables: the snapshot a
 * query pins holds the generations bound when it was made, a later bind
 * makes a new snapshot without moving that one, and a query reads the
 * pinned generations (`withPinnedExtracts`) for every statement.
 */

import { describe, expect, it } from "bun:test";
import {
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";
import {
   pinnedExtractEntries,
   withPinnedExtracts,
} from "../extracts/extract_binding";
import { BindingLifecycle } from "./binding_lifecycle";
import type { ManifestEntry } from "./domain/types";
import { PlanLifecycle } from "./plan_lifecycle";

const ADDRESS = "t__x0123456789abcdef";

const generation = (n: number): Record<string, ManifestEntry> => ({
   [ADDRESS]: {
      sourceEntityId: ADDRESS,
      physicalTableName: `${ADDRESS}__g${n}`,
      destination: "lake",
      dataAsOf: "2026-01-01T00:00:00.000Z",
      extract: { target: "t", address: ADDRESS, generation: n },
   } as unknown as ManifestEntry,
});

async function lifecycle(): Promise<BindingLifecycle> {
   const held: { binding?: BindingLifecycle } = {};
   const owner = {
      packageName: () => "pkg",
      versionId: () => undefined,
      metadata: () => ({}) as never,
      buildPlanPackage: {} as never,
   };
   const plan = new PlanLifecycle(owner, () => held.binding?.publish());
   await plan.load(okWorkerPlan(makePlanOutcome({ plan: makeBuildPlan() })));
   const models = new Map();
   const binding = new BindingLifecycle({
      owner: {
         packageName: () => "pkg",
         versionId: () => undefined,
         models: () => models,
         packagePath: () => "/pkg",
         malloyConfig: () => ({}) as never,
      },
      plan,
      mode: () => "local",
      columns: { readDatabase: async () => new Map() },
   });
   held.binding = binding;
   return binding;
}

const generationsOf = (entries: readonly ManifestEntry[] | undefined) =>
   (entries ?? []).map((e) => e.extract?.generation);

describe("extract generations in the snapshot", () => {
   it("holds the bound generations, and a bind does not move a pinned snapshot", async () => {
      const binding = await lifecycle();
      await binding.bindCompiled({ extracts: generation(1) });
      const pinned = binding.servedSnapshot();
      expect(generationsOf(pinned.extracts)).toEqual([1]);
      await binding.bindCompiled({ extracts: generation(2) });
      expect(generationsOf(pinned.extracts)).toEqual([1]);
      expect(generationsOf(binding.servedSnapshot().extracts)).toEqual([2]);
      expect(generationsOf(binding.boundExtractEntries())).toEqual([2]);
   });

   it("is the same snapshot while nothing changes", async () => {
      const binding = await lifecycle();
      await binding.bindCompiled({ extracts: generation(1) });
      expect(binding.snapshot()).toBe(binding.snapshot());
   });

   it("runs a query's statements over the pinned generations", async () => {
      const pinned = Object.values(generation(3));
      const seen = await withPinnedExtracts(pinned, async () => {
         await Promise.resolve();
         return pinnedExtractEntries();
      });
      expect(seen).toBe(pinned);
      expect(pinnedExtractEntries()).toBeUndefined();
      // A snapshot that holds no extract entries pins none.
      expect(
         await withPinnedExtracts(undefined, async () =>
            pinnedExtractEntries(),
         ),
      ).toBeUndefined();
   });
});
