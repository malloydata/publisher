// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Extract generations are pinned with the database tables: the snapshot a
 * query pins holds the generations bound when it was made, a later bind
 * makes a new snapshot without moving that one, and a query reads the
 * pinned generations (`withPinnedExtracts`) for every statement.
 */

import { describe, expect, it } from "bun:test";
import { boundOverPlan } from "../../test_helpers/bound_over_plan";
import { ExtractBinder } from "../extracts/extract_binding";
import { makePlanOutcome } from "../../test_helpers/materialization_test_fixtures";
import {
   pinnedExtractEntries,
   withPinnedExtracts,
} from "../extracts/extract_pin";
import { BindingLifecycle } from "./binding_lifecycle";
import type { ManifestEntry } from "./domain/types";
import { extractEntriesOf, makeSnapshot, pin } from "./domain/binding";
import { entryGeneration } from "./domain/generation";
import { PlanLifecycle } from "./plan_lifecycle";

const ADDRESS = "t__x0123456789abcdef";

const generation = (n: number): Record<string, ManifestEntry> => ({
   [ADDRESS]: {
      sourceEntityId: ADDRESS,
      physicalTableName: `${ADDRESS}__g${n}`,
      destination: "lake",
      dataAsOf: "2026-01-01T00:00:00.000Z",
      generation: n,
      extract: { target: "t", address: ADDRESS },
   } as unknown as ManifestEntry,
});

/**
 * An extract binder reading `binding`'s bound entries, as the package wires
 * it, and the generations its statements read (its private read, which
 * every statement's lookup goes through).
 */
function binderOver(binding: BindingLifecycle): () => (number | undefined)[] {
   const binder = new ExtractBinder(
      {} as never,
      {} as never,
      async () => ({}) as never,
   );
   binder.setManifestEntries(() => binding.boundExtractEntries() as never);
   const read = binder as unknown as {
      manifestEntries(): readonly ManifestEntry[];
   };
   return () => generationsOf(read.manifestEntries());
}

function lifecycle(): BindingLifecycle {
   const owner = {
      packageName: () => "pkg",
      versionId: () => undefined,
      metadata: () => ({}) as never,
      buildPlanPackage: {} as never,
   };
   return new BindingLifecycle({
      owner: {
         packageName: () => "pkg",
         versionId: () => undefined,
         models: () => new Map(),
         packagePath: () => "/pkg",
         malloyConfig: () => ({}) as never,
      },
      plan: new PlanLifecycle(owner, () => {}),
      mode: () => "local",
      columns: { readDatabase: async () => new Map() },
   });
}

const bind = (
   binding: BindingLifecycle,
   extracts: Record<string, ManifestEntry>,
) => binding.adopt(boundOverPlan(makePlanOutcome(), { extracts }));

/** A query's pin over a snapshot holding `entries` as its extract generations. */
const pinExtracts = (entries: readonly ManifestEntry[] | undefined) =>
   pin(
      makeSnapshot([], {}, undefined, undefined, undefined, entries),
      new Date(),
   );

const generationsOf = (entries: readonly ManifestEntry[] | undefined) =>
   (entries ?? []).map((e) => e.generation);

describe("extract generations in the snapshot", () => {
   it("holds the bound generations, and a bind does not move a pinned snapshot", () => {
      const binding = lifecycle();
      bind(binding, generation(1));
      const pinned = binding.servedSnapshot();
      expect(generationsOf(extractEntriesOf(pinned))).toEqual([1]);
      bind(binding, generation(2));
      expect(generationsOf(extractEntriesOf(pinned))).toEqual([1]);
      expect(generationsOf(extractEntriesOf(binding.servedSnapshot()))).toEqual(
         [2],
      );
      expect(generationsOf(binding.boundExtractEntries())).toEqual([2]);
   });

   it("reads no generation from an entry whose host sent only extract.generation", () => {
      const binding = lifecycle();
      const nestedOnly = Object.fromEntries(
         Object.entries(generation(1)).map(([k, { generation: n, ...e }]) => [
            k,
            {
               ...e,
               extract: { ...e.extract!, generation: n },
            } as ManifestEntry,
         ]),
      );
      bind(binding, nestedOnly);
      expect(
         binding.boundExtractEntries().map((e) => entryGeneration(e)),
      ).toEqual([undefined]);
   });

   it("is the same snapshot while nothing changes", () => {
      const binding = lifecycle();
      bind(binding, generation(1));
      expect(binding.snapshot()).toBe(binding.snapshot());
   });

   it("runs a query's statements over the pinned generations", async () => {
      const entries = Object.values(generation(3));
      const pinned = pinExtracts(entries);
      const seen = await withPinnedExtracts(pinned, async () => {
         await Promise.resolve();
         return pinnedExtractEntries();
      });
      expect(seen).toEqual(entries);
      expect(pinnedExtractEntries()).toBeUndefined();
      // A snapshot that holds no extract entries pins none.
      expect(
         await withPinnedExtracts(pinExtracts(undefined), async () =>
            pinnedExtractEntries(),
         ),
      ).toBeUndefined();
   });

   it("reads one generation across a query's statements, while a bind lands between them", async () => {
      const binding = lifecycle();
      const statement = binderOver(binding);
      bind(binding, generation(2));
      const reads = await withPinnedExtracts(
         pin(binding.servedSnapshot(), new Date()),
         async () => {
            const first = statement();
            await Promise.resolve();
            bind(binding, generation(3));
            return [first, statement()];
         },
      );
      expect(reads).toEqual([[2], [2]]);
      expect(statement()).toEqual([3]);
   });
});
