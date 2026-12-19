// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Extract generations are pinned with the database tables: the snapshot a
 * query pins holds the generations bound when it was made, a later bind
 * makes a new snapshot without moving that one, and a query reads the
 * pinned generations (`withPinnedExtracts`) for every statement.
 */

import { describe, expect, it, spyOn } from "bun:test";
import { resetDeprecatedUsageMetricsForTest } from "../../deprecations/deprecated_usage_metrics";
import { logger } from "../../logger";
import { startMetricsHarness } from "../../test_helpers/metrics_harness";
import { ExtractBinder } from "../extracts/extract_binding";
import {
   makeBuildPlan,
   makePlanOutcome,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";
import {
   pinnedExtractEntries,
   withPinnedExtracts,
} from "../extracts/extract_pin";
import { BindingLifecycle } from "./binding_lifecycle";
import type { ManifestEntry } from "./domain/types";
import { extractEntriesOf, makeSnapshot, pin } from "./domain/binding";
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

/**
 * A loaded model as a commit drives it, every call a no-op but the served
 * copy's compile, which runs `prepare` (default: nothing).
 */
function fakeModel(hooks: {
   prepare?: () => Promise<void>;
   stale?: () => boolean;
}): unknown {
   return new Proxy(
      {},
      {
         get: (_, name) => {
            if (name === "then") return undefined;
            if (
               name === "prepareServedCopyOver" ||
               name === "prepareServedCopy"
            )
               return () => hooks.prepare?.() ?? Promise.resolve();
            if (name === "servedCopyStale")
               return () => hooks.stale?.() ?? false;
            return () => undefined;
         },
      },
   );
}

/** A promise and its resolver. */
function deferred(): { promise: Promise<void>; resolve: () => void } {
   let resolve!: () => void;
   const promise = new Promise<void>((r) => (resolve = r));
   return { promise, resolve };
}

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

async function lifecycle(
   models: Map<string, unknown> = new Map(),
): Promise<BindingLifecycle> {
   const held: { binding?: BindingLifecycle } = {};
   const owner = {
      packageName: () => "pkg",
      versionId: () => undefined,
      metadata: () => ({}) as never,
      buildPlanPackage: {} as never,
   };
   const plan = new PlanLifecycle(owner, () => held.binding?.publish());
   await plan.load(okWorkerPlan(makePlanOutcome({ plan: makeBuildPlan() })));
   const binding = new BindingLifecycle({
      owner: {
         packageName: () => "pkg",
         versionId: () => undefined,
         models: () => models as never,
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

/** A query's pin over a snapshot holding `entries` as its extract generations. */
const pinExtracts = (entries: readonly ManifestEntry[] | undefined) =>
   pin(
      makeSnapshot([], {}, undefined, undefined, undefined, entries),
      new Date(),
   );

const generationsOf = (entries: readonly ManifestEntry[] | undefined) =>
   (entries ?? []).map((e) => e.extract?.generation);

describe("extract generations in the snapshot", () => {
   it("holds the bound generations, and a bind does not move a pinned snapshot", async () => {
      const binding = await lifecycle();
      await binding.bindCompiled({ extracts: generation(1) });
      const pinned = binding.servedSnapshot();
      expect(generationsOf(extractEntriesOf(pinned))).toEqual([1]);
      await binding.bindCompiled({ extracts: generation(2) });
      expect(generationsOf(extractEntriesOf(pinned))).toEqual([1]);
      expect(generationsOf(extractEntriesOf(binding.servedSnapshot()))).toEqual(
         [2],
      );
      expect(generationsOf(binding.boundExtractEntries())).toEqual([2]);
   });

   it("reads an entry whose host sent only extract.generation, logging it once per lineage across binds and a reload, and counting each bind", async () => {
      const harness = await startMetricsHarness();
      resetDeprecatedUsageMetricsForTest();
      const warn = spyOn(logger, "warn");
      const code = "deprecated-extract-generation-entry";
      const logged = () =>
         warn.mock.calls.filter(
            (call) =>
               ((call as unknown[])[1] as { code?: string } | undefined)
                  ?.code === code,
         );
      try {
         const first = await lifecycle();
         await first.bindCompiled({ extracts: generation(1) });
         await first.bindCompiled({ extracts: generation(1) });
         // A reload: a new lifecycle over the same package's files.
         const reloaded = await lifecycle();
         await reloaded.bindCompiled({ extracts: generation(1) });
         expect(generationsOf(reloaded.boundExtractEntries())).toEqual([1]);
         expect(logged()).toHaveLength(1);
         expect(String((logged()[0] as unknown[])[0])).toContain(
            "the host should send the entry's generation as top-level generation",
         );
         expect(
            await harness.collectCounter("publisher_deprecated_usage_total", {
               feature: "extract_generation_entry",
            }),
         ).toBe(3);
         // An entry that names generation is neither logged nor counted.
         const top = Object.fromEntries(
            Object.entries(generation(2)).map(([k, e]) => [
               k,
               { ...e, generation: 2 },
            ]),
         );
         await reloaded.bindCompiled({ extracts: top });
         expect(logged()).toHaveLength(1);
         expect(
            await harness.collectCounter("publisher_deprecated_usage_total", {
               feature: "extract_generation_entry",
            }),
         ).toBe(3);
      } finally {
         warn.mockRestore();
         resetDeprecatedUsageMetricsForTest();
         await harness.shutdown();
      }
   });

   it("is the same snapshot while nothing changes", async () => {
      const binding = await lifecycle();
      await binding.bindCompiled({ extracts: generation(1) });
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
      const gate = deferred();
      const compiling = deferred();
      let held = false;
      const models = new Map<string, unknown>([
         [
            "m.malloy",
            fakeModel({
               prepare: async () => {
                  if (!held) return;
                  held = false;
                  compiling.resolve();
                  await gate.promise;
               },
            }),
         ],
      ]);
      const binding = await lifecycle(models);
      const statement = binderOver(binding);
      await binding.bindCompiled({ extracts: generation(1) });
      held = true;
      // A bind that commits (its served copies compile): a query pinned
      // meanwhile reads the generation it binds.
      const committed = binding.bindCompiled({
         extracts: generation(2),
         models: "installed",
      });
      await compiling.promise;
      const reads = await withPinnedExtracts(
         pin(binding.servedSnapshot(), new Date()),
         async () => {
            const first = statement();
            gate.resolve();
            await committed;
            await binding.bindCompiled({ extracts: generation(3) });
            return [first, statement()];
         },
      );
      expect(reads).toEqual([[2], [2]]);
      expect(statement()).toEqual([3]);
   });

   it("starts a rebind a query reports outside that query's pin", async () => {
      let armed = false;
      const read: { statement?: () => (number | undefined)[] } = {};
      const done = deferred();
      let seen: (number | undefined)[] | undefined;
      const models = new Map<string, unknown>([
         [
            "m.malloy",
            fakeModel({
               stale: () => armed,
               prepare: async () => {
                  if (!armed) return;
                  armed = false;
                  seen = read.statement!();
                  done.resolve();
               },
            }),
         ],
      ]);
      const binding = await lifecycle(models);
      read.statement = binderOver(binding);
      await binding.bindCompiled({ extracts: generation(1) });
      await withPinnedExtracts(
         pin(binding.servedSnapshot(), new Date()),
         async () => {
            // A bind lands while the query runs: it still reads generation 1.
            await binding.bindCompiled({ extracts: generation(2) });
            expect(read.statement!()).toEqual([1]);
            armed = true;
            // A stored read failed: the drift handler fails it closed and
            // rebinds, over the generations bound, not the query's.
            binding.onIncompatible(["h"]);
         },
      );
      await done.promise;
      expect(seen).toEqual([2]);
   });

   it("compiles a publish a query starts over the generations bound, not its pin", async () => {
      let armed = false;
      const read: { statement?: () => (number | undefined)[] } = {};
      const done = deferred();
      let seen: (number | undefined)[] | undefined;
      const models = new Map<string, unknown>([
         [
            "m.malloy",
            fakeModel({
               prepare: async () => {
                  if (!armed) return;
                  armed = false;
                  seen = read.statement!();
                  done.resolve();
               },
            }),
         ],
      ]);
      const binding = await lifecycle(models);
      read.statement = binderOver(binding);
      await binding.bindCompiled({ extracts: generation(1) });
      await withPinnedExtracts(
         pin(binding.servedSnapshot(), new Date()),
         async () => {
            await binding.bindCompiled({ extracts: generation(2) });
            expect(read.statement!()).toEqual([1]);
            armed = true;
            binding.publish("installed");
         },
      );
      await done.promise;
      expect(seen).toEqual([2]);
   });
});
