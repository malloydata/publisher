// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   createTempModel,
   seededDuckdb,
   writeTempPackage,
} from "../test_helpers/temp_package";
import { registerExtractRerooter } from "./extracts/extract_rerooter";
import { Model } from "./model";
import {
   dropModelReadCaches,
   heldModelReadCachesForTesting,
   MODEL_READ_IDLE_MS,
   ModelReadCache,
   setModelReadKeepPolicy,
   setModelReadVerifyForTesting,
   sweepModelReadCachesForTesting,
} from "./model_read_cache";
import { PackageModelPolicy } from "./model_policy";

const ADDRESS = "orders__x0123456789abcdef";

const MODEL = `##! experimental.access_modifiers
source: orders is duckdb.table('${ADDRESS}') extend {
   measure: n is count()
}
source: items is duckdb.table('${ADDRESS}')
export { orders }
`;

const SEED = `CREATE TABLE ${ADDRESS} AS SELECT 1 AS id`;

/** The served modelDef text, which the API's CompiledModel schema does not name. */
const modelDefOf = (read: unknown) => (read as { modelDef: string }).modelDef;

/** A stand-in extract binder whose lists a test changes in place. */
function standInBinder() {
   const own: { address: string; declared: string }[] = [];
   const views: {
      sourceName: string;
      viewName: string;
      generatedQuery: string;
   }[] = [];
   return {
      own,
      views,
      binder: {
         ownTargetNames: () => own.map((t) => ({ ...t })),
         viewTargets: () => views.map((v) => ({ ...v })),
      },
   };
}

describe("a model read kept while its inputs stay the same", () => {
   let temp: Awaited<ReturnType<typeof createTempModel>>;

   beforeAll(async () => {
      // The specs preload turns this on; these tests count misses themselves.
      setModelReadVerifyForTesting(false);
      temp = await createTempModel({ "m.malloy": MODEL }, "m.malloy", {
         duckdb: await seededDuckdb(SEED),
      });
   });

   afterAll(async () => {
      setModelReadVerifyForTesting(true);
      dropModelReadCaches();
      await temp.cleanup();
   });

   it("answers a repeat read with the read it kept", async () => {
      const first = await temp.model.getModel();
      expect(await temp.model.getModel()).toBe(first);
      expect(Object.isFrozen(first)).toBe(true);
   });

   it("reads again when the package's extracts are named differently, and names them as bound now", async () => {
      const stand = standInBinder();
      const config = new Map<string, Connection>();
      registerExtractRerooter(config, stand.binder as never);
      temp.model.setServedCopyContext(temp.dir, config as never);
      const unbound = modelDefOf(await temp.model.getModel());
      expect(unbound).not.toContain(ADDRESS);
      expect(unbound).not.toContain("credible.orders");

      stand.own.push({ address: ADDRESS, declared: "credible.orders" });
      const bound = modelDefOf(await temp.model.getModel());
      expect(bound).toContain("credible.orders");
      expect(bound).not.toContain(ADDRESS);

      stand.own[0] = { address: ADDRESS, declared: "credible.orders_v2" };
      expect(modelDefOf(await temp.model.getModel())).toContain(
         "credible.orders_v2",
      );
   });

   it("reads again when a view target is added", async () => {
      const stand = standInBinder();
      stand.own.push({ address: ADDRESS, declared: "credible.orders" });
      const config = new Map<string, Connection>();
      registerExtractRerooter(config, stand.binder as never);
      temp.model.setServedCopyContext(temp.dir, config as never);
      const before = modelDefOf(await temp.model.getModel());
      expect(before).toContain('"name":"orders"');

      // A generated query's name stands in for the text a view target re-roots.
      stand.views.push({
         sourceName: "shown",
         viewName: "as_view",
         generatedQuery: '"name":"orders"',
      });
      const after = modelDefOf(await temp.model.getModel());
      expect(after).not.toContain('"name":"orders"');
      expect(after).toContain("shown.as_view");
   });
});

describe("a model read kept under a package's curation", () => {
   let model: Model;
   let policy: PackageModelPolicy;
   let cleanup: () => Promise<void>;

   beforeAll(async () => {
      setModelReadVerifyForTesting(false);
      const duckdb = await seededDuckdb(SEED);
      const written = writeTempPackage({ "m.malloy": MODEL });
      policy = new PackageModelPolicy();
      model = await Model.create(
         "pkg",
         written.dir,
         "m.malloy",
         new Map<string, Connection>([["duckdb", duckdb]]),
         { policy: policy.forModel("m.malloy") },
      );
      cleanup = async () => {
         await duckdb.close();
         written.cleanup();
      };
   });

   afterAll(async () => {
      setModelReadVerifyForTesting(true);
      dropModelReadCaches();
      await cleanup();
   });

   it("reads again when a reload turns curation on, and shows only what is exported", async () => {
      const names = async () =>
         ((await model.getModel()).sources ?? []).map((s) => s.name).sort();
      expect(await names()).toEqual(["items", "orders"]);
      policy.setDiscoveryCuration(true);
      expect(await names()).toEqual(["orders"]);
      policy.setDiscoveryCuration(false);
      expect(await names()).toEqual(["items", "orders"]);
   });
});

describe("the kept model reads give their memory back", () => {
   // These count builds; the specs preload's check would add one per hit.
   beforeAll(() => setModelReadVerifyForTesting(false));
   afterAll(() => setModelReadVerifyForTesting(true));

   it("drops a read no read has used for the idle time, and keeps one that was used", () => {
      const idle = new ModelReadCache<{ v: number }>();
      const used = new ModelReadCache<{ v: number }>();
      idle.read("k", () => ({ v: 1 }), 0);
      used.read("k", () => ({ v: 2 }), 0);
      used.read("k", () => ({ v: 2 }), MODEL_READ_IDLE_MS - 1);
      expect(sweepModelReadCachesForTesting(MODEL_READ_IDLE_MS)).toBe(1);
      let computed = 0;
      idle.read(
         "k",
         () => {
            computed++;
            return { v: 1 };
         },
         MODEL_READ_IDLE_MS,
      );
      used.read(
         "k",
         () => {
            computed++;
            return { v: 2 };
         },
         MODEL_READ_IDLE_MS,
      );
      expect(computed).toBe(1);
      dropModelReadCaches();
   });

   it("drops every kept read when memory runs short, and holds none after", () => {
      const a = new ModelReadCache<{ v: number }>();
      const b = new ModelReadCache<{ v: number }>();
      a.read("k", () => ({ v: 1 }));
      b.read("k", () => ({ v: 2 }));
      expect(heldModelReadCachesForTesting()).toBeGreaterThanOrEqual(2);
      expect(dropModelReadCaches()).toBeGreaterThanOrEqual(2);
      expect(heldModelReadCachesForTesting()).toBe(0);
      let computed = 0;
      a.read("k", () => {
         computed++;
         return { v: 1 };
      });
      expect(computed).toBe(1);
      dropModelReadCaches();
   });

   it("keeps nothing new while memory stays short, and still serves what it kept", () => {
      let short = false;
      setModelReadKeepPolicy(() => !short);
      try {
         const kept = new ModelReadCache<{ v: number }>();
         const fresh = new ModelReadCache<{ v: number }>();
         const value = kept.read("k", () => ({ v: 1 }));
         short = true;
         let computed = 0;
         const build = () => {
            computed++;
            return { v: 2 };
         };
         expect(kept.read("k", build)).toBe(value);
         expect(fresh.read("k", build)).toEqual({ v: 2 });
         fresh.read("k", build);
         expect(computed).toBe(2);
         // A new key under pressure drops the old value and keeps neither.
         kept.read("other", build);
         expect(heldModelReadCachesForTesting()).toBe(0);
         short = false;
         fresh.read("k", build);
         fresh.read("k", build);
         expect(computed).toBe(4);
      } finally {
         setModelReadKeepPolicy(() => true);
         dropModelReadCaches();
      }
   });

   it("keeps one read per model: a new key replaces the old", () => {
      const cache = new ModelReadCache<{ v: string }>();
      cache.read("a", () => ({ v: "a" }));
      expect(cache.read("b", () => ({ v: "b" }))).toEqual({ v: "b" });
      let computed = 0;
      cache.read("a", () => {
         computed++;
         return { v: "a" };
      });
      expect(computed).toBe(1);
      dropModelReadCaches();
   });

   it("with verify on, throws on a hit whose fresh read differs", () => {
      setModelReadVerifyForTesting(true);
      const cache = new ModelReadCache<{ v: number }>();
      let v = 0;
      cache.read("k", () => ({ v: v++ }));
      expect(() => cache.read("k", () => ({ v: v++ }))).toThrow(
         /missing from the key/,
      );
      setModelReadVerifyForTesting(false);
      dropModelReadCaches();
   });
});
