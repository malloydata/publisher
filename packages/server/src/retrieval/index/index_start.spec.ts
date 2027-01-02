// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * When a package's index is made: by the load, from stored rows, before the
 * package serves; in the queue for what is missing; and by the check once a
 * minute for what came due. Never by a search.
 */

import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   setSystemTime,
   spyOn,
} from "bun:test";
import { UNWANTED_KEPT_MS } from "../../storage/derived_store";
import { deleteDerivedRows } from "../../test_helpers/derived_store_fixture";
import { compileFcjFixture } from "../../test_helpers/fcj_fixture";
import { fcjValueFetcher } from "../../test_helpers/fcj_index_fixture";
import {
   callPayload,
   embedText,
   semanticHarness,
   stubEmbeddingProvider,
   type SemanticHarness,
} from "../../test_helpers/get_context_llm_harness";
import { pollUntil } from "../../test_helpers/poll";
import type { Environment } from "../../service/environment/environment";
import type { Package } from "../../service/package/package";
import type { EnvironmentCatalog } from "../../service/server_root/environment_ports";
import { registerGetContextTool } from "../../mcp/tools/get_context_tool";
import { _setEmbeddingProviderForTests } from "../llm/embedding_provider";
import type { EmbeddingModel } from "../llm/types";
import { RetrievalRegistry } from "../registry";
import { RetrievalService } from "../service";
import { PROVIDER_FAILURE_COOLDOWN_MS } from "../shared";
import { deletePackageRows } from "./purge";

const ENV = "env";
const PKG = "fixture";
const OWNER = { environmentName: ENV, packageName: PKG };
/** Marks a search's own text, which is embedded for each search. */
const QUERY = "query: ";
const DAY_MS = 24 * 60 * 60 * 1000;
const ask = {
   search_targets: [
      { target_type: "measure", search_text: "number of flights" },
      { target_type: "dimensional_value", search_text: "Denver" },
   ],
   scopes: [{ environment: ENV, package: PKG }],
};

let harness: SemanticHarness;
/** The texts embedded for an index. */
let embedded: string[];
let reads: string[];
let embeddingFails: boolean;
/** The source whose database does not answer. */
let unreadable: string | undefined;
let address: string;

beforeAll(async () => {
   harness = await semanticHarness();
});
afterAll(() => harness.close());
beforeEach(async () => {
   embedded = [];
   reads = [];
   embeddingFails = false;
   unreadable = undefined;
   address = "https://one.example.com/v1";
   const stub = stubEmbeddingProvider();
   _setEmbeddingProviderForTests({
      provider: stub.provider,
      model: stub.model,
      get address() {
         return address;
      },
      dimensions: undefined,
      maxBatch: stub.maxBatch,
      minSimilarity: stub.minSimilarity,
      queryPrefix: QUERY,
      documentPrefix: "",
      embed: async (texts: string[]) => texts.map(embedText),
      embedBatch: async (texts: string[]) => {
         if (embeddingFails) throw new Error("the provider is down");
         embedded.push(...texts.filter((text) => !text.startsWith(QUERY)));
         return texts.map(embedText);
      },
   } as unknown as Parameters<typeof _setEmbeddingProviderForTests>[0] &
      EmbeddingModel);
   await deletePackageRows(harness.catalog, ENV, PKG);
});
afterEach(() => setSystemTime());

/** One process: its own memory, over the rows every process here shares. */
function start() {
   const registry = new RetrievalRegistry();
   registry.valueFetcherOverride = async (req) => {
      reads.push(req.source);
      if (req.source === unreadable) {
         throw new Error("connect ECONNREFUSED 127.0.0.1:1");
      }
      return fcjValueFetcher(req);
   };
   let serving: Package | undefined;
   // As the server's store, which answers only once every package loaded.
   let boot = () => {};
   const booted = new Promise<void>((resolve) => (boot = resolve));
   const environment = {
      getEnvironmentName: () => ENV,
      getPackage: async () => serving,
      peekPackage: () => serving,
      getStaleCompileErrors: () => new Map(),
      listApiConnections: () => [],
   } as unknown as Environment;
   const store = {
      getEnvironment: async () => {
         await booted;
         return environment;
      },
      peekEnvironment: () => environment,
      listEnvironments: async () => [],
   } as unknown as EnvironmentCatalog;
   const service = new RetrievalService(store, harness.catalog, registry);
   let handler!: Parameters<typeof callPayload>[0];
   registerGetContextTool(
      {
         registerTool: (name: string, _config: unknown, h: typeof handler) => {
            if (name === "get_context") handler = h;
         },
      } as never,
      store,
      service,
   );
   return {
      registry,
      service,
      /** A load, up to the moment it serves. */
      async load(files?: Record<string, string>): Promise<Package> {
         const pkg = (await compileFcjFixture(files)).pkg as Package;
         await service.beforePackageServes(environment, pkg);
         return pkg;
      },
      prepare: (pkg: Package) => service.beforePackageServes(environment, pkg),
      serve(pkg: Package) {
         serving = pkg;
         boot();
         service.onPackageLoaded(ENV, pkg);
      },
      search: async () => (await callPayload(handler, ask)).payload,
      status: () => registry.engineStates.get(serving!)?.status,
      /** What the status read answers. */
      reported: () => service.status(ENV, PKG),
      /** Everything queued has run. */
      idle: () => registry.embeddingSyncQueue.enqueue(async () => {}),
   };
}

/** A process that built the index from nothing, so every row is stored. */
async function storeEverything(): Promise<void> {
   const first = start();
   first.serve(await first.load());
   expect(await pollUntil(() => first.status() === "ready", 5_000)).toBe(true);
   await first.idle();
   expect(embedded.length).toBeGreaterThan(0);
   expect(reads.sort()).toEqual(["cities", "flights"]);
   embedded = [];
   reads = [];
}

describe("a load", () => {
   it("makes the index of stored rows, so the first search is answered in full, and asks nobody", async () => {
      await storeEverything();
      const again = start();
      again.serve(await again.load());
      const answer = await again.search();
      expect(answer.retrieval).toBe("semantic");
      expect(JSON.stringify(answer.sources)).toContain("flight_count");
      await again.idle();
      expect(embedded).toEqual([]);
      expect(reads).toEqual([]);
   });

   it("queues a build once the package serves when a row is missing", async () => {
      const first = start();
      const pkg = await first.load();
      expect(embedded).toEqual([]);
      expect(reads).toEqual([]);
      first.serve(pkg);
      expect((await first.search()).retrieval).toBe("indexing");
      expect(await pollUntil(() => first.status() === "ready", 5_000)).toBe(
         true,
      );
      expect((await first.search()).retrieval).toBe("semantic");
   });

   it("sends nothing for a missing vector, and embeds only that one once the package serves", async () => {
      await storeEverything();
      let missing = false;
      await deleteDerivedRows(harness.derived, OWNER, "vector", () => {
         const first = !missing;
         missing = true;
         return first;
      });
      const server = start();
      const pkg = await server.load();
      expect(embedded).toEqual([]);
      server.serve(pkg);
      expect((await server.search()).retrieval).toBe("indexing");
      await server.idle();
      expect((await server.search()).retrieval).toBe("semantic");
      expect(embedded).toHaveLength(1);
      expect(reads).toEqual([]);
   });

   it("does not wait for a dimension that cannot be read, however often it is restarted", async () => {
      unreadable = "cities";
      const first = start();
      first.serve(await first.load());
      await first.idle();
      expect((await first.search()).retrieval).toBe("semantic");
      for (const restart of [1, 2]) {
         embedded = [];
         reads = [];
         const again = start();
         const pkg = await again.load();
         expect(reads).toEqual([]);
         again.serve(pkg);
         const answer = await again.search();
         expect([restart, answer.retrieval]).toEqual([restart, "semantic"]);
         // Tried again behind the index, the other dimension's read kept.
         await again.idle();
         expect(reads).toEqual(["cities"]);
         expect(embedded).toEqual([]);
      }
      unreadable = undefined;
      const back = start();
      back.serve(await back.load());
      await back.idle();
      reads = [];
      const last = start();
      last.serve(await last.load());
      await last.idle();
      expect(reads).toEqual([]);
   });

   it("does not wait either for one that could be read before", async () => {
      await storeEverything();
      unreadable = "cities";
      setSystemTime(new Date(Date.now() + DAY_MS + 1));
      const later = start();
      later.serve(await later.load());
      await later.idle();
      embedded = [];
      const again = start();
      again.serve(await again.load());
      expect((await again.search()).retrieval).toBe("semantic");
      await again.idle();
      expect(embedded).toEqual([]);
      unreadable = undefined;
      const back = start();
      back.serve(await back.load());
      await back.idle();
      expect(JSON.stringify((await back.search()).sources)).toContain("Denver");
   });

   it("uses values that are due at once, and reads them again though nobody searched", async () => {
      await storeEverything();
      setSystemTime(new Date(Date.now() + DAY_MS + 1));
      const later = start();
      const pkg = await later.load();
      expect(reads).toEqual([]);
      later.serve(pkg);
      expect((await later.search()).retrieval).toBe("semantic");
      await later.idle();
      expect(reads.sort()).toEqual(["cities", "flights"]);
      expect(embedded).toEqual([]);
   });

   it.each(["before the package serves", "while the load makes the index"])(
      "reads the new data of a bind that comes %s",
      async (when) => {
         await storeEverything();
         let generation = "";
         const told = new Set<(changed: ReadonlySet<string>) => void>();
         let untold = 0;
         // However many binds come, one build is queued for them.
         const bind = () => {
            generation = "g2";
            untold = 3;
         };
         const server = start();
         const pkg = (await compileFcjFixture()).pkg as Package;
         const materialization = {
            onBoundDataChanged(listener: () => void) {
               told.add(listener);
               return () => told.delete(listener);
            },
            boundDataReachesIndex: () => true,
            indexedDataIdentity: (f: { sourceName: string }) => {
               const read = f.sourceName === "cities" ? generation : "";
               // The value is looked up under the older data.
               if (when.startsWith("while") && !generation) bind();
               return read;
            },
         };
         Object.assign(pkg, {
            // As a package does, it tells of a bind when it is next read.
            materialization: () => {
               for (; untold > 0; untold--) {
                  for (const listener of told) listener(new Set(["cities"]));
               }
               return materialization;
            },
         });
         await server.prepare(pkg);
         expect(reads).toEqual([]);
         if (when.startsWith("before")) bind();
         const queued = spyOn(server.registry.embeddingSyncQueue, "enqueue");
         server.serve(pkg);
         expect(queued).toHaveBeenCalledTimes(1);
         expect((await server.search()).retrieval).toBe("semantic");
         await server.idle();
         expect(reads).toEqual(["cities"]);
         // The load's own listener is gone; the serving package's stays.
         expect(told.size).toBe(1);
      },
   );

   it("that makes no index listens for no bind afterwards", async () => {
      const told = new Set<unknown>();
      const pkg = (await compileFcjFixture()).pkg as Package;
      Object.assign(pkg, {
         materialization: () => ({
            onBoundDataChanged(listener: unknown) {
               told.add(listener);
               return () => told.delete(listener);
            },
            indexedDataIdentity: () => {
               expect(told.size).toBe(1);
               throw new Error("the plan cannot be read");
            },
         }),
      });
      await start().prepare(pkg);
      // Nothing is stored: the same for a row that is missing.
      expect(told.size).toBe(0);
   });

   it("deletes nothing for a package that then does not serve", async () => {
      await storeEverything();
      const before = (await harness.derived.rows(OWNER, "value_read")).length;
      const other = start();
      const pkg = await other.load();
      const settings = pkg.getRetrievalSettings();
      const fcj = { ...settings.fcj, values: false } as typeof settings.fcj;
      pkg.getRetrievalSettings = () => ({ ...settings, fcj });
      await other.prepare(pkg);
      const without = start();
      await without.prepare(pkg);
      await without.idle();
      const kept = async () =>
         (await harness.derived.rows(OWNER, "value_read")).length;
      expect(await kept()).toBe(before);
      without.serve(pkg);
      expect((await without.search()).retrieval).toBe("semantic");
      await without.idle();
      expect(await kept()).toBe(0);
   });
});

it("a load leaves a vector that nobody wants any more, and the package that serves deletes it", async () => {
   await storeEverything();
   const wanted = await harness.derived.rows(OWNER, "vector");
   await harness.derived.save(
      OWNER,
      "vector",
      [{ key: "unwanted", payload: wanted[0].payload }],
      Date.now() - UNWANTED_KEPT_MS - 1000,
   );
   const count = async () =>
      (await harness.derived.rows(OWNER, "vector")).length;
   const server = start();
   const pkg = await server.load();
   await server.idle();
   expect(await count()).toBe(wanted.length + 1);
   server.serve(pkg);
   await server.idle();
   expect(await count()).toBe(wanted.length);
});

describe("a search after the embedding address moved", () => {
   it("answers indexing, never a ranking with vectors of both addresses, until the index is made there", async () => {
      await storeEverything();
      const server = start();
      server.serve(await server.load());
      await server.idle();
      expect((await server.search()).retrieval).toBe("semantic");
      expect(await server.reported()).toMatchObject({
         status: "ready",
         lastSyncedAt: expect.any(String),
      });
      address = "https://two.example.com/v1";
      expect((await server.search()).retrieval).toBe("indexing");
      const moved = await server.reported();
      expect(moved).toMatchObject({ status: "indexing", embeddedRows: 0 });
      expect(moved.lastSyncedAt).toBeUndefined();
      server.service.checkIndexes();
      expect((await server.search()).retrieval).toBe("indexing");
      await server.idle();
      expect((await server.search()).retrieval).toBe("semantic");
      // Put back: those vectors are stored, but the index in memory is the other's.
      address = "https://one.example.com/v1";
      expect((await server.search()).retrieval).toBe("indexing");
   });

   it("answers the error while the build there fails", async () => {
      await storeEverything();
      const server = start();
      server.serve(await server.load());
      await server.idle();
      address = "https://two.example.com/v1";
      embeddingFails = true;
      server.service.checkIndexes();
      await server.idle();
      embeddingFails = false;
      expect((await server.search()).retrieval).toBe("error");
      expect((await server.reported()).status).toBe("error");
      setSystemTime(new Date(Date.now() + PROVIDER_FAILURE_COOLDOWN_MS + 1));
      server.service.checkIndexes();
      await server.idle();
      expect((await server.search()).retrieval).toBe("semantic");
   });
});

describe("the check", () => {
   it("tries a failed build again after its cool-down, which a search does not", async () => {
      embeddingFails = true;
      const server = start();
      server.serve(await server.load());
      expect(await pollUntil(() => server.status() === "error", 5_000)).toBe(
         true,
      );
      embeddingFails = false;
      server.service.checkIndexes();
      expect(server.status()).toBe("error");

      setSystemTime(new Date(Date.now() + PROVIDER_FAILURE_COOLDOWN_MS + 1));
      expect((await server.search()).retrieval).toBe("error");
      await server.idle();
      expect(server.status()).toBe("error");

      server.service.checkIndexes();
      await server.idle();
      expect((await server.search()).retrieval).toBe("semantic");
   });

   it("reads due values again only for a package that was searched", async () => {
      await storeEverything();
      const server = start();
      server.serve(await server.load());
      await server.idle();
      setSystemTime(new Date(Date.now() + DAY_MS + 1));
      server.service.checkIndexes();
      await server.idle();
      expect(reads).toEqual([]);

      await server.search();
      await server.idle();
      expect(reads).toEqual([]);
      server.service.checkIndexes();
      await server.idle();
      expect(reads.sort()).toEqual(["cities", "flights"]);
   });

   it("builds again when the embedding address moved", async () => {
      await storeEverything();
      const server = start();
      server.serve(await server.load());
      await server.idle();
      address = "https://two.example.com/v1";
      server.service.checkIndexes();
      await server.idle();
      const texts = embedded.length;
      expect(texts).toBeGreaterThan(0);
      server.service.checkIndexes();
      await server.idle();
      expect(embedded.length).toBe(texts);
   });

   it("leaves a package that no longer serves alone", async () => {
      embeddingFails = true;
      const server = start();
      const old = await server.load();
      server.serve(old);
      await server.idle();
      embeddingFails = false;
      const next = await server.load();
      server.serve(next);
      await server.idle();
      setSystemTime(new Date(Date.now() + PROVIDER_FAILURE_COOLDOWN_MS + 1));
      server.service.checkIndexes();
      await server.idle();
      expect(server.registry.engineStates.get(old)?.status).toBe("error");
      expect([...server.registry.servedPackages]).toHaveLength(1);
   });
});
