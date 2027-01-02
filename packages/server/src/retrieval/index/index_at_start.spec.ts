// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A start makes the search indexes after its last compile, one at a time, before the
 * server is ready. Over a whole store and a pool of one worker, wired as
 * boot/main_server.ts wires them.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { stubEmbeddingProvider } from "../../test_helpers/get_context_llm_harness";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   parseEnvironmentName,
   parsePackageName,
} from "../../service/core/identity";
import { SaveStore } from "../../service/compile/saves/save_store";
import { PackageLoadPool } from "../../service/package/load/package_load_pool";
import type { Package } from "../../service/package/package";
import * as loadedPackages from "../../service/package/load_package";
import { EnvironmentStore } from "../../service/server_root/environment_store";
import { holdVersions } from "../../service/start/server_versions";
import { _setEmbeddingProviderForTests } from "../llm/embedding_provider";
import { RetrievalService } from "../service";

const ENV = "shop";
const GOOD = `source: one is duckdb.sql("SELECT 1 AS answer")\n`;

let root: string;
let server: string;
let restore: () => void;
let pool: PackageLoadPool;
let close: (() => Promise<void>) | undefined;
beforeEach(() => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "index-at-start-"));
   server = path.join(root, "server");
   fs.mkdirSync(server);
   restore = installSettings({ cwd: server }).restore;
   pool = new PackageLoadPool(1);
});
afterEach(async () => {
   await close?.();
   close = undefined;
   await pool.shutdown();
   restore();
   fs.rmSync(root, { recursive: true, force: true });
});

function source(name: string, model = GOOD): string {
   const folder = path.join(root, "sources", name);
   writePackageFiles(
      folder,
      { [`${name}.malloy`]: model },
      { manifest: { name, version: "1.0.0" } },
   );
   return folder;
}

/** What happens, in order: a compile ends, the start's loads have ended, an index, ready. */
type Event = string;

/** Starts a server over `names`; `atGate` runs when every load of the start has ended. */
function begin(
   names: string[],
   {
      atGate = async () => {},
      onIndex = () => {},
   }: {
      atGate?: () => Promise<void>;
      onIndex?: (name: string, retrieval: RetrievalService) => void;
   } = {},
) {
   fs.writeFileSync(
      path.join(server, "publisher.config.json"),
      JSON.stringify({
         environments: [
            {
               name: ENV,
               packages: names.map((name) => ({
                  name,
                  location: path.join(root, "sources", name),
               })),
               connections: [],
            },
         ],
      }),
   );
   const events: Event[] = [];
   const makes = spyOn(pool, "makeSaves");
   const store = new EnvironmentStore(server);
   const versions = holdVersions(store, {
      pool,
      workers: 1,
      timeoutMs: 60_000,
   });
   const retrieval = new RetrievalService(store, store.storageManager);
   const { loadedIndexes } = retrieval.registry;
   const set = loadedIndexes.set.bind(loadedIndexes);
   loadedIndexes.set = (pkg, index) => {
      events.push(`index ${pkg.getPackageName()}`);
      onIndex(pkg.getPackageName(), retrieval);
      return set(pkg, index);
   };
   retrieval.startBegins();
   store.setPackageServingHook((environment, pkg) =>
      retrieval.beforePackageServes(environment, pkg),
   );
   store.setPackageLoadedHook((environmentName, pkg) => {
      events.push(`loaded ${pkg.getPackageName()}`);
      retrieval.onPackageLoaded(environmentName, pkg);
   });
   store.setReadyGate(async () => {
      events.push("loads ended");
      await atGate();
      await retrieval.indexWhatStarted();
   });
   void store.start();
   const ready = store.finishedInitialization.then(() => {
      events.push("ready");
   });
   close = async () => {
      makes.mockRestore();
      retrieval.stop();
      versions.stop();
      for (const each of store.getLoadedEnvironments()) {
         await each.closeAllConnections();
      }
      await store.storageManager.close();
   };
   const packageOf = async (name: string): Promise<Package> =>
      (await store.getEnvironment(parseEnvironmentName(ENV))).getPackage(
         parsePackageName(name),
         false,
      );
   return {
      store,
      retrieval,
      versions,
      events,
      makes,
      ready,
      packageOf,
      statusOf: async (name: string) =>
         retrieval.registry.engineStates.get(await packageOf(name))?.status,
   };
}

const indexesOf = (events: Event[]) =>
   events.filter((event) => event.startsWith("index "));

describe("a start", () => {
   it("makes every index after the last load, before it is ready, and one at a time", async () => {
      ["a", "b", "c"].forEach((name) => source(name));
      const running: number[] = [];
      let reading = 0;
      let most = 0;
      const { withModelsAlone } = loadedPackages;
      const reads = spyOn(loadedPackages, "withModelsAlone").mockImplementation(
         (async (...args: Parameters<typeof withModelsAlone>) => {
            most = Math.max(most, ++reading);
            try {
               return await withModelsAlone(...args);
            } finally {
               reading--;
            }
         }) as typeof withModelsAlone,
      );
      try {
         const start = begin(["a", "b", "c"], {
            // What the memory governor's stuck rule reads.
            onIndex: (_name, { registry }) =>
               running.push(registry.embeddingSyncQueue.running),
         });
         await start.ready;
         const ended = start.events.indexOf("loads ended");
         expect(start.events.slice(0, ended).sort()).toEqual([
            "loaded a",
            "loaded b",
            "loaded c",
         ]);
         expect([...start.events.slice(ended + 1, -1)].sort()).toEqual([
            "index a",
            "index b",
            "index c",
         ]);
         expect(start.events.at(-1)).toBe("ready");
         expect(running).toEqual([1, 1, 1]);
         expect(most).toBe(1);
         for (const name of ["a", "b", "c"]) {
            expect(await start.statusOf(name)).toBe("ready");
         }
      } finally {
         reads.mockRestore();
      }
   }, 60_000);

   it("does so for a start that compiles nothing", async () => {
      ["a", "b"].forEach((name) => source(name));
      await begin(["a", "b"]).ready;
      await close!();
      const again = begin(["a", "b"]);
      await again.ready;
      expect(again.makes).not.toHaveBeenCalled();
      expect(indexesOf(again.events).sort()).toEqual(["index a", "index b"]);
      expect(again.events.indexOf("loads ended")).toBe(2);
      expect(await again.statusOf("b")).toBe("ready");
   }, 60_000);

   it("is not held back by a package that fails, or by one whose load never ends but for its deadline", async () => {
      source("a");
      source("bad", "source: broken is nothing_here\n");
      source("hangs");
      const real = pool.makeSaves.bind(pool);
      let hung = 0;
      pool.makeSaves = (request) =>
         request.packageName !== "hangs"
            ? real(request)
            : new Promise((_, reject) => {
                 hung++;
                 setTimeout(
                    () => reject(new Error("past its deadline")),
                    1_000,
                 );
              });
      const start = begin(["hangs", "bad", "a"]);
      await start.ready;
      expect(hung).toBeGreaterThan(0);
      expect(indexesOf(start.events)).toContain("index a");
      expect(indexesOf(start.events)).not.toContain("index hangs");
      expect(await start.statusOf("a")).toBe("ready");
   }, 60_000);

   it("does not wait for the provider that the queued builds ask", async () => {
      ["a", "b"].forEach((name) => source(name));
      const stub = stubEmbeddingProvider();
      const asked = Promise.withResolvers<void>();
      const answers = Promise.withResolvers<never>();
      answers.promise.catch(() => {});
      stub.embedBatch = () => {
         asked.resolve();
         return answers.promise;
      };
      _setEmbeddingProviderForTests(stub);
      try {
         const start = begin(["a", "b"]);
         await start.ready;
         await asked.promise;
         expect(await start.statusOf("a")).toBe("building");
         expect(await start.statusOf("b")).toBe("building");
         answers.reject(new Error("the provider is down"));
         await start.retrieval.registry.embeddingSyncQueue.idle();
      } finally {
         _setEmbeddingProviderForTests(null);
      }
   }, 30_000);

   it("makes a lost save again for an index, with the one worker", async () => {
      source("a");
      const start = begin(["a"], {
         atGate: async () => {
            const [held] = start.versions.held.all();
            if (held?.state !== "loaded") throw new Error("It is not loaded.");
            const file = (
               held.record as unknown as {
                  current: {
                     compiled: { version: { files: { key: string }[] } };
                  };
               }
            ).current.compiled.version.files[0]!;
            start.versions.dropIdleModels();
            await new SaveStore(
               path.join(server, "publisher_data", ".compiled"),
            ).delete(file.key);
            start.makes.mockClear();
         },
      });
      await start.ready;
      expect(start.makes).toHaveBeenCalledTimes(1);
      expect(indexesOf(start.events)).toEqual(["index a"]);
      expect(await start.statusOf("a")).toBe("ready");
   }, 60_000);

   it("makes no further index once the server stops, and ends", async () => {
      ["a", "b", "c"].forEach((name) => source(name));
      const start = begin(["a", "b", "c"], {
         onIndex: (_name, retrieval) => retrieval.stop(),
      });
      await start.ready;
      expect(indexesOf(start.events)).toHaveLength(1);
   }, 60_000);

   it("has a package given over the API before ready wait for ready, and makes its index as it loads", async () => {
      source("a");
      source("late");
      let given: Promise<unknown> | undefined;
      const start = begin(["a"], {
         atGate: async () => {
            given = publish();
         },
      });
      const publish = async () => {
         const environment = await start.store.getEnvironment(
            parseEnvironmentName(ENV),
         );
         const from = path.join(root, "sources", "late");
         return environment
            .getVersionService()!
            .publish(
               "late",
               (staged) => fs.promises.cp(from, staged, { recursive: true }),
               { sourceLocation: from, promotion: "on-publish" },
            );
      };
      await start.ready;
      await given;
      expect(start.events.slice(-4)).toEqual([
         "index a",
         "ready",
         "index late",
         "loaded late",
      ]);
      expect(await start.statusOf("late")).toBe("ready");
   }, 60_000);
});

describe("after ready", () => {
   it("a version that becomes latest has its index at once, while the one worker is held by another load", async () => {
      source("a");
      const start = begin(["a"]);
      await start.ready;
      const environment = await start.store.getEnvironment(
         parseEnvironmentName(ENV),
      );
      const versions = environment.getVersionService()!;
      const next = path.join(root, "sources", "next");
      writePackageFiles(
         next,
         { "a.malloy": GOOD },
         { manifest: { name: "a", version: "1.0.1" } },
      );
      await versions.publish(
         "a",
         (staged) => fs.promises.cp(next, staged, { recursive: true }),
         { sourceLocation: next, promotion: "explicit" },
      );
      start.events.length = 0;

      // The start's own compile again, whose reads are never answered.
      const reads = Promise.withResolvers<void>();
      const stop = new AbortController();
      let isHeld = true;
      const held = pool
         .makeSaves({
            ...start.makes.mock.calls[0]![0],
            read: () => {
               reads.resolve();
               return new Promise(() => {});
            },
            signal: stop.signal,
         })
         .catch(() => {})
         .finally(() => (isHeld = false));
      await reads.promise;
      await versions.setLatest("a", "1.0.1");
      expect(isHeld).toBe(true);
      expect(start.events).toEqual(["index a", "loaded a"]);
      expect(await start.statusOf("a")).toBe("ready");
      stop.abort(new Error("the spec ends"));
      await held;
   }, 60_000);
});
