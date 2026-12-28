// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the server keeps in memory shows in no answer: the whole API answers the same
 * with no compiled model in memory, with all of them there, and where none may stay.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";
import {
   STORED_ENV,
   storedConnection,
   StoredVersion,
   writeStoredPackage,
} from "../../harness/stored_package";
import {
   differences,
   ENV,
   repositoryConfig,
   routesLeft,
   walkWholeApi,
   type Walk,
} from "../../harness/whole_api";

/** What the metrics say of the cache. */
interface CacheNow {
   bytes: number;
   fromMemory: number;
   fromDisk: number;
}

describe("the whole API and the compiled models in memory", () => {
   const sources = tempDir("cache-answers-src-");
   const root = tempDir("cache-answers-root-");
   let server: SpawnedServer | undefined;
   /** Each walk, with the cache before and after it. */
   const walks: Record<
      "empty" | "full" | "none",
      { walk: Walk; before: CacheNow; after: CacheNow }
   > = {} as never;

   const start = async (config?: unknown, maxBytes?: string) => {
      server = await spawnServer({
         serverRoot: root.dir,
         env: {
            ...STORED_ENV,
            // One order of rows, and one sum of decimals, at every run of a query.
            PUBLISHER_DUCKDB_THREADS: "1",
            PUBLISHER_PACKAGE_LOAD_MODEL_CACHE_MAX_BYTES: maxBytes,
         },
         ...(config ? { config } : {}),
      });
      await server.waitUntilServing(300_000);
   };
   const cacheNow = async (): Promise<CacheNow> => {
      const text = await (await fetch(`${server!.baseUrl}/metrics`)).text();
      const valueOf = (name: string, label = "") =>
         Number(
            text
               .split(/\r?\n/)
               .find((line) => line.startsWith(name) && line.includes(label))
               ?.split(/[} ]+/)
               .at(-1) ?? 0,
         );
      const reads = "publisher_model_cache_reads_total{";
      return {
         bytes: valueOf("publisher_model_cache_bytes"),
         fromMemory: valueOf(reads, 'from="memory"'),
         fromDisk: valueOf(reads, 'from="disk"'),
      };
   };
   const walked = async () => {
      // An input is checked once something reads it: that is no work of the walk.
      const stored = new StoredVersion(() => server!.baseUrl, ENV, "stored");
      expect(await stored.check()).toMatchObject({ status: 200 });
      const before = await cacheNow();
      const walk = await walkWholeApi(server!);
      return { walk, before, after: await cacheNow() };
   };

   beforeAll(async () => {
      await start(
         repositoryConfig(sources.dir, {
            packages: [
               {
                  name: "stored",
                  location: writeStoredPackage(sources.dir, "stored"),
               },
            ],
            connections: [storedConnection],
         }),
      );
      const stored = new StoredVersion(() => server!.baseUrl, ENV, "stored");
      const manifest = await stored.manifestOf("one", sources.dir);
      expect(await stored.bind(manifest)).toMatchObject({ status: 200 });
      expect(await stored.answersFrom()).toBe("one");
      const run = await stored.call(
         "POST",
         "/persist-test/materializations",
         {},
      );
      expect(run.status).toBeLessThan(300);
      await server!.stop();
      // From here every start finds its models saved.
      await start();
      walks.empty = await walked();
      walks.full = await walked();
      await server!.stop();
      await start(undefined, "0");
      walks.none = await walked();
   }, 900_000);

   afterAll(async () => {
      await server?.stop();
      sources.cleanup();
      root.cleanup();
   });

   it("asks every route that reads", () => {
      expect(routesLeft(walks.full.walk)).toEqual([]);
      const statuses = [...walks.full.walk.answers.values()].map(
         ({ status }) => status,
      );
      expect(
         statuses.filter((status) => status === 200).length,
      ).toBeGreaterThan(500);
      expect(statuses.filter((status) => status >= 500)).toEqual([]);
   });

   it("walked an empty cache, a full one, and one that keeps nothing", () => {
      const { empty, full, none } = walks;
      // After a start the server also reads models by itself, for its search index, so
      // the first walk fills the cache beside that. The strict case is `none`.
      expect(empty.before.bytes).toBeLessThan(empty.after.bytes);
      // All that the second walk used was there.
      expect(full.after.fromDisk).toBe(full.before.fromDisk);
      expect(full.after.fromMemory).toBeGreaterThan(full.before.fromMemory);
      expect(none.after.bytes).toBe(0);
      expect(none.after.fromDisk).toBeGreaterThan(empty.after.fromDisk);
   });

   it("answers the same with an empty cache and a full one", () => {
      expect(
         differences(walks.empty.walk.answers, walks.full.walk.answers),
      ).toEqual([]);
   });

   it("answers the same where no model stays in memory", () => {
      expect(
         differences(walks.full.walk.answers, walks.none.walk.answers),
      ).toEqual([]);
   });
});
