// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * With every version's models saved, a server starts, lists, answers, binds other
 * tables and checks its inputs while Malloy's translator throws for every text but a
 * caller's query (`preload/no_translation.ts`), and answers as it does without that.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";
import {
   STORED_ENV,
   STORED_QUERIES,
   storedConnection,
   StoredVersion,
   writeStoredPackage,
} from "../../harness/stored_package";
import {
   differences,
   ENV,
   repositoryConfig,
   walkWholeApi,
   type Walk,
} from "../../harness/whole_api";

describe("a server whose translator knows only callers' queries", () => {
   const sources = tempDir("no-translation-src-");
   const root = tempDir("no-translation-root-");
   const told = tempDir("no-translation-told-");
   const asked = path.join(told.dir, "asked");
   const refused = path.join(told.dir, "refused");
   let server: SpawnedServer | undefined;
   let usual: Walk;
   let guarded: Walk;

   const stored = new StoredVersion(() => server!.baseUrl, ENV, "stored");
   const start = async (
      options: { config?: unknown; preload?: string } = {},
   ): Promise<void> => {
      server = await spawnServer({
         serverRoot: root.dir,
         env: {
            ...STORED_ENV,
            TRANSLATION_DIR: told.dir,
            PUBLISHER_DUCKDB_THREADS: "1",
         },
         ...options,
      });
      await server.waitUntilServing(300_000);
   };
   const walked = async (): Promise<Walk> => {
      expect(await stored.check()).toMatchObject({ status: 200 });
      return walkWholeApi(server!, (query) =>
         fs.appendFileSync(asked, `${JSON.stringify(query)}\n`),
      );
   };
   /** What the translator refused since the last call, by where it was asked, with one of the texts. */
   const refusedNow = (): string[] => {
      if (!fs.existsSync(refused)) return [];
      const lines = fs.readFileSync(refused, "utf8").split(/\r?\n/);
      fs.rmSync(refused);
      const texts = new Map<string, string[]>();
      for (const line of lines.filter(Boolean)) {
         const { by, text } = JSON.parse(line) as { by: string; text: string };
         texts.set(by, [...(texts.get(by) ?? []), text]);
      }
      return [...texts].map(
         ([by, all]) => `${all.length} times, by ${by}: ${all[0]}`,
      );
   };

   beforeAll(async () => {
      fs.writeFileSync(
         asked,
         STORED_QUERIES.map((query) => `${JSON.stringify(query)}\n`).join(""),
      );
      await start({
         config: repositoryConfig(sources.dir, {
            // It does not compile, so it has no version, and each start tries it again.
            without: ["persist-advisory-test"],
            packages: [
               {
                  name: "stored",
                  location: writeStoredPackage(sources.dir, "stored"),
               },
            ],
            connections: [storedConnection],
         }),
      });
      const manifest = await stored.manifestOf("one", sources.dir);
      expect(await stored.bind(manifest)).toMatchObject({ status: 200 });
      await server!.stop();
      await start();
      usual = await walked();
      await server!.stop();
      await start({
         preload: path.join(import.meta.dir, "preload", "no_translation.ts"),
      });
   }, 900_000);

   afterAll(async () => {
      await server?.stop();
      for (const { cleanup } of [sources, root, told]) cleanup();
   });

   it("is ready with every package, having translated nothing", async () => {
      const status = (await (
         await fetch(`${server!.baseUrl}/api/v0/status`)
      ).json()) as { loadErrors?: unknown };
      expect(status.loadErrors).toBeUndefined();
      expect(refusedNow()).toEqual([]);
   });

   it("lists and answers everything, translating the callers' queries alone", async () => {
      guarded = await walked();
      expect(refusedNow()).toEqual([]);
   }, 300_000);

   it("answered as it does otherwise", () => {
      expect(differences(usual.answers, guarded.answers)).toEqual([]);
   });

   it("binds the same tables under other names", async () => {
      expect(await stored.answersFrom()).toBe("one");
      const manifest = await stored.manifestOf("two", sources.dir);
      expect(await stored.bind(manifest)).toMatchObject({ status: 200 });
      expect(await stored.answersFrom()).toBe("two");
      expect(refusedNow()).toEqual([]);
   });

   it("throws for a text that is no caller's query", async () => {
      // A publish compiles, so it fails here: what the tests above find is real.
      const other = new StoredVersion(() => server!.baseUrl, ENV, "other");
      const at = writeStoredPackage(sources.dir, "other");
      fs.appendFileSync(path.join(at, "orders.malloy"), "\n// another text\n");
      expect((await other.publish(at)).status).toBeGreaterThanOrEqual(400);
      expect(refusedNow()).not.toEqual([]);
   });
});
