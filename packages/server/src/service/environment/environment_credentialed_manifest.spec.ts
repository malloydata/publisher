// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A manifest a request read with a credential (a signed URL) is kept with the
 * version it bound, since the recorded location has lost the credential. A
 * request reads it once, and one cache holds every kept record.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import path from "path";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
   type TempStorage,
} from "../../test_helpers/temp_storage";
import { Environment } from "./environment";
import type { FetchedManifest, ManifestPreread } from "../materialization";

type Internals = {
   keepBoundManifest(
      key: string,
      bound: { uri: string; manifest: FetchedManifest },
   ): void;
   shareManifestFetches: <T>(
      fn: () => Promise<T>,
      preread?: ManifestPreread,
   ) => Promise<T>;
   fetchManifestEntriesWithTimeout: (location: string) => Promise<unknown>;
   lastBoundManifests: Map<string, unknown>;
};

const SIGNED_LOCATION = "https://h.test/m.json";

describe("a version bound from a credentialed read", () => {
   let storage: TempStorage;
   let env: Environment;
   const internals = () => env as unknown as Internals;

   beforeEach(async () => {
      storage = await openTempStorage("publisher-kept-", {
         id: "env-1",
         name: "testEnv",
      });
      const source = path.join(storage.root, "source");
      writePackageFiles(
         source,
         { "m.malloy": `source: base is duckdb.sql("SELECT 1 AS a")\n` },
         { manifest: { name: "pkg", version: "1.0.0" } },
      );
      env = await Environment.create("testEnv", storage.envPath, []);
      env.bindVersions(storage.repo, "env-1", {
         downloaderFor: () => async (stagingPath) => {
            await fs.cp(source, stagingPath, { recursive: true });
         },
      });
   });

   afterEach(async () => {
      await env.closeAllConnections().catch(() => undefined);
      await disposeTempStorage(storage);
   });

   it("sends a signed read once inside one request, though the request's bind and its load both ask for it", async () => {
      let sent = 0;
      const preread: ManifestPreread = {
         location: SIGNED_LOCATION,
         read: async () => {
            sent++;
            return { tableNameManifest: {}, extractEntries: {}, digest: "d" };
         },
      };
      await internals().shareManifestFetches(async () => {
         await internals().fetchManifestEntriesWithTimeout(SIGNED_LOCATION);
         await internals().fetchManifestEntriesWithTimeout(SIGNED_LOCATION);
      }, preread);
      expect(sent).toBe(1);
   });

   it("leaves no read of a finished nested request in the scope, so its closure is not held", async () => {
      const store = env as unknown as {
         sharedManifestFetches: {
            getStore(): { fetches: Map<string, unknown> } | undefined;
         };
      };
      let held: Map<string, unknown> | undefined;
      await internals().shareManifestFetches(async () => {
         held = store.sharedManifestFetches.getStore()!.fetches;
         await internals().shareManifestFetches(
            async () => {
               await internals().fetchManifestEntriesWithTimeout(
                  SIGNED_LOCATION,
               );
            },
            {
               location: SIGNED_LOCATION,
               read: async () => ({
                  tableNameManifest: {},
                  extractEntries: {},
                  digest: "d",
               }),
            },
         );
         expect(held!.has(SIGNED_LOCATION)).toBe(false);
      });
   });

   describe("the one cache of kept records", () => {
      const MIB = 1024 * 1024;
      const remember = (name: string, bytes: number, credentialed: boolean) =>
         internals().keepBoundManifest(`${name}@v1`, {
            uri: `https://h.test/${name}.json`,
            manifest: {
               tableNameManifest: {},
               extractEntries: {},
               digest: name,
               bytes,
               ...(credentialed ? { credentialed: true } : {}),
            },
         });
      const kept = () => [...internals().lastBoundManifests.keys()];

      it("holds the most recently bound 256 whatever kind they are, the least recently bound going first", () => {
         for (let i = 0; i < 300; i++) remember(`m-${i}`, 1, i % 3 === 0);
         expect(kept()).toHaveLength(256);
         expect(kept()[0]).toBe("m-44@v1");
         expect(kept().at(-1)).toBe("m-299@v1");
      });

      it("evicts the least recently bound past the byte bound, credentialed or not", () => {
         remember("signed", 64 * MIB, true);
         for (let i = 0; i < 4; i++) remember(`plain-${i}`, 64 * MIB, false);
         // 320 MiB against a 256 MiB bound: the oldest record goes, though it is the credentialed one.
         expect(kept()).toEqual([
            "plain-0@v1",
            "plain-1@v1",
            "plain-2@v1",
            "plain-3@v1",
         ]);
      });

      it("does not keep a record larger than the bound alone, and keeps the older ones", () => {
         remember("plain-0", 64 * MIB, false);
         remember("signed", 64 * MIB, true);
         remember("huge", 300 * MIB, true);
         expect(kept()).toEqual(["plain-0@v1", "signed@v1"]);
      });

      it("moves a record bound again to the most recent end, so it outlives the older ones", () => {
         for (let i = 0; i < 256; i++) remember(`m-${i}`, 1, false);
         remember("m-0", 1, true);
         remember("new", 1, false);
         expect(kept()).toHaveLength(256);
         expect(kept()).toContain("m-0@v1");
         expect(kept()).not.toContain("m-1@v1");
      });

      it("drops the version's own older record when its new one is over the bound", () => {
         remember("a", 1, true);
         remember("a", 300 * MIB, true);
         expect(kept()).toEqual([]);
      });
   });
});
