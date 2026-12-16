// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import type { AsyncLocalStorage } from "async_hooks";
import { Environment } from "./environment";
import type { FetchedManifest, ManifestPreread } from "./materialization";
import { MANIFEST_HTTPS_FOR_TESTS } from "./materialization/run/manifest_loader";

/**
 * A request's manifest-fetch scope holds the read of a signed URL only while
 * the request runs: work it leaves running (a retry's timer) inherits the
 * scope, and must not keep the credential reachable through it.
 */

interface Scope {
   fetches: Map<string, Promise<FetchedManifest>>;
   prereads: Map<string, ManifestPreread["read"]>;
   open: boolean;
}
type Internals = {
   shareManifestFetches<T>(
      fn: () => Promise<T>,
      preread?: ManifestPreread,
      named?: string | null,
   ): Promise<T>;
   sharedManifestFetches: AsyncLocalStorage<Scope>;
   fetchManifestEntriesWithTimeout(location: string): Promise<FetchedManifest>;
};

const preread = (location: string): ManifestPreread => ({
   location,
   read: async () => ({ tableNameManifest: {}, extractEntries: {} }),
});

describe("a request's manifest-fetch scope", () => {
   let rootDir: string;
   let env: Environment;
   const internals = () => env as unknown as Internals;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-scope-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath);
      env = await Environment.create("testEnv", envPath, []);
   });

   afterEach(async () => {
      await env.closeAllConnections().catch(() => {});
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("holds the request's read while it runs and none once it has closed", async () => {
      let scope!: Scope;
      await internals().shareManifestFetches(async () => {
         scope = internals().sharedManifestFetches.getStore()!;
         expect([...scope.prereads.keys()]).toEqual(["https://h.test/m.json"]);
      }, preread("https://h.test/m.json"));
      expect(scope.open).toBe(false);
      expect(scope.prereads.size).toBe(0);
   });

   it("drops a nested request's read when that request ends, and the outer scope's when it does", async () => {
      let scope!: Scope;
      await internals().shareManifestFetches(async () => {
         scope = internals().sharedManifestFetches.getStore()!;
         await internals().shareManifestFetches(async () => {
            expect(scope.prereads.size).toBe(1);
         }, preread("https://h.test/nested.json"));
         expect(scope.open).toBe(true);
         expect(scope.prereads.size).toBe(0);
      });
      expect(scope.prereads.size).toBe(0);
   });
   describe("a fetch of a location made before the request's read is armed", () => {
      const LOCATION = "https://h.test/m.json";
      let bare: string[];
      const original = MANIFEST_HTTPS_FOR_TESTS.fetch;

      beforeEach(() => {
         bare = [];
         // The bare URL serves an ordinary manifest, whatever reads it.
         MANIFEST_HTTPS_FOR_TESTS.fetch = async (url) => {
            bare.push(url);
            return Response.json({ entries: {} });
         };
      });
      afterEach(() => {
         MANIFEST_HTTPS_FOR_TESTS.fetch = original;
      });

      it("never stands in for the signed read the request then arms for that location", async () => {
         const signed: ManifestPreread = {
            location: LOCATION,
            read: async () => ({
               tableNameManifest: {},
               extractEntries: {},
               digest: "signed",
            }),
         };
         await internals().shareManifestFetches(async () => {
            // The check's load, before the read is armed.
            const first =
               await internals().fetchManifestEntriesWithTimeout(LOCATION);
            expect(first.digest).not.toBe("signed");
            await internals().shareManifestFetches(async () => {
               const bound =
                  await internals().fetchManifestEntriesWithTimeout(LOCATION);
               expect(bound.digest).toBe("signed");
               expect(bound.credentialed).toBe(true);
            }, signed);
         });
      });

      it("is read again for a location the request names, and a fetch made while it was armed is its own", async () => {
         await internals().shareManifestFetches(async () => {
            await internals().fetchManifestEntriesWithTimeout(LOCATION);
            await internals().shareManifestFetches(
               async () => {
                  await internals().fetchManifestEntriesWithTimeout(LOCATION);
                  await internals().fetchManifestEntriesWithTimeout(LOCATION);
               },
               undefined,
               LOCATION,
            );
         });
         // One before the request named it, one after, shared by the two reads inside.
         expect(bare).toEqual([LOCATION, LOCATION]);
      });
   });
});
