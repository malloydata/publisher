// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A manifest a request read with a credential (a signed URL) is kept with the
 * version it bound, since the recorded location has lost the credential:
 * every rebind (a reload, the background retry) binds from it, never reading
 * the location, which would be refused. One cache holds every kept record.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import path from "path";
import { writePackageFiles } from "../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
   type TempStorage,
} from "../test_helpers/temp_storage";
import { Environment } from "./environment";
import { setTransientRetryPolicyForTesting } from "./transient_retry";
import type { FetchedManifest, ManifestPreread } from "./materialization";
import type { Package } from "./package";

type Bind = (
   pkg: Package,
   uri: string,
   recompile: "always" | "if-changed",
   fetched?: Promise<unknown>,
) => Promise<void>;
type Internals = {
   bindManifest: Bind;
   bindManifestIfConfigured: (pkg: Package) => Promise<void>;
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
   let pkg: Package;
   let reads: number;
   const internals = () => env as unknown as Internals;

   const credentialedBind = async () => {
      pkg.updateStoredMetadata({ manifestLocation: SIGNED_LOCATION });
      const read: ManifestPreread["read"] = async () => {
         reads++;
         return { tableNameManifest: {}, extractEntries: {}, digest: "d1" };
      };
      await internals().shareManifestFetches(
         () => internals().bindManifest(pkg, SIGNED_LOCATION, "if-changed"),
         { location: SIGNED_LOCATION, read },
      );
   };

   beforeEach(async () => {
      reads = 0;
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
      pkg = (
         await env.getVersionService()!.publish(
            "pkg",
            async (stagingPath) => {
               await fs.cp(source, stagingPath, { recursive: true });
            },
            { sourceLocation: source, promotion: "on-publish" },
         )
      ).loaded;
   });

   afterEach(async () => {
      setTransientRetryPolicyForTesting(undefined);
      await env.closeAllConnections().catch(() => undefined);
      await disposeTempStorage(storage);
   });

   it("is bound again by a reload from the manifest it recorded, with no read of the location", async () => {
      await credentialedBind();
      expect(reads).toBe(1);
      expect(env.boundManifestSnapshot(pkg)).toBeDefined();
      expect(internals().lastBoundManifests.size).toBe(1);

      // The watch-mode reload binds a package with no request: what it would
      // fetch is the recorded location, which holds no credential.
      const fetches = spyOn(
         env as unknown as {
            fetchManifestEntriesWithTimeout(location: string): Promise<unknown>;
         },
         "fetchManifestEntriesWithTimeout",
      );
      try {
         await internals().bindManifestIfConfigured(pkg);
         expect(fetches).not.toHaveBeenCalled();
      } finally {
         fetches.mockRestore();
      }

      expect(reads).toBe(1);
      expect(env.boundManifestSnapshot(pkg)).toBeDefined();
   });

   it("keeps what it kept when a refused bind's restore binds the same bytes again", async () => {
      await credentialedBind();
      expect(internals().lastBoundManifests.size).toBe(1);
      const bound = (
         env as unknown as {
            boundManifests: WeakMap<
               Package,
               { uri: string; manifest: unknown }
            >;
         }
      ).boundManifests.get(pkg)!;
      // What restoreBinding passes after a refused bind of another location:
      // the stored copy of the manifest, not the object a credentialed read made.
      await internals().bindManifest(
         pkg,
         SIGNED_LOCATION,
         "always",
         Promise.resolve(bound.manifest),
      );
      expect(internals().lastBoundManifests.size).toBe(1);
   });

   it("forgets the record when the version's binding is cleared, so a later load binds nothing from it", async () => {
      await credentialedBind();
      expect(internals().lastBoundManifests.size).toBe(1);

      await (
         env as unknown as {
            bindVersionManifest(
               pkg: Package,
               location: string | null,
            ): Promise<void>;
         }
      ).bindVersionManifest(pkg, null);

      expect(internals().lastBoundManifests.size).toBe(0);
   });

   it("is read inside a request that names no manifest, and not inside one that reads this location", async () => {
      await credentialedBind();
      let fresh = 0;
      // A request that names something else (a contract location): no read of
      // this location is in its scope, so the load binds what was kept.
      const fetches = spyOn(
         env as unknown as {
            fetchManifestEntriesWithTimeout(location: string): Promise<unknown>;
         },
         "fetchManifestEntriesWithTimeout",
      );
      await internals().shareManifestFetches(() =>
         internals().bindManifestIfConfigured(pkg),
      );
      expect(fetches).not.toHaveBeenCalled();
      fetches.mockRestore();
      expect(reads).toBe(1);
      expect(env.boundManifestSnapshot(pkg)).toBeDefined();
      // A request that reads this location (a new credential) binds that read.
      await internals().shareManifestFetches(
         () => internals().bindManifestIfConfigured(pkg),
         {
            location: SIGNED_LOCATION,
            read: async () => {
               fresh++;
               return {
                  tableNameManifest: {},
                  extractEntries: {},
                  digest: "d2",
               };
            },
         },
      );
      expect(fresh).toBe(1);
      expect(reads).toBe(1);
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

   it("replaces what it kept when another location is bound", async () => {
      await credentialedBind();
      expect(internals().lastBoundManifests.size).toBe(1);
      const file = path.join(storage.root, "manifest.json");
      await fs.writeFile(file, JSON.stringify({ entries: {} }));
      pkg.updateStoredMetadata({ manifestLocation: file });
      await internals().bindManifest(pkg, file, "always");
      expect(internals().lastBoundManifests.size).toBe(1);
      const kept = [...internals().lastBoundManifests.values()][0] as {
         uri: string;
      };
      expect(kept.uri).toBe(file);
   });

   it("is bound again by the background retry of a read that failed transiently, from the record as a fallback, never reading the location", async () => {
      setTransientRetryPolicyForTesting({
         firstDelayMs: 20,
         maxDelayMs: 40,
         windowMs: 2_000,
      });
      await credentialedBind();
      const fetches = spyOn(
         env as unknown as {
            fetchManifestEntriesWithTimeout(location: string): Promise<unknown>;
         },
         "fetchManifestEntriesWithTimeout",
      );
      try {
         // A newer signed read the object store throttled: the retry runs
         // outside the request, where the location holds no credential.
         const throttled = Object.assign(new Error("Slow Down"), {
            name: "SlowDown",
         });
         await internals().bindManifest(
            pkg,
            SIGNED_LOCATION,
            "always",
            Promise.reject(throttled),
         );
         expect(pkg.getOperationalFields().manifestBindingStatus).toBe(
            "bind_failed",
         );
         const deadline = Date.now() + 10_000;
         while (
            pkg.getOperationalFields().manifestBindingStatus !== "bound" &&
            Date.now() < deadline
         ) {
            await new Promise((resolve) => setTimeout(resolve, 20));
         }
         expect(pkg.getOperationalFields().manifestBindingStatus).toBe("bound");
         expect(fetches).not.toHaveBeenCalled();
         expect(reads).toBe(1);
         // The older record stands in for the read that failed, and is reported
         // as the last-bound fallback is: never as bound to its location.
         expect(
            (
               env as unknown as { boundFromLastBound: WeakSet<Package> }
            ).boundFromLastBound.has(pkg),
         ).toBe(true);
      } finally {
         fetches.mockRestore();
      }
   });

   it("does not read the unsigned location when the only signed read failed transiently, and stays bind_failed", async () => {
      setTransientRetryPolicyForTesting({
         firstDelayMs: 20,
         maxDelayMs: 40,
         windowMs: 2_000,
      });
      pkg.updateStoredMetadata({ manifestLocation: SIGNED_LOCATION });
      type Once = {
         fetchManifestOnce(
            location: string,
            credentialed?: ManifestPreread["read"],
         ): Promise<unknown>;
      };
      const original = (env as unknown as Once).fetchManifestOnce.bind(env);
      // Only a read with no credential is answered here: the signed one runs as it is.
      const bare: string[] = [];
      const fetches = spyOn(
         env as unknown as Once,
         "fetchManifestOnce",
      ).mockImplementation(((location, credentialed) => {
         if (credentialed) return original(location, credentialed);
         bare.push(location);
         return Promise.resolve({
            tableNameManifest: {},
            extractEntries: {},
            digest: "from-the-bare-url",
         });
      }) as Once["fetchManifestOnce"]);
      try {
         await internals().shareManifestFetches(
            () => internals().bindManifest(pkg, SIGNED_LOCATION, "always"),
            {
               location: SIGNED_LOCATION,
               read: async () => {
                  throw Object.assign(new Error("Slow Down"), {
                     name: "SlowDown",
                  });
               },
            },
         );
         expect(pkg.getOperationalFields().manifestBindingStatus).toBe(
            "bind_failed",
         );
         // Long enough for several of the retry's 20-40 ms attempts.
         await new Promise((resolve) => setTimeout(resolve, 400));
         expect(bare).toEqual([]);
         expect(pkg.getOperationalFields().manifestBindingStatus).toBe(
            "bind_failed",
         );
      } finally {
         fetches.mockRestore();
      }
   });

   it("retries a bind whose tables applied and whose extracts and put-back both failed with the read it made, not a stand-in", async () => {
      setTransientRetryPolicyForTesting({
         firstDelayMs: 20,
         maxDelayMs: 40,
         windowMs: 2_000,
      });
      await credentialedBind();
      const d2: FetchedManifest = {
         tableNameManifest: {
            a: { physicalTableName: "t", connectionName: "duckdb" },
         } as never,
         extractEntries: { b: {} as never },
         digest: "d2",
         credentialed: true,
      };
      const transient = Object.assign(new Error("too many clients"), {
         code: "53300",
      });
      let reloads = 0;
      const reload = spyOn(pkg, "reloadAllModels").mockImplementation(
         (async () => {
            // The recompile applies the new tables; putting the old ones back fails.
            if (++reloads > 1) throw new Error("the put-back failed");
            return true;
         }) as never,
      );
      const bindCompiled = spyOn(
         pkg.materialization(),
         "bindCompiled",
      ).mockRejectedValue(transient);
      const standIn = spyOn(
         env as unknown as {
            credentialedStandIn(...args: unknown[]): unknown;
         },
         "credentialedStandIn",
      );
      const binds = spyOn(
         env as unknown as { bindManifest(...args: unknown[]): Promise<void> },
         "bindManifest",
      );
      try {
         await internals().bindManifest(
            pkg,
            SIGNED_LOCATION,
            "always",
            Promise.resolve(d2),
         );
         const deadline = Date.now() + 10_000;
         while (binds.mock.calls.length < 2 && Date.now() < deadline) {
            await new Promise((resolve) => setTimeout(resolve, 20));
         }
         expect(binds.mock.calls.length).toBeGreaterThanOrEqual(2);
         // The retry binds the read that succeeded, never the older record.
         expect(standIn).not.toHaveBeenCalled();
         expect(await binds.mock.calls[1][3]).toBe(d2);
      } finally {
         binds.mockRestore();
         standIn.mockRestore();
         bindCompiled.mockRestore();
         reload.mockRestore();
         setTransientRetryPolicyForTesting(undefined);
      }
   });

   it("reads the unsigned location again once nothing is recorded, as after a restart, and a refusal is not retried", async () => {
      pkg.updateStoredMetadata({ manifestLocation: SIGNED_LOCATION });
      const fetches = spyOn(
         env as unknown as {
            fetchManifestEntriesWithTimeout(location: string): Promise<unknown>;
         },
         "fetchManifestEntriesWithTimeout",
      ).mockRejectedValue(
         Object.assign(new Error("Forbidden"), { status: 403 }),
      );
      try {
         await internals().bindManifest(pkg, SIGNED_LOCATION, "always");
         expect(fetches).toHaveBeenCalledTimes(1);
         expect(env.boundManifestSnapshot(pkg)).toBeUndefined();
      } finally {
         fetches.mockRestore();
      }
   });

   describe("the one cache of kept records", () => {
      const MIB = 1024 * 1024;
      const remember = (
         name: string,
         bytes: number,
         credentialed: boolean,
         versionId: string | null = "v1",
      ) =>
         (
            env as unknown as {
               rememberBoundManifest(
                  pkg: unknown,
                  bound: { uri: string; manifest: FetchedManifest },
               ): void;
            }
         ).rememberBoundManifest(
            {
               getPackageName: () => name,
               getVersionId: () => versionId ?? undefined,
            },
            {
               uri: `https://h.test/${name}.json`,
               manifest: {
                  tableNameManifest: {},
                  extractEntries: {},
                  digest: name,
                  bytes,
                  ...(credentialed ? { credentialed: true } : {}),
               },
            },
         );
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

      it("keeps nothing for an unversioned package, which binds no manifest from a read it cannot repeat", () => {
         remember("pkg", 1, true, null);
         expect(kept()).toEqual([]);
      });
   });
});
