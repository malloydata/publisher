// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A manifest a request read with a credential (a signed URL) is recorded with
 * the package it bound, since the recorded location has lost the credential:
 * every rebind (a reload, the background retry) binds from it, never reading
 * the location, which would be refused.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { writePackageFiles } from "../test_helpers/temp_package";
import { Environment } from "./environment";
import { setTransientRetryPolicyForTesting } from "./transient_retry";
import { parsePackageName } from "./identity";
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
      named?: string | null,
   ) => Promise<T>;
   prereadOf: (
      location: string,
      preread: ManifestPreread,
   ) => Promise<unknown> | undefined;
   lastBoundManifests: Map<string, unknown>;
};

const SIGNED_LOCATION = "https://h.test/m.json";

describe("an unversioned package bound from a credentialed read", () => {
   let rootDir: string;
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
      await internals().bindManifest(
         pkg,
         SIGNED_LOCATION,
         "if-changed",
         internals().prereadOf(SIGNED_LOCATION, {
            location: SIGNED_LOCATION,
            read,
         }),
      );
   };

   beforeEach(async () => {
      reads = 0;
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-kept-"));
      const envPath = path.join(rootDir, "env");
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "m.malloy": `source: base is duckdb.sql("SELECT 1 AS a")\n` },
         { manifest: { name: "pkg" } },
      );
      env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
      pkg = await env.getPackage(parsePackageName("pkg"), false);
   });

   afterEach(async () => {
      setTransientRetryPolicyForTesting(undefined);
      await env.closeAllConnections().catch(() => undefined);
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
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

   it("is read fresh when a request names the location without a credential", async () => {
      await credentialedBind();
      const fetches = spyOn(
         env as unknown as {
            fetchManifestEntriesWithTimeout(location: string): Promise<unknown>;
         },
         "fetchManifestEntriesWithTimeout",
      ).mockResolvedValue({
         tableNameManifest: {},
         extractEntries: {},
         digest: "d3",
      });
      try {
         await internals().shareManifestFetches(
            () => internals().bindManifestIfConfigured(pkg),
            undefined,
            SIGNED_LOCATION,
         );
         expect(fetches).toHaveBeenCalledWith(SIGNED_LOCATION);
      } finally {
         fetches.mockRestore();
      }
   });

   it("binds the kept copy, reading nothing, when a PATCH names its recorded bare location again; another location is read", async () => {
      await credentialedBind();
      const fetches = spyOn(
         env as unknown as {
            fetchManifestEntriesWithTimeout(location: string): Promise<unknown>;
         },
         "fetchManifestEntriesWithTimeout",
      ).mockResolvedValue({
         tableNameManifest: {},
         extractEntries: {},
         digest: "rebuilt",
      });
      try {
         await env.updatePackage(
            "pkg",
            { name: "pkg", manifestLocation: SIGNED_LOCATION },
            {},
         );
         // A host sends a fresh signed link, or another location, to bind a rebuilt manifest.
         expect(fetches).not.toHaveBeenCalled();
         expect(env.boundManifestSnapshot(pkg)?.digest).toBe("d1");
         await env.updatePackage(
            "pkg",
            { name: "pkg", manifestLocation: "https://h.test/other.json" },
            {},
         );
         expect(fetches).toHaveBeenCalledWith("https://h.test/other.json");
      } finally {
         fetches.mockRestore();
      }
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
         await internals().prereadOf(SIGNED_LOCATION, preread);
         await internals().prereadOf(SIGNED_LOCATION, preread);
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
               await internals().prereadOf(SIGNED_LOCATION, {
                  location: SIGNED_LOCATION,
                  read: async () => ({
                     tableNameManifest: {},
                     extractEntries: {},
                     digest: "d",
                  }),
               });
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

   it("keeps what it kept when a clear fails, which leaves the location bound", async () => {
      await credentialedBind();
      const manifestFile = path.join(rootDir, "env", "pkg", "publisher.json");
      const fileBefore = await fs.readFile(manifestFile, "utf-8");
      const clear = spyOn(
         env as unknown as {
            bindLocalStoreOrLive(
               pkg: Package,
               wasBound: boolean,
            ): Promise<boolean>;
         },
         "bindLocalStoreOrLive",
      ).mockRejectedValue(new Error("the store could not be read"));
      try {
         await expect(
            env.updatePackage("pkg", { manifestLocation: null }, {}),
         ).rejects.toThrow("the store could not be read");
      } finally {
         clear.mockRestore();
      }
      expect(internals().lastBoundManifests.size).toBe(1);
      expect(pkg.getManifestLocation()).toBe(SIGNED_LOCATION);
      expect(env.boundManifestSnapshot(pkg)).toBeDefined();
      expect(await fs.readFile(manifestFile, "utf-8")).toBe(fileBefore);
   });

   it("puts the binding's status back when a clear fails after it has gone live", async () => {
      await credentialedBind();
      pkg.materialization().markManifestBound(SIGNED_LOCATION, "d1");
      const before = pkg.getOperationalFields().manifestBindingStatus;
      expect(before).toBe("bound");
      // Fails once, as a clear that went live and then could not recompile
      // does; the put-back that follows runs the real step.
      const clear = spyOn(
         env as unknown as {
            bindLocalStoreOrLive(
               pkg: Package,
               wasBound: boolean,
            ): Promise<boolean>;
         },
         "bindLocalStoreOrLive",
      ).mockImplementationOnce(async (target: Package) => {
         target.materialization().binding.markServingLive();
         throw new Error("the models could not be recompiled");
      });
      try {
         await expect(
            env.updatePackage("pkg", { manifestLocation: null }, {}),
         ).rejects.toThrow("the models could not be recompiled");
      } finally {
         clear.mockRestore();
      }
      expect(pkg.getOperationalFields().manifestBindingStatus).toBe(before);
   });

   it("drops what it kept when the binding is cleared", async () => {
      await credentialedBind();
      expect(internals().lastBoundManifests.size).toBe(1);
      await env.updatePackage("pkg", { manifestLocation: null }, {});
      expect(internals().lastBoundManifests.size).toBe(0);
   });

   it("drops what it kept when another location is bound", async () => {
      await credentialedBind();
      expect(internals().lastBoundManifests.size).toBe(1);
      const file = path.join(rootDir, "manifest.json");
      await fs.writeFile(file, JSON.stringify({ entries: {} }));
      pkg.updateStoredMetadata({ manifestLocation: file });
      await internals().bindManifest(pkg, file, "always");
      expect(internals().lastBoundManifests.size).toBe(0);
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
      const fetches = spyOn(
         env as unknown as {
            fetchManifestEntriesWithTimeout(location: string): Promise<unknown>;
         },
         "fetchManifestEntriesWithTimeout",
      ).mockResolvedValue({
         tableNameManifest: {},
         extractEntries: {},
         digest: "from-the-bare-url",
      });
      try {
         await internals().bindManifest(
            pkg,
            SIGNED_LOCATION,
            "always",
            internals().prereadOf(SIGNED_LOCATION, {
               location: SIGNED_LOCATION,
               read: async () => {
                  throw Object.assign(new Error("Slow Down"), {
                     name: "SlowDown",
                  });
               },
            }),
         );
         expect(pkg.getOperationalFields().manifestBindingStatus).toBe(
            "bind_failed",
         );
         // Long enough for several of the retry's 20-40 ms attempts.
         await new Promise((resolve) => setTimeout(resolve, 400));
         expect(fetches).not.toHaveBeenCalled();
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

   describe("a reinstall from a location", () => {
      const reinstall = async () => {
         const source = path.join(rootDir, "source");
         writePackageFiles(
            source,
            { "m.malloy": `source: base is duckdb.sql("SELECT 1 AS a")\n` },
            { manifest: { name: "pkg" } },
         );
         return env.installPackage(
            "pkg",
            async (staging) => fs.cp(source, staging, { recursive: true }),
            { update: { location: source }, reload: true },
         );
      };

      it("binds the kept credentialed location before it commits, from the record, with no read of it", async () => {
         await credentialedBind();
         const fetches = spyOn(
            env as unknown as {
               fetchManifestEntriesWithTimeout(
                  location: string,
               ): Promise<unknown>;
            },
            "fetchManifestEntriesWithTimeout",
         );
         try {
            const reloaded = await reinstall();
            expect(fetches).not.toHaveBeenCalled();
            expect(reads).toBe(1);
            expect(reloaded.getManifestLocation()).toBe(SIGNED_LOCATION);
            expect(env.boundManifestSnapshot(reloaded)?.digest).toBe("d1");
            expect(internals().lastBoundManifests.size).toBe(1);
         } finally {
            fetches.mockRestore();
         }
      });

      it("keeps a cleared location cleared, and its record dropped", async () => {
         await credentialedBind();
         await env.updatePackage("pkg", { manifestLocation: null }, {});
         const reloaded = await reinstall();
         expect(reloaded.getManifestLocation() ?? null).toBeNull();
         expect(env.boundManifestSnapshot(reloaded)).toBeUndefined();
         expect(internals().lastBoundManifests.size).toBe(0);
      });
   });

   it("keeps nothing from a read that held no credential", async () => {
      const file = path.join(rootDir, "manifest.json");
      await fs.writeFile(file, JSON.stringify({ entries: {} }));
      pkg.updateStoredMetadata({ manifestLocation: file });
      await internals().bindManifest(pkg, file, "if-changed");
      expect(internals().lastBoundManifests.size).toBe(0);
   });

   it("keeps what it recorded when the package's rows cannot be removed, so the delete fails", async () => {
      await credentialedBind();
      await expect(
         env.deletePackage("pkg", {
            removeRecords: async () => {
               throw new Error("the registry refused the delete");
            },
         }),
      ).rejects.toThrow("the registry refused the delete");
      expect(internals().lastBoundManifests.size).toBe(1);
   });

   it("keeps a credentialed record past the ordinary cap, and bounds credentialed ones separately", async () => {
      await credentialedBind();
      const remember = (name: string, credentialed: boolean) =>
         (
            env as unknown as {
               rememberBoundManifest(
                  pkg: unknown,
                  bound: { uri: string; manifest: FetchedManifest },
               ): void;
            }
         ).rememberBoundManifest(
            { getPackageName: () => name, getVersionId: () => "v1" },
            {
               uri: `https://h.test/${name}.json`,
               manifest: {
                  tableNameManifest: {},
                  extractEntries: {},
                  digest: name,
                  ...(credentialed ? { credentialed: true } : {}),
               },
            },
         );
      const credentialedKeys = () =>
         [...internals().lastBoundManifests.values()].filter(
            (bound) =>
               (bound as { manifest: FetchedManifest }).manifest.credentialed,
         ).length;
      for (let i = 0; i < 300; i++) remember(`ordinary-${i}`, false);
      expect(credentialedKeys()).toBe(1);
      for (let i = 0; i < 1100; i++) remember(`signed-${i}`, true);
      // Its own bound, newest kept.
      expect(credentialedKeys()).toBe(1024);
      expect(internals().lastBoundManifests.has("signed-1099@v1")).toBe(true);
      expect(internals().lastBoundManifests.has("signed-0@v1")).toBe(false);
   });

   it("bounds the bytes it keeps across every record, ordinary ones going before a credentialed one, and never a credentialed one for an ordinary bind", async () => {
      const MIB = 1024 * 1024;
      const remember = (name: string, bytes: number, credentialed: boolean) =>
         (
            env as unknown as {
               rememberBoundManifest(
                  pkg: unknown,
                  bound: { uri: string; manifest: FetchedManifest },
               ): void;
            }
         ).rememberBoundManifest(
            { getPackageName: () => name, getVersionId: () => "v1" },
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
      remember("signed", 64 * MIB, true);
      for (let i = 0; i < 4; i++) remember(`plain-${i}`, 64 * MIB, false);
      // 320 MiB against a 256 MiB bound: the oldest ordinary record goes, the credentialed one, though older, stays.
      expect(kept()).toEqual([
         "signed@v1",
         "plain-1@v1",
         "plain-2@v1",
         "plain-3@v1",
      ]);
      remember("signed-2", 64 * MIB, true);
      remember("signed-3", 64 * MIB, true);
      remember("signed-4", 64 * MIB, true);
      expect(kept()).toEqual([
         "signed@v1",
         "signed-2@v1",
         "signed-3@v1",
         "signed-4@v1",
      ]);
      // Credentialed records alone fill the bound: an ordinary bind goes itself, and never takes a credentialed copy with it.
      remember("plain-late", 1, false);
      expect(kept()).toEqual([
         "signed@v1",
         "signed-2@v1",
         "signed-3@v1",
         "signed-4@v1",
      ]);
      // One past the bound on its own is still kept: it was just bound.
      remember("huge", 300 * MIB, true);
      expect(kept()).toEqual(["huge@v1"]);
   });

   it("drops an ordinary record that cannot fit alone, and keeps the older ordinary ones", async () => {
      const MIB = 1024 * 1024;
      const remember = (name: string, bytes: number, credentialed: boolean) =>
         (
            env as unknown as {
               rememberBoundManifest(
                  pkg: unknown,
                  bound: { uri: string; manifest: FetchedManifest },
               ): void;
            }
         ).rememberBoundManifest(
            { getPackageName: () => name, getVersionId: () => "v1" },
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
      remember("signed", 64 * MIB, true);
      remember("plain-0", 64 * MIB, false);
      remember("plain-1", 64 * MIB, false);
      // Past the whole bound on its own: no older ordinary record is worth evicting for it.
      remember("plain-huge", 300 * MIB, false);
      expect([...internals().lastBoundManifests.keys()]).toEqual([
         "signed@v1",
         "plain-0@v1",
         "plain-1@v1",
      ]);
      // Fits beside the credentialed record once the older ordinary ones go: they go, oldest first.
      remember("plain-big", 100 * MIB, false);
      expect([...internals().lastBoundManifests.keys()]).toEqual([
         "signed@v1",
         "plain-1@v1",
         "plain-big@v1",
      ]);
   });

   it("drops what it kept when the package goes", async () => {
      await credentialedBind();
      await env.deletePackage("pkg");
      expect(internals().lastBoundManifests.size).toBe(0);
   });
});
