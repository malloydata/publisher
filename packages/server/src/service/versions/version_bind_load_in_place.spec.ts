// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A manifest bind that loads a copy in place of the one served
 * (docs/inputs.md, §2): the swap reports the new copy served once; a delete
 * that overtakes the load keeps the copy out of the cache; a memory unload
 * that overtakes it does not stop it serving; a bind that adopts a
 * location never binds a copy a memory unload released; and a bind whose
 * load runs out of time answers 504 with the copy before it serving.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import {
   internalErrorToHttpError,
   ManifestBindFailedError,
   PackageLoadTimeoutError,
} from "../../errors";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { packageLoadSignal } from "../sessions/package_load_deadline";
import { type VersionHost, VersionService } from "./version_service";
import { VersionStore } from "./version_store";
import { standaloneVersionSlots } from "../../test_helpers/version_slots";

const ENV_ID = "env-1";
const PKG = "sales";
const V = "1.0.0";

interface Loaded {
   id: number;
   manifest: string | null;
   /** The contract location it compiled against. */
   location: string | undefined;
   /** Its contract's inputs, as a token. */
   contract: string;
   released: boolean;
}

let root: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let store: VersionStore;
/** The location the host recorded; the next load compiles against it. */
let recorded: string | undefined;
/** The contract (inputs token) each location holds. */
let contractAt: Map<string, string>;
let loads: number;
/** Every copy loaded, in order. */
let copies: Loaded[];
let servedReports: Loaded[];
/** Resolves on the next served report. */
let nextServed: Promise<void>;
let onServed: () => void;
/** The next load fails, after `duringNextLoad` has run. */
let failNextLoad: boolean;
function armServed(): void {
   nextServed = new Promise((resolve) => {
      onServed = resolve;
   });
}
/** Runs inside the next load, before it returns. */
let duringNextLoad: (() => Promise<void>) | undefined;
/** The next manifest bind throws this. */
let failNextBind: Error | undefined;
/** Every copy the service said will never serve. */
let discarded: Loaded[];
/** What the host says a refused load stored and keeps. */
let retainedOnRefusal: string | undefined;

function host(): VersionHost<Loaded> {
   return {
      loadVersion: async (_packageName, _versionPath, version) => {
         const copy: Loaded = {
            id: ++loads,
            manifest: version.manifestPath,
            location: recorded,
            contract:
               (recorded && contractAt.get(recorded)) ?? "captured-inputs",
            released: false,
         };
         copies.push(copy);
         const during = duringNextLoad;
         duringNextLoad = undefined;
         const fail = failNextLoad;
         failNextLoad = false;
         await during?.();
         if (fail) throw new Error("the load failed");
         return copy;
      },
      releaseVersion: (_packageName, _versionId, loaded) => {
         loaded.released = true;
      },
      retainedOnRefusal: () => retainedOnRefusal,
      discardUnservedCopy: (_packageName, _versionId, loaded) => {
         discarded.push(loaded);
      },
      bindVersionManifest: async (loaded, manifestPath) => {
         if (loaded.released) throw new Error("bound a released copy");
         const fail = failNextBind;
         failNextBind = undefined;
         if (fail) throw fail;
         loaded.manifest = manifestPath;
      },
      boundManifestOf: (loaded) => loaded.manifest,
      loadedContractLocationOf: (loaded) => loaded.location,
      recordContractLocation: async (_packageName, _version, location) => {
         const before = recorded;
         recorded = location;
         return {
            restore: async () => {
               recorded = before;
            },
            sameContract: (loaded) =>
               loaded.contract === contractAt.get(location),
         };
      },
      adoptContractLocation: (loaded, location) => {
         loaded.location = location;
      },
      onVersionLoaded: (_packageName, loaded) => {
         servedReports.push(loaded);
         onServed();
      },
      downloaderFor: (_packageName, location) => copyFrom(location),
      admit: () => {},
      ...standaloneVersionSlots(),
      withPackageLock: (_packageName, fn) => fn(),
      assertNoPackageCaseConflict: async () => {},
      isWatchMounted: async () => false,
      holdingUnversionedReads: (_packageName, fn) => fn(),
      retireUnversioned: () => {},
      notePackageScope: () => {},
   };
}

function copyFrom(location: string) {
   return async (stagingPath: string) => {
      await fs.promises.cp(location, stagingPath, { recursive: true });
   };
}

async function published(): Promise<{
   svc: VersionService<Loaded>;
   first: Loaded;
}> {
   const dir = path.join(root, "sources", V);
   writePackageFiles(
      dir,
      { "model.malloy": "source: s is x" },
      { manifest: { name: PKG, version: V } },
   );
   const svc = new VersionService<Loaded>(repo, ENV_ID, store, host());
   const { loaded } = await svc.publish(PKG, copyFrom(dir), {
      sourceLocation: dir,
      promotion: "on-publish",
   });
   return { svc, first: loaded };
}

/** Let reports already queued (after a read of `latest`) arrive. */
async function settled(): Promise<void> {
   await new Promise((resolve) => setTimeout(resolve, 20));
}

beforeEach(async () => {
   let envPath: string;
   ({ root, envPath, db, repo } = await openTempStorage("bind-in-place-", {
      id: ENV_ID,
      name: "env",
   }));
   store = new VersionStore(envPath);
   recorded = undefined;
   contractAt = new Map([
      ["gs://host/same.json", "captured-inputs"],
      ["gs://host/other.json", "other-inputs"],
   ]);
   loads = 0;
   copies = [];
   servedReports = [];
   duringNextLoad = undefined;
   failNextLoad = false;
   failNextBind = undefined;
   discarded = [];
   retainedOnRefusal = undefined;
   armServed();
});

afterEach(async () => {
   await disposeTempStorage({ db, root });
});

describe("a bind that loads a copy in place of the one served", () => {
   it("reports the new copy served exactly once", async () => {
      const { svc, first } = await published();
      // The publish's own report.
      await nextServed;
      servedReports = [];
      armServed();
      const bound = await svc.setManifest(PKG, V, null, "gs://host/other.json");
      await nextServed;
      // A second report, if one came, would have arrived by now.
      await settled();
      expect(bound).not.toBe(first);
      expect(first.released).toBe(true);
      expect(servedReports).toEqual([bound]);
   });

   it("keeps a copy a package delete overtook out of the cache", async () => {
      const { svc, first } = await published();
      duringNextLoad = async () => {
         // What a package DELETE does, without the version's lock.
         svc.forgetPackage(PKG);
         await repo.deleteVersion(ENV_ID, PKG, V);
      };
      await expect(
         svc.setManifest(PKG, V, null, "gs://host/other.json"),
      ).rejects.toThrow(/not found|does not exist|no version/i);
      expect(first.released).toBe(true);
      expect(svc.cache.peek(PKG, V)).toBeUndefined();
      // The copy the bind loaded was released, not left open.
      expect(copies).toHaveLength(2);
      expect(copies[1].released).toBe(true);
   });

   it("serves the copy when a memory unload overtook its load", async () => {
      const { svc, first } = await published();
      duringNextLoad = async () => {
         svc.cache.evict(PKG, V);
      };
      const bound = await svc.setManifest(PKG, V, null, "gs://host/other.json");
      expect(first.released).toBe(true);
      expect(svc.cache.peek(PKG, V)).toBe(bound);
      expect(bound.released).toBe(false);
   });
   it("drops a copy a read loaded against the proposed contract when the bind's own load fails", async () => {
      const { svc } = await published();
      duringNextLoad = async () => {
         // A memory unload, then a read that loads the version against the
         // location this bind recorded.
         svc.cache.evict(PKG, V);
         const read = await svc.cache.get(PKG, V);
         expect(read.location).toBe("gs://host/other.json");
      };
      failNextLoad = true;
      await expect(
         svc.setManifest(PKG, V, null, "gs://host/other.json"),
      ).rejects.toThrow(/the load failed/);
      expect(recorded).toBeUndefined();
      const now = svc.cache.peek(PKG, V);
      expect(now === undefined || now.location === undefined).toBe(true);
   });
});

describe("a bind that adopts the location", () => {
   it("never binds a copy a memory unload released, binding the copy cached now", async () => {
      const { svc, first } = await published();
      const write = repo.setVersionManifestPath.bind(repo);
      const unload = spyOn(repo, "setVersionManifestPath").mockImplementation(
         async (...args) => {
            const row = await write(...args);
            // A memory unload, then a read that loads the version again.
            svc.cache.evict(PKG, V);
            await svc.cache.get(PKG, V);
            return row;
         },
      );
      try {
         const bound = await svc.setManifest(
            PKG,
            V,
            "gs://m/1.json",
            "gs://host/same.json",
         );
         expect(first.released).toBe(true);
         expect(bound).not.toBe(first);
         expect(svc.cache.peek(PKG, V)).toBe(bound);
         expect(bound.manifest).toBe("gs://m/1.json");
         expect(bound.location).toBe("gs://host/same.json");
      } finally {
         unload.mockRestore();
      }
   });
});

describe("a bind or a re-check whose load runs out of time", () => {
   /** A load that takes `ms`, stopping early when its package load is cancelled. */
   const slowLoad = (ms: number) => async () => {
      const signal = packageLoadSignal();
      await new Promise<void>((resolve, reject) => {
         const timer = setTimeout(resolve, ms);
         signal?.addEventListener("abort", () => {
            clearTimeout(timer);
            reject(signal.reason);
         });
      });
   };
   let restoreSettings: () => void;
   beforeEach(() => {
      ({ restore: restoreSettings } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "100" },
      }));
   });
   afterEach(() => restoreSettings());

   async function expectTimedOutBind(
      svc: VersionService<Loaded>,
      first: Loaded,
      bind: Promise<Loaded>,
   ): Promise<void> {
      const failure = await bind.catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect(internalErrorToHttpError(failure as Error).json).toMatchObject({
         code: 504,
         reason: "PACKAGE_LOAD_TIMEOUT",
      });
      // The copy loaded before serves on, and the version's row and contract
      // location are what they were.
      expect(svc.cache.peek(PKG, V)).toBe(first);
      expect(first.released).toBe(false);
      expect(first.manifest).toBeNull();
      expect(recorded).toBeUndefined();
      expect((await svc.getVersion(PKG, V)).manifestPath).toBeNull();
   }

   it("stops the copy it loads at its deadline, keeping the copy served", async () => {
      const { svc, first } = await published();
      duringNextLoad = slowLoad(2_000);
      await expectTimedOutBind(
         svc,
         first,
         svc.setManifest(PKG, V, "gs://m/1.json", "gs://host/other.json"),
      );
      expect(copies).toHaveLength(2);
   });

   it("a cold version's load past its deadline: its 504 names the contract it stored", async () => {
      const { svc } = await published();
      svc.cache.evict(PKG, V);
      // A load that stored its captured contract, then returned late.
      duringNextLoad = () => new Promise((r) => setTimeout(r, 300));
      retainedOnRefusal = `version ${V}'s input contract, captured by this load, was stored before the deadline passed, and stays`;
      const failure = await svc.cache
         .get(PKG, V)
         .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect((failure as Error).message).toContain(
         `nothing else was committed, but ${retainedOnRefusal}.`,
      );
      expect(copies.at(-1)!.released).toBe(true);
      expect(svc.cache.isLoaded(PKG, V)).toBe(false);
   });

   it("releases a copy whose load returned past its deadline", async () => {
      const { svc, first } = await published();
      // A load that does not stop when cancelled, returning late.
      duringNextLoad = () => new Promise((r) => setTimeout(r, 300));
      await expectTimedOutBind(
         svc,
         first,
         svc.setManifest(PKG, V, "gs://m/1.json", "gs://host/other.json"),
      );
      expect(copies).toHaveLength(2);
      expect(copies[1].released).toBe(true);
      // No longer the version's pending copy: a binding record pushed next
      // is checked against the copy served.
      expect(discarded).toContain(copies[1]);
   });

   it("a re-check's load beside the copy served: stopped at its deadline, the copy served serves on", async () => {
      const { svc, first } = await published();
      duringNextLoad = slowLoad(2_000);
      const failure = await svc
         .reloadBeside(PKG, V, () => {
            throw new Error("retired the copy served");
         })
         .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect(svc.cache.peek(PKG, V)).toBe(first);
      expect(first.released).toBe(false);
      expect(copies).toHaveLength(2);
   });

   it("a re-check's load beside the copy served: a copy returned past its deadline is released", async () => {
      const { svc, first } = await published();
      // A load that does not stop when cancelled, returning late.
      duringNextLoad = () => new Promise((r) => setTimeout(r, 300));
      const failure = await svc
         .reloadBeside(PKG, V, () => {
            throw new Error("retired the copy served");
         })
         .catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
      expect(svc.cache.peek(PKG, V)).toBe(first);
      expect(first.released).toBe(false);
      expect(copies).toHaveLength(2);
      expect(copies[1].released).toBe(true);
      expect(discarded).toContain(copies[1]);
   });

   it("answers 504 when the manifest's recompile of the copy served ran out of time", async () => {
      const { svc, first } = await published();
      failNextBind = new ManifestBindFailedError(
         "gs://m/1.json",
         new PackageLoadTimeoutError(
            PKG,
            "compiling",
            "packageLoad.timeoutMs",
            100,
         ),
         false,
      );
      await expectTimedOutBind(
         svc,
         first,
         svc.setManifest(PKG, V, "gs://m/1.json"),
      );
   });
});
