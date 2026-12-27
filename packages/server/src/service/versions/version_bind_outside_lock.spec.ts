// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A manifest bind (`PUT …/manifest`) loads and fetches before it takes the
 * version's lock (docs/design/server-domain.md §2.3, rule 3, SD-P2c): fetch
 * outside, re-check inside. Neither a bind on a cold version nor a lazy load
 * beside a bind deadlocks, even when the load itself needs the version's
 * lock; and a copy the bind loaded for a version published again meanwhile
 * is released, and the bind binds the version as it now is.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { AsyncLocalStorage } from "node:async_hooks";
import * as fs from "fs";
import * as path from "path";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { heldLocks } from "../locks";
import { pollUntil } from "../../test_helpers/poll";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { standaloneVersionSlots } from "../../test_helpers/version_slots";
import { type VersionHost, VersionService } from "./version_service";
import { VersionStore } from "./version_store";

const ENV_ID = "env-1";
const PKG = "sales";
const MANIFEST = "gs://host/build-1.json";
/** How long a step may take on a slow machine before it counts as stuck. */
const STUCK_MS = 30_000;

interface Loaded {
   id: number;
   contentHash: string | undefined;
   manifest: string | null;
   /** The bytes of its manifest it bound, as fetched. */
   bytes?: string;
   released: boolean;
}

let root: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let store: VersionStore;
let loads: number;
let copies: Loaded[];
/** The locks each load's context held when it ran. */
let heldDuringLoads: string[][];
/** Runs inside every load, before it returns. */
let duringEveryLoad: (() => Promise<void>) | undefined;
/** Runs inside the next load, before it returns. */
let duringNextLoad: (() => Promise<void>) | undefined;
/** Every manifest fetch started ahead of a bind, in order. */
let prefetched: string[];
/** The locks held when each prefetch started. */
let heldDuringPrefetch: string[][];
/** What each manifest location holds now. */
let bytesAt: Map<string, string>;
/** One request's shared fetches: location to the bytes fetched. */
const sharedFetches = new AsyncLocalStorage<Map<string, string>>();
/** A bind of this location waits on `bindGate` once it starts. */
let blockBindOf: string | undefined;
let bindEntered: () => void;
let bindGate: Promise<void>;
/** The next take of a version's lock throws this. */
let failNextVersionLock: Error | undefined;
/** The next load throws this. */
let failNextLoad: Error | undefined;

function fetched(location: string): string {
   const scope = sharedFetches.getStore();
   let bytes = scope?.get(location);
   if (bytes === undefined) {
      bytes = bytesAt.get(location) ?? "none";
      scope?.set(location, bytes);
   }
   return bytes;
}

/** New in each test, so that a lock a failed test left held stops no other. */
let slots: ReturnType<typeof standaloneVersionSlots>;
/** How often a version's lock has been asked for, granted yet or not. */
let versionLockAsks: number;

function host(): VersionHost<Loaded> {
   return {
      loadVersion: async (_packageName, _versionPath, version) => {
         heldDuringLoads.push(heldLocks());
         const copy: Loaded = {
            id: ++loads,
            contentHash: version.contentHash,
            manifest: version.manifestPath,
            bytes:
               version.manifestPath === null
                  ? undefined
                  : fetched(version.manifestPath),
            released: false,
         };
         copies.push(copy);
         await duringEveryLoad?.();
         const fail = failNextLoad;
         failNextLoad = undefined;
         if (fail) throw fail;
         const during = duringNextLoad;
         duringNextLoad = undefined;
         await during?.();
         return copy;
      },
      releaseVersion: (_packageName, _versionId, loaded) => {
         loaded.released = true;
      },
      bindVersionManifest: async (loaded, manifestPath) => {
         if (loaded.released) throw new Error("bound a released copy");
         if (manifestPath !== null && manifestPath === blockBindOf) {
            blockBindOf = undefined;
            bindEntered();
            await bindGate;
         }
         loaded.manifest = manifestPath;
         loaded.bytes =
            manifestPath === null ? undefined : fetched(manifestPath);
      },
      boundManifestOf: (loaded) => loaded.manifest,
      shareManifestFetches: (fn) => sharedFetches.run(new Map(), fn),
      prefetchManifest: (location) => {
         prefetched.push(location);
         heldDuringPrefetch.push(heldLocks());
         fetched(location);
      },
      forgetPrefetchedManifest: (location) => {
         sharedFetches.getStore()?.delete(location);
      },
      downloaderFor: (_packageName, location) => (stagingPath) =>
         fs.promises.cp(location, stagingPath, { recursive: true }),
      admit: () => {},
      versionSlotLock: async (packageName, versionId, kind) => {
         const fail = kind === "versionSlot" ? failNextVersionLock : undefined;
         if (fail) {
            failNextVersionLock = undefined;
            throw fail;
         }
         const slot = slots.versionSlotLock(packageName, versionId, kind);
         if (kind === "versionSlot") versionLockAsks++;
         return slot;
      },
      withPackageLock: (_packageName, fn) => fn(),
      assertNoPackageCaseConflict: async () => {},
      notePackageScope: () => {},
      isWatchMounted: async () => false,
      holdingUnversionedReads: (_packageName, fn) => fn(),
      retireUnversioned: () => {},
   };
}

function source(version: string, model = "source: s is x"): string {
   const dir = path.join(root, "sources", `${version}-${model.length}`);
   writePackageFiles(
      dir,
      { "model.malloy": model },
      { manifest: { name: PKG, version } },
   );
   return dir;
}

async function publish(
   svc: VersionService<Loaded>,
   version: string,
   model?: string,
): Promise<void> {
   const dir = source(version, model);
   await svc.publish(
      PKG,
      (staging) => fs.promises.cp(dir, staging, { recursive: true }),
      { sourceLocation: dir, promotion: "on-publish" },
   );
}

/** `1.0.0` and `1.1.0` published (`1.1.0` latest), `1.0.0` not loaded. */
async function coldVersion(): Promise<VersionService<Loaded>> {
   const svc = new VersionService<Loaded>(repo, ENV_ID, store, host());
   await publish(svc, "1.0.0");
   await publish(svc, "1.1.0");
   svc.cache.evict(PKG, "1.0.0");
   copies = [];
   heldDuringLoads = [];
   return svc;
}

/**
 * Bind `MANIFEST` to `versionId`, whose lock another holds. Returns once the
 * bind waits for that lock, with all it does ahead of it done.
 */
async function bindUntilItWaits(
   svc: VersionService<Loaded>,
   versionId: string,
): Promise<{ bind: Promise<Loaded> }> {
   const asks = versionLockAsks;
   const bind = svc.setManifest(PKG, versionId, MANIFEST);
   expect(await pollUntil(() => versionLockAsks > asks, STUCK_MS)).toBe(true);
   return { bind };
}

/** `promise`'s outcome, or "still waiting" once `ms` pass. */
async function within<T>(
   promise: Promise<T>,
   ms = STUCK_MS,
): Promise<T | "still waiting"> {
   let timer: ReturnType<typeof setTimeout> | undefined;
   const timeout = new Promise<"still waiting">((resolve) => {
      timer = setTimeout(() => resolve("still waiting"), ms);
   });
   try {
      return await Promise.race([promise, timeout]);
   } finally {
      clearTimeout(timer);
   }
}

beforeEach(async () => {
   let envPath: string;
   ({ root, envPath, db, repo } = await openTempStorage("bind-outside-", {
      id: ENV_ID,
      name: "env",
   }));
   store = new VersionStore(envPath);
   slots = standaloneVersionSlots();
   versionLockAsks = 0;
   loads = 0;
   copies = [];
   heldDuringLoads = [];
   duringNextLoad = undefined;
   duringEveryLoad = undefined;
   prefetched = [];
   heldDuringPrefetch = [];
   bytesAt = new Map();
   blockBindOf = undefined;
   failNextVersionLock = undefined;
   failNextLoad = undefined;
   const entered = new Promise<void>((resolve) => (bindEntered = resolve));
   let open!: () => void;
   bindGate = new Promise<void>((resolve) => (open = resolve));
   openBindGate = open;
   bindStarted = entered;
});

let openBindGate: () => void;
let bindStarted: Promise<void>;

afterEach(async () => {
   await disposeTempStorage({ db, root });
});

describe("a manifest bind loads and fetches before the version's lock", () => {
   it("on a cold version: loads once, holding no lock, so a load that needs the version's lock does not deadlock", async () => {
      const svc = await coldVersion();
      const tookLock: unknown[] = [];
      // Something every load does that takes the version's lock: a read
      // under it, which is not a write of the version.
      duringEveryLoad = async () => {
         tookLock.push(
            await within(
               svc.withVersionLock(PKG, "1.0.0", async () => "took it"),
            ),
         );
      };
      const bound = await within(svc.setManifest(PKG, "1.0.0", MANIFEST));
      expect(bound).not.toBe("still waiting");
      expect(tookLock).toEqual(["took it"]);
      expect(heldDuringLoads).toEqual([[]]);
      // One load, under the manifest the bind names, served once its row
      // is written.
      expect(copies).toHaveLength(1);
      expect(bound).toBe(copies[0]);
      expect(svc.cache.peek(PKG, "1.0.0")).toBe(copies[0]);
      expect(copies[0].manifest).toBe(MANIFEST);
      expect((await svc.getVersion(PKG, "1.0.0")).manifestPath).toBe(MANIFEST);
   });

   it("beside a lazy load: waits for it without the version's lock, then binds the copy it loaded", async () => {
      const svc = await coldVersion();
      let opened!: () => void;
      const opening = new Promise<void>((resolve) => (opened = resolve));
      let entered!: () => void;
      const loading = new Promise<void>((resolve) => (entered = resolve));
      let tookLock: unknown = "not reached";
      duringNextLoad = async () => {
         entered();
         await opening;
         tookLock = await within(
            svc.withVersionLock(PKG, "1.0.0", async () => "took it"),
         );
      };
      const read = svc.getLoaded(PKG, "1.0.0");
      await loading;
      const bind = svc.setManifest(PKG, "1.0.0", MANIFEST);
      // The bind joins the read's load in the step that starts its fetch.
      expect(
         await pollUntil(() => prefetched.includes(MANIFEST), STUCK_MS),
      ).toBe(true);
      opened();
      const [loaded, bound] = await Promise.all([within(read), within(bind)]);
      expect(tookLock).toBe("took it");
      expect(loaded).not.toBe("still waiting");
      expect(bound).not.toBe("still waiting");
      // The bind joined the read's load: one copy, bound to its manifest.
      expect(copies).toHaveLength(1);
      expect(bound).toBe(copies[0]);
      expect(copies[0].manifest).toBe(MANIFEST);
   });

   it("fetches the manifest before it takes the version's lock", async () => {
      const svc = await coldVersion();
      await svc.setManifest(PKG, "1.1.0", MANIFEST);
      expect(prefetched).toEqual([MANIFEST]);
      expect(heldDuringPrefetch).toEqual([[]]);
   });

   it("releases a copy loaded for a version published again meanwhile, and binds the version as it now is", async () => {
      const svc = await coldVersion();
      duringNextLoad = async () => {
         // Deleted and published again under its id, with other content,
         // while the bind loaded it.
         await svc.deleteVersion(PKG, "1.0.0");
         await publish(svc, "1.0.0", "source: s is y");
      };
      const bound = await svc.setManifest(PKG, "1.0.0", MANIFEST);
      const preloaded = copies[0];
      expect(preloaded.released).toBe(true);
      expect(bound).not.toBe(preloaded);
      expect(bound.released).toBe(false);
      expect(bound.contentHash).toBe(
         (await svc.getVersion(PKG, "1.0.0")).contentHash,
      );
      expect(bound.contentHash).not.toBe(preloaded.contentHash);
      expect(bound.manifest).toBe(MANIFEST);
      expect(svc.cache.peek(PKG, "1.0.0")).toBe(bound);
   });

   it("fetches again under the lock when another write of the version settled while it waited", async () => {
      const svc = await coldVersion();
      const OTHER = "gs://host/build-0.json";
      bytesAt.set(MANIFEST, "old bytes");
      // A bind of another manifest holds the version's lock.
      blockBindOf = OTHER;
      const first = svc.setManifest(PKG, "1.1.0", OTHER);
      await bindStarted;
      // This bind fetches ahead of the lock, then waits for it.
      const { bind: second } = await bindUntilItWaits(svc, "1.1.0");
      expect(prefetched).toContain(MANIFEST);
      // The manifest is rewritten in place before the second bind runs.
      bytesAt.set(MANIFEST, "new bytes");
      openBindGate();
      await first;
      const bound = await second;
      expect(bound.manifest).toBe(MANIFEST);
      expect(bound.bytes).toBe("new bytes");
   });

   it("releases the copy it loaded when it never gets the version's lock", async () => {
      const svc = await coldVersion();
      failNextVersionLock = new Error("the lock wait was cancelled");
      await expect(svc.setManifest(PKG, "1.0.0", MANIFEST)).rejects.toThrow(
         "the lock wait was cancelled",
      );
      expect(copies).toHaveLength(1);
      expect(copies[0].released).toBe(true);
      expect(svc.cache.peek(PKG, "1.0.0")).toBeUndefined();
   });

   it("records why a cold version is not loaded when its load before the lock fails", async () => {
      const svc = await coldVersion();
      failNextLoad = new Error("the load failed");
      await expect(svc.setManifest(PKG, "1.0.0", MANIFEST)).rejects.toThrow(
         "the load failed",
      );
      expect(svc.cache.notLoadedCause(PKG, "1.0.0")).toMatchObject({
         kind: "load_failed",
      });
      expect((await svc.getVersion(PKG, "1.0.0")).manifestPath).toBeNull();
   });

   it("loads and fetches again under the lock when a run committed under the version's lock while it waited", async () => {
      const svc = await coldVersion();
      bytesAt.set(MANIFEST, "old bytes");
      // A run's commit holds the version's lock as a write.
      let commitEntered!: () => void;
      const committing = new Promise<void>(
         (resolve) => (commitEntered = resolve),
      );
      let finishCommit!: () => void;
      const finishing = new Promise<void>(
         (resolve) => (finishCommit = resolve),
      );
      const commit = svc.withVersionLockForWrite(PKG, "1.0.0", async () => {
         commitEntered();
         await finishing;
      });
      await committing;
      // The bind fetches and loads ahead of the lock, then waits for it.
      const { bind } = await bindUntilItWaits(svc, "1.0.0");
      expect(copies).toHaveLength(1);
      bytesAt.set(MANIFEST, "new bytes");
      finishCommit();
      await commit;
      const bound = await bind;
      // The copy loaded ahead of the lock is released, and the bind loads
      // and fetches again under it.
      expect(copies[0].released).toBe(true);
      expect(copies).toHaveLength(2);
      expect(bound).toBe(copies[1]);
      expect(bound.bytes).toBe("new bytes");
      expect(svc.cache.peek(PKG, "1.0.0")).toBe(bound);
   });

   it("serves its own copy when only a read held the version's lock while it waited", async () => {
      const svc = await coldVersion();
      // A read under the version's lock (GET …/contract) holds it.
      let readEntered!: () => void;
      const reading = new Promise<void>((resolve) => (readEntered = resolve));
      let finishRead!: () => void;
      const finishing = new Promise<void>((resolve) => (finishRead = resolve));
      const read = svc.withVersionLock(PKG, "1.0.0", async () => {
         readEntered();
         await finishing;
      });
      await reading;
      const { bind } = await bindUntilItWaits(svc, "1.0.0");
      finishRead();
      await read;
      const bound = await bind;
      expect(copies).toHaveLength(1);
      expect(bound).toBe(copies[0]);
      expect(copies[0].released).toBe(false);
      expect(svc.cache.peek(PKG, "1.0.0")).toBe(bound);
   });
});
