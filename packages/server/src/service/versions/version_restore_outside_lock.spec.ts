// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A lazy load that finds a version's folder missing fetches it again holding
 * no lock (docs/design/server-domain.md §2.3, rule 3): only the placement
 * takes the folder's lock, and re-checks there that the version still wants
 * what was fetched. A delete of the version therefore never waits on the
 * fetch, and the fetch it overtook places nothing.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { VersionFilesMissingError } from "../../errors";
import { failFlushOf } from "../../test_helpers/flushes";
import { heldLocks } from "../locks";
import { withPackageLoadDeadline } from "../sessions/package_load_deadline";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { preparedByLoad } from "../../test_helpers/prepared_by_load";
import { standaloneVersionSlots } from "../../test_helpers/version_slots";
import { type VersionHost, VersionService } from "./version_service";
import { VersionStore } from "./version_store";

const ENV_ID = "env-1";
const PKG = "sales";

interface Loaded {
   versionId: string;
}

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let store: VersionStore;
/** Runs inside the next fetch of a version's folder, before it copies. */
let duringFetch: (() => Promise<void>) | undefined;
/** The locks the fetch's context held when it ran. */
let heldDuringFetch: string[] | undefined;
/** How many fetches of a version's folder ran. */
let fetches = 0;

const slots = standaloneVersionSlots();

function host(): VersionHost<Loaded> {
   return {
      ...preparedByLoad<Loaded>(
         () => envPath,
         async (_packageName, _versionPath, version) => ({
            versionId: version.versionId,
         }),
      ),
      releaseVersion: () => {},
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         fetches++;
         heldDuringFetch = heldLocks();
         const during = duringFetch;
         duringFetch = undefined;
         await during?.();
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      admit: () => {},
      ...slots,
      withPackageLock: (_packageName, fn) => fn(),
      assertNoPackageCaseConflict: async () => {},
      isWatchMounted: async () => false,
      holdingUnversionedReads: (_packageName, fn) => fn(),
      retireUnversioned: () => {},
   };
}

function source(version: string): string {
   const dir = path.join(root, "sources", version);
   writePackageFiles(
      dir,
      { "model.malloy": "source: s is x" },
      { manifest: { name: PKG, version } },
   );
   return dir;
}

/** Two versions published, `1.0.0` unloaded with its folder gone. */
async function withMissingFolder(): Promise<VersionService<Loaded>> {
   const svc = new VersionService<Loaded>(repo, ENV_ID, store, host());
   for (const version of ["1.0.0", "1.1.0"]) {
      const dir = source(version);
      await svc.publish(
         PKG,
         (staging) =>
            fs.promises.cp(dir, staging, {
               recursive: true,
            }),
         { sourceLocation: dir, promotion: "on-publish" },
      );
   }
   svc.cache.evict(PKG, "1.0.0");
   fs.rmSync(store.versionPath(PKG, "1.0.0"), { recursive: true });
   return svc;
}

function gate(): {
   entered: Promise<void>;
   open: () => void;
   wait: () => Promise<void>;
} {
   let enter!: () => void;
   let open!: () => void;
   const entered = new Promise<void>((resolve) => (enter = resolve));
   const opened = new Promise<void>((resolve) => (open = resolve));
   return {
      entered,
      open,
      wait: async () => {
         enter();
         await opened;
      },
   };
}

/** `promise`'s outcome, or "still waiting" once `ms` pass. */
async function within<T>(
   promise: Promise<T>,
   ms = 30_000,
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

function staged(): string[] {
   const dir = path.join(envPath, ".staging");
   return fs.existsSync(dir) ? fs.readdirSync(dir) : [];
}

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage("restore-outside-", {
      id: ENV_ID,
      name: "env",
   }));
   store = new VersionStore(envPath);
   duringFetch = undefined;
   heldDuringFetch = undefined;
   fetches = 0;
});

afterEach(async () => {
   await disposeTempStorage({ db, root });
});

describe("a lazy load's restore of a missing folder", () => {
   it("fetches holding no lock, so the folder's lock is free while it runs", async () => {
      const svc = await withMissingFolder();
      const fetching = gate();
      duringFetch = fetching.wait;
      const load = svc.getLoaded(PKG, "1.0.0");
      await fetching.entered;
      expect(heldDuringFetch).toEqual([]);
      const files = await slots.versionSlotLock(
         PKG,
         "1.0.0",
         "versionSlotFiles",
      );
      const granted = await within(files.acquire());
      expect(granted).not.toBe("still waiting");
      if (granted !== "still waiting") granted();
      fetching.open();
      expect((await load)?.loaded.versionId).toBe("1.0.0");
      expect(await store.isPlaced(PKG, "1.0.0")).toBe(true);
   });

   it("places nothing for a version deleted while it fetched, and answers 404", async () => {
      const svc = await withMissingFolder();
      const fetching = gate();
      duringFetch = fetching.wait;
      const load = svc.getLoaded(PKG, "1.0.0");
      load.catch(() => undefined);
      await fetching.entered;
      // The delete takes the version's lock and its folder's: neither waits
      // on the fetch.
      const deleted = await within(svc.deleteVersion(PKG, "1.0.0"));
      expect(deleted).not.toBe("still waiting");
      fetching.open();
      await expect(load).rejects.toThrow("Package sales has no version 1.0.0");
      expect(await store.isPlaced(PKG, "1.0.0")).toBe(false);
      expect(staged()).toEqual([]);
   });

   it("waits before it fetches again when what it fetched could not be placed", async () => {
      const svc = await withMissingFolder();
      const flushes = failFlushOf(
         (p) => path.basename(p) === "model.malloy",
         "EIO",
      );
      try {
         await expect(svc.getLoaded(PKG, "1.0.0")).rejects.toMatchObject({
            code: "EIO",
         });
         await expect(svc.getLoaded(PKG, "1.0.0")).rejects.toBeInstanceOf(
            VersionFilesMissingError,
         );
      } finally {
         flushes.mockRestore();
      }
      expect(fetches).toBe(1);
      expect(staged()).toEqual([]);
   });

   it("fetches again at once when the client left while it was placed", async () => {
      const svc = await withMissingFolder();
      const client = new AbortController();
      const flushes = failFlushOf(() => {
         client.abort(new Error("the client left"));
         return false;
      }, "EIO");
      try {
         await expect(
            // A read's restore outlives the reader; this one runs in the
            // caller's own load.
            withPackageLoadDeadline(
               PKG,
               () => svc.setManifest(PKG, "1.0.0", null),
               { disconnect: client.signal },
            ),
         ).rejects.toThrow("the client left");
      } finally {
         flushes.mockRestore();
      }
      expect((await svc.getLoaded(PKG, "1.0.0"))?.loaded.versionId).toBe(
         "1.0.0",
      );
      expect(fetches).toBe(2);
   });

   it("keeps a folder placed while it fetched, and discards its own fetch", async () => {
      const svc = await withMissingFolder();
      const fetching = gate();
      duringFetch = fetching.wait;
      const load = svc.getLoaded(PKG, "1.0.0");
      await fetching.entered;
      // Placed beside it, as a publish of the same content would place it.
      fs.cpSync(source("1.0.0"), store.versionPath(PKG, "1.0.0"), {
         recursive: true,
      });
      fs.writeFileSync(
         path.join(store.versionPath(PKG, "1.0.0"), "marker"),
         "placed beside",
      );
      fetching.open();
      expect((await load)?.loaded.versionId).toBe("1.0.0");
      expect(
         fs.readFileSync(
            path.join(store.versionPath(PKG, "1.0.0"), "marker"),
            "utf8",
         ),
      ).toBe("placed beside");
      expect(staged()).toEqual([]);
   });
});
