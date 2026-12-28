// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Publishes, placements and binds over a host that holds its versions: it prepares
 * one beside the copy that answers, and holds it once its row is written.
 */

import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   BadRequestError,
   ManifestBindFailedError,
   ServiceUnavailableError,
} from "../../errors";
import type {
   ResourceRepository,
   Version,
} from "../../storage/DatabaseInterface";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { standaloneVersionSlots } from "../../test_helpers/version_slots";
import { heldLocks } from "../locks";
import { type VersionHost, VersionService } from "./version_service";
import { VersionStore } from "./version_store";

const ENV_ID = "env-1";
const PKG = "sales";
const MANIFEST = "gs://host/build-1.json";
const CONTRACT = "gs://host/contract.json";

interface Copy {
   manifest: string | null;
   released: boolean;
}

let root: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let svc: VersionService<Copy>;
/** What the host was told, in order. */
let told: string[];
let asked: Parameters<NonNullable<VersionHost<Copy>["prepareVersion"]>>[1][];
let held: Version | undefined;
/** The copy a binding record was last checked against. */
let checked: Copy | undefined;
let isUnread: boolean;
let isUnbound: boolean;
let meanwhile: (() => Promise<void>) | undefined;

const rowNow = (versionId = "1.0.0") => repo.getVersion(ENV_ID, PKG, versionId);

function host(): VersionHost<Copy> {
   const slots = standaloneVersionSlots();
   return {
      loadVersion: async () => {
         throw new Error("Nothing loads but what is prepared.");
      },
      prepareVersion: async (row, options) => {
         expect(heldLocks().length).toBeGreaterThan(0);
         asked.push(options);
         told.push(`prepare ${row.manifestPath}`);
         if (isUnread && options.needsManifest) {
            throw new ManifestBindFailedError(
               MANIFEST,
               new Error("away"),
               false,
            );
         }
         await meanwhile?.();
         return {
            loaded: { manifest: row.manifestPath, released: false },
            commit: options.publish ? { captureRequests: "[]" } : {},
            manifestRead: row.manifestPath !== null && !isUnread,
            hold: async (now) => {
               expect(await rowNow(now.versionId)).toEqual(now);
               held = now;
               told.push("hold");
               return !isUnbound;
            },
            drop: () => void told.push("drop"),
         };
      },
      releaseVersion: (_packageName, _versionId, loaded) => {
         loaded.released = true;
      },
      prefetchManifest: (location) => {
         expect(heldLocks()).toEqual([]);
         told.push(`fetch ${location}`);
      },
      shareManifestFetches: async (fn, preread) => {
         if (preread) told.push("signed read");
         return fn();
      },
      checkBindingRecord: (_packageName, _versionId, loaded, record) => {
         checked = loaded;
         if (record.generation < 0) throw new BadRequestError("No such input.");
      },
      applyBindingRecord: (_packageName, _versionId, _loaded, record) =>
         void told.push(`record ${record.generation}`),
      downloaderFor: (_packageName, location) => (stagingPath) =>
         fs.promises.cp(location, stagingPath, { recursive: true }),
      admit: () => {},
      versionSlotLock: async (packageName, versionId, kind) =>
         slots.versionSlotLock(packageName, versionId, kind),
      withPackageLock: (_packageName, fn) => fn(),
      assertNoPackageCaseConflict: async () => {},
      isWatchMounted: async () => false,
      holdingUnversionedReads: (_packageName, fn) => fn(),
      retireUnversioned: () => {},
   };
}

type Options = Partial<Parameters<VersionService<Copy>["publish"]>[2]>;

function publish(options: Options = {}, version = "1.0.0") {
   const dir = path.join(root, "source");
   writePackageFiles(
      dir,
      { "model.malloy": "source: s is x" },
      { manifest: { name: PKG, version } },
   );
   return svc.publish(
      PKG,
      (staging) => fs.promises.cp(dir, staging, { recursive: true }),
      { sourceLocation: dir, promotion: "on-publish", ...options },
   );
}

const failure = (promise: Promise<unknown>): Promise<unknown> =>
   promise.then(
      () => undefined,
      (error: unknown) => error,
   );

beforeEach(async () => {
   let envPath: string;
   ({ root, envPath, db, repo } = await openTempStorage("version-prepared-", {
      id: ENV_ID,
      name: "env",
   }));
   told = [];
   asked = [];
   held = undefined;
   checked = undefined;
   isUnread = false;
   isUnbound = false;
   meanwhile = undefined;
   svc = new VersionService(repo, ENV_ID, new VersionStore(envPath), host());
});

afterEach(() => disposeTempStorage({ db, root }));

it("writes what a publish prepared with its row, and holds it then", async () => {
   const { loaded, promoted } = await publish({
      manifestLocation: MANIFEST,
      contract: { location: CONTRACT },
      accepted: true,
   });
   expect(told).toEqual([`prepare ${MANIFEST}`, "hold"]);
   expect(asked).toEqual([
      {
         publish: { contract: { location: CONTRACT }, accepted: true },
         needsManifest: false,
      },
   ]);
   expect(promoted).toBe(true);
   expect(held).toMatchObject({ manifestPath: MANIFEST, hostOwned: true });
   expect(await repo.getCaptureRequests!(ENV_ID, PKG, "1.0.0")).toBe("[]");
   expect(svc.cache.peek(PKG, "1.0.0")).toBe(loaded);
});

it("does not count a version as its host's when its manifest is not read", async () => {
   isUnread = true;
   await publish({ manifestLocation: MANIFEST });
   expect(held).toMatchObject({ manifestPath: MANIFEST, hostOwned: false });
});

it("drops what a publish prepared when it is refused, and writes no row", async () => {
   const refused = failure(publish({ validate: () => "Not this one." }));
   expect(await refused).toMatchObject({ message: "Not this one." });
   expect(told).toEqual(["prepare null", "drop"]);
   expect(await rowNow()).toBeNull();
});

it("binds beside the copy that answers, and serves the new one once its row is written", async () => {
   const { loaded: before } = await publish();
   told = [];
   meanwhile = async () => {
      expect(svc.cache.peek(PKG, "1.0.0")).toBe(before);
      expect((await rowNow())!.manifestPath).toBeNull();
   };
   const bound = await svc.setManifest(PKG, "1.0.0", MANIFEST);
   expect(told).toEqual([`fetch ${MANIFEST}`, `prepare ${MANIFEST}`, "hold"]);
   expect(asked.at(-1)).toEqual({ needsManifest: true });
   expect(held).toMatchObject({ manifestPath: MANIFEST, hostOwned: true });
   expect(svc.cache.peek(PKG, "1.0.0")).toBe(bound);
   expect(before.released).toBe(true);
});

it("changes nothing for a manifest that cannot be read, and for a binding record that is refused", async () => {
   const { loaded: before } = await publish();
   isUnread = true;
   expect(
      await failure(svc.setManifest(PKG, "1.0.0", MANIFEST)),
   ).toBeInstanceOf(ManifestBindFailedError);
   isUnread = false;
   told = [];
   const refused = failure(
      svc.setManifest(PKG, "1.0.0", MANIFEST, undefined, {
         generation: -1,
      } as never),
   );
   expect(await refused).toBeInstanceOf(BadRequestError);
   expect(told).toEqual([`fetch ${MANIFEST}`, `prepare ${MANIFEST}`, "drop"]);
   expect(await rowNow()).toEqual(held!);
   expect(svc.cache.peek(PKG, "1.0.0")).toBe(before);
   expect(before.released).toBe(false);
});

it("drops the copy of a version whose row is gone when it is written", async () => {
   await publish();
   told = [];
   meanwhile = async () => {
      await db.run("DELETE FROM versions");
   };
   expect(await failure(svc.setManifest(PKG, "1.0.0", MANIFEST))).toMatchObject(
      { message: "Package sales has no version 1.0.0." },
   );
   expect(told).toEqual([`fetch ${MANIFEST}`, `prepare ${MANIFEST}`, "drop"]);
});

it("binds no archived version", async () => {
   await publish();
   await publish({}, "1.1.0");
   await svc.setArchived(PKG, "1.0.0", true);
   told = [];
   expect(await failure(svc.setManifest(PKG, "1.0.0", MANIFEST))).toMatchObject(
      {
         message: expect.stringContaining("1.0.0 of package sales is archived"),
      },
   );
   expect(told).toEqual([`fetch ${MANIFEST}`]);
});

it("binds a published version that is placed again to what the placement names, and prepares none that names nothing", async () => {
   const first = await publish();
   told = [];
   expect((await publish()).loaded).toBe(first.loaded);
   expect(told).toEqual([]);
   const again = await publish({
      manifestLocation: MANIFEST,
      contract: { location: CONTRACT },
   });
   expect(asked.at(-1)).toEqual({
      publish: { contract: { location: CONTRACT }, accepted: true },
      needsManifest: false,
   });
   expect(again).toMatchObject({
      created: false,
      version: { manifestPath: MANIFEST, hostOwned: true },
   });
   expect(svc.cache.peek(PKG, "1.0.0")).toBe(again.loaded);
   expect(first.loaded.released).toBe(true);
});

it("changes nothing for a placement whose binding record is refused", async () => {
   const { loaded: before } = await publish();
   told = [];
   const refused = failure(
      publish({
         manifestLocation: MANIFEST,
         contract: { location: CONTRACT },
         bindingRecord: { generation: -1 } as never,
      }),
   );
   expect(await refused).toBeInstanceOf(BadRequestError);
   expect(told).toEqual([`prepare ${MANIFEST}`, "drop"]);
   expect(await rowNow()).toEqual(held!);
   expect(svc.cache.peek(PKG, "1.0.0")).toBe(before);
});

it("binds a placement at the location that its row has when the request brings a signed read of it", async () => {
   await publish({ manifestLocation: MANIFEST });
   told = [];
   await publish({ manifestLocation: MANIFEST });
   expect(told).toEqual([]);
   const manifestPreread = {
      location: MANIFEST,
      read: async () => ({ tableNameManifest: {}, extractEntries: {} }),
   };
   await publish({ manifestLocation: MANIFEST, manifestPreread });
   expect(told).toEqual(["signed read", `prepare ${MANIFEST}`, "hold"]);
});

it("applies a binding record before the copy answers", async () => {
   await publish();
   told = [];
   const bound = await svc.setManifest(PKG, "1.0.0", MANIFEST, undefined, {
      generation: 3,
   } as never);
   expect(told).toEqual([
      `fetch ${MANIFEST}`,
      `prepare ${MANIFEST}`,
      "record 3",
      "hold",
   ]);
   expect(checked).toBe(bound);
});

it("refuses a bind that is written and not bound, and answers from no copy of it", async () => {
   await publish();
   isUnbound = true;
   const refused = await failure(svc.setManifest(PKG, "1.0.0", MANIFEST));
   expect(refused).toBeInstanceOf(ServiceUnavailableError);
   expect((refused as Error).message).toContain("was recorded");
   expect((await rowNow())?.manifestPath).toBe(MANIFEST);
   expect(svc.cache.peek(PKG, "1.0.0")?.manifest).not.toBe(MANIFEST);
});

it("says of a publish that is written and not bound that it does not answer, and serves no copy of it", async () => {
   isUnbound = true;
   const refused = await failure(publish());
   expect(refused).toBeInstanceOf(ServiceUnavailableError);
   expect(await rowNow()).toMatchObject({ versionId: "1.0.0" });
   expect(svc.cache.peek(PKG, "1.0.0")).toBeUndefined();
});
