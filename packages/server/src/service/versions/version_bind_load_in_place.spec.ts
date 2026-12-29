// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A manifest bind that loads a copy in place of the one served
 * (docs/inputs.md, §2): the swap reports the new copy served once, and a
 * bind whose load runs out of time answers 504 with the copy before it
 * serving.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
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
import { preparedByLoad } from "../../test_helpers/prepared_by_load";
import { standaloneVersionSlots } from "../../test_helpers/version_slots";

const ENV_ID = "env-1";
const PKG = "sales";
const V = "1.0.0";

interface Loaded {
   id: number;
   manifest: string | null;
   released: boolean;
}

let root: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let store: VersionStore;
let envPath: string;
let loads: number;
/** Every copy loaded, in order. */
let copies: Loaded[];
let servedReports: Loaded[];
/** Resolves on the next served report. */
let nextServed: Promise<void>;
let onServed: () => void;
function armServed(): void {
   nextServed = new Promise((resolve) => {
      onServed = resolve;
   });
}
/** Runs inside the next load, before it returns. */
let duringNextLoad: (() => Promise<void>) | undefined;
/** What the host says a refused load stored and keeps. */
let retainedOnRefusal: string | undefined;

function host(): VersionHost<Loaded> {
   return {
      ...preparedByLoad<Loaded>(
         () => envPath,
         async (_packageName, _versionPath, version) => {
            const copy: Loaded = {
               id: ++loads,
               manifest: version.manifestPath,
               released: false,
            };
            copies.push(copy);
            const during = duringNextLoad;
            duringNextLoad = undefined;
            await during?.();
            return copy;
         },
      ),
      releaseVersion: (_packageName, _versionId, loaded) => {
         loaded.released = true;
      },
      retainedOnRefusal: () => retainedOnRefusal,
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
   ({ root, envPath, db, repo } = await openTempStorage("bind-in-place-", {
      id: ENV_ID,
      name: "env",
   }));
   store = new VersionStore(envPath);
   loads = 0;
   copies = [];
   servedReports = [];
   duringNextLoad = undefined;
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
      const bound = await svc.setManifest(PKG, V, null, {
         location: "gs://host/other.json",
      });
      await nextServed;
      // A second report, if one came, would have arrived by now.
      await settled();
      expect(bound).not.toBe(first);
      expect(first.released).toBe(true);
      expect(servedReports).toEqual([bound]);
   });
});

describe("a bind whose load runs out of time", () => {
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
      // The copy loaded before serves on, and the version's row is what it was.
      expect(svc.cache.peek(PKG, V)).toBe(first);
      expect(first.released).toBe(false);
      expect(first.manifest).toBeNull();
      expect((await svc.getVersion(PKG, V)).manifestPath).toBeNull();
   }

   it("stops the copy it loads at its deadline, keeping the copy served", async () => {
      const { svc, first } = await published();
      duringNextLoad = slowLoad(2_000);
      await expectTimedOutBind(
         svc,
         first,
         svc.setManifest(PKG, V, "gs://m/1.json", {
            location: "gs://host/other.json",
         }),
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
         svc.setManifest(PKG, V, "gs://m/1.json", {
            location: "gs://host/other.json",
         }),
      );
      expect(copies).toHaveLength(2);
      expect(copies[1].released).toBe(true);
   });

   it("answers 504 when the bind of the manifest ran out of time", async () => {
      const { svc, first } = await published();
      duringNextLoad = async () => {
         throw new ManifestBindFailedError(
            "gs://m/1.json",
            new PackageLoadTimeoutError(
               PKG,
               "compiling",
               "packageLoad.timeoutMs",
               100,
            ),
            false,
         );
      };
      await expectTimedOutBind(
         svc,
         first,
         svc.setManifest(PKG, V, "gs://m/1.json"),
      );
   });
});
