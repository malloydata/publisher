// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A binding record a placement or a manifest bind would refuse changes
 * nothing (docs/inputs.md, §3, I16): the copy its check loaded under a
 * contract location the request names does not stay serving once that
 * location is put back, and a bind whose record is refused before its
 * manifest is written leaves the copy under the manifest it serves now as it
 * is, never rebound.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { BadRequestError } from "../../errors";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import type { BindingRecord } from "../inputs/binding_record";
import { type VersionHost, VersionService } from "./version_service";
import { VersionStore } from "./version_store";
import { standaloneVersionSlots } from "../../test_helpers/version_slots";

const ENV_ID = "env-1";
const PKG = "sales";

interface Loaded {
   versionId: string;
   manifest: string | null;
   contract: string | undefined;
}

let root: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let store: VersionStore;
let log: string[];
/** The contract location the host holds for the version now. */
let contractLocation: string | undefined;

/** A contract location a bind names. */
const C2 = "gs://host/c2.json";
/** A record whose handles only the contract at C2 declares. */
const NEW_CONTRACT_ONLY = {
   generation: 3,
   handles: [],
} as unknown as BindingRecord;

/** A record the host's check refuses, as one naming an unknown handle. */
const REFUSED = { generation: 9, handles: [] } as unknown as BindingRecord;

function host(): VersionHost<Loaded> {
   return {
      loadVersion: async (_packageName, _versionPath, version) => {
         log.push(`load ${version.versionId} ${version.manifestPath}`);
         return {
            versionId: version.versionId,
            manifest: version.manifestPath,
            contract: contractLocation,
         };
      },
      releaseVersion: () => {},
      bindVersionManifest: async (loaded, manifestPath) => {
         loaded.manifest = manifestPath;
         log.push(`bind ${loaded.versionId} ${manifestPath}`);
      },
      boundManifestOf: (loaded) => loaded.manifest,
      loadedContractLocationOf: (loaded) => loaded.contract,
      recordContractLocation: async (_packageName, _version, location) => {
         const before = contractLocation;
         contractLocation = location;
         return {
            restore: async () => {
               contractLocation = before;
            },
            sameContract: () => false,
         };
      },
      checkBindingRecord: (_packageName, _versionId, _loaded, record) => {
         if (record === REFUSED) {
            throw new BadRequestError("The version reads no handle absent.");
         }
      },
      applyBindingRecord: () => {},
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

function source(): string {
   const dir = path.join(root, "sources", "v1");
   writePackageFiles(
      dir,
      { "model.malloy": "source: s is x" },
      { manifest: { name: PKG, version: "1.0.0" } },
   );
   return dir;
}

beforeEach(async () => {
   let envPath: string;
   ({ root, envPath, db, repo } = await openTempStorage("record-precheck-", {
      id: ENV_ID,
      name: "env",
   }));
   store = new VersionStore(envPath);
   log = [];
   contractLocation = undefined;
});

afterEach(async () => {
   await disposeTempStorage({ db, root });
});

describe("a binding record refused before the manifest changes", () => {
   it("leaves no copy compiled against the placement's contract location serving", async () => {
      const svc = new VersionService<Loaded>(repo, ENV_ID, store, host());
      const location = source();
      await svc.publish(PKG, copyFrom(location), {
         sourceLocation: location,
         promotion: "on-publish",
      });
      await expect(
         svc.publish(PKG, copyFrom(location), {
            sourceLocation: location,
            promotion: "on-publish",
            contractLocation: "gs://host/c2.json",
            manifestLocation: "gs://m/2.json",
            bindingRecord: REFUSED,
         }),
      ).rejects.toThrow(/reads no handle absent/);
      expect(contractLocation).toBeUndefined();
      // The copy its check loaded read the location just put back.
      expect(svc.cache.peek(PKG, "1.0.0")?.contract).toBeUndefined();
   });

   it("keeps a cold bind's copy under the manifest it serves now, not rebound", async () => {
      const svc = new VersionService<Loaded>(repo, ENV_ID, store, host());
      const location = source();
      await svc.publish(PKG, copyFrom(location), {
         sourceLocation: location,
         promotion: "on-publish",
         manifestLocation: "gs://m/1.json",
      });
      svc.cache.evict(PKG, "1.0.0");
      log = [];
      await expect(
         svc.setManifest(PKG, "1.0.0", "gs://m/2.json", undefined, REFUSED),
      ).rejects.toThrow(/reads no handle absent/);
      expect(log).toEqual(["load 1.0.0 gs://m/1.json"]);
      expect(svc.cache.peek(PKG, "1.0.0")?.manifest).toBe("gs://m/1.json");
      expect((await svc.getVersion(PKG, "1.0.0")).manifestPath).toBe(
         "gs://m/1.json",
      );
   });

   it("checks the record against the contract the bind names, not the one the loaded copy compiled against", async () => {
      const svc = new VersionService<Loaded>(
         repo,
         ENV_ID,
         store,
         Object.assign(host(), {
            // Valid only under the contract the bind names.
            checkBindingRecord: (
               _packageName: string,
               _versionId: string,
               loaded: Loaded,
               record: BindingRecord,
            ) => {
               if (record === NEW_CONTRACT_ONLY && loaded.contract !== C2) {
                  throw new BadRequestError("The version reads no handle h2.");
               }
            },
         }),
      );
      const location = source();
      await svc.publish(PKG, copyFrom(location), {
         sourceLocation: location,
         promotion: "on-publish",
         manifestLocation: "gs://m/1.json",
      });
      log = [];
      await svc.setManifest(
         PKG,
         "1.0.0",
         "gs://m/2.json",
         C2,
         NEW_CONTRACT_ONLY,
      );
      // The copy reloaded under the new contract and the manifest served
      // now, then bound the new manifest: no read reached it before the
      // check.
      expect(log).toEqual([
         "load 1.0.0 gs://m/1.json",
         "bind 1.0.0 gs://m/2.json",
      ]);
      const served = svc.cache.peek(PKG, "1.0.0");
      expect(served?.contract).toBe(C2);
      expect(served?.manifest).toBe("gs://m/2.json");
      expect((await svc.getVersion(PKG, "1.0.0")).manifestPath).toBe(
         "gs://m/2.json",
      );
   });
});
