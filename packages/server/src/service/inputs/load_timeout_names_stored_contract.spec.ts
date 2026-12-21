// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A published version's cold load stores the contract it captured before it
// binds. When the deadline then refuses the load in its binds, before it
// returns, the 504 names that write, which stays, rather than say nothing
// was committed.
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { PackageLoadTimeoutError } from "../../errors";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type {
   ResourceRepository,
   VersionContractStore,
} from "../../storage/DatabaseInterface";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { installSettings } from "../../test_helpers/settings_env";
import { Environment } from "../environment/environment";
import { packageLoadSignal } from "../sessions/package_load_deadline";

const ENV_ID = "env-1";
const PKG = "sales";
const V = "1.0.0";

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let store: VersionContractStore;
const opened: Environment[] = [];

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage("load-retained-", {
      id: ENV_ID,
      name: "testEnv",
   }));
   store = repo as VersionContractStore;
});

afterEach(async () => {
   for (const env of opened.splice(0)) await env.closeAllConnections();
   await disposeTempStorage({ db, root });
});

/** A published version, evicted, whose stored contract is gone. */
async function coldVersionWithNoContract() {
   const dir = path.join(root, "sources", V);
   writePackageFiles(
      dir,
      {
         "model.malloy": `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`,
      },
      { manifest: { name: PKG, version: V } },
   );
   const env = await Environment.create("testEnv", envPath, []);
   opened.push(env);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      contracts: store,
   });
   const versions = env.getVersionService()!;
   await versions.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(dir, stagingPath, { recursive: true });
      },
      { sourceLocation: dir, promotion: "on-publish" },
   );
   // Cold, with no stored contract: the next load captures and stores one.
   versions.cache.evict(PKG, V);
   await store.deleteVersionContract(ENV_ID, PKG, V);
   return versions;
}

describe("a cold version load the deadline refuses in its binds", () => {
   it("names the contract it stored in its timeout", async () => {
      const versions = await coldVersionWithNoContract();
      const bind = spyOn(
         Environment.prototype as unknown as {
            bindManifestIfConfigured: (...args: unknown[]) => Promise<void>;
         },
         "bindManifestIfConfigured",
      ).mockImplementation(async () => {
         throw new PackageLoadTimeoutError(
            PKG,
            "binding its manifest",
            "packageLoad.timeoutMs",
            1000,
         );
      });
      try {
         const failure = await versions.cache
            .get(PKG, V)
            .catch((error: unknown) => error);
         expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
         expect((failure as Error).message).toContain(
            `nothing else was committed, but version ${V}'s input contract, captured by this load, was stored before the deadline passed, and stays`,
         );
         expect(await store.getVersionContract(ENV_ID, PKG, V)).not.toBeNull();
      } finally {
         bind.mockRestore();
      }
   });

   it("names it when the deadline itself aborts the bind", async () => {
      const versions = await coldVersionWithNoContract();
      // The bind waits for the load's own deadline, then fails with why.
      const bind = spyOn(
         Environment.prototype as unknown as {
            bindManifestIfConfigured: (...args: unknown[]) => Promise<void>;
         },
         "bindManifestIfConfigured",
      ).mockImplementation(async () => {
         const signal = packageLoadSignal()!;
         await new Promise<void>((resolve) => {
            if (signal.aborted) resolve();
            else signal.addEventListener("abort", () => resolve());
         });
         throw signal.reason;
      });
      const { restore } = installSettings({
         env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "3000" },
      });
      try {
         const failure = await versions.cache
            .get(PKG, V)
            .catch((error: unknown) => error);
         expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
         expect((failure as Error).message).toContain(
            `version ${V}'s input contract, captured by this load, was stored before the deadline passed, and stays`,
         );
      } finally {
         restore();
         bind.mockRestore();
      }
   }, 30_000);
});
