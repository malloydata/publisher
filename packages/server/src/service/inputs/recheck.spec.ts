// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** A published version's inputs, checked by a reload or a route. */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type { EnvironmentStore } from "../server_root/environment_store";
import { EnvironmentNotFoundError } from "../../errors";
import { PackageController } from "../../controller/package.controller";
import type {
   ResourceRepository,
   VersionContractStore,
} from "../../storage/DatabaseInterface";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import { inputChecksSettled } from "../../test_helpers/input_checks";
import { checkInputs } from "../../test_helpers/holder_for_specs";
import { installSettings } from "../../test_helpers/settings_env";
import { testRetrieval } from "../../test_helpers/test_retrieval";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { parsePackageName, VersionRef } from "../core/identity";
import { Environment } from "../environment/environment";
import {
   waitUnlessAborted,
   withPackageLoadDeadline,
} from "../sessions/package_load_deadline";
import { currentSessionScope } from "../sessions/scope";
import { Package } from "../package/package";
import { getPackageLoadPool } from "../package/load/package_load_pool";
import { heldModel } from "../../test_helpers/spec_environment";

usePackageLoadPool();

const ENV_ID = "env-1";
const PKG = "sales";
const V = "1.0.0";
const AS_PUBLISHED = "SELECT 1 AS id, 'a' AS label, 'x' AS extra";
const COLUMN_GONE = "SELECT 1 AS id, 'a' AS label";
const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: {
      setupSQL: `CREATE TABLE IF NOT EXISTS t AS ${AS_PUBLISHED}`,
   },
};

let restoreSettings: () => void;
let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let store: VersionContractStore;
const opened: Environment[] = [];

beforeEach(async () => {
   restoreSettings = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
   ({ root, envPath, db, repo } = await openTempStorage("background-check-", {
      id: ENV_ID,
      name: "testEnv",
   }));
   store = repo as VersionContractStore;
});

afterEach(async () => {
   for (const env of opened.splice(0)) await env.closeAllConnections();
   await disposeTempStorage({ db, root });
   restoreSettings();
});

/** A server's environment over the same store: a second one is a restart. */
async function server(): Promise<Environment> {
   const env = await Environment.create("testEnv", envPath, [
      WAREHOUSE as never,
   ]);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      contracts: store,
   });
   await checkInputs(env);
   opened.push(env);
   return env;
}

/** Publish the version, its table as the contract says, and stop that server. */
async function published(): Promise<void> {
   const dir = path.join(root, "source");
   writePackageFiles(
      dir,
      {
         "model.malloy": "source: t is warehouse.table('t')\n",
      },
      { manifest: { name: PKG, version: V } },
   );
   const env = await server();
   await table(env, AS_PUBLISHED);
   await env.getVersionService()!.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(dir, stagingPath, { recursive: true });
      },
      { sourceLocation: dir, promotion: "on-publish" },
   );
   await inputChecksSettled(env, PKG, V);
   await env.closeAllConnections();
}

/** Write the table that the version reads. */
async function table(env: Environment, rows: string): Promise<void> {
   const warehouse = await env.getMalloyConnection("warehouse");
   await warehouse.runSQL(`CREATE OR REPLACE TABLE t AS ${rows}`);
}

/** The version as its first request finds it: loaded, whatever its check has found. */
function load(env: Environment): Promise<Package> {
   return env.getPackage(parsePackageName(PKG), false, {
      versionId: VersionRef.parse(V),
   });
}

describe("a check whose caller goes away", () => {
   /** Checks that wait for `release`, and end when what asked for them has gone. */
   function brokeredChecks() {
      const { promise: gate, resolve: release } = Promise.withResolvers<void>();
      const original = Package.prototype.checkInputs;
      const spy = spyOn(Package.prototype, "checkInputs").mockImplementation(
         async function (this: Package) {
            await gate;
            currentSessionScope()?.signal?.throwIfAborted();
            return original.call(this);
         },
      );
      return { spy, release };
   }

   /** A reload a client abandons, as the controller runs one. */
   function reloadUntil(env: Environment, client: AbortSignal) {
      return withPackageLoadDeadline(
         PKG,
         () =>
            waitUnlessAborted(
               undefined,
               env.recheckVersion(PKG, V, "reload"),
               () => undefined,
            ),
         { disconnect: client, startedAt: performance.now() },
      ).catch((error: unknown) => error);
   }

   it("still answers the others who share it", async () => {
      await published();
      const env = await server();
      await load(env);
      const { spy, release } = brokeredChecks();
      try {
         await table(env, COLUMN_GONE);
         const client = new AbortController();
         const reload = reloadUntil(env, client.signal);
         const other = env.recheckVersion(PKG, V, "route");
         client.abort(new Error("the client went away"));
         expect(await reload).toBeInstanceOf(Error);
         release();
         const answered = await other;
         expect(answered.refusedInputCount()).toBe(1);
      } finally {
         release();
         spy.mockRestore();
      }
   });

   it("refuses those who wait for it when the environment closes", async () => {
      await published();
      const env = await server();
      await load(env);
      const { spy, release } = brokeredChecks();
      try {
         const waiting = [
            env.recheckVersion(PKG, V, "reload"),
            env.recheckVersion(PKG, V, "route"),
         ].map((check) => check.catch((error: unknown) => error));
         const closed = env.closeAllConnections();
         release();
         await closed;
         for (const error of await Promise.all(waiting)) {
            expect(error).toBeInstanceOf(EnvironmentNotFoundError);
         }
         expect(spy.mock.calls.length).toBe(1);
      } finally {
         release();
         spy.mockRestore();
      }
   });
});

describe("a loaded version", () => {
   it("is checked by a reload, which answers after the check, compiles nothing and takes no new column", async () => {
      await published();
      const env = await server();
      const loaded = await load(env);
      await inputChecksSettled(env, PKG, V);
      const environments = {
         publisherConfigIsFrozen: false,
         getEnvironment: async () => env,
      } as unknown as EnvironmentStore;
      const controller = new PackageController(
         environments,
         testRetrieval(environments),
      );
      const reload = () =>
         controller.reloadPackage("testEnv", PKG, "rest", VersionRef.parse(V));
      const compiles = spyOn(getPackageLoadPool(), "makeSaves");
      try {
         await table(env, `${AS_PUBLISHED}, 1 AS added`);
         expect((await reload()).mode).toBe("unchanged");
         expect(loaded.refusedInputCount()).toBe(0);
         const t = (await heldModel(loaded, "model.malloy"))?.getModelDef()
            ?.contents.t as { fields: { name: string }[] } | undefined;
         expect(t?.fields.map((f) => f.name)).toEqual(["id", "label", "extra"]);
         await table(env, COLUMN_GONE);
         expect((await reload()).mode).toBe("unchanged");
         expect(loaded.refusedInputCount()).toBe(1);
         expect(compiles).not.toHaveBeenCalled();
         expect(env.getVersionService()!.cache.peek(PKG, V)).toBe(loaded);
      } finally {
         compiles.mockRestore();
      }
   });
});
