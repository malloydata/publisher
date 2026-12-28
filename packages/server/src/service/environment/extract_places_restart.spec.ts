// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where a published version's extract builds are, kept in the store: read by
 * the version's next load on a restarted server, before it binds any.
 */

import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type {
   ResourceRepository,
   VersionBindingStore,
} from "../../storage/DatabaseInterface";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import { pollUntil } from "../../test_helpers/poll";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { parsePackageName, VersionRef } from "../core/identity";
import { Environment } from "./environment";

usePackageLoadPool();

const PKG = "sales";
const BUILD = { address: "orders__x1", generation: 1, snapshot: 7 };
const lake = (bucketUrl: string) =>
   ({
      name: "lake",
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: { host: "catalog.test", databaseName: "lake" },
         },
         storage: { bucketUrl },
      },
   }) as never;
const HERE = lake("s3://here/data");
const MOVED = lake("s3://moved/data");

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
const opened: Environment[] = [];

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage("places-restart-", {
      id: "env-1",
      name: "testEnv",
   }));
});

afterEach(async () => {
   for (const env of opened.splice(0)) await env.closeAllConnections();
   await disposeTempStorage({ db, root });
});

async function server(): Promise<Environment> {
   const env = await Environment.create("testEnv", envPath, []);
   env.bindVersions(repo, "env-1", {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      bindings: repo as VersionBindingStore,
   });
   opened.push(env);
   return env;
}

const placesOf = (env: Environment) =>
   env.extractEnvironment().placesOf!(PKG, "1.0.0");

/** Publish the version holding `model`; with `refusal`, refused after its load. */
async function publish(env: Environment, model: string, refusal?: string) {
   const dir = path.join(root, "source");
   writePackageFiles(
      dir,
      { "m.malloy": model },
      { manifest: { name: PKG, version: "1.0.0" } },
   );
   await env.getVersionService()!.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(dir, stagingPath, { recursive: true });
      },
      {
         sourceLocation: dir,
         promotion: "on-publish",
         validate: () => {
            // As the load binds: before the version has a row.
            placesOf(env).bound(BUILD, HERE);
            return refusal;
         },
      },
   );
}

/** Whether a restarted server knows that the build was made before a move. */
async function knownAfterRestart(before: Environment): Promise<string> {
   await pollUntil(
      async () =>
         (await repo.getVersionBinding!("env-1", PKG, "1.0.0")) !== null,
   );
   await before.closeAllConnections();
   const after = await server();
   await after.getPackage(parsePackageName(PKG), false, {
      versionId: VersionRef.parse("1.0.0"),
   });
   placesOf(after).bound(BUILD, MOVED);
   return placesOf(after).standing(BUILD, MOVED);
}

it("outlives the server, though bound before the version had a row", async () => {
   const env = await server();
   await publish(env, "source: t is duckdb.sql('select 1 as id')\n");
   expect(await knownAfterRestart(env)).toBe("elsewhere");
});

it("outlives it too after a refused publish of other content under the id", async () => {
   const env = await server();
   await expect(
      publish(env, "source: t is duckdb.sql('select 1 as id')\n", "refused"),
   ).rejects.toThrow("refused");
   await publish(env, "source: t is duckdb.sql('select 2 as id')\n");
   expect(await knownAfterRestart(env)).toBe("elsewhere");
});
