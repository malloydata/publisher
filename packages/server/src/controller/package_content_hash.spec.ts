// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every route that answers a `Package` for a version answers the version's
 * `contentHash`, the one its `PackageVersion` has, whatever is loaded:
 * over the real routes, controllers, Environment and registry.
 */
import { unloadVersion } from "../test_helpers/unload_version";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import request from "supertest";
import { Environment } from "../service/environment/environment";
import type { PackageAdmin } from "../service/server_root/environment_ports";
import type { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../storage/DatabaseInterface";
import { API_PREFIX, buildRouteApp } from "../test_helpers/route_app";
import { fakeOf } from "../test_helpers/store_fakes";
import { usePackageLoadPool } from "../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../test_helpers/temp_storage";
import { testRetrieval } from "../test_helpers/test_retrieval";
import { PackageController } from "./package.controller";
import { VersionController } from "./version.controller";

const ENV_NAME = "testEnv";
const PKG = "sales";
const PACKAGES = `${API_PREFIX}/environments/${ENV_NAME}/packages`;

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment;
let app: ReturnType<typeof buildRouteApp>;

/** A package tree in `dir`, whose model selects `value`. */
function tree(dir: string, value: number, version?: string): string {
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(
      path.join(dir, "publisher.json"),
      JSON.stringify({ name: path.basename(dir), ...(version && { version }) }),
   );
   fs.writeFileSync(
      path.join(dir, "model.malloy"),
      `source: ok is duckdb.sql("select ${value} as a")\n`,
   );
   return dir;
}
const source = (version: string, value: number) =>
   tree(path.join(root, "sources", version, PKG), value, version);

const publish = async (location: string, collection = PACKAGES) =>
   (
      await request(app)
         .post(collection)
         .send({ name: PKG, location })
         .expect(200)
   ).body;
const get = async (url: string) =>
   (await request(app).get(url).expect(200)).body;
const versionHash = async (version: string): Promise<string> =>
   (await get(`${PACKAGES}/${PKG}/versions/${version}`)).contentHash;

describe("a Package's contentHash", () => {
   usePackageLoadPool();

   beforeEach(async () => {
      ({ root, envPath, db, repo } = await openTempStorage("content-hash-", {
         id: "env-1",
         name: ENV_NAME,
      }));
      env = await Environment.create(ENV_NAME, envPath, []);
      env.bindVersions(repo, "env-1", {
         downloaderFor: (_packageName, location) => (stagingPath) =>
            fs.promises.cp(location, stagingPath, { recursive: true }),
      });
      const admin = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment: async () => env,
         downloadPackageInto: async (
            _environmentName: string,
            _packageName: string,
            location: string,
            targetPath: string,
         ) => {
            await fs.promises.cp(location, targetPath, { recursive: true });
         },
      });
      app = buildRouteApp({
         environmentStore: admin,
         packageController: new PackageController(admin, testRetrieval(admin)),
         versionController: new VersionController(admin),
      });
   });

   afterEach(async () => {
      await env.closeAllConnections();
      await disposeTempStorage({ db, root });
   });

   it("is the version's own on a publish, and the same when the same content is published again", async () => {
      const first = await publish(source("1.0.0", 1));
      expect(first).toMatchObject({ versionId: "1.0.0" });
      expect(first.contentHash).toMatch(/^[0-9a-f]{64}$/);
      expect(first.contentHash).toBe(await versionHash("1.0.0"));

      expect((await publish(source("1.0.0", 1))).contentHash).toBe(
         first.contentHash,
      );
      expect((await publish(source("2.0.0", 2))).contentHash).not.toBe(
         first.contentHash,
      );
   });

   it("is on every other route that answers a version's Package", async () => {
      await publish(source("1.0.0", 1));
      await publish(source("2.0.0", 2));
      const [one, two] = [
         await versionHash("1.0.0"),
         await versionHash("2.0.0"),
      ];
      const pkg = `${PACKAGES}/${PKG}`;

      expect((await get(pkg)).contentHash).toBe(two);
      expect((await get(`${pkg}?versionId=1.0.0`)).contentHash).toBe(one);
      expect((await get(`${pkg}?reload=true`)).contentHash).toBe(two);
      const bound = await request(app)
         .put(`${pkg}/versions/1.0.0/manifest`)
         .send({ manifestLocation: null })
         .expect(200);
      expect(bound.body.contentHash).toBe(one);
      const patched = await request(app)
         .patch(pkg)
         // Sent back whole, a stale hash included: read-only, so ignored.
         .send({ name: PKG, description: "Sales", contentHash: one })
         .expect(200);
      expect(patched.body).toMatchObject({
         description: "Sales",
         contentHash: two,
      });

      // The deprecated alias answers it as the routes it mirrors do.
      const legacy = `${API_PREFIX}/projects/${ENV_NAME}/packages`;
      expect((await publish(source("1.0.0", 1), legacy)).contentHash).toBe(one);
      expect((await get(`${legacy}/${PKG}`)).contentHash).toBe(two);
   });

   it("does not depend on what is loaded", async () => {
      await publish(source("1.0.0", 1));
      await publish(source("2.0.0", 2));
      const one = await versionHash("1.0.0");
      unloadVersion(env, PKG, "1.0.0");
      expect(
         (await get(`${PACKAGES}/${PKG}?versionId=1.0.0`)).contentHash,
      ).toBe(one);
   });

   it("is absent for a package without versions, and from a dry run", async () => {
      tree(path.join(envPath, "plain"), 1);
      const added = await request(app)
         .post(PACKAGES)
         .send({ name: "plain" })
         .expect(200);
      expect(added.body).toMatchObject({ name: "plain" });
      for (const answer of [
         added.body,
         await get(`${PACKAGES}/plain`),
         await get(`${PACKAGES}/plain?reload=true`),
      ]) {
         expect(answer).not.toHaveProperty("versionId");
         expect(answer).not.toHaveProperty("contentHash");
      }
      const dry = await publish(source("3.0.0", 3), `${PACKAGES}?dryRun=true`);
      expect(dry).toMatchObject({ versionId: "3.0.0" });
      expect(dry).not.toHaveProperty("contentHash");
   });
});
