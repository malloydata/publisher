// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A version bound to an https manifest by a request keeps it where the server
// reads it: the accessor names it, an orchestrated build seeds from it, the
// registered-manifest check lists it, and no content warning is raised.
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { VersionController } from "../../controller/version.controller";
import { fakeOf } from "../../test_helpers/store_fakes";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
   type TempStorage,
} from "../../test_helpers/temp_storage";
import { Environment } from "./environment";
import type { PackageAdmin } from "../server_root/environment_ports";
import { ManifestCommitter } from "../materialization/run/manifest_committer";
import { MANIFEST_HTTPS_FOR_TESTS } from "../materialization/run/manifest_loader";

const ENV_ID = "env-1";
const PKG = "sales";
const V = "1.0.0";
const HTTPS = "https://host.example.test/m.json";
const originalFetch = MANIFEST_HTTPS_FOR_TESTS.fetch;
let requested: string[];
let storage: TempStorage;
let env: Environment | undefined;

beforeEach(async () => {
   requested = [];
   MANIFEST_HTTPS_FOR_TESTS.fetch = (async (input: unknown) => {
      requested.push(String(input));
      return Response.json({ entries: {} });
   }) as never;
   storage = await openTempStorage("versioned-manifest-", {
      id: ENV_ID,
      name: "testEnv",
   });
});
afterEach(async () => {
   MANIFEST_HTTPS_FOR_TESTS.fetch = originalFetch;
   await env?.closeAllConnections();
   env = undefined;
   await disposeTempStorage(storage);
});

describe("a version bound to an https manifest by a PUT", () => {
   it("names it through the accessor, seeds from it, registers it, and carries no content warning", async () => {
      env = await Environment.create("testEnv", storage.envPath, []);
      env.bindVersions(storage.repo, ENV_ID, {
         downloaderFor: (_packageName, location) => async (staging) => {
            await fs.promises.cp(location, staging, { recursive: true });
         },
      });
      const dir = path.join(storage.root, "sources", V);
      writePackageFiles(
         dir,
         {
            "model.malloy": `source: numbers is duckdb.sql("SELECT 1 AS answer")\n`,
         },
         { manifest: { name: PKG, version: V } },
      );
      await env
         .getVersionService()!
         .publish(
            PKG,
            async (staging) =>
               fs.promises.cp(dir, staging, { recursive: true }),
            { sourceLocation: dir, promotion: "on-publish" },
         );
      const bound = env;
      await new VersionController(
         fakeOf<PackageAdmin>({
            publisherConfigIsFrozen: false,
            getEnvironment: async () => bound,
         }),
      ).setManifest("testEnv", PKG, V, { manifestLocation: HTTPS });
      const copy = (await env.getVersionService()!.getLoaded(PKG, V))!.loaded;

      expect(copy.getReadableManifestLocation()).toBe(HTTPS);
      expect(
         (copy.getPackageMetadata().warnings ?? []).map((w) => w.code),
      ).not.toContain("content-manifest-not-bound");
      requested.length = 0;
      await new ManifestCommitter({} as never).seedFromBoundManifest(
         {},
         copy,
         undefined,
         [],
      );
      expect(requested).toEqual([HTTPS]);
      expect(
         (await env.registeredManifests()).map((m) => m.manifestLocation),
      ).toEqual([HTTPS]);
   });
});
