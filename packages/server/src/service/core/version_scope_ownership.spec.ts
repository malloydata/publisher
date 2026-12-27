// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";

import { PackageVersionError } from "../../errors";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../storage/duckdb/schema";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";
import { parsePackageName, VersionRef } from "./identity";
import { declaredPackageScope, readPackageManifest } from "./package_manifest";
import type { ServingReader } from "../materialization/domain/serving_line";
import { readManifestVersion } from "../versions/version_store";

/**
 * publisher.json has one reader, so every reader of it sees what the load
 * sees: the canonical `materialization.scope`, and the same refusal of a
 * manifest that is not a JSON object.
 */
const ENV = "testEnv";
const ENV_ID = "env-1";
const PKG = "pkg";

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let readers: ServingReader[];

beforeEach(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "version-scope-ownership-")),
   );
   envPath = path.join(root, "env");
   fs.mkdirSync(envPath);
   db = new DuckDBConnection(":memory:");
   await db.initialize();
   await initializeSchema(db);
   await db.run(
      "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
      [ENV_ID, ENV, envPath],
   );
   repo = createDuckDBRepository(db);
   readers = [];
});

afterEach(async () => {
   await db.close();
   fs.rmSync(root, { recursive: true, force: true });
});

async function bootEnvironment(): Promise<Environment> {
   const env = await Environment.create(ENV, envPath, []);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
   });
   env.setRunStoreBindingResolver(async (_name, reader) => {
      readers.push(reader);
      return {};
   });
   return env;
}

describe("a version's materialization scope", () => {
   it("a version declaring materialization.scope=version reads its store entries as the version's own", async () => {
      const source = path.join(root, "source");
      writePackageFiles(
         source,
         { "m.malloy": `source: t is duckdb.sql("SELECT 1 AS a")\n` },
         {
            manifest: {
               name: PKG,
               version: "1.0.0",
               materialization: { scope: "version" },
            },
         },
      );
      const env = await bootEnvironment();
      await env.getVersionService()!.publish(
         PKG,
         async (stagingPath) => {
            await fs.promises.cp(source, stagingPath, { recursive: true });
         },
         { sourceLocation: source, promotion: "on-publish" },
      );
      await env.closeAllConnections();

      // A restart reads the version from its row and its store entries
      // before the compile.
      readers = [];
      const restarted = await bootEnvironment();
      await restarted.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });
      await restarted.closeAllConnections();
      // The read before the compile, which the compile's extract entries
      // come from.
      expect(readers[0]).toEqual({ versionId: "1.0.0", owned: "1.0.0" });
   });

   it("reads the canonical home, the deprecated root, and neither", async () => {
      const at = (manifest: unknown) => {
         const dir = fs.mkdtempSync(path.join(root, "m-"));
         fs.writeFileSync(
            path.join(dir, "publisher.json"),
            JSON.stringify(manifest),
         );
         return dir;
      };
      expect(
         await declaredPackageScope(
            at({ materialization: { scope: "version" } }),
         ),
      ).toBe("version");
      expect(await declaredPackageScope(at({ scope: "version" }))).toBe(
         "version",
      );
      expect(await declaredPackageScope(at({}))).toBe("package");
      // A conflict fails the load, so it is no answer here.
      expect(
         await declaredPackageScope(
            at({ scope: "package", materialization: { scope: "version" } }),
         ),
      ).toBeUndefined();
   });
});

describe("a publisher.json that is not a JSON object", () => {
   it("is refused by publish as invalid, as the load refuses it, not read as having no version", async () => {
      const dir = fs.mkdtempSync(path.join(root, "arr-"));
      fs.writeFileSync(path.join(dir, "publisher.json"), "[]");
      const read = await readPackageManifest(dir);
      expect("problem" in read && read.problem).toBe("not_object");

      const refused = await readManifestVersion(dir).then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(refused).toBeInstanceOf(PackageVersionError);
      expect((refused as PackageVersionError).reason).toBe(
         "PACKAGE_VERSION_INVALID",
      );
      expect((refused as Error).message).toContain("expected a JSON object");
   });
});
