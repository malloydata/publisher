// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A reload of an unversioned package bound to a manifest its location's
 * publisher.json does not name binds that manifest as its bytes read now.
 * The kept location must survive the bind's own recompile, which re-reads
 * the downloaded publisher.json: otherwise the rebind that follows takes it
 * for a package with no manifest, restores the replaced copy's tables, and
 * the package serves the old table while its metadata names the manifest.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { internalErrorToHttpError } from "../errors";
import { unrecordedAudit } from "../service/access_record";
import { Environment } from "../service/environment";
import type { PackageAdmin } from "../service/environment_ports";
import { parsePackageName } from "../service/identity";
import { QueryPrivileges } from "../service/model_query_request";
import type { Package } from "../service/package";
import { withNativeSchema } from "../test_helpers/host_manifest";
import { fakeOf } from "../test_helpers/store_fakes";
import { writePackageFiles } from "../test_helpers/temp_package";
import { testRetrieval } from "../test_helpers/test_retrieval";
import { PackageController } from "./package.controller";

const MODEL = `##! experimental.persistence
source: base is duckdb.sql("SELECT 1 AS a")

#(materialize) name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}
`;

/** The manifest of a build that binds `summary` to `table`. */
function manifestText(id: string, table: string, builtAt: string): string {
   return JSON.stringify({
      builtAt,
      strict: false,
      entries: {
         [id]: withNativeSchema(
            {
               sourceEntityId: id,
               sourceName: "summary",
               physicalTableName: table,
               connectionName: "duckdb",
            },
            [
               { name: "a", type: "INTEGER" },
               { name: "n", type: "BIGINT" },
            ],
         ),
      },
   });
}

/** `summary`'s total `n`: 42 from the old table, 7 from the new one. */
async function total(pkg: Package): Promise<number> {
   const res = await pkg
      .getModel("m.malloy")!
      .runQuery(
         unrecordedAudit(),
         { query: "run: summary -> { aggregate: t is n.sum() }" },
         QueryPrivileges.of({ bypassFilters: true }),
      );
   return Number((res.compactResult as unknown as { t: number }[])[0].t);
}

describe("a reload of a package bound to a manifest rewritten in place", () => {
   let root: string;
   let env: Environment;

   beforeEach(() => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "reload-kept-rewritten-")),
      );
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => {});
      fs.rmSync(root, { recursive: true, force: true });
   });

   it("serves the manifest's new table, and keeps naming it", async () => {
      const source = path.join(root, "source");
      // The location's own publisher.json names no manifest.
      writePackageFiles(
         source,
         { "m.malloy": MODEL },
         { manifest: { name: "pkg" } },
      );
      fs.mkdirSync(path.join(root, "env"));
      env = await Environment.create("testEnv", path.join(root, "env"), []);
      // As the store wires it: a run store that holds no run, so an
      // unversioned reload binds what the copy it replaces bound.
      env.setRunStoreBindingResolver(async () => ({}));
      await env.installPackage(
         "pkg",
         async (staging) => fs.cpSync(source, staging, { recursive: true }),
         { update: { location: source } },
      );
      const pkg = await env.getPackage(parsePackageName("pkg"), false);
      const duckdb = await pkg
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE old_t AS SELECT 1 AS a, 42::BIGINT AS n",
      );
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE new_t AS SELECT 1 AS a, 7::BIGINT AS n",
      );
      const id = Object.values(pkg.getBuildPlan()?.sources ?? {})[0]!
         .sourceEntityId!;
      const manifest = path.join(root, "b.manifest.json");
      fs.writeFileSync(
         manifest,
         manifestText(id, "old_t", "2026-01-01T00:00:00Z"),
      );
      await env.updatePackage("pkg", { manifestLocation: manifest });
      expect(await total(env.peekPackage("pkg")!)).toBe(42);

      // The host rewrites the manifest in place: same key, same columns.
      fs.writeFileSync(
         manifest,
         manifestText(id, "new_t", "2026-01-02T00:00:00Z"),
      );
      const store = fakeOf<PackageAdmin>({
         getEnvironment: async () => env,
         downloadPackageInto: async (
            _environment: string,
            _package: string,
            location: string,
            target: string,
         ) => fs.cpSync(location, target, { recursive: true }),
      } as never);
      const controller = new PackageController(store, testRetrieval(store));
      const reloaded = await controller.reloadPackage("testEnv", "pkg");

      expect(reloaded.mode).toBe("reinstalled");
      const served = env.peekPackage("pkg")!;
      expect(served.getManifestLocation()).toBe(manifest);
      expect(await total(served)).toBe(7);
   }, 30_000);

   it("holds the kept manifest in the canonical publisher.json before the reload commits, whatever the downloaded one names", async () => {
      const source = path.join(root, "source");
      writePackageFiles(
         source,
         { "m.malloy": MODEL },
         { manifest: { name: "pkg" } },
      );
      fs.mkdirSync(path.join(root, "env"));
      env = await Environment.create("testEnv", path.join(root, "env"), []);
      env.setRunStoreBindingResolver(async () => ({}));
      await env.installPackage(
         "pkg",
         async (staging) => fs.cpSync(source, staging, { recursive: true }),
         { update: { location: source } },
      );
      const pkg = await env.getPackage(parsePackageName("pkg"), false);
      const id = Object.values(pkg.getBuildPlan()?.sources ?? {})[0]!
         .sourceEntityId!;
      const manifest = path.join(root, "b.manifest.json");
      fs.writeFileSync(
         manifest,
         manifestText(id, "old_t", "2026-01-01T00:00:00Z"),
      );
      await (
         await pkg.getMalloyConfig().connections.lookupConnection("duckdb")
      ).runSQL(
         "CREATE OR REPLACE TABLE old_t AS SELECT 1 AS a, 42::BIGINT AS n",
      );
      await env.updatePackage("pkg", { manifestLocation: manifest });

      // The location now serves a publisher.json that names an https manifest.
      fs.writeFileSync(
         path.join(source, "publisher.json"),
         JSON.stringify({
            name: "pkg",
            manifestLocation: "https://h.example.test/downloaded.json",
         }),
      );
      // The process dies between the commit and the post-commit rewrite: what is on disk then is what the next boot binds.
      let onDisk: { manifestLocation?: string } | undefined;
      const commit = spyOn(
         env as unknown as { commitLoadedPackage: () => Promise<unknown> },
         "commitLoadedPackage",
      ).mockImplementation(async () => {
         onDisk = JSON.parse(
            fs.readFileSync(
               path.join(root, "env", "pkg", "publisher.json"),
               "utf-8",
            ),
         );
         throw new Error("the process died");
      });
      const store = fakeOf<PackageAdmin>({
         getEnvironment: async () => env,
         downloadPackageInto: async (
            _environment: string,
            _package: string,
            location: string,
            target: string,
         ) => fs.cpSync(location, target, { recursive: true }),
      } as never);
      try {
         await new PackageController(store, testRetrieval(store))
            .reloadPackage("testEnv", "pkg")
            .catch(() => undefined);
      } finally {
         commit.mockRestore();
      }
      expect(onDisk?.manifestLocation).toBe(manifest);
   }, 30_000);

   describe("when the location's publisher.json is read-only", () => {
      /** A package installed from `source`, bound to a manifest when asked, then reloaded from a source whose publisher.json is `downloaded`, mode 0444. */
      async function reloadFromReadOnly(
         bound: boolean,
         downloaded: (manifest: string) => Record<string, unknown>,
      ) {
         const source = path.join(root, "source");
         writePackageFiles(
            source,
            { "m.malloy": MODEL },
            { manifest: { name: "pkg" } },
         );
         fs.mkdirSync(path.join(root, "env"));
         env = await Environment.create("testEnv", path.join(root, "env"), []);
         env.setRunStoreBindingResolver(async () => ({}));
         await env.installPackage(
            "pkg",
            async (staging) => fs.cpSync(source, staging, { recursive: true }),
            { update: { location: source } },
         );
         const pkg = await env.getPackage(parsePackageName("pkg"), false);
         const id = Object.values(pkg.getBuildPlan()?.sources ?? {})[0]!
            .sourceEntityId!;
         const manifest = path.join(root, "b.manifest.json");
         fs.writeFileSync(
            manifest,
            manifestText(id, "old_t", "2026-01-01T00:00:00Z"),
         );
         await (
            await pkg.getMalloyConfig().connections.lookupConnection("duckdb")
         ).runSQL(
            "CREATE OR REPLACE TABLE old_t AS SELECT 1 AS a, 42::BIGINT AS n",
         );
         if (bound)
            await env.updatePackage("pkg", { manifestLocation: manifest });
         const publisherJson = path.join(source, "publisher.json");
         fs.writeFileSync(publisherJson, JSON.stringify(downloaded(manifest)));
         fs.chmodSync(publisherJson, 0o444);
         const store = fakeOf<PackageAdmin>({
            getEnvironment: async () => env,
            downloadPackageInto: async (
               _environment: string,
               _package: string,
               location: string,
               target: string,
            ) => fs.cpSync(location, target, { recursive: true }),
         } as never);
         const answer = await new PackageController(store, testRetrieval(store))
            .reloadPackage("testEnv", "pkg")
            .then(
               (reloaded) => ({ mode: reloaded.mode }),
               (error: unknown) => ({
                  status: internalErrorToHttpError(error as Error, {
                     log: false,
                  }).status,
               }),
            );
         return { answer, manifest, pkg };
      }

      it("reloads a package never bound to a manifest, writing nothing", async () => {
         const { answer } = await reloadFromReadOnly(false, () => ({
            name: "pkg",
         }));
         expect(answer).toEqual({ mode: "reinstalled" });
      }, 30_000);

      it("reloads a package bound to the manifest the file names, writing nothing", async () => {
         const { answer } = await reloadFromReadOnly(true, (manifest) => ({
            name: "pkg",
            manifestLocation: manifest,
         }));
         expect(answer).toEqual({ mode: "reinstalled" });
      }, 30_000);

      it("refuses a reload whose file names another manifest than the one bound, and the served copy goes on", async () => {
         const { answer, pkg } = await reloadFromReadOnly(true, () => ({
            name: "pkg",
            manifestLocation: "https://h.example.test/downloaded.json",
         }));
         expect(answer).toEqual({ status: 500 });
         expect(env.peekPackage("pkg")).toBe(pkg);
      }, 30_000);
   });
});
