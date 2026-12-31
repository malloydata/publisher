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

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { internalErrorToHttpError } from "../errors";
import { unrecordedAudit } from "../service/governance/access_record";
import { Environment } from "../service/environment/environment";
import type { PackageAdmin } from "../service/server_root/environment_ports";
import { parsePackageName } from "../service/core/identity";
import { QueryPrivileges } from "../service/query/model_query_request";
import type { Package } from "../service/package/package";
import { withNativeSchema } from "../test_helpers/host_manifest";
import { fakeOf } from "../test_helpers/store_fakes";
import { writePackageFiles } from "../test_helpers/temp_package";
import { testRetrieval } from "../test_helpers/test_retrieval";
import { PackageController } from "./package.controller";
import { heldModel } from "../test_helpers/spec_environment";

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
   const res = await (await heldModel(pkg, "m.malloy"))!.runQuery(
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
});

describe("a reload whose re-fetched publisher.json cannot be read", () => {
   let root: string;
   let env: Environment;

   beforeEach(() => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "reload-bad-publisher-json-")),
      );
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => {});
      fs.rmSync(root, { recursive: true, force: true });
   });

   /** Installs `pkg` (bound to a manifest when asked), breaks the location's publisher.json with `break_`, reloads, and says what was answered and what is left. */
   async function reloadBroken(
      bound: boolean,
      break_: (publisherJson: string) => void,
   ) {
      const source = path.join(root, "source");
      writePackageFiles(
         source,
         { "m.malloy": MODEL },
         {
            manifest: {
               name: "pkg",
               description: "declared",
               explores: ["m.malloy"],
            },
         },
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
      if (bound) await env.updatePackage("pkg", { manifestLocation: manifest });
      const served = env.peekPackage("pkg");
      const publisherJson = path.join(source, "publisher.json");
      const before = fs.readFileSync(
         path.join(root, "env", "pkg", "publisher.json"),
         "utf-8",
      );
      break_(publisherJson);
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
               status: internalErrorToHttpError(error as Error, { log: false })
                  .status,
            }),
         );
      return {
         answer,
         served,
         publisherJsonUnchanged:
            fs.readFileSync(
               path.join(root, "env", "pkg", "publisher.json"),
               "utf-8",
            ) === before,
      };
   }

   const INVALID_JSON = '{ "name": "pkg", "description": "new", }';
   const cases: [
      string,
      boolean,
      (publisherJson: string) => void,
      { status: number },
   ][] = [
      [
         "invalid JSON, bound to a manifest",
         true,
         (pj) => fs.writeFileSync(pj, INVALID_JSON),
         { status: 424 },
      ],
      [
         "a JSON array, bound to a manifest",
         true,
         (pj) => fs.writeFileSync(pj, "[]"),
         { status: 424 },
      ],
      [
         "missing, bound to a manifest",
         true,
         (pj) => fs.rmSync(pj),
         { status: 400 },
      ],
      [
         "invalid JSON, bound to none",
         false,
         (pj) => fs.writeFileSync(pj, INVALID_JSON),
         { status: 424 },
      ],
      ["missing, bound to none", false, (pj) => fs.rmSync(pj), { status: 400 }],
   ];
   for (const [label, bound, break_, expected] of cases) {
      it(`refuses a re-fetched publisher.json that is ${label}, and the served copy and its file go on`, async () => {
         const { answer, served, publisherJsonUnchanged } = await reloadBroken(
            bound,
            break_,
         );
         expect(answer).toEqual(expected);
         expect(env.peekPackage("pkg")).toBe(served);
         expect(publisherJsonUnchanged).toBe(true);
      }, 30_000);
   }
});
