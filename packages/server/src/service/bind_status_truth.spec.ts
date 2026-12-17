// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a package's binding status reports is what serves. A manifest bind
 * whose extract bind fails after its recompile bound the new database tables
 * puts the tables before back, so `bind_failed` holds; one that cannot is
 * reported `bind_failed`, never bound or live, and is bound again after a
 * transient failure. A version a host takes over is reported live only
 * once it serves live.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { withNativeSchema } from "../test_helpers/host_manifest";
import { writePackageFiles } from "../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../test_helpers/temp_storage";
import { unrecordedAudit } from "./access_record";
import { Environment } from "./environment";
import { parsePackageName, VersionRef } from "./identity";
import { QueryPrivileges } from "./model_query_request";
import type { Package } from "./package";
import { setTransientRetryPolicyForTesting } from "./transient_retry";

const MODEL = `##! experimental.persistence
source: base is duckdb.sql("SELECT 1 AS a")

#(materialize) name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}
`;

const COLUMNS = [
   { name: "a", type: "INTEGER" },
   { name: "n", type: "BIGINT" },
];

/** `summary`'s total `n`: 1 live, 42 from summary_a, 7 from summary_b. */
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

function entityIdOf(pkg: Package): string {
   return Object.values(pkg.getBuildPlan()?.sources ?? {})[0]!.sourceEntityId!;
}

describe("a manifest bind whose extracts fail after its recompile", () => {
   let rootDir: string;
   let env: Environment;
   let pkg: Package;
   let manifest: string;

   beforeEach(async () => {
      rootDir = await fs.realpath(
         await fs.mkdtemp(path.join(os.tmpdir(), "publisher-bind-truth-")),
      );
      const envPath = path.join(rootDir, "env");
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "m.malloy": MODEL },
         { manifest: { name: "pkg" } },
      );
      env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
      pkg = await env.getPackage(parsePackageName("pkg"), false);
      const duckdb = await pkg
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_b AS SELECT 1 AS a, 7::BIGINT AS n",
      );
      const id = entityIdOf(pkg);
      manifest = path.join(rootDir, "manifest.json");
      await fs.writeFile(
         manifest,
         JSON.stringify({
            builtAt: "2026-01-01T00:00:00Z",
            strict: false,
            entries: {
               [id]: withNativeSchema(
                  {
                     sourceEntityId: id,
                     sourceName: "summary",
                     physicalTableName: "summary_b",
                     connectionName: "duckdb",
                  },
                  COLUMNS,
               ),
            },
         }),
      );
      // Extracts were bound before, so the bind binds them again, and that
      // bind fails.
      const mz = pkg.materialization();
      spyOn(mz, "hasBoundExtractEntries").mockReturnValue(true);
      const bindCompiled = mz.bindCompiled.bind(mz);
      spyOn(mz, "bindCompiled").mockImplementation(
         async (update: Parameters<typeof bindCompiled>[0]) => {
            if (update && "extracts" in update) {
               throw new Error("injected: the extract bind failed");
            }
            return bindCompiled(update);
         },
      );
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => {});
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   const bind = () =>
      (
         env as unknown as {
            bindManifest: (...a: unknown[]) => Promise<void>;
         }
      ).bindManifest(pkg, manifest, "always", undefined, "serve-live");

   it("puts the tables before back, so bind_failed serves live", async () => {
      expect(await total(pkg)).toBe(1);
      await bind();
      expect(pkg.getOperationalFields().manifestBindingStatus).toBe(
         "bind_failed",
      );
      expect(pkg.materialization().binding.hasBoundTableNameManifest()).toBe(
         false,
      );
      expect(await total(pkg)).toBe(1);
   });

   it("reports bind_failed when the tables before cannot be put back, and binds again after a transient failure", async () => {
      setTransientRetryPolicyForTesting({ firstDelayMs: 20, maxDelayMs: 20 });
      try {
         // The extract bind fails once, transiently; the retry binds it.
         const mz = pkg.materialization();
         (mz.bindCompiled as unknown as { mockRestore(): void }).mockRestore();
         const bindCompiled = mz.bindCompiled.bind(mz);
         let extractFailures = 0;
         spyOn(mz, "bindCompiled").mockImplementation(
            async (update: Parameters<typeof bindCompiled>[0]) => {
               if (update && "extracts" in update && extractFailures === 0) {
                  extractFailures++;
                  throw new Error("read ECONNRESET");
               }
               return bindCompiled(update);
            },
         );
         // The put-back fails, once.
         const reload = pkg.reloadAllModels.bind(pkg);
         let putBackFailures = 0;
         spyOn(pkg, "reloadAllModels").mockImplementation(
            async (entries: Parameters<typeof reload>[0], options) => {
               if (Object.keys(entries).length === 0 && putBackFailures === 0) {
                  putBackFailures++;
                  throw new Error("injected: the put-back recompile failed");
               }
               return reload(entries, options);
            },
         );
         // The retry binds only the manifest the package still names.
         spyOn(pkg, "getManifestLocation").mockReturnValue(manifest);
         await bind();
         // The manifest's tables serve, but its extracts did not bind:
         // never reported bound, nor live.
         expect(await total(pkg)).toBe(7);
         expect(pkg.getOperationalFields().manifestBindingStatus).toBe(
            "bind_failed",
         );
         // Transient: bound again in the background.
         const deadline = Date.now() + 10_000;
         while (
            pkg.getOperationalFields().manifestBindingStatus !== "bound" &&
            Date.now() < deadline
         ) {
            await new Promise((resolve) => setTimeout(resolve, 20));
         }
         const fields = pkg.getOperationalFields();
         expect(fields.manifestBindingStatus).toBe("bound");
         expect(fields.boundManifestUri).toBe(manifest);
         expect(await total(pkg)).toBe(7);
      } finally {
         setTransientRetryPolicyForTesting(undefined);
      }
   });
});

describe("a version a host takes over", () => {
   let root: string;
   let db: Awaited<ReturnType<typeof openTempStorage>>["db"];
   let env: Environment;

   beforeEach(async () => {
      const storage = await openTempStorage("publisher-host-live-", {
         id: "env-1",
         name: "testEnv",
      });
      root = storage.root;
      db = storage.db;
      env = await Environment.create("testEnv", storage.envPath, []);
      env.bindVersions(storage.repo, "env-1", {
         downloaderFor: (_packageName, location) => async (stagingPath) => {
            await fs.cp(location, stagingPath, { recursive: true });
         },
      });
      const source = path.join(root, "src");
      writePackageFiles(
         source,
         { "m.malloy": MODEL },
         { manifest: { name: "pkg", version: "1.0.0" } },
      );
      await env.getVersionService()!.publish(
         "pkg",
         async (stagingPath) => {
            await fs.cp(source, stagingPath, { recursive: true });
         },
         { sourceLocation: source, promotion: "on-publish" },
      );
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => {});
      await disposeTempStorage({ db, root });
   });

   it("is reported live only once its take-live recompile succeeds", async () => {
      const pkg = await env.getPackage(parsePackageName("pkg"), false, {
         versionId: VersionRef.parse("1.0.0"),
      });
      const duckdb = await pkg
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_a AS SELECT 1 AS a, 42::BIGINT AS n",
      );
      // Bound from this server's own store, with no manifestLocation.
      await pkg.reloadAllModels({
         [entityIdOf(pkg)]: withNativeSchema(
            { tableName: "summary_a", connectionName: "duckdb" },
            COLUMNS,
         ),
      });
      pkg.materialization().markManifestBound("local-store", "d");
      expect(await total(pkg)).toBe(42);

      const reload = pkg.reloadAllModels.bind(pkg);
      const failing = spyOn(pkg, "reloadAllModels").mockImplementation(
         async (entries: Parameters<typeof reload>[0], options) => {
            if (Object.keys(entries).length === 0) {
               throw new Error("injected: the take-live recompile failed");
            }
            return reload(entries, options);
         },
      );
      await env.markVersionHostOwned("pkg", "1.0.0");
      // Its stored table still serves: never reported live.
      expect(await total(pkg)).toBe(42);
      expect(pkg.getOperationalFields().manifestBindingStatus).not.toBe(
         "unbound",
      );
      failing.mockRestore();

      // Once it takes live, it says so.
      await env.markVersionHostOwned("pkg", "1.0.0");
      expect(await total(pkg)).toBe(1);
      expect(pkg.getOperationalFields().manifestBindingStatus).toBe("unbound");
   });
});
