// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which manifest a package is bound to, when a host rewrites one manifest
 * URI in place for every build (the URI alone cannot tell two builds
 * apart):
 *
 * - `boundManifestDigest` is the sha256 of the manifest bytes the bind
 *   fetched and bound, beside `boundManifestUri`, and cleared with it;
 * - a refused bind (a PATCH of an unversioned package, or a version's
 *   setManifest) that fails after the manifest was read goes on serving the
 *   PREVIOUS build, never what the URI holds now, and reports the previous
 *   digest.
 *
 * Driven on real Packages in a real Environment over DuckDB.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { createHash } from "crypto";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { withNativeSchema } from "../../test_helpers/host_manifest";
import { writePackageFiles } from "../../test_helpers/temp_package";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../storage/duckdb/schema";
import { unrecordedAudit } from "../governance/access_record";
import { Environment } from "../environment/environment";
import { parsePackageName, VersionRef } from "../core/identity";
import { QueryPrivileges } from "./model_query_request";
import type { Package } from "../package/package";
import { heldModel } from "../../test_helpers/spec_environment";

const MODEL = `##! experimental.persistence
source: base is duckdb.sql("SELECT 1 AS a")

#(materialize) name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}
`;

/** `summary`'s total `n`: 1 live, 42 from build 1's table, 7 from build 2's. */
async function total(pkg: Package): Promise<number> {
   const res = await (await heldModel(pkg, "m.malloy"))!.runQuery(
      unrecordedAudit(),
      { query: "run: summary -> { aggregate: t is n.sum() }" },
      QueryPrivileges.of({ bypassFilters: true }),
   );
   return Number((res.compactResult as unknown as { t: number }[])[0].t);
}

const sha256 = (text: string) =>
   createHash("sha256").update(text).digest("hex");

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

async function createTables(pkg: Package): Promise<void> {
   const duckdb = await pkg
      .getMalloyConfig()
      .connections.lookupConnection("duckdb");
   await duckdb.runSQL(
      "CREATE OR REPLACE TABLE summary_a AS SELECT 1 AS a, 42::BIGINT AS n",
   );
   await duckdb.runSQL(
      "CREATE OR REPLACE TABLE summary_b AS SELECT 1 AS a, 7::BIGINT AS n",
   );
}

const idOf = (pkg: Package) =>
   Object.values(pkg.getBuildPlan()?.sources ?? {})[0]!.sourceEntityId!;

/**
 * Make the next bind of a host's manifest fail once it is read and the version, or the
 * package, is compiled for it. Returns the restore.
 */
function failNextBind(on: object, method: string): () => void {
   const spy = spyOn(
      on as Record<string, () => Promise<unknown>>,
      method,
   ).mockImplementationOnce(async () => {
      throw new Error("a failure after the manifest was read");
   });
   return () => spy.mockRestore();
}

interface Seen {
   status: string;
   digest: string | null | undefined;
   loading: boolean;
}

/**
 * Run `operation`, polling what the package reports (and whether it is
 * loading) on every turn of the event loop until it settles.
 */
async function watch(
   operation: Promise<unknown>,
   read: () => Seen,
): Promise<{ seen: Seen[]; outcome: unknown }> {
   const seen: Seen[] = [];
   let done = false;
   const settled = operation.then(
      (value) => value,
      (error: unknown) => error,
   );
   void settled.finally(() => {
      done = true;
   });
   while (!done) {
      seen.push(read());
      await new Promise((resolve) => setImmediate(resolve));
   }
   return { seen, outcome: await settled };
}

describe("boundManifestDigest, and a refused bind of a manifest rewritten in place", () => {
   let rootDir: string;
   let manifest: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "bound-identity-"));
      manifest = path.join(rootDir, "manifest.json");
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => {});
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   /** The copy that answers: each bind can make another one. */
   const now = () => env.peekPackage("pkg")!;

   describe("an unversioned package", () => {
      let pkg: Package;
      let build1 = "";
      let build2 = "";

      const reported = (): Seen => {
         const fields = now().getOperationalFields();
         return {
            status: fields.manifestBindingStatus ?? "",
            digest: fields.boundManifestDigest,
            loading: env.describePackageStatus("pkg").loading,
         };
      };

      beforeEach(async () => {
         const envPath = path.join(rootDir, "env");
         writePackageFiles(
            path.join(envPath, "pkg"),
            { "m.malloy": MODEL },
            { manifest: { name: "pkg" } },
         );
         env = await Environment.create("testEnv", envPath, []);
         await env.addPackage("pkg");
         pkg = await env.getPackage(parsePackageName("pkg"), false);
         await createTables(pkg);
         build1 = manifestText(idOf(pkg), "summary_a", "2026-01-01T00:00:00Z");
         build2 = manifestText(idOf(pkg), "summary_b", "2026-01-02T00:00:00Z");
         await fs.writeFile(manifest, build1);
         await env.updatePackage("pkg", {
            name: "pkg",
            manifestLocation: manifest,
         });
      });

      it("reports the sha256 of the bound manifest's bytes, on the operational fields and /status, never on the package resource", async () => {
         expect(await total(now())).toBe(42);
         expect(now().getOperationalFields()).toMatchObject({
            manifestBindingStatus: "bound",
            boundManifestUri: manifest,
            boundManifestDigest: sha256(build1),
         });
         expect(now().getPackageMetadata()).not.toHaveProperty(
            "boundManifestDigest",
         );
         const [entry] = await env.listPackages({ operational: true });
         expect(entry).toMatchObject({ boundManifestDigest: sha256(build1) });
      });

      it("reports the new digest once a rewritten manifest binds", async () => {
         await fs.writeFile(manifest, build2);
         await env.updatePackage("pkg", {
            name: "pkg",
            manifestLocation: manifest,
         });
         expect(await total(now())).toBe(7);
         expect(now().getOperationalFields().boundManifestDigest).toBe(
            sha256(build2),
         );
      });

      it("clears the digest with the URI", async () => {
         await env.updatePackage("pkg", { name: "pkg", manifestLocation: "" });
         expect(
            now().getOperationalFields().boundManifestUri ?? null,
         ).toBeNull();
         expect(
            now().getOperationalFields().boundManifestDigest ?? null,
         ).toBeNull();
      });

      it("ends a refused PATCH serving the previous build, never bound with the new digest, and loading until it is back", async () => {
         await fs.writeFile(manifest, build2);
         const restore = failNextBind(env, "holdPrepared");
         const { seen, outcome } = await watch(
            env.updatePackage("pkg", {
               name: "pkg",
               manifestLocation: manifest,
            }),
            reported,
         );
         restore();
         expect(outcome).toBeInstanceOf(Error);
         // Never the new build, bound.
         expect(seen.filter((s) => s.digest === sha256(build2))).toEqual([]);
         // Not loading only while it reports the build it served before.
         expect(
            seen.filter(
               (s) =>
                  !s.loading &&
                  (s.status !== "bound" || s.digest !== sha256(build1)),
            ),
         ).toEqual([]);
         // And it serves that build again, restored from memory: the URI
         // now holds build 2.
         expect(reported()).toEqual({
            status: "bound",
            digest: sha256(build1),
            loading: false,
         });
         expect(await total(now())).toBe(42);
      });
   });

   describe("an unversioned package serving its own store, no manifest bound", () => {
      let pkg: Package | undefined;

      beforeEach(async () => {
         pkg = undefined;
         const envPath = path.join(rootDir, "env");
         writePackageFiles(
            path.join(envPath, "pkg"),
            { "m.malloy": MODEL },
            { manifest: { name: "pkg" } },
         );
         env = await Environment.create("testEnv", envPath, []);
         env.restoreUnversionedBindingsFromLocalStore();
         // The store's table is summary_a (42); the refused build's is
         // summary_b (7).
         env.setRunStoreBindingResolver(async () => {
            // Not loaded yet: nothing was built.
            if (!pkg) return {};
            const id = idOf(pkg);
            return JSON.parse(manifestText(id, "summary_a", "")).entries;
         });
         await env.addPackage("pkg");
         pkg = await env.getPackage(parsePackageName("pkg"), false);
         await createTables(pkg);
         // Cleared: binds what the store holds.
         await env.updatePackage("pkg", { name: "pkg", manifestLocation: "" });
      });

      it("names no manifest once a refused PATCH puts it back on its store", async () => {
         expect(await total(now())).toBe(42);
         expect(now().getOperationalFields()).toMatchObject({
            manifestBindingStatus: "bound",
            boundManifestUri: null,
         });
         await fs.writeFile(
            manifest,
            manifestText(idOf(now()), "summary_b", "2026-01-02T00:00:00Z"),
         );
         const restore = failNextBind(env, "holdPrepared");
         const outcome = await env
            .updatePackage("pkg", { name: "pkg", manifestLocation: manifest })
            .then(
               () => undefined,
               (error: unknown) => error,
            );
         restore();
         expect(outcome).toBeInstanceOf(Error);
         // Bound to the store again, which no manifest names: never the
         // refused one.
         expect(now().getOperationalFields()).toMatchObject({
            manifestBindingStatus: "bound",
            boundManifestUri: null,
            boundManifestDigest: null,
         });
         expect(await total(now())).toBe(42);
      });
   });

   describe("a version", () => {
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let pkg: Package;
      let build1 = "";
      let build2 = "";

      const reported = (): Seen => {
         const fields = now().getOperationalFields();
         return {
            status: fields.manifestBindingStatus ?? "",
            digest: fields.boundManifestDigest,
            loading: env.describePackageStatus("pkg").loading,
         };
      };

      beforeEach(async () => {
         const envPath = path.join(rootDir, "env");
         await fs.mkdir(envPath);
         db = new DuckDBConnection(":memory:");
         await db.initialize();
         await initializeSchema(db);
         await db.run(
            "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
            ["env-1", "testEnv", envPath],
         );
         repo = createDuckDBRepository(db);
         env = await Environment.create("testEnv", envPath, []);
         env.bindVersions(repo, "env-1", {
            downloaderFor: (_packageName, location) => async (stagingPath) => {
               await fs.cp(location, stagingPath, { recursive: true });
            },
         });
         const source = path.join(rootDir, "sources", "1.0.0");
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
         pkg = await env.getPackage(parsePackageName("pkg"), false, {
            versionId: VersionRef.parse("1.0.0"),
         });
         await createTables(pkg);
         build1 = manifestText(idOf(pkg), "summary_a", "2026-01-01T00:00:00Z");
         build2 = manifestText(idOf(pkg), "summary_b", "2026-01-02T00:00:00Z");
         await fs.writeFile(manifest, build1);
         // A bind naming no contract location loads the version again,
         // setting the contract its publish captured aside: the copy it
         // returns is the one that serves from here.
         pkg = await env
            .getVersionService()!
            .setManifest("pkg", "1.0.0", manifest);
      });

      afterEach(async () => {
         await env?.closeAllConnections().catch(() => {});
         await db?.close().catch(() => {});
      });

      it("reports the digest of what it bound", async () => {
         expect(await total(now())).toBe(42);
         expect(now().getOperationalFields().boundManifestDigest).toBe(
            sha256(build1),
         );
      });

      it("moves the digest to a rewrite's bytes when only bytes outside the entries changed", async () => {
         // The same entries, another builtAt.
         const rewritten = manifestText(
            idOf(pkg),
            "summary_a",
            "2026-03-03T00:00:00Z",
         );
         expect(rewritten).not.toBe(build1);
         await fs.writeFile(manifest, rewritten);
         await env.getVersionService()!.setManifest("pkg", "1.0.0", manifest);
         expect(now().getOperationalFields()).toMatchObject({
            manifestBindingStatus: "bound",
            boundManifestDigest: sha256(rewritten),
         });
         expect(await total(now())).toBe(42);
         // And a refused bind after it restores the rewrite, from memory.
         await fs.writeFile(manifest, build2);
         const restore = failNextBind(repo, "bindVersion");
         await env
            .getVersionService()!
            .setManifest("pkg", "1.0.0", manifest)
            .catch(() => undefined);
         restore();
         expect(now().getOperationalFields().boundManifestDigest).toBe(
            sha256(rewritten),
         );
         expect(await total(now())).toBe(42);
      });

      it("ends a refused setManifest serving the previous build, never bound with the new digest", async () => {
         await fs.writeFile(manifest, build2);
         const restore = failNextBind(repo, "bindVersion");
         const { seen, outcome } = await watch(
            env.getVersionService()!.setManifest("pkg", "1.0.0", manifest),
            reported,
         );
         restore();
         expect(outcome).toBeInstanceOf(Error);
         expect(seen.filter((s) => s.digest === sha256(build2))).toEqual([]);
         expect(
            seen.filter(
               (s) =>
                  !s.loading &&
                  (s.status !== "bound" || s.digest !== sha256(build1)),
            ),
         ).toEqual([]);
         expect(reported()).toEqual({
            status: "bound",
            digest: sha256(build1),
            loading: false,
         });
         expect(await total(now())).toBe(42);
      });
   });
});
