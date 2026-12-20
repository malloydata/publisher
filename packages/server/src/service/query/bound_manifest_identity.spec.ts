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
 *   setManifest) that fails after it moved the models ends serving the
 *   PREVIOUS build, from what it had bound in memory, never by fetching
 *   the URI again (which now holds the new build), and reports the
 *   previous digest;
 * - while the refused bind and its restore run, the state reported is the
 *   one from before it, and the package reads `loading`: it never reads
 *   `bound` with the new build's digest.
 *
 * Driven on real Packages in a real Environment over DuckDB; the bind's
 * failure is injected after its commit (at `markManifestBound`).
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
   const res = await pkg
      .getModel("m.malloy")!
      .runQuery(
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
 * Make the next manifest bind on `pkg` in `env` fail after it moved the
 * models: `before` the new digest is recorded (at `markManifestBound`), or
 * `after` it (at the host-owned mark that follows), when only the held
 * state keeps it from being reported. Returns the restore.
 */
function failNextBind(
   env: Environment,
   pkg: Package,
   point: "before" | "after",
): () => void {
   const error = () => new Error("a failure after the bind moved the models");
   const spy =
      point === "before"
         ? spyOn(
              pkg.materialization(),
              "markManifestBound",
           ).mockImplementationOnce(() => {
              throw error();
           })
         : spyOn(
              env as unknown as { markHostOwned(p: Package): Promise<void> },
              "markHostOwned",
           ).mockImplementationOnce(async () => {
              throw error();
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

   describe("an unversioned package", () => {
      let pkg: Package;
      let build1 = "";
      let build2 = "";

      const reported = (): Seen => {
         const fields = pkg.getOperationalFields();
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
         expect(await total(pkg)).toBe(42);
         expect(pkg.getOperationalFields()).toMatchObject({
            manifestBindingStatus: "bound",
            boundManifestUri: manifest,
            boundManifestDigest: sha256(build1),
         });
         expect(pkg.getPackageMetadata()).not.toHaveProperty(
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
         expect(await total(pkg)).toBe(7);
         expect(pkg.getOperationalFields().boundManifestDigest).toBe(
            sha256(build2),
         );
      });

      it("clears the digest with the URI", async () => {
         await env.updatePackage("pkg", { name: "pkg", manifestLocation: "" });
         expect(pkg.getOperationalFields().boundManifestUri ?? null).toBeNull();
         expect(
            pkg.getOperationalFields().boundManifestDigest ?? null,
         ).toBeNull();
      });

      for (const point of ["before", "after"] as const) {
         it(`ends a refused PATCH (failing ${point} the new digest is recorded) serving the previous build, never bound with the new digest, and loading until it is back`, async () => {
            await fs.writeFile(manifest, build2);
            const restore = failNextBind(env, pkg, point);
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
            expect(await total(pkg)).toBe(42);
         });
      }

      it("with no record of the previous build in memory, ends a refused PATCH serving live, reported bind_failed, never the refused build", async () => {
         await fs.writeFile(manifest, build2);
         // As if the copy had bound its manifest some other way.
         pkg.bindingFacts.boundManifest = undefined;
         const restore = failNextBind(env, pkg, "after");
         const { seen, outcome } = await watch(
            env.updatePackage("pkg", {
               name: "pkg",
               manifestLocation: manifest,
            }),
            reported,
         );
         restore();
         expect(outcome).toBeInstanceOf(Error);
         expect(seen.filter((s) => s.digest === sha256(build2))).toEqual([]);
         expect(reported()).toEqual({
            status: "bind_failed",
            digest: null,
            loading: false,
         });
         expect(await total(pkg)).toBe(1);
      });
   });

   describe("an unversioned package serving its own store, no manifest bound", () => {
      let pkg: Package;

      beforeEach(async () => {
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
         expect(await total(pkg)).toBe(42);
         expect(pkg.getOperationalFields()).toMatchObject({
            manifestBindingStatus: "bound",
            boundManifestUri: null,
         });
         await fs.writeFile(
            manifest,
            manifestText(idOf(pkg), "summary_b", "2026-01-02T00:00:00Z"),
         );
         const restore = failNextBind(env, pkg, "after");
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
         expect(pkg.getOperationalFields()).toMatchObject({
            manifestBindingStatus: "bound",
            boundManifestUri: null,
            boundManifestDigest: null,
         });
         expect(await total(pkg)).toBe(42);
      });
   });

   describe("a version", () => {
      let db: DuckDBConnection;
      let pkg: Package;
      let build1 = "";
      let build2 = "";

      const reported = (): Seen => {
         const fields = pkg.getOperationalFields();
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
         const repo: ResourceRepository = createDuckDBRepository(db);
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
         expect(await total(pkg)).toBe(42);
         expect(pkg.getOperationalFields().boundManifestDigest).toBe(
            sha256(build1),
         );
      });

      it("moves the digest to a rewrite's bytes when only bytes outside the entries changed, though the rebind is skipped", async () => {
         // The same entries, another builtAt: #2181's unchanged-rebind
         // skip, whose key hashes the entries, not the bytes.
         const rewritten = manifestText(
            idOf(pkg),
            "summary_a",
            "2026-03-03T00:00:00Z",
         );
         expect(rewritten).not.toBe(build1);
         await fs.writeFile(manifest, rewritten);
         const reloads = spyOn(pkg, "reloadAllModels");
         await env.getVersionService()!.setManifest("pkg", "1.0.0", manifest);
         reloads.mockRestore();
         expect(reloads).not.toHaveBeenCalled();
         expect(pkg.getOperationalFields()).toMatchObject({
            manifestBindingStatus: "bound",
            boundManifestDigest: sha256(rewritten),
         });
         expect(await total(pkg)).toBe(42);
         // And a refused bind after it restores the rewrite, from memory.
         await fs.writeFile(manifest, build2);
         const restore = failNextBind(env, pkg, "after");
         await env
            .getVersionService()!
            .setManifest("pkg", "1.0.0", manifest)
            .catch(() => undefined);
         restore();
         expect(pkg.getOperationalFields().boundManifestDigest).toBe(
            sha256(rewritten),
         );
         expect(await total(pkg)).toBe(42);
      });

      for (const point of ["before", "after"] as const) {
         it(`ends a refused setManifest (failing ${point} the new digest is recorded) serving the previous build, never bound with the new digest`, async () => {
            await fs.writeFile(manifest, build2);
            const restore = failNextBind(env, pkg, point);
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
            expect(await total(pkg)).toBe(42);
         });
      }

      it("a version not loaded when its setManifest is refused serves live, reported bind_failed, never the refused build", async () => {
         await fs.writeFile(manifest, build2);
         env.getVersionService()!.cache.evict("pkg", "1.0.0");
         // The copy the setManifest loads fails its bind after moving.
         const proto = Object.getPrototypeOf(pkg.materialization()) as {
            markManifestBound(uri: string, digest?: string): void;
         };
         // Its load's own bind of the new manifest fails, and so does the
         // setManifest's, which is then refused.
         let failures = 2;
         const real = proto.markManifestBound;
         const failing = spyOn(proto, "markManifestBound").mockImplementation(
            function (this: unknown, uri: string, digest?: string) {
               if (failures-- > 0) {
                  throw new Error("a failure after the bind moved the models");
               }
               return real.call(this, uri, digest);
            },
         );
         const outcome = await env
            .getVersionService()!
            .setManifest("pkg", "1.0.0", manifest)
            .then(
               () => undefined,
               (error: unknown) => error,
            );
         failing.mockRestore();
         expect(outcome).toBeInstanceOf(Error);
         const reloaded = await env.getPackage(parsePackageName("pkg"), false, {
            versionId: VersionRef.parse("1.0.0"),
         });
         const fields = reloaded.getOperationalFields();
         expect(fields.boundManifestDigest ?? null).not.toBe(sha256(build2));
         expect(fields.manifestBindingStatus).toBe("bind_failed");
         expect(await total(reloaded)).toBe(1);
      });
   });
});
