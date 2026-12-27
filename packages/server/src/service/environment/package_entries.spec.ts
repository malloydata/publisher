// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The package lists answer the stored record (docs/api-overview.md, "Package
// lists"): the same whether or not a package is loaded, with how its last
// compile ended. Real packages, a real registry and real compiles.

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { ServiceUnavailableError } from "../../errors";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type {
   ResourceRepository,
   VersionContractStore,
} from "../../storage/DatabaseInterface";
import { inputChecksSettled } from "../../test_helpers/input_checks";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { refusingPostgres } from "../../test_helpers/refusing_postgres";
import { installSettings } from "../../test_helpers/settings_env";
import type { ApiConnection } from "../connections/types/types";
import { parsePackageName } from "../core/identity";
import { getPackageLoadPool } from "../package/load/package_load_pool";
import type { SerializedError } from "../package/load/protocol";
import type { Package } from "../package/package";
import { Environment } from "./environment";

const ENV_ID = "env-1";
const PKG = "sales";
const GOOD = "source: t is duckdb.table('data/t.csv')\n";
const BROKEN =
   "source: t is duckdb.table('data/t.csv') extend { dimension: x is zz }\n";
/** As every list answers a compile that could not read the database. */
const UNREAD = {
   code: "compile-read-failed",
   message: expect.any(String),
   finishedAt: expect.any(String),
};

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
const opened: Environment[] = [];

function source(version: string | undefined, model = GOOD): string {
   const dir = path.join(root, "sources", version ?? "unversioned");
   writePackageFiles(
      dir,
      { "data/t.csv": "id,label\n1,a\n", "model.malloy": model },
      {
         manifest: {
            name: PKG,
            ...(version ? { version } : {}),
            description: `about ${version ?? "it"}`,
         },
      },
   );
   return dir;
}

async function newEnvironment(
   connections: ApiConnection[] = [],
): Promise<Environment> {
   const env = await Environment.create("testEnv", envPath, connections);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => copyFrom(location),
      contracts: repo as unknown as VersionContractStore,
   });
   opened.push(env);
   return env;
}

const copyFrom = (location: string) => (stagingPath: string) =>
   fs.promises.cp(location, stagingPath, { recursive: true });

const publish = (
   env: Environment,
   location: string,
   validate?: () => string | undefined,
) =>
   env.getVersionService()!.publish(PKG, copyFrom(location), {
      sourceLocation: location,
      promotion: "on-publish",
      ...(validate ? { validate } : {}),
   });

const load = (env: Environment) => env.getPackage(parsePackageName(PKG));

/**
 * The entry after `pkg`'s models compile again in place, reading the columns
 * again as when the ones kept have expired. `fault`: how each file ends.
 */
async function recompiled(
   env: Environment,
   pkg: Package,
   fault?: SerializedError,
) {
   const pool = getPackageLoadPool();
   const compile = pool.loadPackage.bind(pool);
   const reads = spyOn(pool, "loadPackage").mockImplementation(async (job) => {
      const outcome = await compile({ ...job, refreshSchemas: true });
      for (const model of fault ? outcome.models : []) {
         model.compilationError = fault;
      }
      return outcome;
   });
   try {
      await env.withPackageLock(PKG, () =>
         env["bindingCoordinator"].goLive(pkg, true),
      );
   } finally {
      reads.mockRestore();
   }
   return entry(env);
}

async function entry(env: Environment) {
   const entries = await env.packageEntries();
   expect(entries).toHaveLength(1);
   return entries[0]!;
}

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage("package-entries-", {
      id: ENV_ID,
      name: "testEnv",
   }));
});

afterEach(async () => {
   for (const env of opened.splice(0)) await env.closeAllConnections();
   await disposeTempStorage({ db, root });
});

describe("a published package's list entry", () => {
   it("is the latest version's record, byte for byte the same loaded and not, on every list", async () => {
      const env = await newEnvironment();
      const location = source("1.0.0");
      await publish(env, location);
      const loaded = await env.packageEntries();
      expect(loaded).toEqual([
         {
            name: PKG,
            resource: `/api/v0/environments/testEnv/packages/${PKG}`,
            versionId: "1.0.0",
            latestVersion: "1.0.0",
            description: "about 1.0.0",
            location,
            lastCompile: {
               result: "succeeded",
               finishedAt: expect.any(String),
            },
         },
      ]);
      expect((await env.serialize()).packages).toEqual(loaded);

      const restarted = await newEnvironment();
      const bytes = JSON.stringify(loaded);
      expect(JSON.stringify(await restarted.packageEntries())).toBe(bytes);
      expect(JSON.stringify((await restarted.serialize()).packages)).toBe(
         bytes,
      );
      expect(restarted.hasLoadedPackage(PKG)).toBe(false);
   });

   it("keeps succeeded, and all but its time, when the warehouse drifts", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const before = await entry(await newEnvironment());
      fs.writeFileSync(
         path.join(envPath, PKG, "1.0.0", "data", "t.csv"),
         "id\n1\n",
      );
      const env = await newEnvironment();
      const loaded = await load(env);
      await inputChecksSettled(env, PKG, "1.0.0");
      expect(loaded.refusedInputCount()).toBe(1);
      const after = await entry(env);
      expect({ ...after, lastCompile: undefined }).toEqual({
         ...before,
         lastCompile: undefined,
      });
      expect(after.lastCompile?.result).toBe("succeeded");
      // A re-check that compiles nothing records nothing here.
      expect(await env.recheckVersion(PKG, "1.0.0", "reload")).toBe(loaded);
      expect(await entry(env)).toEqual(after);
   });

   // Whether drift refuses does not change what a compile is answered from.
   it("is recorded with refuseOnDrift off as with it on", async () => {
      const { restore } = installSettings({
         env: { PUBLISHER_REFUSE_ON_DRIFT: "false" },
      });
      try {
         await publish(await newEnvironment(), source("1.0.0"));
         const version = path.join(envPath, PKG, "1.0.0");
         fs.writeFileSync(path.join(version, "data", "t.csv"), "id\n1\n");
         const old = "2026-01-01T00:00:00.000Z";
         await db.run(
            "UPDATE versions SET last_compile_at = CAST(? AS TIMESTAMP)",
            [old],
         );
         const drifted = await newEnvironment();
         expect((await entry(drifted)).lastCompile?.finishedAt).toBe(old);
         const observed = await load(drifted);
         await inputChecksSettled(drifted, PKG, "1.0.0");
         expect(observed.refusedInputCount()).toBe(0);
         const { lastCompile } = await entry(drifted);
         expect(lastCompile?.result).toBe("succeeded");
         expect(lastCompile?.finishedAt).not.toBe(old);

         fs.writeFileSync(path.join(version, "model.malloy"), BROKEN);
         const broken = await newEnvironment();
         await load(broken).catch(() => undefined);
         expect((await entry(broken)).lastCompile?.result).toBe("failed");
      } finally {
         restore();
      }
   });

   it("records nothing for a load that did not compile from the version's contract", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const before = await entry(await newEnvironment());
      // An unreadable contract: every schema is read live.
      await db.run("UPDATE version_contracts SET contract = 'not json'");
      const env = await newEnvironment();
      await load(env);
      expect(await entry(env)).toEqual(before);
      // One that reads everything still clears an earlier failed read.
      await db.run(
         "UPDATE versions SET last_read_failure_at = last_compile_at",
      );
      expect(await entry(env)).toEqual({ ...before, lastReadFailure: UNREAD });
      const again = await newEnvironment();
      await load(again);
      expect(await entry(again)).toEqual(before);
   });

   it("keeps a failed read through a load that stopped before it read anything", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      await db.run("UPDATE version_contracts SET contract = 'not json'");
      await db.run(
         "UPDATE versions SET last_read_failure_at = last_compile_at",
      );
      const before = await entry(await newEnvironment());
      expect(before.lastReadFailure).toEqual(UNREAD);
      fs.writeFileSync(
         path.join(envPath, PKG, "1.0.0", "publisher.json"),
         "not json",
      );
      const env = await newEnvironment();
      await expect(load(env)).rejects.toThrow();
      expect(await entry(env)).toEqual(before);
   });

   it("records a version's later compile that fails", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      fs.writeFileSync(
         path.join(envPath, PKG, "1.0.0", "model.malloy"),
         "source: t is\n",
      );
      const env = await newEnvironment();
      await load(env).catch(() => undefined);
      const { lastCompile } = await entry(env);
      expect(lastCompile?.result).toBe("failed");
      expect(lastCompile?.error?.codes).toEqual(["load-model-refused"]);
   });

   // Bound to a host's manifest, it no longer compiles from the contract its
   // result came from, so no later compile of it is recorded.
   it("drops a failed result once every file of a version a host bound compiles", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const published = await entry(await newEnvironment());
      const { lastCompile: _, ...facts } = published;
      const file = path.join(envPath, PKG, "1.0.0", "model.malloy");
      fs.writeFileSync(file, BROKEN);
      const env = await newEnvironment();
      expect([...(await load(env)).refusedModelPaths()]).toHaveLength(1);
      const failed = await entry(env);
      expect(failed.lastCompile?.result).toBe("failed");

      const manifest = path.join(root, "manifest.json");
      fs.writeFileSync(
         manifest,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {},
         }),
      );
      await env.getVersionService()!.setManifest(PKG, "1.0.0", manifest);
      const loadedAgain = () => env.recheckVersion(PKG, "1.0.0", "route");
      // Still refused, so still failed.
      expect([...(await loadedAgain()).refusedModelPaths()]).toHaveLength(1);
      expect(await entry(env)).toEqual(failed);

      fs.writeFileSync(file, GOOD);
      expect([...(await loadedAgain()).refusedModelPaths()]).toEqual([]);
      expect(await entry(env)).toEqual(facts);
      expect(await entry(await newEnvironment())).toEqual(facts);

      // Nor is a failure recorded of it now.
      fs.writeFileSync(file, BROKEN);
      expect([...(await loadedAgain()).refusedModelPaths()]).toHaveLength(1);
      expect(await entry(env)).toEqual(facts);
   });

   // The copy a bind loads compiles live, where the one served fails against
   // its contract: refused, the bind changes nothing, the entry included.
   for (const [what, loaded, signed] of [
      ["a loaded version", true, false],
      ["a version not loaded", false, false],
      ["a version it loads under its lock", false, true],
   ] as const) {
      it(`keeps a failed result when a host's bind of ${what} is refused`, async () => {
         await publish(await newEnvironment(), source("1.0.0"));
         const version = path.join(envPath, PKG, "1.0.0");
         fs.writeFileSync(path.join(version, "model.malloy"), BROKEN);
         fs.writeFileSync(path.join(version, "data", "t.csv"), "id,zz\n1,2\n");
         let env = await newEnvironment();
         expect([...(await load(env)).refusedModelPaths()]).toHaveLength(1);
         const failed = await entry(env);
         expect(failed.lastCompile?.result).toBe("failed");
         if (!loaded) env = await newEnvironment();

         const manifest = path.join(root, "manifest.json");
         const built = {
            builtAt: new Date().toISOString(),
            strict: false,
            entries: {},
         };
         fs.writeFileSync(manifest, JSON.stringify(built));
         const bind = () =>
            env
               .getVersionService()!
               .setManifest(
                  PKG,
                  "1.0.0",
                  manifest,
                  undefined,
                  undefined,
                  signed ? { location: manifest } : undefined,
               );
         const mark = spyOn(repo, "markVersionHostOwned").mockRejectedValue(
            new Error("store down"),
         );
         try {
            await expect(bind()).rejects.toThrow();
         } finally {
            mark.mockRestore();
         }
         expect(await entry(env)).toEqual(failed);

         await bind();
         const { lastCompile: _, ...facts } = failed;
         expect(await entry(env)).toEqual(facts);
      });
   }

   it("says so beside the result when its connection moves to another dialect", async () => {
      const { restore } = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      });
      const postgres = refusingPostgres("statement");
      try {
         const duckdb: ApiConnection = {
            name: "wh",
            type: "duckdb",
            duckdbConnection: {
               setupSQL: "CREATE OR REPLACE TABLE t AS SELECT 1 AS a",
            },
         };
         for (const [version, model] of [
            ["1.0.0", "source: t is wh.table('main.t')\n"],
            ["2.0.0", 'source: t is wh.sql("select 1 as a")\n'],
         ] as const) {
            await publish(
               await newEnvironment([duckdb]),
               source(version, model),
            );
            const before = await entry(await newEnvironment());
            expect(before).toMatchObject({
               versionId: version,
               lastCompile: { result: "succeeded" },
            });
            const moved = await newEnvironment([postgres.connection("wh")]);
            // The load fails, or refuses the file: `loadErrors` and
            // `inputFindings` say so.
            const loaded = await load(moved).catch(() => undefined);
            expect(loaded?.getModel("model.malloy")?.getModelDef()).toBe(
               undefined,
            );
            const unread = { ...before, lastReadFailure: UNREAD };
            expect(await entry(moved)).toEqual(unread);
            // Its own database again: everything is read, from its contract.
            const back = await newEnvironment([duckdb]);
            expect(await entry(back)).toEqual(unread);
            await load(back);
            expect(await entry(back)).toEqual({
               ...before,
               lastCompile: {
                  result: "succeeded",
                  finishedAt: expect.any(String),
               },
            });
         }
      } finally {
         postgres.stop();
         restore();
      }
   });

   it("says so beside the result when its connection is gone", async () => {
      const { restore } = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      });
      try {
         await publish(
            await newEnvironment([
               {
                  name: "wh",
                  type: "duckdb",
                  duckdbConnection: { setupSQL: "SELECT 1" },
               },
            ]),
            source("1.0.0", 'source: t is wh.sql("select 1 as a")\n'),
         );
         const env = await newEnvironment();
         const before = await entry(env);
         await load(env).catch(() => undefined);
         expect(await entry(env)).toEqual({
            ...before,
            lastReadFailure: UNREAD,
         });
      } finally {
         restore();
      }
   });

   it("is unchanged by a failed publish of another version", async () => {
      const env = await newEnvironment();
      await publish(env, source("1.0.0"));
      const before = await entry(env);
      await expect(publish(env, source("2.0.0", BROKEN))).rejects.toThrow();
      expect(await entry(env)).toEqual(before);
   });
});

describe("a package whose first publish failed", () => {
   it("is listed failed, with why and no server path, and never as published", async () => {
      const env = await newEnvironment();
      const location = source("1.0.0", BROKEN);
      await expect(publish(env, location)).rejects.toThrow();
      const [record] = await env.packageRecords();
      expect(record).toEqual({
         neverPublished: true,
         entry: {
            name: PKG,
            resource: `/api/v0/environments/testEnv/packages/${PKG}`,
            location,
            lastCompile: {
               result: "failed",
               finishedAt: expect.any(String),
               error: { message: expect.stringContaining("zz") },
            },
         },
      });
      expect(record.entry.lastCompile?.error?.message).not.toContain(envPath);
      expect(await repo.getPackageByName(ENV_ID, PKG)).toBeNull();
      // The same after a restart, and gone once it publishes.
      const restarted = await newEnvironment();
      expect(await restarted.packageRecords()).toEqual([record]);
      await publish(restarted, source("1.0.0"));
      expect((await entry(restarted)).lastCompile?.result).toBe("succeeded");
   });

   // As a watched start, then a start without watch mode, leaves it.
   for (const before of ["succeeded", "no result"] as const) {
      for (const [outcome, model] of [
         ["failed", BROKEN],
         ["unread", "source: t is duckdb.table('data/zzz.csv')\n"],
      ] as const) {
         it(`is listed ${outcome} on the row it has from a load without versions, which held ${before}`, async () => {
            const watched = await newEnvironment();
            await watched.setLiveRoot(PKG, source(undefined));
            await load(watched);
            if (before === "no result") {
               await db.run(
                  "UPDATE packages SET last_compile_result = NULL, last_compile_at = NULL",
               );
            }
            const last = (await entry(watched)).lastCompile;
            expect(last?.result).toBe(
               before === "succeeded" ? "succeeded" : undefined,
            );
            const env = await newEnvironment();
            await expect(
               publish(env, source("1.0.0", model)),
            ).rejects.toThrow();
            const { lastCompile, lastReadFailure } = await entry(env);
            if (outcome === "failed") {
               expect(lastCompile?.result).toBe("failed");
               expect(lastReadFailure).toBeUndefined();
            } else {
               expect(lastCompile).toEqual(last);
               expect(lastReadFailure).toEqual(UNREAD);
            }
            await publish(env, source("1.0.0"));
            const published = await entry(env);
            expect(published.lastCompile?.result).toBe("succeeded");
            expect(published.lastReadFailure).toBeUndefined();
         });
      }
   }

   it("keeps the entry of an unversioned copy that still serves", async () => {
      const env = await newEnvironment();
      const location = source(undefined);
      await env.installPackage(PKG, copyFrom(location), {
         update: { location },
      });
      const before = await entry(env);
      for (const model of [
         BROKEN,
         "source: t is duckdb.table('data/zzz.csv')\n",
      ]) {
         await expect(publish(env, source("1.0.0", model))).rejects.toThrow();
         expect(await entry(env)).toEqual(before);
      }
      expect((await load(env)).getVersionId()).toBeUndefined();
   });

   it("is listed when the publish checks refused it, with their codes", async () => {
      const env = await newEnvironment();
      await expect(
         publish(env, source("1.0.0"), () => "Not allowed. [some-code]"),
      ).rejects.toThrow("Not allowed");
      expect((await entry(env)).lastCompile?.error).toEqual({
         message: "Not allowed. [some-code]",
         codes: ["some-code"],
      });
   });

   it("is not listed when nothing about the package failed", async () => {
      const env = await newEnvironment();
      await expect(
         publish(env, source("1.0.0"), () => {
            throw new ServiceUnavailableError("busy");
         }),
      ).rejects.toThrow("busy");
      await expect(publish(env, source(undefined))).rejects.toThrow();
      expect(await env.packageEntries()).toEqual([]);
   });
});

describe("a package with no version", () => {
   it("is listed from its own row, and failed while the model before still serves", async () => {
      const env = await newEnvironment();
      const location = source(undefined);
      await env.installPackage(PKG, copyFrom(location), {
         update: { location },
      });
      const before = await entry(env);
      expect(before).toEqual({
         name: PKG,
         resource: `/api/v0/environments/testEnv/packages/${PKG}`,
         description: "about it",
         location,
         lastCompile: { result: "succeeded", finishedAt: expect.any(String) },
      });
      source(undefined, BROKEN);
      await expect(
         env.installPackage(PKG, copyFrom(location), { update: { location } }),
      ).rejects.toThrow();
      const { lastCompile, ...rest } = await entry(env);
      expect(lastCompile?.result).toBe("failed");
      expect(rest).toEqual({ ...before, lastCompile: undefined } as never);
      expect(env.hasLoadedPackage(PKG)).toBe(true);
   });

   it("lists what a recompile over a manifest's tables found", async () => {
      const env = await newEnvironment();
      const location = source(undefined);
      await env.installPackage(PKG, copyFrom(location), {
         update: { location },
      });
      const before = await entry(env);
      const data = path.join(envPath, PKG, "data", "t.csv");
      const kept = fs.readFileSync(data);
      const pkg = await load(env);
      fs.rmSync(data);
      const unread = { ...before, lastReadFailure: UNREAD };
      expect(await recompiled(env, pkg)).toEqual(unread);
      fs.writeFileSync(data, kept);
      // An error of no known kind says nothing, so it clears nothing.
      const unknown = { name: "Error", message: "a fault of the server's" };
      expect(await recompiled(env, pkg, unknown)).toEqual(unread);
      const { lastCompile, lastReadFailure } = await recompiled(env, pkg);
      expect(lastCompile?.result).toBe("succeeded");
      expect(lastCompile).not.toEqual(before.lastCompile);
      expect(lastReadFailure).toBeUndefined();
   });

   for (const surface of [false, true]) {
      it(`lists a mistake a recompile over a manifest's tables found, ${surface ? "naming and quoting no file of a package with a published surface" : "as its error"}`, async () => {
         const env = await newEnvironment();
         const location = source(
            undefined,
            "source: t is duckdb.table('data/t.csv') extend { dimension: secret_name is label }\n",
         );
         if (surface) {
            fs.writeFileSync(
               path.join(location, "index.malloy"),
               "source: shown is duckdb.sql('SELECT 1 AS id')\nexport { shown }\n",
            );
         }
         await env.installPackage(PKG, copyFrom(location), {
            update: { location },
         });
         const pkg = await load(env);
         fs.writeFileSync(
            path.join(envPath, PKG, "data", "t.csv"),
            "id,other\n1,a\n",
         );
         const { lastCompile } = await recompiled(env, pkg);
         expect(lastCompile?.result).toBe("failed");
         const message = lastCompile?.error?.message ?? "";
         if (surface) {
            expect(message).toStartWith("A model file no longer compiles");
            expect(message).not.toMatch(/label|secret_name|model\.malloy/);
         } else {
            expect(message).toContain("label");
         }
      });
   }

   it("lists a description a request changed", async () => {
      const env = await newEnvironment();
      const location = source(undefined);
      await env.installPackage(PKG, copyFrom(location), {
         update: { location },
      });
      await env.updatePackage(PKG, { name: PKG, description: "renamed" });
      expect((await entry(env)).description).toBe("renamed");
   });

   it("is listed with its source directory when watched, as a package with no version though it has some", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const live = source(undefined);
      const env = await newEnvironment();
      await env.setLiveRoot(PKG, live);
      await load(env);
      expect(await entry(env)).toEqual({
         name: PKG,
         resource: `/api/v0/environments/testEnv/packages/${PKG}`,
         location: live,
         lastCompile: { result: "succeeded", finishedAt: expect.any(String) },
      });
      // The watched copy's description is not the versions'.
      expect((await entry(await newEnvironment())).description).toBe(
         "about 1.0.0",
      );
   });
});

describe("a package whose database could not be read", () => {
   const TABLE = "source: t is wh.table('public.t')\n";
   const SQL = 'source: t is wh.sql("select 1 as a")\n';

   /** A first publish, then a package that compiled before and compiles again. */
   async function expectUnread(
      connections: ApiConnection[],
      model: string,
      prepare: (dir: string) => void = () => {},
      hidden: string[] = [],
   ) {
      const env = await newEnvironment(connections);
      const published = source("1.0.0", model);
      prepare(published);
      await expect(publish(env, published)).rejects.toThrow();
      const never = await env.packageRecords();
      expect(never).toEqual([
         {
            neverPublished: true,
            entry: {
               name: PKG,
               resource: `/api/v0/environments/testEnv/packages/${PKG}`,
               location: published,
               lastReadFailure: UNREAD,
            },
         },
      ]);
      expect(await (await newEnvironment()).packageRecords()).toEqual(never);

      const location = source(undefined);
      const install = () =>
         env.installPackage(PKG, copyFrom(location), { update: { location } });
      await install();
      const before = await entry(env);
      expect(before.lastCompile?.result).toBe("succeeded");
      expect(before.lastReadFailure).toBeUndefined();
      source(undefined, model);
      prepare(location);
      await expect(install()).rejects.toThrow();
      const after = await entry(env);
      expect(after).toEqual({ ...before, lastReadFailure: UNREAD });
      for (const text of hidden) {
         expect(JSON.stringify([never, after])).not.toContain(text);
      }
      // A mistake in the model is a result, and replaces both.
      source(undefined, BROKEN);
      await expect(install()).rejects.toThrow();
      const failed = await entry(env);
      expect(failed.lastCompile?.result).toBe("failed");
      expect(failed.lastReadFailure).toBeUndefined();
   }

   for (const refusal of ["login", "starting", "statement"] as const) {
      for (const model of [TABLE, SQL]) {
         it(`Postgres, ${refusal}, ${model.trim()}`, async () => {
            const database = refusingPostgres(refusal);
            try {
               await expectUnread([database.connection("wh")], model);
            } finally {
               database.stop();
            }
         }, 90_000);
      }
   }

   for (const [what, model] of [
      ["a mistyped table", "source: t is duckdb.table('data/zzz.csv')\n"],
      ["a mistyped connection", "source: t is zzz.table('x')\n"],
      ["wrong SQL", 'source: t is duckdb.sql("selec zzz")\n'],
   ] as const) {
      it(`${what}: the database's words are not listed`, () =>
         expectUnread([], model, undefined, ["zzz"]));
   }

   for (const [name, content] of Object.entries({
      "b.json": '{"a": 1, oops',
      "b.parquet": "not a parquet file at all",
   })) {
      it(`a broken data file, ${name}`, () =>
         expectUnread(
            [],
            `source: t is duckdb.table('data/${name}')\n`,
            (dir) => fs.writeFileSync(path.join(dir, "data", name), content),
            [name],
         ));
   }
});
