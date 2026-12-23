// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The package lists answer the stored record (docs/api-overview.md, "Package
// lists"): the same whether or not a package is loaded, with how its last
// compile ended. Real packages, a real registry and real compiles.

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { ServiceUnavailableError } from "../../errors";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type {
   ResourceRepository,
   VersionContractStore,
} from "../../storage/DatabaseInterface";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { refusingMySQL } from "../../test_helpers/refusing_mysql";
import { refusingPostgres } from "../../test_helpers/refusing_postgres";
import { installSettings } from "../../test_helpers/settings_env";
import type { ApiConnection } from "../connections/types/types";
import { parsePackageName } from "../core/identity";
import { Environment } from "./environment";

const ENV_ID = "env-1";
const PKG = "sales";
const GOOD = "source: t is duckdb.table('data/t.csv')\n";
const BROKEN = "source: t is nope.table('x')\n";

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
      expect((await load(env)).refusedInputCount()).toBe(1);
      const after = await entry(env);
      expect({ ...after, lastCompile: undefined }).toEqual({
         ...before,
         lastCompile: undefined,
      });
      expect(after.lastCompile?.result).toBe("succeeded");
   });

   it("records nothing for a load that did not compile from the version's contract", async () => {
      await publish(await newEnvironment(), source("1.0.0"));
      const before = await entry(await newEnvironment());
      // An unreadable contract: every schema is read live.
      await db.run("UPDATE version_contracts SET contract = 'not json'");
      const env = await newEnvironment();
      await load(env);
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

   it("is unchanged when its connection moves to another dialect", async () => {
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
            expect(await entry(moved)).toEqual(before);
         }
      } finally {
         postgres.stop();
         restore();
      }
   });

   it("is unchanged when its connection is gone", async () => {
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
         expect(await entry(env)).toEqual(before);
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
               error: { message: expect.stringContaining("nope") },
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

describe("a database that refuses or does not answer", () => {
   const TABLE = "source: t is wh.table('public.t')\n";
   const SQL = 'source: t is wh.sql("select 1 as a")\n';
   const refusals = {
      ...Object.fromEntries(
         (["login", "starting", "statement"] as const).map((refusal) => [
            `Postgres, ${refusal}`,
            () => refusingPostgres(refusal),
         ]),
      ),
      // The connection's own database, not one the package names.
      "MySQL, no such database": () =>
         refusingMySQL(1049, "42000", "Unknown database 'd'"),
   };
   const cases = Object.entries(refusals).flatMap(([what, refusing]) =>
      [TABLE, SQL].map((model) => [what, refusing, model] as const),
   );

   for (const [what, refusing, model] of cases) {
      it(`${what}, ${model.trim()}: records nothing`, async () => {
         const database = refusing();
         try {
            // A first publish is not listed as failed.
            const env = await newEnvironment([database.connection("wh")]);
            await expect(
               publish(env, source("1.0.0", model)),
            ).rejects.toThrow();
            expect(await env.packageEntries()).toEqual([]);
            // A package with no version keeps its last result.
            const location = source(undefined);
            const install = () =>
               env.installPackage(PKG, copyFrom(location), {
                  update: { location },
               });
            await install();
            const before = await entry(env);
            source(undefined, model);
            await expect(install()).rejects.toThrow();
            expect(await entry(env)).toEqual(before);
         } finally {
            database.stop();
         }
      }, 90_000);
   }
});

describe("a package whose own data file is broken", () => {
   const files = {
      "data/b.json": '{"a": 1, oops',
      "data/b.parquet": "not a parquet file at all",
   };
   for (const [file, content] of Object.entries(files)) {
      it(`${file}: is listed failed, naming the file`, async () => {
         const model = `source: t is duckdb.table('${file}')\n`;
         const broken = (version: string | undefined) => {
            const dir = source(version, model);
            fs.writeFileSync(path.join(dir, file), content);
            return dir;
         };
         const failed = {
            result: "failed",
            error: { message: expect.stringContaining(file) },
         };
         const env = await newEnvironment();
         await expect(publish(env, broken("1.0.0"))).rejects.toThrow();
         expect((await entry(env)).lastCompile).toMatchObject(failed);
         // A package with no version that compiled before.
         const location = source(undefined);
         const install = () =>
            env.installPackage(PKG, copyFrom(location), {
               update: { location },
            });
         await install();
         expect((await entry(env)).lastCompile?.result).toBe("succeeded");
         broken(undefined);
         await expect(install()).rejects.toThrow();
         expect((await entry(env)).lastCompile).toMatchObject(failed);
      });
   }
});
