// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What an orchestrator's load calls answer for a published version whose
 * data changed (the hosted service's schema-drift design, section 4.1): a
 * reload and a version check take `strict`, a load refused whole answers 422
 * `VERSION_LOAD_REFUSED` (never 404), the re-check is an endpoint the
 * orchestrator calls (no timer here), and the column record an accepted
 * publish took travels in the version's tree, so a server that first loads
 * the version after the drift still judges against the accepted publish.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { PackageController } from "../controller/package.controller";
import { VersionController } from "../controller/version.controller";
import { registerReloadPackageTool } from "../mcp/tools/reload_package_tool";
import {
   internalErrorToHttpError,
   ModelCompilationError,
   VersionLoadRefusedError,
} from "../errors";
import type { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../storage/DatabaseInterface";
import { writePackageFiles } from "../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../test_helpers/temp_storage";
import { testRetrieval } from "../test_helpers/test_retrieval";
import { CARRIED_COLUMN_RECORD } from "./column_record";
import { Environment } from "./environment";
import type { EnvironmentStore } from "./environment_store";
import { parsePackageName, VersionRef } from "./identity";
import type { Package } from "./package";

const PKG = "sales";
const STRINGS = "id,name,region\n1,a,x\n2,b,y\n";
const NUMBERS = "id,name,region\n1,a,1\n2,b,2\n";
const MODEL = [
   "source: orders is duckdb.table('data/t.csv') extend {",
   "  dimension: r is region",
   "}",
   "source: names is duckdb.table('data/t.csv')",
   "",
].join("\n");

const opened: { root: string; db: DuckDBConnection; env: Environment }[] = [];

async function newEnvironment(): Promise<{
   env: Environment;
   root: string;
   repo: ResourceRepository;
}> {
   const { root, envPath, db, repo } = await openTempStorage(
      "version-load-contract-",
      { id: "env-1", name: "testEnv" },
   );
   const env = await Environment.create("testEnv", envPath, []);
   env.bindVersions(repo, "env-1", {
      downloaderFor: (_p, location) => async (staging) => {
         await fs.promises.cp(location, staging, { recursive: true });
      },
   });
   opened.push({ root, db, env });
   return { env, root, repo };
}

function source(
   root: string,
   csv: string,
   more: Record<string, string> = {},
): string {
   const dir = path.join(root, "source");
   writePackageFiles(
      dir,
      { "model.malloy": MODEL, "data/t.csv": csv, ...more },
      { manifest: { name: PKG, version: "1.0.0" } },
   );
   return dir;
}

function publish(env: Environment, location: string, strict?: boolean) {
   return env
      .getVersionService()!
      .publish(
         PKG,
         async (staging) =>
            fs.promises.cp(location, staging, { recursive: true }),
         {
            sourceLocation: location,
            promotion: "on-publish",
            ...(strict !== undefined ? { strict } : {}),
         },
      );
}

function controllers(env: Environment) {
   const store = {
      getEnvironment: async () => env,
      publisherConfigIsFrozen: false,
      downloadPackageInto: async (
         _env: string,
         _pkg: string,
         location: string,
         target: string,
      ) => fs.promises.cp(location, target, { recursive: true }),
   } as unknown as EnvironmentStore;
   return {
      packages: new PackageController(store, testRetrieval(store)),
      versions: new VersionController(store),
   };
}

function drift(pkg: Package, csv: string): void {
   fs.writeFileSync(path.join(pkg.getPackagePath(), "data/t.csv"), csv);
}

beforeEach(() => {
   opened.length = 0;
});

afterEach(async () => {
   for (const { env, root, db } of opened) {
      await env.closeAllConnections().catch(() => {});
      await disposeTempStorage({ db, root });
   }
});

describe("a reload's strict", () => {
   it("re-checks a healthy version: strict=true fails and keeps it serving, strict=false refuses what drifted", async () => {
      const { env, root } = await newEnvironment();
      const { loaded } = await publish(env, source(root, STRINGS));
      drift(loaded, "id,name\n1,a\n2,b\n");
      const { packages } = controllers(env);
      const strict = await packages
         .getPackage("testEnv", PKG, true, VersionRef.LATEST, true)
         .catch((e: unknown) => e);
      expect(strict).toBeInstanceOf(ModelCompilationError);
      expect(await env.getPackage(parsePackageName(PKG), false)).toBe(loaded);

      const tolerant = await packages.getPackage(
         "testEnv",
         PKG,
         true,
         VersionRef.LATEST,
         false,
      );
      expect(tolerant.findings?.map((f) => f.code)).toEqual([
         "load-compile-failed",
      ]);
   });

   it("re-checks a version with refused parts on a plain REST reload", async () => {
      const { env, root } = await newEnvironment();
      const { loaded } = await publish(env, source(root, STRINGS));
      drift(loaded, "id,name\n1,a\n2,b\n");
      const { packages } = controllers(env);
      await packages.getPackage("testEnv", PKG, true, VersionRef.LATEST, false);
      const degraded = await env.getPackage(parsePackageName(PKG), false);
      drift(degraded, STRINGS);
      const healed = await packages.getPackage("testEnv", PKG, true);
      expect(healed.findings).toBeUndefined();
   });
});

describe("MCP reload_package's strict", () => {
   it("re-checks a published version as the REST reload's strict does", async () => {
      const { env, root } = await newEnvironment();
      const { loaded } = await publish(env, source(root, STRINGS));
      drift(loaded, "id,name\n1,a\n2,b\n");
      let handler:
         | ((params: Record<string, unknown>) => Promise<unknown>)
         | undefined;
      registerReloadPackageTool(
         {
            registerTool: (
               _name: string,
               _config: unknown,
               h: typeof handler,
            ) => {
               handler = h;
            },
         } as never,
         controllers(env).packages,
      );
      await handler!({
         environmentName: "testEnv",
         packageName: PKG,
         strict: false,
      });
      expect(
         (await env.getPackage(parsePackageName(PKG), false))
            .getLoadFindings()
            .map((f) => f.code),
      ).toEqual(["load-compile-failed"]);
   });
});

describe("a dry run's strict", () => {
   it("strict=false reports the findings and the degraded outcome, and stores nothing", async () => {
      const { env, root } = await newEnvironment();
      const location = source(root, "id,name\n1,a\n2,b\n");
      const { packages } = controllers(env);
      const previewed = await packages.dryRunPackage(
         "testEnv",
         { name: PKG, location },
         false,
      );
      expect(previewed.findings?.map((f) => [f.code, f.cause])).toEqual([
         ["load-compile-failed", "model_text"],
      ]);
      expect(
         (await env.getVersionService()!.listVersions(PKG)).versions,
      ).toEqual([]);
      // Absent or true, the preview is a strict publish's.
      await expect(
         packages.dryRunPackage("testEnv", { name: PKG, location }),
      ).rejects.toBeInstanceOf(ModelCompilationError);
   });
});

describe("a load refused whole", () => {
   it("answers 422 VERSION_LOAD_REFUSED on a load route, never 404", async () => {
      const { env, root } = await newEnvironment();
      const { loaded } = await publish(
         env,
         source(root, STRINGS, {
            "index.malloy": 'import "model.malloy"\nexport { orders }\n',
         }),
      );
      drift(loaded, "id,name\n1,a\n2,b\n");
      const { packages } = controllers(env);
      const error = await packages
         .getPackage("testEnv", PKG, true, VersionRef.LATEST, false)
         .catch((e: unknown) => e);
      expect(error).toBeInstanceOf(VersionLoadRefusedError);
      const answer = internalErrorToHttpError(error as Error, { log: false });
      expect(answer.status).toBe(422);
      expect(answer.json.reason).toBe("VERSION_LOAD_REFUSED");
      expect(answer.json.findings?.[0].code).toBe("load-curation-refused");
   });
});

describe("POST …/versions/{version}/checks", () => {
   it("re-checks refused parts on mode refused, and refuses an unknown mode", async () => {
      const { env, root } = await newEnvironment();
      const { loaded } = await publish(env, source(root, STRINGS));
      const { versions } = controllers(env);
      expect(
         await versions.checkVersion("testEnv", PKG, "1.0.0", {
            mode: "refused",
         }),
      ).toEqual({
         versionId: "1.0.0",
         mode: "refused",
         rechecked: false,
         findings: [],
      });

      drift(loaded, "id,name\n1,a\n2,b\n");
      await env.getVersionService()!.recheck(PKG, "1.0.0");
      drift(await env.getPackage(parsePackageName(PKG), false), STRINGS);
      expect(
         await versions.checkVersion("testEnv", PKG, "1.0.0", {
            mode: "refused",
         }),
      ).toEqual({
         versionId: "1.0.0",
         mode: "refused",
         rechecked: true,
         findings: [],
      });

      // No gate compares a column here, so `gates` has nothing to read.
      expect(
         (
            await versions.checkVersion("testEnv", PKG, "1.0.0", {
               mode: "gates",
            })
         ).rechecked,
      ).toBe(false);
      const bad = await versions
         .checkVersion("testEnv", PKG, "1.0.0", { mode: "now" })
         .catch((e: unknown) => e);
      expect(
         internalErrorToHttpError(bad as Error, { log: false }).status,
      ).toBe(400);
   });
});

describe("a publish's stored baseline", () => {
   it("is what the publish read, the record its response carries, never a record its tree carries", async () => {
      const { env, root } = await newEnvironment();
      const stale = {
         types: { "duckdb:data/t.csv": { region: "number" } },
      };
      const { loaded } = await publish(
         env,
         source(root, STRINGS, {
            [CARRIED_COLUMN_RECORD]: JSON.stringify(stale),
         }),
      );
      const response = await loaded.getColumnRecord();
      const row = await env.getVersionService()!.getVersion(PKG, "1.0.0");
      expect(JSON.parse(row.columnRecord!)).toEqual(response);
      expect(response).not.toEqual(stale);
      // The version's tree carries what the publish read, not the stale file.
      expect(
         JSON.parse(
            fs.readFileSync(
               path.join(loaded.getPackagePath(), CARRIED_COLUMN_RECORD),
               "utf8",
            ),
         ),
      ).toEqual(response);
      // So a drift after the publish is judged against what it read: the
      // stale record (region a number) would have hidden this change.
      drift(loaded, NUMBERS);
      const rechecked = await env.getVersionService()!.recheck(PKG, "1.0.0");
      expect(rechecked.getLoadFindings().map((f) => f.code)).toEqual([
         "load-type-changed",
      ]);
   });
});

describe("the baseline travels with the version", () => {
   it("a server that first loads the version after the drift still refuses what changed", async () => {
      // The accepted publish, on one server: its response carries the record.
      const first = await newEnvironment();
      const accepted = await publish(first.env, source(first.root, STRINGS));
      // The publish route returns it as `columnRecord`.
      const record = await accepted.loaded.getColumnRecord();
      expect(Object.keys(record.types).length).toBe(1);

      // A placement on a fresh server after the column changed type, with the
      // record a host copied into the version's tree.
      const second = await newEnvironment();
      const placed = await publish(
         second.env,
         source(second.root, NUMBERS, {
            [CARRIED_COLUMN_RECORD]: JSON.stringify(record),
         }),
         false,
      );
      expect(placed.loaded.getLoadFindings().map((f) => f.code)).toEqual([
         "load-type-changed",
      ]);

      // Without it, that server would take the drifted schema as normal.
      const third = await newEnvironment();
      const unrecorded = await publish(
         third.env,
         source(third.root, NUMBERS),
         false,
      );
      expect(unrecorded.loaded.getLoadFindings()).toEqual([]);
   });
});
