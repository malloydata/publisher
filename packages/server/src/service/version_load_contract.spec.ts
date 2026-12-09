// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What an orchestrator's load calls answer for a published version whose
 * data changed (the hosted service's schema-drift design, section 4.1): a
 * reload and a version check take `strict`, a load refused whole answers 422
 * `VERSION_LOAD_REFUSED` (never 404), the re-check is an endpoint the
 * orchestrator calls (no timer here), and the column record an accepted
 * publish took reaches a placement in its request body (`columnRecord`),
 * never through the version's tree, so a server that first loads the
 * version after the drift still judges against the accepted publish.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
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
import { unrecordedAudit } from "./access_record";
import { Environment } from "./environment";
import { degradedEntry, type EnvironmentStore } from "./environment_store";
import { parsePackageName, VersionRef } from "./identity";
import { Package } from "./package";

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
   db: DuckDBConnection;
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
   return { env, root, repo, db };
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
         // strict=false previews the placement, with a reload's semantics:
         // text that does not compile, and no record to answer its tables
         // from, refuses its file whole.
         ["load-nothing-servable", "origin"],
         ["load-compile-failed", "origin"],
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
      // A strict load judges its refusal the package's own (`model_text`):
      // refused whole, 422. A tolerant one keeps it degraded (below).
      const error = await packages
         .getPackage("testEnv", PKG, true, VersionRef.LATEST, true)
         .catch((e: unknown) => e);
      expect(error).toBeInstanceOf(VersionLoadRefusedError);
      const answer = internalErrorToHttpError(error as Error, { log: false });
      expect(answer.status).toBe(422);
      expect(answer.json.reason).toBe("VERSION_LOAD_REFUSED");
      expect(answer.json.findings?.[0].code).toBe("load-curation-refused");
   });

   it("keeps a curation refused for drift degraded on a tolerant load: 200, serving nothing, 404 to a query", async () => {
      const { env, root } = await newEnvironment();
      const { loaded } = await publish(
         env,
         source(root, STRINGS, {
            "index.malloy": 'import "model.malloy"\nexport { orders }\n',
         }),
      );
      drift(loaded, "id,name\n1,a\n2,b\n");
      const { packages } = controllers(env);
      const reloaded = await packages.getPackage(
         "testEnv",
         PKG,
         true,
         VersionRef.LATEST,
         false,
      );
      expect(reloaded.findings?.[0]).toMatchObject({
         code: "load-curation-refused",
         cause: "origin",
      });
      const copy = await env.getPackage(parsePackageName(PKG), false);
      // Uncurated, nothing may serve: every file answers as a package that
      // is not there, and lists no source.
      for (const modelPath of ["model.malloy", "index.malloy"]) {
         const model = copy.getModel(modelPath)!;
         expect(model.getSources(true) ?? []).toEqual([]);
         const error = await model
            .runQuery(unrecordedAudit(), {
               query: "run: names -> { aggregate: c is count() }",
            })
            .catch((e: unknown) => e);
         expect(
            internalErrorToHttpError(error as Error, { log: false }).status,
         ).toBe(404);
      }
      expect(env.getDegradedCopies().map((c) => c.findings[0].code)).toEqual([
         "load-curation-refused",
      ]);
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

const FORGED = { [CARRIED_COLUMN_RECORD]: JSON.stringify({ types: {} }) };

function codes(pkg: Package): string[] {
   return pkg.getLoadFindings().map((f) => f.code);
}

function warningCodes(pkg: Package): (string | undefined)[] {
   return (pkg.getPackageMetadata().warnings ?? []).map((w) => w.code);
}

async function storedRecord(env: Environment) {
   const row = await env.getVersionService()!.getVersion(PKG, "1.0.0");
   return row.columnRecord ? JSON.parse(row.columnRecord) : null;
}

/** Publish through the route's controller, as a host's placement does. */
function place(
   env: Environment,
   location: string,
   body: Record<string, unknown> = {},
) {
   return controllers(env).packages.addPackage(
      "testEnv",
      { name: PKG, location, ...body },
      false,
   ) as Promise<Package>;
}

describe("a tree's publisher.columns.json is never a baseline", () => {
   for (const strict of [true, false]) {
      it(`a ${strict ? "strict" : "tolerant"} publish ignores a forged record, says so, and still detects drift`, async () => {
         const { env, root } = await newEnvironment();
         const { loaded } = await publish(
            env,
            source(root, STRINGS, FORGED),
            strict,
         );
         expect(warningCodes(loaded)).toContain("column-record-ignored");
         const stored = await storedRecord(env);
         expect(stored.types).not.toEqual({});
         expect(stored.types).toEqual((await loaded.getColumnRecord()).types);
         drift(loaded, NUMBERS);
         const rechecked = await env.getVersionService()!.recheck(PKG, "1.0.0");
         expect(codes(rechecked)).toContain("load-type-changed");
         expect(warningCodes(rechecked)).toContain("column-record-ignored");
      });
   }

   it("a dry run, strict or not, ignores it and says so, never a 400", async () => {
      const { env, root } = await newEnvironment();
      const location = source(root, STRINGS, FORGED);
      const { packages } = controllers(env);
      for (const strict of [undefined, false]) {
         const previewed = await packages.dryRunPackage(
            "testEnv",
            { name: PKG, location },
            strict,
         );
         expect(previewed.warnings?.map((w) => w.code)).toContain(
            "column-record-ignored",
         );
         expect(previewed.findings).toBeUndefined();
      }
      expect(
         (await env.getVersionService()!.listVersions(PKG)).versions,
      ).toEqual([]);
   });

   it("a reload reads the stored record, not a file written into the version since", async () => {
      const { env, root } = await newEnvironment();
      const { loaded } = await publish(env, source(root, STRINGS));
      fs.writeFileSync(
         path.join(loaded.getPackagePath(), CARRIED_COLUMN_RECORD),
         JSON.stringify({ types: {} }),
      );
      drift(loaded, NUMBERS);
      const reloaded = await env.getPackage(parsePackageName(PKG), true, {
         strict: false,
      });
      expect(codes(reloaded)).toEqual(["load-type-changed"]);
      expect(warningCodes(reloaded)).toContain("column-record-ignored");
   });
});

describe("a publish's stored baseline", () => {
   it("stores what it read, its response's record, and judges a later drift against it", async () => {
      const { env, root } = await newEnvironment();
      const { loaded } = await publish(env, source(root, STRINGS));
      expect(await storedRecord(env)).toEqual(await loaded.getColumnRecord());
      drift(loaded, NUMBERS);
      const rechecked = await env.getVersionService()!.recheck(PKG, "1.0.0");
      expect(codes(rechecked)).toEqual(["load-type-changed"]);
   });
});

describe("a placement's columnRecord", () => {
   async function accepted() {
      const first = await newEnvironment();
      const { loaded } = await publish(first.env, source(first.root, STRINGS));
      return loaded.getColumnRecord();
   }

   it("is the baseline: a server placing the version after the drift still refuses what changed", async () => {
      const record = await accepted();
      const { env, root } = await newEnvironment();
      const placed = await place(env, source(root, NUMBERS), {
         columnRecord: record,
      });
      expect(codes(placed)).toEqual(["load-type-changed"]);
      expect(await storedRecord(env)).toEqual(record);
      expect(
         env
            .getDegradedCopies()
            .flatMap((c) => c.findings)
            .map((f) => f.code),
      ).not.toContain("baseline-from-first-load");
   });

   it("absent, the placement takes its own read and reports baseline-from-first-load on /status", async () => {
      const { env, root } = await newEnvironment();
      const placed = await place(env, source(root, NUMBERS));
      expect(codes(placed)).toEqual(["baseline-from-first-load"]);
      const finding = placed.getLoadFindings()[0];
      expect([finding.severity, finding.scope, finding.cause]).toEqual([
         "warn",
         "package",
         "origin",
      ]);
      const degraded = env
         .getDegradedCopies()
         .map((copy) => degradedEntry("testEnv", copy));
      expect(degraded.map((d) => [d.versionId, d.codes])).toEqual([
         ["1.0.0", ["baseline-from-first-load"]],
      ]);
      expect((await storedRecord(env)).firstLoad).toEqual(
         Object.keys((await placed.getColumnRecord()).types),
      );
      // Every later load still says so; it serves, refusing nothing.
      const rechecked = await env.getVersionService()!.recheck(PKG, "1.0.0");
      expect(codes(rechecked)).toEqual(["baseline-from-first-load"]);
   });

   it("fails closed on a column the record holds no type for", async () => {
      const record = await accepted();
      const [table] = Object.keys(record.types);
      delete record.types[table].region;
      const { env, root } = await newEnvironment();
      const placed = await place(env, source(root, STRINGS), {
         columnRecord: record,
      });
      expect(codes(placed)).toEqual(["load-type-changed"]);
      expect(placed.getLoadFindings()[0].location?.sourceName).toBe("orders");
   });

   it("empty, is no record: every table the version reads is a first-load baseline", async () => {
      const { env, root } = await newEnvironment();
      const placed = await place(env, source(root, NUMBERS), {
         columnRecord: { types: {} },
      });
      expect(codes(placed)).toEqual(["baseline-from-first-load"]);
      expect((await storedRecord(env)).firstLoad).toHaveLength(1);
   });

   it("missing a table the version reads, takes that table from the load and names it; the rest is compared", async () => {
      const files = {
         "model.malloy": [
            "source: orders is duckdb.table('data/t.csv') extend {",
            "  dimension: r is region",
            "}",
            "source: other is duckdb.table('data/u.csv')",
            "",
         ].join("\n"),
         "data/u.csv": "k\n1\n",
      };
      const first = await newEnvironment();
      const { loaded } = await publish(
         first.env,
         source(first.root, STRINGS, files),
      );
      const record = await loaded.getColumnRecord();
      const u = Object.keys(record.types).find((t) => t.includes("u.csv"))!;
      delete record.types[u];
      const { env, root } = await newEnvironment();
      const placed = await place(env, source(root, NUMBERS, files), {
         columnRecord: record,
      });
      expect(codes(placed).sort()).toEqual([
         "baseline-from-first-load",
         "load-type-changed",
      ]);
      const baseline = placed
         .getLoadFindings()
         .find((f) => f.code === "baseline-from-first-load")!;
      expect(baseline.detail?.table).toBe(u.slice(u.indexOf(":") + 1));
      expect((await storedRecord(env)).firstLoad).toEqual([u]);
   });

   it("is compared under strict too: a strict placement whose record disagrees with what it reads is refused", async () => {
      const record = await accepted();
      const { env, root } = await newEnvironment();
      const error = await controllers(env)
         .packages.addPackage(
            "testEnv",
            {
               name: PKG,
               location: source(root, NUMBERS),
               columnRecord: record,
            } as never,
            true,
         )
         .catch((e: unknown) => e);
      expect(error).toBeInstanceOf(ModelCompilationError);
      expect(
         (error as ModelCompilationError).findings?.map((f) => f.code),
      ).toEqual(["load-type-changed"]);
      const answer = internalErrorToHttpError(error as Error, { log: false });
      expect([answer.status, answer.json.reason]).toEqual([
         424,
         "COLUMN_RECORD_REFUSED",
      ]);
      expect(
         (await env.getVersionService()!.listVersions(PKG)).versions,
      ).toEqual([]);
      // Agreeing, it is stored, with no finding.
      const ok = await newEnvironment();
      const published = (await controllers(ok.env).packages.addPackage(
         "testEnv",
         {
            name: PKG,
            location: source(ok.root, STRINGS),
            columnRecord: record,
         } as never,
         true,
      )) as Package;
      expect(published.getLoadFindings()).toEqual([]);
      expect(await storedRecord(ok.env)).toEqual(record);
   });

   it("sent again with the same content, replaces a first-load baseline once compared, clearing its finding", async () => {
      const record = await accepted();
      const { env, root } = await newEnvironment();
      const location = source(root, STRINGS);
      const first = await place(env, location);
      expect(codes(first)).toEqual(["baseline-from-first-load"]);
      const again = await place(env, location, { columnRecord: record });
      expect(codes(again)).toEqual([]);
      const stored = await storedRecord(env);
      expect(stored.firstLoad).toBeUndefined();
      expect(stored.types).toEqual(record.types);
      expect(env.getDegradedCopies()).toEqual([]);
   });

   it("sent again after a drift, refuses what changed since the accepting publish", async () => {
      const record = await accepted();
      const { env, root } = await newEnvironment();
      const location = source(root, NUMBERS);
      await place(env, location);
      const again = await place(env, location, { columnRecord: record });
      expect(codes(again)).toEqual(["load-type-changed"]);
   });

   it("never runs a key: a malformed key is refused (400) and nothing is stored", async () => {
      const record = await accepted();
      const [table] = Object.keys(record.types);
      const columns = record.types[table];
      const { env, root } = await newEnvironment();
      for (const key of [
         "x'); DROP TABLE versions; --",
         "no connection",
         ":sql:SELECT 1",
      ]) {
         for (const field of ["types", "collations"] as const) {
            const error = await place(env, source(root, STRINGS), {
               columnRecord: {
                  ...record,
                  [field]: {
                     ...(record[field] ?? {}),
                     [key]: field === "types" ? columns : { c: null },
                  },
               },
            }).catch((e: unknown) => e);
            expect(
               internalErrorToHttpError(error as Error, { log: false }).status,
            ).toBe(400);
         }
      }
      expect(
         (await env.getVersionService()!.listVersions(PKG)).versions,
      ).toEqual([]);
   });

   it("ignores a well-formed key for a table the version does not read, with column-record-unused, never a 400", async () => {
      const record = await accepted();
      const [table] = Object.keys(record.types);
      const columns = record.types[table];
      for (const key of [
         "duckdb:sql:CREATE TABLE pwned AS SELECT 1 AS c",
         "warehouse:sql:SELECT pg_sleep(30) AS c",
         "duckdb:'data/stale.csv'",
      ]) {
         const { env, root } = await newEnvironment();
         const placed = await place(env, source(root, STRINGS), {
            columnRecord: {
               types: { ...record.types, [key]: columns },
               collations: { [key]: { c: null } },
            },
         });
         const unused = placed
            .getLoadFindings()
            .filter((f) => f.code === "column-record-unused");
         expect(unused.map((f) => [f.severity, f.detail?.connection])).toEqual([
            ["warn", key.split(":")[0]],
         ]);
         expect(unused[0].message).not.toContain(key.split(":")[1]);
         const stored = await storedRecord(env);
         expect(Object.keys(stored.types)).toEqual([table]);
         expect(stored.collations).toBeUndefined();
      }
   });

   it("places back an accepted record where a table it holds is lost, refusing what reads it, with no 400 and no warning", async () => {
      const files = {
         "model.malloy": [
            "source: orders is duckdb.table('data/t.csv') extend {",
            "  dimension: r is region",
            "}",
            "source: gone is duckdb.table('data/gone.csv')",
            "source: over_gone is gone extend {}",
            "",
         ].join("\n"),
      };
      const first = await newEnvironment();
      const { loaded } = await publish(
         first.env,
         source(first.root, STRINGS, { ...files, "data/gone.csv": STRINGS }),
      );
      expect(codes(loaded)).toEqual([]);
      const record = await loaded.getColumnRecord();
      const { env, root } = await newEnvironment();
      const placed = await place(env, source(root, STRINGS, files), {
         columnRecord: { types: record.types },
      });
      expect(codes(placed).sort()).toEqual([
         "load-dependency-refused",
         "load-table-missing",
      ]);
   });

   it("refuses a record that does not read, and one sent with no location", async () => {
      const { env, root } = await newEnvironment();
      for (const columnRecord of [
         [],
         { types: { t: { c: 1 } } },
         { types: {}, firstLoad: true },
      ]) {
         const error = await place(env, source(root, STRINGS), {
            columnRecord,
         }).catch((e: unknown) => e);
         expect(
            internalErrorToHttpError(error as Error, { log: false }).status,
         ).toBe(400);
      }
      const error = await controllers(env)
         .packages.addPackage("testEnv", {
            name: PKG,
            columnRecord: { types: {} },
         } as never)
         .catch((e: unknown) => e);
      expect(
         internalErrorToHttpError(error as Error, { log: false }).status,
      ).toBe(400);
   });
});

describe("a version with no stored record", () => {
   it("takes its first load's columns as its baseline, visibly, stores them, and judges later drift against them", async () => {
      const { env, root, db } = await newEnvironment();
      await publish(env, source(root, STRINGS));
      await db.run("UPDATE versions SET column_record = NULL");
      const first = await env.getVersionService()!.recheck(PKG, "1.0.0");
      expect(codes(first)).toEqual(["baseline-from-first-load"]);
      const stored = await storedRecord(env);
      expect(stored.firstLoad).toEqual(Object.keys(stored.types));
      expect(Object.keys(stored.types).length).toBe(1);
      drift(first, NUMBERS);
      const second = await env.getVersionService()!.recheck(PKG, "1.0.0");
      expect(codes(second)).toEqual([
         "load-type-changed",
         "baseline-from-first-load",
      ]);
   });
});

describe("a version with no stored record, loaded strictly", () => {
   it("settles too: a strict reload takes its read as the baseline, reports it and stores it", async () => {
      const { env, root, db } = await newEnvironment();
      await publish(env, source(root, STRINGS));
      await db.run("UPDATE versions SET column_record = NULL");
      const { packages } = controllers(env);
      const reloaded = await packages.getPackage(
         "testEnv",
         PKG,
         true,
         VersionRef.LATEST,
         true,
      );
      expect(reloaded.findings?.map((f) => f.code)).toEqual([
         "baseline-from-first-load",
      ]);
      const stored = await storedRecord(env);
      expect(stored.firstLoad).toEqual(Object.keys(stored.types));
   });
});

describe("a stored column record", () => {
   it("is replaced only over the row a load read (compare-and-set)", async () => {
      const { env, root, db } = await newEnvironment();
      await publish(env, source(root, STRINGS));
      const accepted = (await env.getVersionService()!.getVersion(PKG, "1.0.0"))
         .columnRecord!;
      const service = env.getVersionService()!;
      // A load that read the row before it was settled writes nothing.
      await service.storeColumnRecord(PKG, "1.0.0", '{"types":{}}', null);
      expect((await service.getVersion(PKG, "1.0.0")).columnRecord).toBe(
         accepted,
      );
      // Two loads that both read no record: the first to write wins.
      await db.run("UPDATE versions SET column_record = NULL");
      await Promise.all([
         service.storeColumnRecord(PKG, "1.0.0", '{"types":{"a:x":{}}}', null),
         service.storeColumnRecord(PKG, "1.0.0", '{"types":{"b:y":{}}}', null),
      ]);
      const settled = (await service.getVersion(PKG, "1.0.0")).columnRecord;
      expect(['{"types":{"a:x":{}}}', '{"types":{"b:y":{}}}']).toContain(
         settled!,
      );
      await service.storeColumnRecord(PKG, "1.0.0", accepted, null);
      expect((await service.getVersion(PKG, "1.0.0")).columnRecord).toBe(
         settled,
      );
   });

   it("loses its compare-and-set to another load's record, and judges against the winner", async () => {
      const { env, root, db } = await newEnvironment();
      await publish(env, source(root, STRINGS));
      const service = env.getVersionService()!;
      const accepted = JSON.parse(
         (await service.getVersion(PKG, "1.0.0")).columnRecord!,
      );
      const [table] = Object.keys(accepted.types);
      // The winner says region was a number: against it, the string column
      // this load reads is drift.
      const winner = JSON.stringify({
         types: { [table]: { ...accepted.types[table], region: "number" } },
      });
      await db.run("UPDATE versions SET column_record = NULL");
      const original = service.storeColumnRecord.bind(service);
      let raced = false;
      const spy = spyOn(service, "storeColumnRecord").mockImplementation(
         async (...args: Parameters<typeof original>) => {
            if (!raced) {
               raced = true;
               // Another load settles first, between this load's read and its write.
               await db.run("UPDATE versions SET column_record = ?", [winner]);
            }
            return original(...args);
         },
      );
      let rechecked: Package;
      try {
         rechecked = await service.recheck(PKG, "1.0.0");
      } finally {
         spy.mockRestore();
      }
      expect(raced).toBe(true);
      expect(codes(rechecked)).toEqual(["load-type-changed"]);
      expect((await service.getVersion(PKG, "1.0.0")).columnRecord).toBe(
         winner,
      );
   });

   it("is immutable once accepted: a placement sending another reports column-record-conflict and keeps it; a strict one is refused", async () => {
      const first = await newEnvironment();
      const accepted = await (
         await publish(first.env, source(first.root, STRINGS))
      ).loaded.getColumnRecord();
      const { env, root } = await newEnvironment();
      const location = source(root, STRINGS);
      await place(env, location, { columnRecord: accepted });
      const [table] = Object.keys(accepted.types);
      const other = {
         types: { [table]: { ...accepted.types[table], region: "number" } },
      };
      const tolerant = await place(env, location, { columnRecord: other });
      const conflict = tolerant
         .getLoadFindings()
         .filter((f) => f.code === "column-record-conflict");
      expect(conflict.map((f) => [f.severity, f.detail?.tableColumn])).toEqual([
         ["warn", "region"],
      ]);
      expect(await storedRecord(env)).toEqual(accepted);
      const strict = await controllers(env)
         .packages.addPackage(
            "testEnv",
            { name: PKG, location, columnRecord: other } as never,
            true,
         )
         .catch((e: unknown) => e);
      expect(strict).toBeInstanceOf(ModelCompilationError);
      const strictAnswer = internalErrorToHttpError(strict as Error, {
         log: false,
      });
      expect([strictAnswer.status, strictAnswer.json.reason]).toEqual([
         424,
         "COLUMN_RECORD_REFUSED",
      ]);
      expect(
         (strict as ModelCompilationError).findings?.map((f) => f.code),
      ).toEqual(["column-record-conflict"]);
      expect(await storedRecord(env)).toEqual(accepted);
   });
});

describe("a collation read", () => {
   it("names only the tables the compiled model reads, never a record's keys", async () => {
      const { env, root, db } = await newEnvironment();
      await publish(env, source(root, STRINGS));
      const record = JSON.parse(
         (await env.getVersionService()!.getVersion(PKG, "1.0.0"))
            .columnRecord!,
      );
      // A row naming a table, on a connection, the model never reads.
      record.types["spyconn:public.t"] = { a: "string" };
      record.collations = { "spyconn:public.t": { a: "C" } };
      await db.run("UPDATE versions SET column_record = ?", [
         JSON.stringify(record),
      ]);
      const looked: string[] = [];
      const statics = Package as unknown as Record<
         string,
         (...args: unknown[]) => {
            connections: { lookupConnection: (name: string) => unknown };
         }
      >;
      const original = statics.buildPackageMalloyConfig.bind(Package);
      const spy = spyOn(statics, "buildPackageMalloyConfig").mockImplementation(
         (...args: unknown[]) => {
            const config = original(...args);
            const lookup = config.connections.lookupConnection.bind(
               config.connections,
            );
            config.connections.lookupConnection = (name: string) => {
               looked.push(name);
               return lookup(name);
            };
            return config;
         },
      );
      let built: number;
      try {
         await env.getVersionService()!.recheck(PKG, "1.0.0");
      } finally {
         built = spy.mock.calls.length;
         spy.mockRestore();
      }
      // The load's own connection lookups pass through the spy.
      expect(built).toBeGreaterThan(0);
      expect(looked).not.toContain("spyconn");
   });
});
