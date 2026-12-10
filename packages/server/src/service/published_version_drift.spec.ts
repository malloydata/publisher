// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A published version through a real Environment and registry when its data
 * changes under it (docs/schema-drift.md, sections 1, 7 and 9): a publish is
 * strict, an already-published version degrades by refusing its broken parts,
 * `/status` reports it, and a reload re-checks the refused parts so a fixed
 * one serves again. The version's table is a CSV in its own folder, rewritten
 * between loads as a warehouse table would change.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   internalErrorToHttpError,
   LoadRefusedError,
   ModelCompilationError,
   AccessDeniedError,
   RefusedPartError,
} from "../errors";
import type { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../storage/DatabaseInterface";
import { withSettings } from "../test_helpers/settings_env";
import {
   disposeTempStorage,
   openTempStorage,
} from "../test_helpers/temp_storage";
import { writePackageFiles } from "../test_helpers/temp_package";
import { unrecordedAudit } from "./access_record";
import { Environment } from "./environment";
import { packageLoadProblems } from "./environment_store";
import { parsePackageName } from "./identity";
import type { Package } from "./package";

const ENV_ID = "env-1";
const PKG = "sales";
const WITH_REGION = "id,name,region\n1,a,x\n2,b,y\n";
const WITHOUT_REGION = "id,name\n1,a\n2,b\n";
const MODEL = [
   "source: orders is duckdb.table('data/t.csv') extend {",
   "  dimension: r is region",
   "}",
   "source: names is duckdb.table('data/t.csv') extend {",
   "  dimension: n is name",
   "}",
   "",
].join("\n");

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment;

function source(
   version: string,
   csv: string,
   model = MODEL,
   more: Record<string, string> = {},
): string {
   const dir = path.join(root, "sources", version);
   writePackageFiles(
      dir,
      { "model.malloy": model, "data/t.csv": csv, ...more },
      { manifest: { name: PKG, version } },
   );
   return dir;
}

function publish(location: string, strict?: boolean) {
   return env.getVersionService()!.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      {
         sourceLocation: location,
         promotion: "on-publish",
         ...(strict !== undefined ? { strict } : {}),
      },
   );
}

/** The CSV the published version's folder reads, rewritten in place. */
function rewriteVersionData(pkg: Package, csv: string): void {
   fs.writeFileSync(path.join(pkg.getPackagePath(), "data/t.csv"), csv);
}

async function count(pkg: Package, sourceName: string): Promise<number> {
   const result = await pkg
      .getModel("model.malloy")!
      .runQuery(unrecordedAudit(), {
         query: `run: ${sourceName} -> { aggregate: c is count() }`,
      });
   return (result as unknown as { compactResult: { c: number }[] })
      .compactResult[0].c;
}

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage("version-drift-", {
      id: ENV_ID,
      name: "testEnv",
   }));
   env = await Environment.create("testEnv", envPath, []);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
   });
});

afterEach(async () => {
   await env.closeAllConnections().catch(() => {});
   await disposeTempStorage({ db, root });
});

describe("a published version whose data changes under it", () => {
   it("degrades on re-check, is reported on /status, and serves again once a reload finds it fixed", async () => {
      const { loaded } = await publish(source("1.0.0", WITH_REGION));
      expect(loaded.getLoadFindings()).toEqual([]);

      rewriteVersionData(loaded, WITHOUT_REGION);
      const versions = env.getVersionService()!;
      const degraded = await versions.recheck(PKG, "1.0.0");
      expect(degraded.getLoadFindings().map((f) => f.code)).toEqual([
         "load-compile-failed",
      ]);
      expect(degraded.getLoadFindings()[0]).toMatchObject({
         cause: "origin",
         location: { sourceName: "orders" },
      });
      // The re-checked copy is what serves.
      const served = await env.getPackage(parsePackageName(PKG), false);
      expect(served).toBe(degraded);
      expect(await count(served, "names")).toBe(2);
      const error = await count(served, "orders").catch((e: unknown) => e);
      expect(error).toBeInstanceOf(RefusedPartError);
      expect(
         internalErrorToHttpError(error as Error, { log: false }).status,
      ).toBe(409);
      expect(env.getDegradedCopies()).toEqual([
         {
            packageName: PKG,
            versionId: "1.0.0",
            findings: degraded.getLoadFindings(),
         },
      ]);
      // Serving, so never a load error.
      expect(packageLoadProblems("testEnv", env)).toEqual([]);

      rewriteVersionData(served, WITH_REGION);
      const reloaded = await env.getPackage(parsePackageName(PKG), true);
      expect(reloaded).not.toBe(degraded);
      expect(reloaded.getLoadFindings()).toEqual([]);
      expect(await count(reloaded, "orders")).toBe(2);
      expect(env.getDegradedCopies()).toEqual([]);
   });

   it("answers a reload of a version with nothing refused unchanged", async () => {
      const { loaded } = await publish(source("1.0.0", WITH_REGION));
      expect(await env.getPackage(parsePackageName(PKG), true)).toBe(loaded);
   });

   it("keeps a version refused whole for drift loaded, degraded and serving nothing", async () => {
      const { loaded } = await publish(source("1.0.0", WITH_REGION));
      rewriteVersionData(loaded, "x\n1\n");
      const rechecked = await env.getVersionService()!.recheck(PKG, "1.0.0");
      expect(rechecked.getLoadFindings().map((f) => f.code)).toEqual([
         "load-nothing-servable",
         "load-compile-failed",
         "load-compile-failed",
      ]);
      expect(packageLoadProblems("testEnv", env)).toEqual([]);
      expect(env.getDegradedCopies()[0]).toMatchObject({
         packageName: PKG,
         versionId: "1.0.0",
      });
      // Restored, a re-check brings it back.
      rewriteVersionData(rechecked, WITH_REGION);
      const healed = await env.getVersionService()!.recheck(PKG, "1.0.0");
      expect(healed.getLoadFindings()).toEqual([]);
   });
});

describe("versions refused whole for their curation, on a server holding several", () => {
   const CURATED = {
      "index.malloy": 'import "model.malloy"\nexport { orders }\n',
   };

   it("lists each under degraded by its version, and reads the package as absent only when none serves", async () => {
      const { loaded: one } = await publish(
         source("1.0.0", WITH_REGION, MODEL, CURATED),
      );
      const { loaded: two } = await publish(
         source("2.0.0", WITH_REGION, MODEL, CURATED),
      );
      const versions = env.getVersionService()!;
      rewriteVersionData(one, WITHOUT_REGION);
      // Strict: the refused curation is the version's own, refused whole.
      await expect(
         versions.recheck(PKG, "1.0.0", { strict: true }),
      ).rejects.toBeInstanceOf(LoadRefusedError);
      // 2.0.0 serves: listed as degraded by its version, never absent.
      expect(packageLoadProblems("testEnv", env)).toEqual([]);
      expect(env.getDegradedCopies().map((c) => c.versionId)).toEqual([
         "1.0.0",
      ]);
      expect(env.getDegradedCopies()[0].findings[0].code).toBe(
         "load-curation-refused",
      );

      rewriteVersionData(two, WITHOUT_REGION);
      await expect(
         versions.recheck(PKG, "2.0.0", { strict: true }),
      ).rejects.toBeInstanceOf(LoadRefusedError);
      // Nothing serves now: absent, and both listed by version.
      expect(packageLoadProblems("testEnv", env)).toEqual([
         expect.objectContaining({ package: PKG, versionId: "2.0.0" }),
      ]);
      expect(
         env
            .getDegradedCopies()
            .map((c) => c.versionId)
            .sort(),
      ).toEqual(["1.0.0", "2.0.0"]);

      // Deleted, a version leaves degraded at once.
      await versions.deleteVersion(PKG, "1.0.0");
      expect(env.getDegradedCopies().map((c) => c.versionId)).toEqual([
         "2.0.0",
      ]);
   });
});

describe("publishing a new version", () => {
   it("is strict: any finding rejects it, with every finding", async () => {
      const error = await publish(source("1.0.0", WITHOUT_REGION)).catch(
         (e: unknown) => e,
      );
      expect(error).toBeInstanceOf(ModelCompilationError);
      const answer = internalErrorToHttpError(error as Error, { log: false });
      expect(answer.status).toBe(424);
      expect(
         answer.json.findings?.map((f) => [f.scope, f.code, f.cause]),
      ).toEqual([["model", "load-compile-failed", "model_text"]]);
      expect(await env.getVersionService()!.listVersions(PKG)).toMatchObject({
         versions: [],
      });
   });

   it("loads with reload semantics under strictPublish=false, its drift findings origin", async () => {
      await withSettings(
         { env: { PUBLISHER_STRICT_PUBLISH: "false" } },
         async () => {
            const { loaded } = await publish(source("1.0.0", WITHOUT_REGION));
            expect(
               loaded.getLoadFindings().map((f) => [f.code, f.cause]),
            ).toEqual([
               // Tolerance keys on strict, never on the route: strict=false
               // loads as a reload does, so a finding is `origin`. Text that
               // does not compile against its tables, with no record to
               // answer them from, refuses its file whole.
               ["load-nothing-servable", "origin"],
               ["load-compile-failed", "origin"],
            ]);
            // A file refused whole decides no gate: the healthy denial's
            // shape, fail closed.
            await expect(count(loaded, "names")).rejects.toBeInstanceOf(
               AccessDeniedError,
            );
         },
      );
   });

   it("takes a request's strict over the setting, either way", async () => {
      const { loaded } = await publish(source("1.0.0", WITHOUT_REGION), false);
      expect(loaded.getLoadFindings().map((f) => f.code)).toEqual([
         "load-nothing-servable",
         "load-compile-failed",
      ]);
      await withSettings(
         { env: { PUBLISHER_STRICT_PUBLISH: "false" } },
         async () => {
            await expect(
               publish(source("2.0.0", WITHOUT_REGION), true),
            ).rejects.toBeInstanceOf(ModelCompilationError);
         },
      );
   });

   it("keeps today's failure for an already-published version under refuseOnDrift=false", async () => {
      const { loaded } = await publish(source("1.0.0", WITH_REGION));
      rewriteVersionData(loaded, WITHOUT_REGION);
      await withSettings({ env: { PUBLISHER_REFUSE_ON_DRIFT: "false" } }, () =>
         expect(
            env.getVersionService()!.recheck(PKG, "1.0.0"),
         ).rejects.toBeInstanceOf(ModelCompilationError),
      );
   });
});

describe("a column whose type changes under a published version", () => {
   const GATED = [
      "##! experimental.givens",
      "#(secure)",
      "given: REGIONS :: string[]",
      "",
      "#(access_filter) region in $REGIONS",
      "source: gated is duckdb.table('data/t.csv') extend {",
      "  dimension: n is name",
      "}",
      "source: names is duckdb.table('data/t.csv')",
      "",
   ].join("\n");

   it("refuses the source that reads it (load-type-changed); one that does not read it serves", async () => {
      const { loaded } = await publish(source("1.0.0", WITH_REGION));
      rewriteVersionData(loaded, "id,name,region\n1,a,1\n2,b,2\n");
      const rechecked = await env.getVersionService()!.recheck(PKG, "1.0.0");
      expect(
         rechecked
            .getLoadFindings()
            .map((f) => [f.code, f.location?.sourceName]),
      ).toEqual([["load-type-changed", "orders"]]);
      expect(rechecked.getLoadFindings()[0]).toMatchObject({
         cause: "origin",
         detail: { tableColumn: "region", connection: "duckdb" },
      });
      expect(rechecked.getLoadFindings()[0].message).toContain(
         "source orders reads a column whose type changed since this version was published",
      );
      expect(await count(rechecked, "names")).toBe(2);
      await expect(count(rechecked, "orders")).rejects.toBeInstanceOf(
         RefusedPartError,
      );
   });

   it("refuses everything that reaches it: an extension, a named query, another file's extension, and a caller's join", async () => {
      const model = [
         MODEL,
         "source: mine is orders extend {}",
         "query: q is orders -> { group_by: r }",
         "",
      ].join("\n");
      const { loaded } = await publish(
         source("1.0.0", WITH_REGION, model, {
            "other.malloy":
               'import "model.malloy"\nsource: theirs is orders extend {}\n',
         }),
      );
      rewriteVersionData(loaded, "id,name,region\n1,a,1\n2,b,2\n");
      const rechecked = await env.getVersionService()!.recheck(PKG, "1.0.0");
      expect(
         rechecked
            .getLoadFindings()
            .map((f) => [
               f.code,
               f.location?.sourceName ?? f.location?.queryName,
            ])
            .sort(),
      ).toEqual([
         ["load-dependency-refused", "mine"],
         ["load-dependency-refused", "q"],
         ["load-import-refused", "theirs"],
         ["load-type-changed", "orders"],
      ]);
      for (const sourceName of ["mine", "orders"]) {
         await expect(count(rechecked, sourceName)).rejects.toBeInstanceOf(
            RefusedPartError,
         );
      }
      await expect(
         rechecked.getModel("other.malloy")!.runQuery(unrecordedAudit(), {
            query: "run: theirs -> { aggregate: c is count() }",
         }),
      ).rejects.toBeInstanceOf(RefusedPartError);
      await expect(
         rechecked
            .getModel("model.malloy")!
            .runQuery(unrecordedAudit(), { queryName: "q" }),
      ).rejects.toBeInstanceOf(RefusedPartError);
      // A caller's join answers as the healthy version would while its plan
      // never reads the refused source, and is refused once it does.
      await expect(
         rechecked.getModel("model.malloy")!.runQuery(unrecordedAudit(), {
            query: "run: names extend { join_one: o is orders on id = o.id } -> { aggregate: c is count() }",
         }),
      ).resolves.toBeDefined();
      await expect(
         rechecked.getModel("model.malloy")!.runQuery(unrecordedAudit(), {
            query: "run: names extend { join_one: o is orders on id = o.id } -> { group_by: o.r }",
         }),
      ).rejects.toBeInstanceOf(RefusedPartError);
      expect(await count(rechecked, "names")).toBe(2);
   });

   it.each([
      [
         "imports the refused source",
         '>>>malloy\nimport "model.malloy"\n>>>malloy\nrun: orders -> { aggregate: c is count() }\n',
         "load-import-refused",
      ],
      [
         "declares its own source over the changed column",
         ">>>malloy\nsource: mine is duckdb.table('data/t.csv') extend { dimension: r is region }\n>>>malloy\nrun: mine -> { aggregate: c is count() }\n",
         "load-type-changed",
      ],
   ])("refuses a notebook that %s", async (_what, notebook, code) => {
      const { loaded } = await publish(
         source("1.0.0", WITH_REGION, MODEL, { "n.malloynb": notebook }),
      );
      expect(loaded.getLoadFindings()).toEqual([]);
      rewriteVersionData(loaded, "id,name,region\n1,a,1\n2,b,2\n");
      const rechecked = await env.getVersionService()!.recheck(PKG, "1.0.0");
      const finding = rechecked
         .getLoadFindings()
         .find((f) => f.location?.file === "n.malloynb");
      expect(finding).toMatchObject({ scope: "model", code });
      expect(
         rechecked.getModel("n.malloynb")!.refusedModelError(),
      ).toBeDefined();
      expect(await count(rechecked, "names")).toBe(2);
   });

   it("refuses a gated source whose gate compares it (load-gate-compare-changed)", async () => {
      const { loaded } = await publish(source("1.0.0", WITH_REGION, GATED));
      rewriteVersionData(loaded, "id,name,region\n1,a,1\n2,b,2\n");
      const rechecked = await env.getVersionService()!.recheck(PKG, "1.0.0");
      expect(rechecked.getLoadFindings().map((f) => f.code)).toEqual([
         "load-gate-compare-changed",
      ]);
   });

   it("finds no change for a database type change within one Malloy type (INT to BIGINT)", async () => {
      const { loaded } = await publish(source("1.0.0", WITH_REGION));
      rewriteVersionData(
         loaded,
         "id,name,region\n30000000000,a,x\n30000000001,b,y\n",
      );
      const rechecked = await env.getVersionService()!.recheck(PKG, "1.0.0");
      // A recheck of a healthy version still reloads it: nothing refused.
      expect(rechecked.getLoadFindings()).toEqual([]);
   });
});
