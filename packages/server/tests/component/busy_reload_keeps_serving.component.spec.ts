// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A reload whose schema read finds the database busy compiles nothing. The
 * package already serves, so it keeps serving the models it compiled before,
 * reported stale, as a reload whose files all failed to compile does. It
 * must not throw: a rebind that sees the throw takes the version out of
 * service, and the next load hits the same busy database.
 *
 * A file edited since its model compiled is never served from the model
 * before the edit: that reload still answers the busy database.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { DatabaseBusyError } from "../../src/errors";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { Package } from "../../src/service/package/package";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";

const ENV = "e1";
const PKG = "pkg";
const MODEL = "source: t is duckdb.table('t.csv')\n";
const BUSY = "canceling statement due to statement timeout";

describe("a reload that finds its database busy", () => {
   let restore: () => void;
   let root: string;
   let env: Environment;
   let pkg: Package;
   let busy = false;

   const rows = async () =>
      (
         await pkg
            .getModel("m.malloy")!
            .runQuery(
               unrecordedAudit(),
               { query: "run: t -> { aggregate: n is count() }" } as never,
               QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
            )
      ).compactResult;

   beforeAll(async () => {
      restore = installSettings({
         env: { PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "0" },
      }).restore;
      await freshLoadPool();
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "busy-reload-")),
      );
      const envPath = path.join(root, "env");
      fs.mkdirSync(envPath);
      writePackageFiles(
         path.join(envPath, PKG),
         { "m.malloy": MODEL, "t.csv": "a\n1\n2\n" },
         { manifest: { name: PKG, description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, [], []);
      await env.addPackage(PKG);
      pkg = await env.getPackage(parsePackageName(PKG), false);
      const duckdb = await pkg.getMalloyConnection("duckdb");
      const read = duckdb.fetchSchemaForTables.bind(duckdb);
      duckdb.fetchSchemaForTables = async (tables, options) => {
         if (!busy) return read(tables, options);
         // Read every time, never from a schema cache.
         (duckdb as unknown as { schemaCache: object }).schemaCache = {};
         return {
            schemas: {},
            errors: Object.fromEntries(
               Object.keys(tables).map((key) => [key, BUSY]),
            ),
         };
      };
   }, 120_000);

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      if (root) fs.rmSync(root, { recursive: true, force: true });
      restore?.();
      await freshLoadPool();
   });

   it("keeps serving the models compiled before it, reported stale", async () => {
      expect(await rows()).toEqual([{ n: 2 }]);
      busy = true;
      await expect(pkg.reloadAllModels({})).resolves.toBe(false);
      expect(pkg.getModel("m.malloy")!.getCompilationError()).toBeUndefined();
      expect(await rows()).toEqual([{ n: 2 }]);
      expect(pkg.getKeptModelStaleness()?.message).toContain("m.malloy");
      expect(env.getStaleCompileErrors().get(PKG)?.message).toContain(
         "m.malloy",
      );
   }, 60_000);

   it("compiles again, and is no longer stale, once the database has room", async () => {
      busy = false;
      await expect(pkg.reloadAllModels({})).resolves.toBe(true);
      expect(pkg.getKeptModelStaleness()).toBeUndefined();
      expect(await rows()).toEqual([{ n: 2 }]);
   }, 60_000);

   it("answers the busy database when a file changed since its model compiled", async () => {
      busy = true;
      fs.writeFileSync(
         path.join(pkg.getPackagePath(), "m.malloy"),
         `${MODEL}source: u is t\n`,
      );
      await expect(pkg.reloadAllModels({})).rejects.toBeInstanceOf(
         DatabaseBusyError,
      );
   }, 60_000);
});
