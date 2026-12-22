// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A run's commit (`Environment.loadRunManifest`) recompiles the package
 * only when what a compile reads moved, as a host's manifest bind does: the
 * same entries, or entries whose freshness alone moved, bind over the
 * models that serve, and a new table name recompiles (#2746).
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { withNativeSchema } from "../../../test_helpers/host_manifest";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import { unrecordedAudit } from "../../governance/access_record";
import { Environment } from "../environment";
import { parsePackageName } from "../../core/identity";
import type { FreshnessManifest } from "../../materialization/domain/types";
import { getPackageLoadPool } from "../../package/load/package_load_pool";
import { QueryPrivileges } from "../../query/model_query_request";
import type { Package } from "../../package/package";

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

describe("a run's commit", () => {
   let rootDir: string;
   let env: Environment;
   let pkg: Package;
   let id: string;

   const database = (table: string, dataAsOf?: string): FreshnessManifest => ({
      [id]: withNativeSchema(
         {
            tableName: table,
            connectionName: "duckdb",
            ...(dataAsOf !== undefined ? { dataAsOf } : {}),
         },
         COLUMNS,
      ),
   });

   /** Commit `entries` as a run would, and count the package compiles it ran. */
   const commit = async (entries: FreshnessManifest): Promise<number> => {
      const compiles = spyOn(getPackageLoadPool(), "loadPackage");
      try {
         const outcome = await env.loadRunManifest({
            packageName: "pkg",
            database: entries,
            extracts: {},
            commit: async () => {},
         });
         expect(outcome).toEqual({ loaded: true });
         return compiles.mock.calls.length;
      } finally {
         compiles.mockRestore();
      }
   };

   beforeEach(async () => {
      rootDir = await fs.realpath(
         await fs.mkdtemp(path.join(os.tmpdir(), "publisher-run-commit-")),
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
         "CREATE OR REPLACE TABLE summary_a AS SELECT 1 AS a, 42::BIGINT AS n",
      );
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_b AS SELECT 1 AS a, 7::BIGINT AS n",
      );
      id = Object.values(pkg.getBuildPlan()?.sources ?? {})[0]!.sourceEntityId!;
      // The first commit compiles the models over the run's tables.
      expect(await commit(database("summary_a", "2026-12-01T00:00:00Z"))).toBe(
         1,
      );
      expect(await total(pkg)).toBe(42);
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => {});
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("of the same entries compiles nothing", async () => {
      expect(await commit(database("summary_a", "2026-12-01T00:00:00Z"))).toBe(
         0,
      );
      expect(await total(pkg)).toBe(42);
   });

   it("whose entries moved only their freshness compiles nothing", async () => {
      expect(await commit(database("summary_a", "2026-12-02T00:00:00Z"))).toBe(
         0,
      );
      expect(await total(pkg)).toBe(42);
   });

   it("that names a new table recompiles, and serves it", async () => {
      expect(await commit(database("summary_b", "2026-12-02T00:00:00Z"))).toBe(
         1,
      );
      expect(await total(pkg)).toBe(7);
   });
});
