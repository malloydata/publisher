// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A database table whose column type the bind found moved outside a build
 * (a `#@ persist` source, a `#(materialize)` source and a rollup) no longer
 * matches its column contract: it is left out, `incompatible`, and warned as
 * `materialization-table-incompatible`, never cast or narrowed. A table the
 * bind could not read for a transient failure is unread, never
 * incompatible, until a retry reads it.
 */

import { contractFor } from "../../src/test_helpers/contract_fixture";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { Environment } from "../../src/service/environment";
import { parsePackageName } from "../../src/service/identity";
import type { ObservedColumns } from "../../src/service/materialization/domain/types";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";

/** The DuckDB type a build stores a declared Malloy type as. */
const STORED: Record<string, string> = {
   string: "VARCHAR",
   number: "DOUBLE",
   date: "DATE",
   timestamp: "TIMESTAMP",
   boolean: "BOOLEAN",
};

let rootDir: string;
let restore: () => void;

beforeEach(async () => {
   restore = installSettings({
      env: {},
   }).restore;
   rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-type-signal-"));
});

afterEach(async () => {
   restore();
   await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
});

const DATABASE_MODEL = `##! experimental.persistence
source: raw is duckdb.sql("""
  SELECT * FROM (VALUES (1, 'a', 1.0), (2, 'a', 2.0), (3, 'b', 4.0)) AS t(id, cat, amt)
""") extend { primary_key: id }

#(materialize) name="daily_t"
source: daily is raw -> { group_by: cat; aggregate: total is amt.sum() }

#(materialize) name="orders_t"
source: orders is raw extend {
  measure: order_total is amt.sum()
}

source: sales is raw extend {
  #(rollup) grain=["cat"]
  measure: amount is amt.sum()
}
`;

describe("a database table whose column type moved outside a build", () => {
   it("is left out as incompatible with its contract, and warned once per table", async () => {
      const envPath = path.join(rootDir, "env");
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "model.malloy": DATABASE_MODEL },
         { manifest: { name: "pkg", description: "fixture" } },
      );
      const env = await Environment.create("testEnv", envPath, [] as never);
      await env.addPackage("pkg");
      const pkg = await env.getPackage(parsePackageName("pkg"), false);

      // Each planned database table as its build recorded it, and as the
      // bind reads it now: its first number column altered to VARCHAR.
      const entries: Record<string, Record<string, unknown>> = {};
      const observed = new Map<
         string,
         { columns: { name: string; type: string }[] }
      >();
      const moved: Record<string, string> = {};
      for (const source of Object.values(pkg.getBuildPlan()?.sources ?? {})) {
         if (entries[source.sourceEntityId]) continue;
         const schema = (source.columns ?? []).map((c) => ({
            name: c.name as string,
            type: STORED[c.type as string] ?? "VARCHAR",
         }));
         let changed = false;
         const now = schema.map((c) => {
            if (!changed && c.type === "DOUBLE") {
               changed = true;
               moved[source.name] = c.name;
               return { ...c, type: "VARCHAR" };
            }
            return c;
         });
         entries[source.sourceEntityId] = {
            sourceEntityId: source.sourceEntityId,
            sourceName: source.name,
            tableName: `t_${source.sourceEntityId.slice(0, 12)}`,
            contract: contractFor(schema),
            connectionName: "duckdb",
            schema,
         };
         observed.set(source.sourceEntityId, { columns: now });
      }
      expect(Object.keys(moved)).toHaveLength(3);
      await pkg.materialization().bindCompiled({
         database: entries as never,
         databaseAsGiven: true,
         observed,
      });

      const verdicts = pkg
         .materialization()
         .serveVerdicts()
         .filter((v) => v.reason === "incompatible");
      expect(verdicts.length).toBeGreaterThanOrEqual(3);
      for (const v of verdicts) {
         expect(v.incompatibility?.code).toBe("column_retyped");
         expect(v.table?.physicalTableName).toMatch(/^t_/);
      }
      const warnings = (pkg.getPackageMetadata().warnings ?? []).filter(
         (w) => w.code === "materialization-table-incompatible",
      );
      expect(new Set(warnings.map((w) => w.subject)).size).toBe(
         warnings.length,
      );
      expect(warnings.length).toBeGreaterThanOrEqual(3);
   });
});

describe("a database table read again after a transient failure", () => {
   it("stays unread, never incompatible, until the retry reads it and binds it", async () => {
      const envPath = path.join(rootDir, "env");
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "model.malloy": DATABASE_MODEL },
         { manifest: { name: "pkg", description: "fixture" } },
      );
      const env = await Environment.create("testEnv", envPath, [] as never);
      await env.addPackage("pkg");
      const pkg = await env.getPackage(parsePackageName("pkg"), false);

      // One table drifted, one unread by a transient failure, one as built.
      const entries: Record<string, Record<string, unknown>> = {};
      const asBuilt = new Map<string, { name: string; type: string }[]>();
      const observed = new Map<string, ObservedColumns>();
      const idOf: Record<string, string> = {};
      for (const source of Object.values(pkg.getBuildPlan()?.sources ?? {})) {
         const id = source.sourceEntityId;
         if (entries[id]) continue;
         idOf[source.name] = id;
         const schema = (source.columns ?? []).map((c) => ({
            name: c.name as string,
            type: STORED[c.type as string] ?? "VARCHAR",
         }));
         entries[id] = {
            sourceEntityId: id,
            sourceName: source.name,
            tableName: `t_${id.slice(0, 12)}`,
            contract: contractFor(schema),
            connectionName: "duckdb",
            schema,
         };
         asBuilt.set(id, schema);
         if (source.name === "orders") {
            observed.set(id, {
               columns: schema.map((c, i) =>
                  i === 0 ? { ...c, type: "VARCHAR" } : c,
               ),
            });
         } else if (source.name === "daily") {
            observed.set(id, { unread: "timed_out" });
         } else {
            observed.set(id, { columns: schema });
         }
      }
      const mz = pkg.materialization();
      // The retry's read succeeds, and finds the table as built.
      (
         mz as unknown as {
            binding: Pick<typeof mz, "readDatabaseColumns">;
         }
      ).binding.readDatabaseColumns = async (retried) =>
         new Map(
            Object.keys(retried).map((id) => [
               id,
               { columns: asBuilt.get(id) ?? [] },
            ]),
         );
      await mz.bindCompiled({
         database: entries as never,
         databaseAsGiven: true,
         observed,
      });
      const reasonOf = (name: string) =>
         mz.serveVerdicts().find((v) => v.sourceName === name)?.reason;
      expect(mz.hasUnreadDatabaseTables()).toBe(true);
      // A transient read failure is the worker's, never the table's.
      expect(reasonOf("daily")).not.toBe("incompatible");
      expect(reasonOf("orders")).toBe("incompatible");
      const deadline = Date.now() + 10_000;
      while (mz.hasUnreadDatabaseTables() && Date.now() < deadline) {
         await new Promise((r) => setTimeout(r, 100));
      }
      expect(mz.hasUnreadDatabaseTables()).toBe(false);
      expect(reasonOf("daily")).not.toBe("incompatible");
      expect(idOf.daily).toBeDefined();
   });
});
