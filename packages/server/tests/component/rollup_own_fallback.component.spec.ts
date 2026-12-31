// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A database `#(rollup)`'s own `freshness.fallback` governs a store failure
 * under it, as a refusing base's does: under `refuse` the query is refused,
 * never retried on the warehouse; under `live` it answers live, and the
 * rollup's table is failed closed at once, so the next query does not read
 * the table that failed (docs/materialization.md).
 *
 * End to end, through a real package, a real run and DuckDB.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { Package } from "../../src/service/package/package";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { heldModel } from "../../src/test_helpers/spec_environment";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";

const rolled = (name: string, fallback: "refuse" | "live") => `
source: ${name} is warehouse.sql("""
  SELECT * FROM (VALUES ('a', 1), ('a', 2), ('b', 3)) AS t(cat, n)
""") extend {
  #(rollup) grain=["cat"] freshness.fallback="${fallback}"
  measure: total_${name} is n.sum()
}
`;

const MODEL = `##! experimental { persistence }
${rolled("r_refuse", "refuse")}
${rolled("r_live", "live")}
`;

const query = (name: string) =>
   `run: ${name} -> { group_by: cat; aggregate: total_${name}; order_by: cat }`;

let restore: () => void;
let root: string;
let env: Environment;
let pkg: Package;
let db: DuckDBConnection;
let repo: ResourceRepository;
let service: MaterializationService;
let tables: string[] = [];

/** One auto-run, to its settled record. */
async function build(): Promise<Materialization> {
   const created = await service.createMaterialization(ENV, PKG, {});
   const running = (
      service as unknown as { runningAbortControllers: Map<string, unknown> }
   ).runningAbortControllers;
   const deadline = Date.now() + 120_000;
   for (;;) {
      const m = await repo.getMaterializationById(created.id);
      if (
         m &&
         ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
      ) {
         while (running.has(created.id)) {
            await new Promise((resolve) => setTimeout(resolve, 10));
         }
         return (await repo.getMaterializationById(created.id)) ?? m;
      }
      if (Date.now() > deadline) throw new Error("run never settled");
      await new Promise((resolve) => setTimeout(resolve, 20));
   }
}

/** What served `text`: the path report's kind, and the access record's tier. */
async function ask(
   text: string,
): Promise<{ rows: unknown; kind?: string; servedFrom?: string }> {
   const result = await (await heldModel(pkg, "m.malloy"))!.runQuery(
      unrecordedAudit(),
      { query: text } as never,
      QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
   );
   const report = result.path as
      | { servedBy?: { kind?: string }; servedFrom?: string }
      | undefined;
   return {
      rows: JSON.parse(JSON.stringify(result.compactResult)),
      kind: report?.servedBy?.kind,
      servedFrom:
         report?.servedFrom ??
         (result as { servedFrom?: string }).servedFrom ??
         undefined,
   };
}

beforeAll(async () => {
   restore = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
   await freshLoadPool();
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "rollup-own-fallback-")),
   );
   const envPath = path.join(root, "env");
   fs.mkdirSync(envPath);
   writePackageFiles(
      path.join(envPath, PKG),
      { "m.malloy": MODEL },
      { manifest: { name: PKG, description: "fixture" } },
   );
   db = new DuckDBConnection(":memory:");
   await db.initialize();
   await initializeSchema(db);
   await db.run(
      "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
      [ENV_ID, ENV, envPath],
   );
   repo = createDuckDBRepository(db);
   env = await Environment.create(
      ENV,
      envPath,
      [
         {
            name: "warehouse",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         } as never,
      ],
      [],
   );
   await env.addPackage(PKG);
   pkg = await env.getPackage(parsePackageName(PKG), false);
   service = serviceOverEnvironment(
      () => repo,
      () => env,
   );
   const run = await build();
   expect(run.status).toBe("MANIFEST_FILE_READY");
   tables = Object.values(
      (
         run.manifest as {
            entries: Record<string, { physicalTableName: string }>;
         }
      ).entries,
   ).map((e) => e.physicalTableName);
}, 300_000);

afterAll(async () => {
   await env?.closeAllConnections().catch(() => undefined);
   await db?.close();
   if (root) fs.rmSync(root, { recursive: true, force: true });
   restore?.();
   await freshLoadPool();
});

describe("a database rollup whose own store fails", () => {
   it("served each rollup from its table after the build", async () => {
      expect(tables.length).toBe(2);
      for (const name of ["r_refuse", "r_live"]) {
         expect((await ask(query(name))).kind).toBe("rollup");
      }
   });

   it("under its own refuse, is refused, never answered live on the warehouse", async () => {
      const warehouse = await env.getMalloyConnection("warehouse");
      const table = tables.find((t) => t.includes("r_refuse"))!;
      expect(table).toBeDefined();
      await warehouse.runSQL(`DROP TABLE ${table}`);
      const refused = await ask(query("r_refuse")).then(
         (answer) => answer,
         (error: unknown) => error,
      );
      // Before, it answered 200 from the warehouse (`live_fallback`).
      expect(refused).toBeInstanceOf(Error);
   });

   it("under its own live, answers live, and fails the table closed for the next query", async () => {
      const warehouse = await env.getMalloyConnection("warehouse");
      const table = tables.find((t) => t.includes("r_live"))!;
      await warehouse.runSQL(`DROP TABLE ${table}`);
      const first = await ask(query("r_live"));
      const second = await ask(query("r_live"));
      expect(first.rows).toEqual([
         { cat: "a", total_r_live: 3 },
         { cat: "b", total_r_live: 3 },
      ]);
      // The first read failed and fell back; the table was failed closed at
      // once, so the second answers live without reading the dropped table.
      expect(first.servedFrom).toBe("live_fallback");
      expect(second.kind).toBe("live");
      expect(second.servedFrom).not.toBe("live_fallback");
      expect(second.rows).toEqual(first.rows);
   });
});
