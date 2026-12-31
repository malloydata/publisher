// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored entry point joined to a query-shaped source that is not stored,
 * through the real package bind (DuckDB): the joined source's own stages run
 * when the answer is read, so what they compare is judged as any other
 * stage's is. A stage term that orders a string under a collation the
 * check cannot vouch for (`where: region > 'M'` over a `NOCASE` column)
 * sends the answer live; the same join over a stage that compares no string
 * still answers from the stored table. Both answers equal live.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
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

/** Tables, since an author's SQL over a database with a `COLLATE` counts as comparing text. */
const SETUP = `CREATE TABLE IF NOT EXISTS a_rows AS
  SELECT id, CAST(name AS VARCHAR) COLLATE NOCASE AS name FROM (VALUES
    (1, 'b'), (2, 'B'), (3, 'a')
  ) AS t(id, name);
CREATE TABLE IF NOT EXISTS picks AS
  SELECT id, region, amt FROM (VALUES
    (1, 'North', 5), (2, 'south', 7), (3, 'East', 1)
  ) AS t(id, region, amt)`;

const MODEL = `##! experimental { persistence }
#(materialize) name="jqs_a"
source: a_tab is warehouse.table('a_rows') extend { primary_key: id }

source: picks is warehouse.table('picks')

source: q_grouped is picks -> { group_by: id, region }
source: q_plain is picks -> { group_by: id; aggregate: total is amt.sum() }

source: j_grouped is a_tab extend { join_one: q is q_grouped on id = q.id }
source: j_plain is a_tab extend { join_one: q is q_plain on id = q.id }
`;

const QUERIES: Record<string, string> = {
   grouped: "run: j_grouped -> { select: id, qid is q.id; order_by: id }",
   plain: "run: j_plain -> { select: id, qid is q.id; order_by: id }",
};

interface Fixture {
   pkg: Package;
   repo: ResourceRepository;
   service: MaterializationService;
   cleanup: () => Promise<void>;
}

async function fixture(): Promise<Fixture> {
   const root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "joined-query-stages-")),
   );
   const envPath = path.join(root, "env");
   fs.mkdirSync(envPath);
   writePackageFiles(
      path.join(envPath, PKG),
      { "m.malloy": MODEL },
      { manifest: { name: PKG, description: "fixture" } },
   );
   const db = new DuckDBConnection(":memory:");
   await db.initialize();
   await initializeSchema(db);
   await db.run(
      "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
      [ENV_ID, ENV, envPath],
   );
   const repo = createDuckDBRepository(db);
   const warehouse = {
      name: "warehouse",
      type: "duckdb",
      duckdbConnection: { setupSQL: SETUP },
   };
   const env = await Environment.create(ENV, envPath, [warehouse as never], []);
   await env.addPackage(PKG);
   const pkg = await env.getPackage(parsePackageName(PKG), false);
   const service = serviceOverEnvironment(
      () => repo,
      () => env,
   );
   return {
      pkg,
      repo,
      service,
      cleanup: async () => {
         await env.closeAllConnections().catch(() => undefined);
         await db.close();
         fs.rmSync(root, { recursive: true, force: true });
      },
   };
}

async function build(f: Fixture): Promise<Materialization> {
   const created = await f.service.createMaterialization(ENV, PKG, {});
   const running = (
      f.service as unknown as { runningAbortControllers: Map<string, unknown> }
   ).runningAbortControllers;
   const deadline = Date.now() + 60_000;
   for (;;) {
      const m = await f.repo.getMaterializationById(created.id);
      if (
         m &&
         ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
      ) {
         while (running.has(created.id)) {
            await new Promise((resolve) => setTimeout(resolve, 10));
         }
         return (await f.repo.getMaterializationById(created.id)) ?? m;
      }
      if (Date.now() > deadline) throw new Error("run never settled");
      await new Promise((resolve) => setTimeout(resolve, 20));
   }
}

async function ask(
   f: Fixture,
   query: string,
): Promise<{ rows: string; kind?: string }> {
   const result = await (await heldModel(f.pkg, "m.malloy"))!.runQuery(
      unrecordedAudit(),
      { query } as never,
      QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
   );
   return {
      rows: JSON.stringify(result.compactResult),
      kind: result.path?.servedBy?.kind,
   };
}

describe("a stored entry point joined to a query-shaped source that is not stored (DuckDB)", () => {
   let restore: () => void;
   let f: Fixture;
   const live: Record<string, string> = {};
   const served: Record<string, { rows: string; kind?: string }> = {};
   beforeAll(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await freshLoadPool();
      f = await fixture();
      for (const [name, q] of Object.entries(QUERIES)) {
         live[name] = (await ask(f, q)).rows;
      }
      const run = await build(f);
      expect(run.status).toBe("MANIFEST_FILE_READY");
      for (const [name, q] of Object.entries(QUERIES)) {
         served[name] = await ask(f, q);
      }
   }, 300_000);
   afterAll(async () => {
      await f?.cleanup();
      restore();
      await freshLoadPool();
   });

   it("answers live when the joined source's stage groups by a string", () => {
      expect(served.grouped.rows).toBe(live.grouped);
      expect(served.grouped.kind).toBe("live");
   });

   it("still answers from the stored table when that stage compares no string", () => {
      expect(served.plain.rows).toBe(live.plain);
      expect(served.plain.kind).toBe("materialized");
   });
});
