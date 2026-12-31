// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `rename:` in a stored query's trailing `extend`: the build stores the
 * source after its renames, its dimensions included, and the served copy
 * reads each field from its stored column (P2-45).
 *
 * End to end through a real Environment and MaterializationService, each
 * table built in its source's own DuckDB warehouse: two `#(materialize)`
 * sources and a rollup over a renamed base each build, serve from the
 * table, and equal live, a renamed date and a renamed sum past 2^53
 * included.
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
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { heldModel } from "../../src/test_helpers/spec_environment";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";

/** A BIGINT past 2^53; with 1 added, a sum no DOUBLE holds. */
const BIG = 4530000000000225186n;
const SUM = `${BIG + 1n}`;
const GROUPS = 600;

const MODEL = `##! experimental.persistence
source: raw is warehouse.sql("""
  SELECT 'k' || lpad((i % ${GROUPS})::VARCHAR, 5, '0') AS sub,
         (CASE WHEN i < ${GROUPS} THEN ${BIG} ELSE 1 END)::BIGINT AS v,
         TIMESTAMP '2026-01-01 00:00:00' AS ts
  FROM range(${2 * GROUPS}) AS t(i)
""")

// The P2-45 shape: a trailing extend renames a grouped column, a date the
// build casts (a day truncation the warehouse returns as a timestamp), and
// a 128-bit sum.
#(materialize)
source: daily is raw -> {
  group_by: sub, d is ts::date + 1 month
  aggregate: n is count(), total is v.sum()
} extend {
  rename: kind is sub
  rename: on_day is d
  rename: amount is total
  dimension: kind2 is concat(kind, '!')
}

#(materialize)
source: m_daily is raw -> {
  group_by: sub
  aggregate: total is v.sum()
} extend {
  rename: kind is sub
  rename: amount is total
}

source: r_daily is raw -> {
  group_by: sub
  aggregate: total is v.sum()
} extend {
  rename: kind is sub
  #(rollup) grain=["kind"]
  measure: amount is total.sum()
}
`;

/** Each query, and the column every row of it holds as SUM. */
const CASES: { name: string; malloy: string; column: string }[] = [
   {
      name: "P2-45 #(materialize): renamed columns, a renamed date and a renamed 128-bit sum",
      malloy:
         "run: daily -> { select: kind, kind2, on_day, n, amount; order_by: kind }",
      column: "amount",
   },
   {
      name: "P2-45 #(materialize): renamed columns only",
      malloy: "run: m_daily -> { select: kind, amount; order_by: kind }",
      column: "amount",
   },
   {
      name: "P2-45 #(rollup): a rollup over a renamed base",
      malloy:
         "run: r_daily -> { group_by: kind; aggregate: amount; order_by: kind }",
      column: "amount",
   },
];

type Answer = {
   rows: Record<string, unknown>[];
   servedFrom: string | null;
   path: unknown;
   servedBy: { kind: string; tableId?: string; tier?: string; via?: string };
};

describe("P2-45: a rename: in a trailing extend builds and serves from the table", () => {
   let root: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let pkg: Package;
   let service: MaterializationService;
   let restore: () => void;
   beforeAll(async () => {
      restore = installSettings({
         env: {
            // The `warehouse` DuckDB connection needs a setupSQL or an
            // attached database to be valid; a no-op setupSQL is enough.
            PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
         },
      }).restore;
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "rename-extend-")),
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

      env = await Environment.create(ENV, envPath, [
         {
            name: "warehouse",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         } as never,
      ]);
      await env.addPackage(PKG);
      pkg = await env.getPackage(parsePackageName(PKG), false);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await db?.close();
      fs.rmSync(root, { recursive: true, force: true });
      restore?.();
   });

   /** Start a run and wait until it is terminal and its worker is gone. */
   async function build(forceRefresh = false): Promise<Materialization> {
      const created = await service.createMaterialization(ENV, PKG, {
         forceRefresh,
      });
      const deadline = Date.now() + 120_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
         ) {
            const running = (
               service as unknown as {
                  runningAbortControllers: Map<string, unknown>;
               }
            ).runningAbortControllers;
            while (running.has(created.id)) {
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            return (await repo.getMaterializationById(created.id))!;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   async function ask(malloy: string): Promise<Answer> {
      const model = (await heldModel(pkg, "m.malloy"))!;
      const result = await model.runQuery(
         unrecordedAudit(),
         { query: malloy } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      return {
         // By key: a view's own order leaves ties in any order.
         rows: (result.compactResult as Record<string, unknown>[])
            .slice()
            .sort((x, y) => String(x.kind).localeCompare(String(y.kind))),
         servedFrom: result.servedFrom ?? null,
         path: result.path,
         servedBy: (result.path?.servedBy ?? { kind: "live" }) as never,
      };
   }

   const live: Record<string, Answer["rows"]> = {};

   it("answers every case live before anything is built", async () => {
      for (const c of CASES) {
         const answer = await ask(c.malloy);
         expect(answer.servedBy.kind).toBe("live");
         expect(answer.rows).toHaveLength(GROUPS);
         for (const row of answer.rows) {
            expect(String(row[c.column])).toBe(SUM);
         }
         live[c.name] = answer.rows;
      }
   });

   it("builds every table, the columns under the names the source gives them", async () => {
      const run = await build();
      expect([run.status, run.error]).toEqual(["MANIFEST_FILE_READY", null]);
      const entries = Object.values(
         (
            run.manifest as {
               entries: Record<
                  string,
                  {
                     sourceName: string;
                     schema?: { name: string; type: string }[];
                  }
               >;
            }
         ).entries,
      );
      const daily = entries.find((e) => e.sourceName === "daily")!;
      // Under the source's names after its renames, its dimension included,
      // as the warehouse types them.
      expect(
         [...(daily.schema ?? [])].sort((a, b) => a.name.localeCompare(b.name)),
      ).toEqual([
         { name: "amount", type: "BIGINT" },
         { name: "kind", type: "VARCHAR" },
         { name: "kind2", type: "VARCHAR" },
         { name: "n", type: "BIGINT" },
         { name: "on_day", type: "TIMESTAMP" },
      ]);
   });

   for (const c of CASES) {
      it(c.name, async () => {
         const answer = await ask(c.malloy);
         expect(answer.rows).toEqual(live[c.name]);
         for (const row of answer.rows) {
            expect(String(row[c.column])).toBe(SUM);
         }
         expect(answer.servedFrom).toBe("database");
         expect(answer.servedBy.kind).not.toBe("live");
      });
   }
});
