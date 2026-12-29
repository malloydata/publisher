// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The per-user visibility idiom on the database tier, on DuckDB (the
 * component form of hammer partitioned-mz/07): `opps` is scoped to the
 * caller's org and joins `grants`, a source scoped to the caller's org AND
 * user. Both are `#(materialize)` sources stored in the warehouse, each one table
 * holding every caller's rows: neither build applies an extend-block `where:`,
 * and `opps`'s join is not in its build.
 *
 * The join is served, not refused: the served copy keeps the join as written,
 * and the joined `grants` is re-rooted on its own table with its `where:`
 * kept, bound to the caller's givens. So every caller's rows, joined grant
 * included, equal what live answers for that caller, and two users of one org
 * get different answers from the same two tables.
 *
 * So is every other read-time position of a given that admitGivenPositions
 * classifies `reads_given` (persist_dynamic_terms.ts), with `#(materialize)` and
 * with `#(materialize)`: a given in the join's `on:`, a target refined inline,
 * a target that is not materialized, a dimension that reads a given. None is
 * in a stored table; each is kept as written and evaluated per caller.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { heldModel } from "../../src/test_helpers/spec_environment";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";

/** The visibility rule, once persisted and once live, the same text. */
const visibility = (grants: string) => `
  where: org_id = $ORG_ID
  join_one: g is ${grants} on opp_id = g.opp_id
  dimension: visible is restricted = 0 or g.opp_id is not null
  measure:
    visible_amount is amount.sum() { where: visible }
    hidden is count() { where: not visible }
`;

const MODEL = `##! experimental { persistence givens }

given:
  ORG_ID  :: number is 1
  USER_ID :: number is 7

source: raw_opps is duckdb.table('pvj_opps')
source: raw_grants is duckdb.table('pvj_grants')

#(materialize) name="pvj_grants_t"
source: grants is raw_grants -> { select: * } extend {
  where: org_id = $ORG_ID and user_id = $USER_ID
}

#(materialize) name="pvj_opps_t"
source: opps is raw_opps -> { select: * } extend {${visibility("grants")}}

source: live_grants is raw_grants extend {
  where: org_id = $ORG_ID and user_id = $USER_ID
}
source: live_opps is raw_opps extend {${visibility("live_grants")}}

// The other shapes classified as reading a given at read, each materialized:
// a given in the join's \`on:\`, a target refined inline, a target that is
// not materialized, a dimension that reads a given; then the same on
// \`#(materialize)\`.
source: org_grants is raw_grants extend { where: org_id = $ORG_ID }
#(materialize) name="pvj_opps_on"
source: opps_on is raw_opps -> { select: * } extend {${visibility(
   "org_grants",
).replace(
   "on opp_id = g.opp_id",
   "on opp_id = g.opp_id and g.user_id = $USER_ID",
)}}
#(materialize) name="pvj_opps_inline"
source: opps_inline is raw_opps -> { select: * } extend {${visibility(
   "(raw_grants extend { where: org_id = $ORG_ID and user_id = $USER_ID })",
)}}
#(materialize) name="pvj_opps_live"
source: opps_live is raw_opps -> { select: * } extend {${visibility("live_grants")}}

#(materialize) name="pvj_opps_dim"
source: opps_dim is raw_opps -> { select: * } extend {${visibility(
   "grants",
).replace("g.opp_id is not null", "(g.opp_id is not null and $USER_ID > 0)")}}
#(materialize) name="pvj_grants_m"
source: grants_m is raw_grants extend {
  where: org_id = $ORG_ID and user_id = $USER_ID
}
#(materialize) name="pvj_opps_m"
source: opps_m is raw_opps extend {${visibility("grants_m")}}
#(materialize) name="pvj_opps_m_on"
source: opps_m_on is raw_opps extend {${visibility("org_grants").replace(
   "on opp_id = g.opp_id",
   "on opp_id = g.opp_id and g.user_id = $USER_ID",
)}}
#(materialize) name="pvj_opps_m_live"
source: opps_m_live is raw_opps extend {${visibility("live_grants")}}
`;

type Row = Record<string, unknown>;

/** Every caller the data distinguishes, and one asking outside their org. */
const CALLERS: { org: number; user: number; amount: number }[] = [
   { org: 1, user: 7, amount: 300 },
   { org: 1, user: 8, amount: 700 },
   { org: 2, user: 9, amount: 800 },
   { org: 2, user: 7, amount: 0 },
   { org: 1, user: 99, amount: 100 },
];

describe("a materialized source joining a given-scoped source, on DuckDB", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restore: () => void;

   async function sql(text: string): Promise<Row[]> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const connection = await pkg.getMalloyConnection("duckdb");
      return (await connection.runSQL(text)).rows as Row[];
   }

   async function build(): Promise<Materialization> {
      const created = await service.createMaterialization(
         ENV,
         PKG,
         {} as never,
      );
      const deadline = Date.now() + 60_000;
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
            const settled = (await repo.getMaterializationById(created.id))!;
            expect([settled.status, settled.error]).toEqual([
               "MANIFEST_FILE_READY",
               null,
            ]);
            return settled;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   async function ask(
      query: string,
      caller: { org: number; user: number },
   ): Promise<{ rows: Row[]; servedFrom?: string }> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const result = await (await heldModel(pkg, "m.malloy"))!.runQuery(
         unrecordedAudit(),
         {
            query,
            givens: { ORG_ID: caller.org, USER_ID: caller.user },
         } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      return {
         rows: result.compactResult as unknown as Row[],
         servedFrom: result.servedFrom ?? undefined,
      };
   }

   beforeEach(async () => {
      restore = installSettings({ env: {} }).restore;
      await __setPackageLoadPoolForTests(null);
      ({ root, envPath, db, repo } = await openTempStorage("join-given-", {
         id: ENV_ID,
         name: ENV,
      }));
      // The package's own DuckDB holds the source tables, so the package
      // loads first with a model that reads none, then with the real one.
      writePackageFiles(
         path.join(envPath, PKG),
         { "m.malloy": `source: none is duckdb.sql("SELECT 1 AS a")\n` },
         { manifest: { name: PKG, description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, []);
      await env.addPackage(PKG);
      // Opp 1 is unrestricted; opps 2 and 3 are restricted in org 1; opp 4
      // is org 2's. User 7 may see opp 2, user 8 opps 2 and 3, user 9 opp 4.
      await sql(`CREATE TABLE pvj_opps AS SELECT * FROM (VALUES
        (1, 1, 0, 100.0::DOUBLE), (2, 1, 1, 200.0), (3, 1, 1, 400.0), (4, 2, 1, 800.0)
      ) AS t(opp_id, org_id, restricted, amount)`);
      await sql(`CREATE TABLE pvj_grants AS SELECT * FROM (VALUES
        (1, 7, 2), (1, 8, 2), (1, 8, 3), (2, 9, 4)
      ) AS t(org_id, user_id, opp_id)`);
      fs.writeFileSync(path.join(envPath, PKG, "m.malloy"), MODEL);
      await env.getPackage(parsePackageName(PKG), true);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restore();
      await __setPackageLoadPoolForTests(null);
   });

   for (const source of [
      "opps_on",
      "opps_inline",
      "opps_live",
      "opps_dim",
      "opps_m",
      "opps_m_on",
      "opps_m_live",
   ]) {
      it(`serves ${source} per caller, equal to live`, async () => {
         await build();
         for (const caller of CALLERS) {
            const rows = (from: string) =>
               `run: ${from} -> { group_by: opp_id, visible, granted is g.opp_id; ` +
               `aggregate: amt is amount.sum(); order_by: opp_id }`;
            const served = await ask(rows(source), caller);
            const live = await ask(rows("live_opps"), caller);
            expect({ caller, servedFrom: served.servedFrom }).toEqual({
               caller,
               servedFrom: "database",
            });
            expect({ caller, rows: served.rows }).toEqual({
               caller,
               rows: live.rows,
            });
         }
      });
   }

   it("stores each source once, holding every caller's rows", async () => {
      const run = await build();
      const entries = Object.values(
         (
            run.manifest as {
               entries: Record<
                  string,
                  { sourceName: string; physicalTableName: string }
               >;
            }
         ).entries,
      );
      const table = (source: string) =>
         entries.find((e) => e.sourceName === source)!.physicalTableName;
      const [counts] = await sql(
         `SELECT (SELECT count(*) FROM ${table("opps")})::INT AS opps, ` +
            `(SELECT count(*) FROM ${table("grants")})::INT AS grants`,
      );
      expect(counts).toEqual({ opps: 4, grants: 4 });
   });

   it("serves every caller from the stored tables, each row equal to live's for that caller", async () => {
      await build();
      for (const caller of CALLERS) {
         const rows = (source: string) =>
            `run: ${source} -> { group_by: opp_id, visible, granted is g.opp_id; ` +
            `aggregate: amt is amount.sum(); order_by: opp_id }`;
         const served = await ask(rows("opps"), caller);
         const live = await ask(rows("live_opps"), caller);
         expect({ caller, servedFrom: served.servedFrom }).toEqual({
            caller,
            servedFrom: "database",
         });
         expect({ caller, rows: served.rows }).toEqual({
            caller,
            rows: live.rows,
         });

         const totals = (source: string) =>
            `run: ${source} -> { aggregate: visible_amount, hidden }`;
         const servedTotal = await ask(totals("opps"), caller);
         const liveTotal = await ask(totals("live_opps"), caller);
         expect(servedTotal.servedFrom).toBe("database");
         expect({ caller, rows: servedTotal.rows }).toEqual({
            caller,
            rows: liveTotal.rows,
         });
         expect({ caller, amount: servedTotal.rows[0].visible_amount }).toEqual(
            { caller, amount: caller.amount },
         );
      }
   });
});
