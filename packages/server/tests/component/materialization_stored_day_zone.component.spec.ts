// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored day read by another source, end to end through a real Environment
 * and MaterializationService on DuckDB (issue #3103): a `#(materialize)` query
 * cuts `ts` to a day in a zone, and a source that reads the day sets none.
 * The answer is the same before a build and after it, and a reader that is
 * itself `#(materialize)`, in the same file or another, stores live's days,
 * built with its parent or again over the parent's bound table.
 *
 * The per-query rules are in r4/served_copy_reader_stage_zone.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../src/test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { heldModel } from "../../src/test_helpers/spec_environment";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";

const filesFor = (zone: string, annotation = "") => ({
   "a.malloy": `##! experimental.persistence
source: raw is duckdb.sql("""
  SELECT * FROM (VALUES
    (1, TIMESTAMP '2025-12-31 23:30:00'),
    (2, TIMESTAMP '2025-12-31 12:00:00')
  ) AS t(id, ts)
""")

#(materialize) name="visits_t"${annotation}
source: visits is raw -> {
  timezone: '${zone}'
  group_by: id, visit_day is ts.day, visit_month is ts.month
} extend { primary_key: id }

source: by_day is visits -> { group_by: visit_day, visit_month }

#(materialize) name="day_table_t"${annotation}
source: day_table is visits -> {
  group_by: visit_day, visit_month
  aggregate: n is count()
}
#(materialize) name="day_only_t"${annotation}
source: day_only is visits -> { group_by: visit_day, visit_month }

#(materialize) name="via_reader_t"${annotation}
source: via_reader is by_day -> { group_by: visit_day, visit_month }

source: raw_joined is raw extend { join_one: visits on id = visits.id }

#(materialize) name="joined_t"${annotation}
source: joined is raw_joined -> {
  group_by: id, visit_day is visits.visit_day, visit_month is visits.visit_month
}

#(materialize) name="joined_next_t"${annotation}
source: joined_next is joined -> { group_by: visit_day, visit_month }

source: joined_by_day is joined -> { group_by: visit_day, visit_month }

#(materialize) name="via_joined_reader_t"${annotation}
source: via_joined_reader is joined_by_day -> { group_by: visit_day, visit_month }

#(materialize) name="inlined_t" inline=["visits"]${annotation}
source: inlined is raw extend { join_one: visits on id = visits.id }

#(materialize) name="inlined_next_t"${annotation}
source: inlined_next is inlined -> {
  group_by: visit_day is visits.visit_day, visit_month is visits.visit_month
}

#(materialize) name="paired_t" inline=["visits"]${annotation}
source: paired is raw extend {
  primary_key: id
  join_many: visits on id = visits.id
}

#(materialize) name="paired_next_t"${annotation}
source: paired_next is paired -> {
  group_by: visit_day is visits.visit_day, visit_month is visits.visit_month
}
`,
   "b.malloy": `##! experimental.persistence
import "a.malloy"

#(materialize) name="day_table_b_t"${annotation}
source: day_table_b is visits -> {
  group_by: visit_day, visit_month
  aggregate: n is count()
}
`,
});

/** Each materialized source that reads the stored day into its own table. */
const READERS = [
   "day_table",
   "day_only",
   "day_table_b",
   "via_reader",
   "joined",
   "via_joined_reader",
   "joined_next",
   "inlined_next",
   "paired_next",
];

const DAY = "run: by_day -> { select: * }";
const DIRECT = "run: visits -> { group_by: visit_day }";
const MATCHED =
   "run: visits -> { timezone: 'Europe/Paris'; group_by: visit_day }";

describe("a stored day read by another source", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restore: () => void;

   beforeEach(async () => {
      restore = installSettings({ env: {} }).restore;
      await __setPackageLoadPoolForTests(null);
      ({ root, envPath, db, repo } = await openTempStorage("stored-day-", {
         id: ENV_ID,
         name: ENV,
      }));
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restore();
      await __setPackageLoadPoolForTests(null);
   });

   async function setUp(files: Record<string, string>): Promise<void> {
      writePackageFiles(path.join(envPath, PKG), files, {
         manifest: { name: PKG, description: "fixture" },
      });
      env = await Environment.create(ENV, envPath, []);
      await env.addPackage(PKG);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   }

   async function build(
      options: Record<string, unknown> = {},
   ): Promise<Materialization> {
      const { id } = await service.createMaterialization(ENV, PKG, options);
      const running = (
         service as unknown as { runningAbortControllers: Map<string, unknown> }
      ).runningAbortControllers;
      const deadline = Date.now() + 60_000;
      for (;;) {
         const m = await repo.getMaterializationById(id);
         if (
            m &&
            !running.has(id) &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
         ) {
            expect([m.status, m.error]).toEqual(["MANIFEST_FILE_READY", null]);
            return m;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   const thePackage = () => env.getPackage(parsePackageName(PKG), false);

   async function answer(query: string) {
      const result = await (await heldModel(
         await thePackage(),
         "a.malloy",
      ))!.runQuery(
         unrecordedAudit(),
         { query } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      return {
         rows: result.compactResult as Record<string, unknown>[],
         servedBy: result.path?.servedBy?.kind ?? "live",
         skips: (result.path?.considered ?? []).map((c) => c.reason),
      };
   }

   /** The instants `source`'s table in run `m` stores, as text. */
   async function stored(m: Materialization, source: string) {
      const entry = Object.values(
         (
            m.manifest as {
               entries: Record<
                  string,
                  { sourceName: string; physicalTableName: string }
               >;
            }
         ).entries,
      ).find((e) => e.sourceName === source);
      if (!entry) throw new Error(`no entry for ${source}`);
      const connection = await (
         await thePackage()
      ).getMalloyConnection("duckdb");
      const { rows } = await (
         connection as unknown as {
            runSQL(sql: string): Promise<{ rows: Record<string, unknown>[] }>;
         }
      ).runSQL(
         `SELECT DISTINCT visit_day::VARCHAR AS d, visit_month::VARCHAR AS m FROM ${entry.physicalTableName} ORDER BY 1`,
      );
      return rows.map((r) => [r.d, r.m]);
   }

   for (const [zone, days] of [
      [
         "Europe/Paris",
         [
            ["2025-12-30 23:00:00", "2025-11-30 23:00:00"],
            ["2025-12-31 23:00:00", "2025-12-31 23:00:00"],
         ],
      ],
      ["America/Los_Angeles", [["2025-12-31 08:00:00", "2025-12-01 08:00:00"]]],
   ] as const) {
      it(`in ${zone}: a build changes no answer, and a materialized reader stores live's days`, async () => {
         await setUp(filesFor(zone));
         const live = await answer(DAY);
         expect(live.servedBy).toBe("live");
         const first = await build();
         // Again over the parent's bound table: all, then the readers alone.
         const all = await build({ forceRefresh: true });
         const alone = await build({
            forceRefresh: true,
            sourceNames: READERS,
         });
         const held: unknown[] = [];
         for (const [run, m] of Object.entries({ first, all, alone })) {
            for (const source of READERS) {
               held.push([run, source, await stored(m, source)]);
            }
         }
         expect(held).toEqual(
            ["first", "all", "alone"].flatMap((run) =>
               READERS.map((source) => [run, source, days]),
            ),
         );
         expect((await answer(DAY)).rows).toEqual(live.rows);
      });
   }

   it("follows the same rule as a direct read for a table whose fallback is refuse", async () => {
      await setUp(
         filesFor(
            "Europe/Paris",
            ' freshness.window="24h" freshness.fallback="refuse"',
         ),
      );
      await build();
      const outcome = (query: string) =>
         answer(query).then(
            (a) => [a.servedBy, a.skips],
            (e) => [String(e)],
         );
      // Refuse is for a table that is stale or fails, not for a query the
      // table cannot answer: that one answers live, and says why.
      expect(await outcome(DIRECT)).toEqual(["live", ["TIME_ZONE"]]);
      expect(await outcome(DAY)).toEqual(["live", ["TIME_ZONE"]]);
      expect((await outcome(MATCHED))[0]).toBe("materialized");
   });
});
