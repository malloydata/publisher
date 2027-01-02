// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckDB source whose text starts to ignore case after its tables were
 * built: every answer that depends on how text compares, in the query or in
 * what a build stored, is the source's. One that compares no text still reads
 * its table, unless it reads SQL that no one here reads: an author's, a
 * view's or a generated column's. All of it through a real build and the bind after it.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { parsePackageName } from "../../src/service/core/identity";
import { Environment } from "../../src/service/environment/environment";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import {
   runToSettled,
   serviceOverEnvironment,
} from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { bindTables, heldModel } from "../../src/test_helpers/spec_environment";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { openTempStorage } from "../../src/test_helpers/temp_storage";

const SETUP = [
   `CREATE TABLE IF NOT EXISTS t AS SELECT * FROM (VALUES (1, 'a', 1), (2, 'A', 2), (3, 'b', 4)) x(id, region, amount)`,
   `CREATE TABLE IF NOT EXISTS computing (region VARCHAR, is_a INT GENERATED ALWAYS AS (CASE WHEN region = 'a' THEN 1 ELSE 0 END))`,
   `INSERT INTO computing SELECT 'a' WHERE NOT EXISTS (FROM computing)`,
   `CREATE TABLE IF NOT EXISTS nested AS SELECT id, {'k': region} AS s, [region] AS l, amount FROM t`,
   `CREATE TABLE IF NOT EXISTS one AS SELECT 1 AS id`,
   `CREATE VIEW IF NOT EXISTS per_region AS SELECT sum(amount) AS amount FROM t GROUP BY region`,
].join(";\n");

const model = (base: string) => `##! experimental { persistence }
source: base is ${base} extend {
  primary_key: id
  measure: total is amount.sum()
}
#(materialize)
source: plain is base extend {}
#(materialize)
source: grouped is base -> { group_by: region; aggregate: total }
#(materialize)
source: filtered is base -> { where: region != 'a'; select: id, amount }
#(materialize)
source: by_id is base -> { group_by: id; aggregate: total }
source: rolled is base extend {
  #(rollup) grain=["region"]
  measure: total_too is sum(amount + 0)
}
source: viewed is base extend {
  #(materialize)
  view: by_region is { group_by: region; aggregate: total; order_by: total }
  #(materialize)
  view: not_a is { where: region != 'a'; group_by: amount; aggregate: total }
  #(materialize)
  view: part is { group_by: id; aggregate: x is total { where: region = 'a' }; order_by: id }
  #(materialize)
  view: no_text is { group_by: id; aggregate: total; order_by: id }
}
source: scoped is base extend {
  where: region != 'a'
  #(materialize)
  view: amounts is { group_by: amount; aggregate: total }
}
source: joined is warehouse.table('one') extend {
  join_cross: g is grouped on true
  #(materialize)
  view: groups is { group_by: id; aggregate: n is g.count() }
}
#(materialize)
source: own_sql is warehouse.sql("SELECT amount FROM t WHERE region = 'a'")
#(materialize)
source: over_view is warehouse.table('per_region')
#(materialize)
source: over_computed is warehouse.table('main.Computing') -> { select: is_a }
#(materialize)
query: regions is base -> { group_by: region; aggregate: total; order_by: total }
`;

/** What compares text where the query runs, or in what its build stored. */
const TEXT = [
   "run: plain -> { where: region != 'a'; aggregate: total }",
   "run: plain -> { group_by: region; aggregate: total; order_by: total }",
   "run: rolled -> { group_by: region; aggregate: total_too; order_by: total_too }",
   "run: viewed -> by_region",
   "run: viewed -> by_region -> { aggregate: n is count() }",
   "run: viewed -> not_a",
   "run: viewed -> part",
   "run: scoped -> amounts",
   "run: joined -> groups",
   "run: regions",
   "run: grouped -> { aggregate: n is count() }",
   "run: filtered -> { aggregate: x is amount.sum() }",
];
/** Its text is compared in SQL that is not read. */
const UNSEEN = [
   "run: own_sql -> { aggregate: x is amount.sum() }",
   "run: over_view -> { aggregate: n is count() }",
   "run: over_computed -> { aggregate: x is is_a.sum() }",
];
const NO_TEXT = [
   "run: plain -> { aggregate: total }",
   "run: rolled -> { aggregate: total_too }",
   "run: viewed -> no_text",
   "run: by_id -> { aggregate: x is total.sum() }",
];

/** A package over DuckDB: built, then changed, then bound again. */
async function open(base: string) {
   const restore = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
   await freshLoadPool();
   const { root, envPath, db, repo } = await openTempStorage("recollated-", {
      id: "env-1",
      name: "e1",
   });
   writePackageFiles(
      path.join(envPath, "pkg"),
      { "m.malloy": model(base) },
      { manifest: { name: "pkg" } },
   );
   const env = await Environment.create(
      "e1",
      envPath,
      [
         {
            name: "warehouse",
            type: "duckdb",
            duckdbConnection: { setupSQL: SETUP },
         } as never,
      ],
      [],
   );
   await env.addPackage("pkg");
   const packageNow = () => env.getPackage(parsePackageName("pkg"), false);
   const service = serviceOverEnvironment(
      () => repo as never,
      () => env,
   );
   const run = await runToSettled(service, repo as never, "e1", "pkg", 120_000);
   const entries =
      (await packageNow())
         .materialization()
         .boundTables()
         .boundDatabaseEntries() ?? {};
   const ask = async (query: string) => {
      const m = await heldModel(await packageNow(), "m.malloy");
      const { compactResult, servedFrom } = await m!.runQuery(
         unrecordedAudit(),
         { query },
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      const rows = JSON.stringify(compactResult, (_key, value) =>
         typeof value === "bigint" ? Number(value) : value,
      );
      return { rows, servedFrom };
   };
   return {
      status: (run as { status?: string }).status,
      /** Runs `sql`; then each query's answer with the tables bound, and without. */
      async after(sql: string, queries: readonly string[]) {
         await (await env.getMalloyConnection("warehouse")).runSQL(sql);
         const asked = async (bound: object) => {
            await bindTables(await packageNow(), bound as never);
            const answers = [];
            for (const query of queries) answers.push(await ask(query));
            return answers;
         };
         const live = await asked({});
         const bound = await asked(entries);
         return queries.map((query, i) => ({
            query,
            rows: bound[i]!.rows,
            live: live[i]!.rows,
            servedFrom: bound[i]!.servedFrom,
         }));
      },
      async close() {
         await env.closeAllConnections().catch(() => {});
         await db.close();
         fs.rmSync(root, { recursive: true, force: true });
         restore();
         await freshLoadPool();
      },
   };
}

const COLUMN = "warehouse.table('t')";
const MEMBER = `warehouse.sql("SELECT id, s.k AS region, amount FROM nested")`;
const ELEMENT = `warehouse.sql("SELECT id, l[1] AS region, amount FROM nested")`;
const nestedAs = (text: string) =>
   `CREATE OR REPLACE TABLE nested AS SELECT id, {'k': ${text}} AS s, [${text}] AS l, amount FROM t`;

for (const [what, base, unrelated, change] of [
   [
      "a column",
      COLUMN,
      "CREATE TABLE other AS SELECT {'k': 'a', 'collation': 'b'} AS s",
      "ALTER TABLE t ALTER region TYPE VARCHAR COLLATE NOCASE",
   ],
   [
      "a member of a record",
      MEMBER,
      nestedAs("region"),
      nestedAs("region COLLATE NOCASE"),
   ],
   [
      "an element of a list",
      ELEMENT,
      nestedAs("region"),
      nestedAs("region COLLATE NOCASE"),
   ],
] as const) {
   describe(`tables built from ${what} of a DuckDB table`, () => {
      let p: Awaited<ReturnType<typeof open>>;
      beforeAll(async () => {
         p = await open(base);
      }, 120_000);
      afterAll(() => p.close());

      it("answer while no text of the database has a collation", async () => {
         expect(p.status).toBe("MANIFEST_FILE_READY");
         for (const a of await p.after(unrelated, [
            ...TEXT,
            ...UNSEEN,
            ...NO_TEXT,
         ])) {
            expect(a).toEqual({ ...a, rows: a.live, servedFrom: "database" });
         }
      }, 120_000);

      it("answer only what is known to compare no text once it ignores case", async () => {
         for (const a of await p.after(change, [...TEXT, ...UNSEEN])) {
            expect(a).toEqual({ ...a, rows: a.live, servedFrom: null });
         }
         for (const a of await p.after("SELECT 1", NO_TEXT)) {
            // Over an author's SQL, whether it compares text is not known.
            const servedFrom = base === COLUMN ? "database" : null;
            expect(a).toEqual({ ...a, rows: a.live, servedFrom });
         }
      }, 120_000);
   });
}
