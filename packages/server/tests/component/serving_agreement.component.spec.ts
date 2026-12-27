// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// End-to-end serving behaviour the per-surface tests missed, each found by
// walking a real package through publish, build, bind and query: a rollup on a
// source an `index.malloy` re-exports, an inherited `#(rollup)`, serving
// after a connection edit, and the verdicts and path report agreeing about
// one package.
import { contractFor } from "../../src/test_helpers/contract_fixture";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { Package } from "../../src/service/package/package";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { rollupEntityIds } from "../../src/test_helpers/rollup_entity_ids";

let rootDir: string;
let envPath: string;
let restoreSettings: () => void;

beforeEach(async () => {
   restoreSettings = installSettings({
      env: {
         PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
      },
   }).restore;
   rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-agreement-"));
   envPath = path.join(rootDir, "env");
   await fs.mkdir(envPath, { recursive: true });
});

afterEach(async () => {
   restoreSettings();
   await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
});

async function loadPackage(
   files: Record<string, string>,
   connections: unknown[] = [],
): Promise<{ env: Environment; pkg: Package }> {
   writePackageFiles(path.join(envPath, "pkg"), files, {
      manifest: { name: "pkg", description: "fixture" },
   });
   const env = await Environment.create(
      "testEnv",
      envPath,
      connections as never,
   );
   await env.addPackage("pkg");
   return { env, pkg: await env.getPackage(parsePackageName("pkg"), false) };
}

function planEntry(pkg: Package, name: string, modelPath?: string) {
   const found = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
      (s) =>
         s.name === name &&
         (modelPath === undefined || s.modelPath === modelPath),
   );
   if (!found) throw new Error(`${name} is not in the build plan`);
   return found;
}

async function run(
   pkg: Package,
   modelPath: string,
   query: string,
   options: { includeHidden?: boolean; givens?: Record<string, unknown> } = {},
) {
   const model = pkg.getModel(modelPath);
   if (!model) throw new Error(`${modelPath} did not load`);
   return model.runQuery(
      unrecordedAudit(),
      { query, ...(options.givens ? { givens: options.givens } : {}) } as never,
      QueryPrivileges.of({
         includeHiddenFilesAndSources: options.includeHidden === true,
      }),
   );
}

const ROLLUP_MODEL = `##! experimental { persistence composite_sources }
source: orders is duckdb.sql("""
  SELECT * FROM (VALUES (10, 'A'), (20, 'A'), (30, 'B')) AS t(amount, category)
""") extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}
`;

/** Build every planned rollup (one table per address) and bind it database. */
async function buildRollups(pkg: Package): Promise<string> {
   const ids = [...rollupEntityIds(pkg)];
   expect(ids).toHaveLength(1);
   const rollup = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
      (s) => s.sourceEntityId === ids[0],
   );
   if (!rollup) throw new Error("no rollup in the plan");
   const connection = (await pkg.getMalloyConnection(
      "duckdb",
   )) as DuckDBConnection;
   await connection.runSQL(
      `CREATE OR REPLACE TABLE built_rollup AS ${rollup.sql}`,
   );
   // As every server bind commits, with what read admission looks up.
   await pkg.materialization().bindCompiled({
      database: {
         [ids[0]]: {
            tableName: "built_rollup",
            connectionName: "duckdb",
            contract: contractFor(),
         },
      } as never,
   });
   return ids[0];
}

describe("a rollup on a source an index.malloy re-exports", () => {
   it("is reported as the table that answered, through the published file and the declaring one", async () => {
      const { pkg } = await loadPackage({
         "model.malloy": ROLLUP_MODEL,
         "index.malloy": 'import "model.malloy"\nexport { orders }\n',
      });
      const rollupId = await buildRollups(pkg);
      for (const [modelPath, includeHidden] of [
         ["index.malloy", false],
         ["model.malloy", true],
      ] as const) {
         const result = await run(
            pkg,
            modelPath,
            "run: orders -> { group_by: category; aggregate: total }",
            { includeHidden },
         );
         // The rollup answered, and the report says so.
         expect(JSON.stringify(result)).toContain("built_rollup");
         expect(result.path?.servedBy).toEqual({
            kind: "rollup",
            origin: "rollup",
            tier: "database",
            tableId: rollupId,
            mode: "local",
            measuredOn: "table",
            tableSql: expect.any(String),
         });
         expect(result.path?.considered).toEqual([
            {
               tableId: rollupId,
               kind: "rollup",
               origin: "rollup",
               sourceName: "orders",
               grain: ["category"],
               outcome: "used",
               queryKind: "no_view",
               viewCount: 0,
            },
         ]);
      }
      // The verdict agrees with the path report.
      const verdicts = pkg
         .materialization()
         .serveVerdicts()
         .filter((v) => v.origin === "rollup");
      expect(verdicts.length).toBeGreaterThan(0);
      expect(verdicts.every((v) => v.verdict === "serves")).toBe(true);
   });
});

const INHERITED_MODEL = `##! experimental { persistence composite_sources }
source: orders is duckdb.sql("""
  SELECT * FROM (VALUES (10, 'A'), (20, 'A'), (30, 'B')) AS t(amount, category)
""") extend {
  #(rollup) grain=["category"]
  measure: total is amount.sum()
}

#(materialize) name="daily"
source: daily is orders -> { group_by: category; aggregate: total }
`;

describe("a #(rollup) measure reused in a persisted query", () => {
   it("loads: the query's output column inherits the annotation and is not validated as misplaced", async () => {
      const { pkg } = await loadPackage({
         "model.malloy": INHERITED_MODEL,
         "index.malloy": 'import "model.malloy"\nexport { orders, daily }\n',
      });
      // It loaded: the gate refused nothing.
      expect(planEntry(pkg, "daily").origin).not.toBe("rollup");
   });

   it("still refuses an annotation written on a dimension, named once, by the file that declares it", async () => {
      const refusal = await loadPackage({
         "model.malloy": `${INHERITED_MODEL}
source: misplaced is orders extend {
  #(rollup) grain=["category"]
  dimension: big is amount > 15
}
`,
         "index.malloy": 'import "model.malloy"\nexport { orders }\n',
      }).then(
         () => undefined,
         (error: unknown) =>
            error instanceof Error ? error.message : String(error),
      );
      expect(refusal).toContain(
         'model.malloy: #(rollup) is on "big" of source "misplaced", which is not a measure',
      );
      expect(refusal).toContain("[rollup-not-a-measure]");
      expect(refusal).not.toContain("index.malloy:");
      expect(refusal?.match(/which is not a measure/g)).toHaveLength(1);
   });
});

/**
 * An environment DuckDB connection whose digest is `fingerprint`: an edit to
 * it is an edit that changes the data the connection reaches.
 */
function duck(fingerprint: string) {
   return {
      name: "duck",
      type: "duckdb",
      fingerprint,
      duckdbConnection: { setupSQL: "SELECT 1" },
   };
}

const DUCK_MODEL = `##! experimental.persistence
#(materialize) name="daily"
source: daily is duck.sql("SELECT 1 AS id, 2 AS amount") -> { select: id, amount }
`;

/** Build `daily`'s table under the plan's current address and bind it. */
async function buildDaily(pkg: Package, table: string): Promise<string> {
   const entry = planEntry(pkg, "daily");
   const connection = (await pkg.getMalloyConnection(
      "duck",
   )) as DuckDBConnection;
   await connection.runSQL(`CREATE OR REPLACE TABLE ${table} AS ${entry.sql}`);
   await pkg.materialization().bindCompiled({
      database: {
         [entry.sourceEntityId]: {
            tableName: table,
            connectionName: "duck",
            contract: contractFor(),
         },
      } as never,
   });
   return entry.sourceEntityId;
}

describe("serving after a connection edit and a rebuild", () => {
   it("serves from the table rebuilt at the same address: a fingerprint moves no stored address", async () => {
      const { env, pkg } = await loadPackage({ "model.malloy": DUCK_MODEL }, [
         duck("data-1"),
      ]);
      const before = await buildDaily(pkg, "built_before");
      const first = await run(
         pkg,
         "model.malloy",
         "run: daily -> { select: * }",
         {
            includeHidden: true,
         },
      );
      expect(JSON.stringify(first)).toContain("built_before");

      // The edit re-derives the plan; a fingerprint feeds no stored address,
      // so the rebuild lands at the same one.
      await env.update({
         name: "testEnv",
         connections: [duck("data-2")],
      } as never);
      await pkg.whenBuildPlanCurrent();
      const after = await buildDaily(pkg, "built_after");
      expect(after).toBe(before);

      const second = await run(
         pkg,
         "model.malloy",
         "run: daily -> { select: * }",
         { includeHidden: true },
      );
      expect(JSON.stringify(second)).toContain("built_after");
      expect(second.path?.servedBy).toEqual({
         kind: "materialized",
         // `#(materialize)` on a source is `#(materialize)`'s synonym.
         origin: "materialize",
         tier: "database",
         tableId: after,
         via: "served_copy",
         mode: "local",
         measuredOn: "table",
         tableSql: expect.stringContaining("built_after"),
      });
      expect(
         pkg
            .materialization()
            .serveVerdicts()
            .find((v) => v.sourceName === "daily"),
      ).toMatchObject({ verdict: "serves" });
   });
});

const AGREEMENT_MODEL = `##! experimental { persistence composite_sources sql_functions givens }
given:
  ROLES :: string[]

source: orders is duckdb.sql("""
  SELECT * FROM (VALUES
    (1, 'east', 10, '10'), (2, 'west', 20, '20'), (3, 'east', 5, '5')
  ) AS t(id, region, amount, amount_txt)
""") extend {
  primary_key: id
  #(rollup) grain=["region"]
  measure: total is amount.sum()
}

#(materialize) name="daily_c"
source: daily_c is orders -> { group_by: region; aggregate: t is amount.sum() }

#(materialize) name="daily_s"
source: daily_s is orders -> {
  group_by: region
  aggregate: t is amount.sum(), n is count()
} extend {
  view: by_region is { group_by: region; aggregate: tt is t.sum() }
}

// Its own lock: read past it from the shared table (G3, as database).
#(authorize) 'admin' in $ROLES
source: daily_s_locked is daily_s extend { dimension: r2 is region }

#(access_filter) region in $ROLES
source: gated_orders is orders extend {}

// A row filter it inherits: refused on every tier.
#(materialize) name="daily_s_secure"
source: daily_s_secure is gated_orders -> {
  group_by: region
  aggregate: t is amount.sum(), m is amount.max()
} extend {
  dimension: r2 is region
}
`;

const AGREEMENT_INDEX = `import "model.malloy"
export { orders, daily_c, daily_s, daily_s_locked, daily_s_secure }
`;

/** Build every planned table in `duckdb` and bind it, as a build records it. */
async function buildAll(pkg: Package): Promise<void> {
   const warehouse = (await pkg.getMalloyConnection(
      "duckdb",
   )) as DuckDBConnection;
   const database: Record<string, Record<string, unknown>> = {};
   const seen = new Set<string>();
   // One table per address, recorded under the source that declares it (an
   // extension inherits `#(materialize)` and shares its base's table), as a build
   // records it.
   const entries = Object.values(pkg.getBuildPlan()?.sources ?? {}).sort(
      (a, b) =>
         Number(b.annotationFields?.name === b.name) -
         Number(a.annotationFields?.name === a.name),
   );
   for (const entry of entries) {
      if (seen.has(entry.sourceEntityId)) continue;
      seen.add(entry.sourceEntityId);
      const table = `t_${entry.sourceEntityId.slice(0, 12)}`;
      await warehouse.runSQL(
         `CREATE OR REPLACE TABLE ${table} AS ${entry.sql}`,
      );
      database[entry.sourceEntityId] = {
         tableName: table,
         contract: contractFor(),
         connectionName: "duckdb",
      };
   }
   await pkg.materialization().bindCompiled({ database: database as never });
}

describe("the verdicts and path report agree on one package", () => {
   it("says the same thing about every materialized source on every surface", async () => {
      const { pkg } = await loadPackage({
         "model.malloy": AGREEMENT_MODEL,
         "index.malloy": AGREEMENT_INDEX,
      });
      await buildAll(pkg);

      const verdicts = pkg.materialization().serveVerdicts();
      const verdictOf = (name: string) => {
         const found = verdicts.filter(
            (v) => v.sourceName === name && v.origin === "materialize",
         );
         expect(found).toHaveLength(1);
         return found[0];
      };
      const query = (text: string, givens?: Record<string, unknown>) =>
         run(pkg, "index.malloy", text, { givens });

      // Database: serves, and the path report names its table.
      expect(verdictOf("daily_c").verdict).toBe("serves");
      const c = await query(
         "run: daily_c -> { group_by: region; aggregate: x is t.sum() }",
      );
      expect(c.path?.servedBy.kind).toBe("materialized");

      // With a view: serves, and its view is served from the table.
      expect(verdictOf("daily_s")).toMatchObject({
         verdict: "serves",
         tier: "database",
      });
      const s = await query("run: daily_s -> by_region");
      expect(s.servedFrom).toBe("database");
      expect(s.path?.servedBy.kind).toBe("materialized");

      // The rollup on the re-exported base: serves, and the path report
      // names the rollup.
      const rollups = verdicts.filter((v) => v.origin === "rollup");
      expect(rollups.length).toBeGreaterThan(0);
      expect(rollups.every((v) => v.verdict === "serves")).toBe(true);
      const r = await query(
         "run: orders -> { group_by: region; aggregate: total }",
      );
      expect(r.path?.servedBy.kind).toBe("rollup");

      // The locked extension shares its base's table and is read past its
      // own lock (G3). E1: it only
      // inherits #@ persist, so it has no verdict of its own and is served
      // through daily_s's table.
      expect(verdicts.filter((v) => v.sourceName === "daily_s_locked")).toEqual(
         [],
      );
      const locked = await query(
         "run: daily_s_locked -> { group_by: r2; aggregate: x is t.sum() }",
         { ROLES: ["admin"] },
      );
      expect(locked.servedFrom).toBe("database");
      expect(locked.path?.servedBy).toMatchObject({
         kind: "materialized",
         tableId: planEntry(pkg, "daily_s").sourceEntityId,
      });

      // A source that inherits a row filter is refused on every tier. Its
      // verdict says live because the gate refused it, and no table of it
      // is built, so the query is answered live and the path report names
      // no table it used.
      const secure = verdictOf("daily_s_secure");
      expect(secure).toMatchObject({ verdict: "live", reason: "refused" });
      expect(secure.message).toContain("row-level gate");
      const g = await query(
         "run: daily_s_secure -> { group_by: r2; aggregate: x is t.sum() }",
         { ROLES: ["east"] },
      );
      expect(g.path?.servedBy.kind).toBe("live");
      expect(g.servedFrom).not.toBe("database");
   });
});
