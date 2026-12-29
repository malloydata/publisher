// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(materialize)` source declared as a refinement of a named query
 * (`query: q is base -> { … }`, then `x is q extend { … }`) holds that
 * query's output in its table, as a `->` declaration's does. Through the
 * real host path on DuckDB (publish a version, `PUT …/versions/{v}/manifest`,
 * a second worker loading it and binding the same manifest again):
 *
 * - it is answered from its own table: `servedBy.tableId` is its own content
 *   address, and its verdict serves, over a named query of a persisted
 *   source and of a plain one alike;
 * - one declared over a refinement that filters (`y is q extend { where: …
 *   }`, then `x is y extend { … }`) builds that filter into its table, so
 *   it serves from it too.
 *
 * Each table holds a sentinel no live answer gives (`n` is 100 per row), so
 * a served answer shows which table it read.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName, VersionRef } from "../../src/service/core/identity";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { Package } from "../../src/service/package/package";
import type {
   ManifestEntry,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../../src/storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../../src/storage/duckdb/schema";
import {
   recordedNativeSchema,
   withNativeSchema,
} from "../../src/test_helpers/host_manifest";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { heldModel } from "../../src/test_helpers/spec_environment";

const ENV = "testEnv";
const ENV_ID = "env-1";
const PKG = "engagement";
const VERSION = "0.1.57";
const MODEL_PATH = "engagement.malloy";

const EVENTS = `source: events is duckdb.sql("SELECT 1 AS user_id, DATE '2024-01-01' AS d UNION ALL SELECT 2 AS user_id, DATE '2024-01-08' AS d")`;

/** A persist over a named query over a persist. */
const OVER_PERSISTED = `##! experimental.persistence
${EVENTS}

#(materialize) name="engaged_events"
source: engaged_events is events -> { select: user_id, d }

query: _sessionized is engaged_events -> {
  group_by: user_id, d
  aggregate: n is count()
}

#(materialize) name="user_sessions"
source: user_sessions is _sessionized extend {
  measure: total is n.sum()
}
`;

/** A named query over a source that is not persisted. */
const OVER_PLAIN = `##! experimental.persistence
${EVENTS}

query: _sessionized is events -> {
  group_by: user_id, d
  aggregate: n is count()
}

#(materialize) name="user_sessions"
source: user_sessions is _sessionized extend {
  measure: total is n.sum()
}
`;

/** Over a refinement of the query that filters. */
const OVER_FILTERED = `##! experimental.persistence
${EVENTS}

query: _sessionized is events -> {
  group_by: user_id, d
  aggregate: n is count()
}

source: _recent is _sessionized extend { where: user_id > 1 }

#(materialize) name="user_sessions"
source: user_sessions is _recent extend {
  measure: total is n.sum()
}
`;

/** A refinement of a stored source, itself stored. */
const THROUGH_BASE = `##! experimental.persistence
${EVENTS}

#(materialize) name="user_sessions"
source: user_sessions is events -> {
  group_by: user_id, d
  aggregate: n is count()
} extend {
  measure: total is n.sum()
}

#(materialize) name="sessions_by_user"
source: sessions_by_user is user_sessions extend {
  measure: users is count(user_id)
}
`;

/**
 * A refinement over a filtering base (`mid`), and one over that refinement
 * (`dn`): each table is built with the base's filter applied.
 */
const OVER_FILTERING_BASE = `##! experimental.persistence
${EVENTS}

source: _recent is events extend { where: user_id > 1 }

#(materialize) name="mid"
source: mid is _recent extend {
  measure: c is count()
}

#(materialize) name="dn"
source: dn is mid extend {
  measure: c2 is count()
}
`;

/** A second file importing it, and a notebook, as a real package has. */
const IMPORTER = `import "engagement.malloy"
source: imported_events is events extend {
  measure: event_count is count()
}
`;
const NOTEBOOK = `>>>malloy
import "engagement.malloy"
>>>malloy
run: events -> { aggregate: c is count() }
`;

/** Each source's table, with 100 per row in `n`: no live answer has it. */
const TABLES: Record<string, string> = {
   engaged_events:
      "SELECT 1 AS user_id, DATE '2024-01-01' AS d UNION ALL SELECT 2, DATE '2024-01-08'",
   user_sessions:
      "SELECT 1 AS user_id, DATE '2024-01-01' AS d, 100::BIGINT AS n UNION ALL SELECT 2, DATE '2024-01-08', 100::BIGINT",
   // Its own sentinel (300 per row), apart from `user_sessions`' 100, so an
   // answer shows which of the two tables it read.
   sessions_by_user:
      "SELECT 1 AS user_id, DATE '2024-01-01' AS d, 300::BIGINT AS n UNION ALL SELECT 2, DATE '2024-01-08', 300::BIGINT",
   mid: "SELECT 1 AS user_id, DATE '2024-01-01' AS d UNION ALL SELECT 2, DATE '2024-01-08'",
   dn: "SELECT 1 AS user_id, DATE '2024-01-01' AS d UNION ALL SELECT 2, DATE '2024-01-08'",
};

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
const envs: Environment[] = [];

async function makeEnv(): Promise<Environment> {
   const env = await Environment.create(ENV, envPath, []);
   envs.push(env);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
   });
   env.setRunStoreBindingResolver(async () => ({}));
   return env;
}

beforeEach(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "named-query-extend-")),
   );
   envPath = path.join(root, "env");
   fs.mkdirSync(envPath);
   db = new DuckDBConnection(":memory:");
   await db.initialize();
   await initializeSchema(db);
   await db.run(
      "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
      [ENV_ID, ENV, envPath],
   );
   repo = createDuckDBRepository(db);
});

afterEach(async () => {
   for (const env of envs.splice(0)) {
      await env.closeAllConnections().catch(() => undefined);
   }
   await db.close();
   fs.rmSync(root, { recursive: true, force: true });
});

/**
 * Publish `model` as a version with an importer, a notebook and the root
 * `scope`, build each planned source's table by hand, and bind the host
 * manifest as a control plane does: PUT on one worker, then a second worker
 * loads the version (binding the manifest as it loads) and is PUT the same
 * manifest again. Returns the second worker's package and each planned
 * source's content address, by name.
 */
async function publishAndBind(
   model: string,
): Promise<{ pkg: Package; entityOf: Record<string, string> }> {
   const env = await makeEnv();
   const dir = path.join(root, "sources", VERSION);
   writePackageFiles(
      dir,
      {
         [MODEL_PATH]: model,
         "importer.malloy": IMPORTER,
         "notes.malloynb": NOTEBOOK,
      },
      { manifest: { name: PKG, version: VERSION, scope: "version" } as never },
   );
   await env.getVersionService()!.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(dir, stagingPath, { recursive: true });
      },
      { sourceLocation: dir, promotion: "on-publish" },
   );
   const first = await env.getPackage(parsePackageName(PKG), false, {
      versionId: VersionRef.parse(VERSION),
   });
   const duckdb = await first
      .getMalloyConfig()
      .connections.lookupConnection("duckdb");
   const entries: Record<string, ManifestEntry> = {};
   const entityOf: Record<string, string> = {};
   for (const source of Object.values(first.getBuildPlan()?.sources ?? {})) {
      const table = `t_${source.name}`;
      await duckdb.runSQL(
         `CREATE OR REPLACE TABLE ${table} AS ${TABLES[source.name]}`,
      );
      entityOf[source.name] = source.sourceEntityId;
      entries[source.sourceEntityId] = withNativeSchema(
         {
            sourceEntityId: source.sourceEntityId,
            sourceName: source.name,
            physicalTableName: table,
            connectionName: "duckdb",
         },
         await recordedNativeSchema(duckdb as never, table),
      ) as ManifestEntry;
   }
   const manifest = path.join(root, "host.json");
   fs.writeFileSync(
      manifest,
      JSON.stringify({
         builtAt: new Date().toISOString(),
         strict: false,
         entries,
      }),
   );
   await env.getVersionService()!.setManifest(PKG, VERSION, manifest);

   const second = await makeEnv();
   const pkg = await second.getPackage(parsePackageName(PKG), false, {
      versionId: VersionRef.parse(VERSION),
   });
   await second.getVersionService()!.setManifest(PKG, VERSION, manifest);
   return { pkg, entityOf };
}

function verdictOf(pkg: Package, name: string) {
   const found = pkg
      .materialization()
      .serveVerdicts()
      .filter((v) => v.sourceName === name);
   expect(found).toHaveLength(1);
   return found[0];
}

function planSql(pkg: Package, name: string): string {
   const found = Object.values(pkg.getBuildPlan()?.sources ?? {}).find(
      (s) => s.name === name,
   );
   if (!found) throw new Error(`${name} is not in the build plan`);
   return found.sql;
}

function servedCopyWarnings(pkg: Package) {
   return (
      (pkg.getPackageMetadata().warnings ?? []) as readonly {
         model?: string;
         subject?: string;
         code?: string;
         reason?: string;
      }[]
   ).filter((w) => w.code === "served-copy-not-served");
}

async function total(pkg: Package) {
   const result = await (await heldModel(pkg, MODEL_PATH))!.runQuery(
      unrecordedAudit(),
      { query: "run: user_sessions -> { aggregate: t is total }" },
      QueryPrivileges.of({ bypassFilters: true }),
   );
   return {
      t: Number((result.compactResult as unknown as { t: unknown }[])[0].t),
      servedBy: result.path?.servedBy,
   };
}

describe("a persist declared as a refinement of a named query", () => {
   for (const [what, model] of [
      ["over a persisted source", OVER_PERSISTED],
      ["over a source that is not persisted", OVER_PLAIN],
   ] as const) {
      it(`${what}: is answered from its own table`, async () => {
         const { pkg, entityOf } = await publishAndBind(model);
         expect(verdictOf(pkg, "user_sessions")).toMatchObject({
            verdict: "serves",
            tier: "database",
         });
         expect(verdictOf(pkg, "user_sessions").notServedIn).toBeUndefined();
         expect(servedCopyWarnings(pkg)).toEqual([]);
         const answer = await total(pkg);
         // Its own table's sentinel, not a recount of the rows under it.
         expect(answer.t).toBe(200);
         expect(answer.servedBy).toMatchObject({
            kind: "materialized",
            origin: "materialize",
            tier: "database",
            via: "served_copy",
            tableId: entityOf.user_sessions,
         });
      }, 300_000);
   }

   it("over a refinement that filters: builds the filter into its table, and serves from it", async () => {
      const { pkg, entityOf } = await publishAndBind(OVER_FILTERED);
      expect(planSql(pkg, "user_sessions")).toContain('"user_id">1');
      expect(verdictOf(pkg, "user_sessions").verdict).toBe("serves");
      expect(servedCopyWarnings(pkg)).toEqual([]);
      const answer = await total(pkg);
      expect(answer.t).toBe(200);
      expect(answer.servedBy).toMatchObject({
         kind: "materialized",
         via: "served_copy",
         tableId: entityOf.user_sessions,
      });
   }, 300_000);
});

describe("a persisted refinement of a stored or filtering base", () => {
   it("over a re-rooted base: serves from its own table, which holds the base's rows", async () => {
      // A `#(materialize)` source's own table holds the base query's
      // output, as its base's does, so it is re-rooted on it rather than
      // read through the base.
      const { pkg, entityOf } = await publishAndBind(THROUGH_BASE);
      expect(verdictOf(pkg, "user_sessions").verdict).toBe("serves");
      expect(verdictOf(pkg, "sessions_by_user").verdict).toBe("serves");
      expect(
         servedCopyWarnings(pkg).filter(
            (w) => w.subject === "sessions_by_user",
         ),
      ).toEqual([]);
      // A query on it reads its own table's sentinel, not its base's.
      const result = await (await heldModel(pkg, MODEL_PATH))!.runQuery(
         unrecordedAudit(),
         { query: "run: sessions_by_user -> { aggregate: t is total }" },
         QueryPrivileges.of({ bypassFilters: true }),
      );
      expect(
         Number((result.compactResult as unknown as { t: unknown }[])[0].t),
      ).toBe(600);
      expect(result.path?.servedBy).toMatchObject({
         kind: "materialized",
         tableId: entityOf.sessions_by_user,
      });
   }, 300_000);

   it("over a filtering base: each builds the filter into its table, and serves from it", async () => {
      const { pkg } = await publishAndBind(OVER_FILTERING_BASE);
      expect(planSql(pkg, "mid")).toContain('"user_id">1');
      expect(planSql(pkg, "dn")).toContain('"user_id">1');
      expect(verdictOf(pkg, "mid").verdict).toBe("serves");
      expect(verdictOf(pkg, "dn").verdict).toBe("serves");
      expect(servedCopyWarnings(pkg)).toEqual([]);
   }, 300_000);
});
