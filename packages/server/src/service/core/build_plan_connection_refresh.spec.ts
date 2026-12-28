// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { sourcesIn } from "../../test_helpers/materialization_test_fixtures";
import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   mock,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import {
   changedConnectionNames,
   Environment,
} from "../environment/environment";
import type { Package } from "../package/package";
import { getPackageLoadPool } from "../package/load/package_load_pool";
import { MaterializationService } from "../materialization/run/materialization_service";
import { BadRequestError } from "../../errors";
import { compilePackageBuildPlan } from "../materialization/plan/build_plan_compile";
import { plannedAddressOf } from "../materialization/plan/addressing";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   openTempStorage,
   disposeTempStorage,
} from "../../test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../test_helpers/materialization_service_harness";

// Build plans of real packages loaded through a real Environment, around an
// edit of the connection their persisted source reads.

const ENV_ID = "env-1";
const PKG = "sales";
const MODEL = `##! experimental.persistence
#(materialize) name="daily"
source: daily is duck.sql("SELECT 1 AS id, 2 AS amount") -> { select: id, amount }
`;
/**
 * An environment DuckDB connection whose digest is `fingerprint`: an edit to
 * it is an edit the package's plan re-derives over. A fingerprint no longer
 * feeds a stored address, so the address it hands out does not move.
 */
function duck(fingerprint: string) {
   return {
      name: "duck",
      type: "duckdb",
      fingerprint,
      duckdbConnection: { setupSQL: "SELECT 1" },
   };
}

let root: string;
let envPath: string;
let sourcesPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let restoreSettings: () => void;
/** Every environment a test opened, closed after it so no retry outlives it. */
const opened: Environment[] = [];

/** A package tree with one persisted source over the `duck` connection. */
function writePackage(
   dir: string,
   manifest: Record<string, unknown>,
   model: string = MODEL,
): string {
   writePackageFiles(
      dir,
      {
         "model.malloy": model,
      },
      { manifest: { name: PKG, ...manifest } },
   );
   return dir;
}

function source(version: string, model: string = MODEL): string {
   return writePackage(
      path.join(sourcesPath, version),
      {
         version,
         description: `release ${version}`,
      },
      model,
   );
}

async function newEnvironment(
   extraConnections: unknown[] = [],
): Promise<Environment> {
   const env = await Environment.create("testEnv", envPath, [
      duck("data-1") as never,
      ...(extraConnections as never[]),
   ]);
   opened.push(env);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
   });
   return env;
}

async function publish(
   env: Environment,
   location: string,
   promotion: "on-publish" | "explicit" = "on-publish",
) {
   return env.getVersionService()!.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      { sourceLocation: location, promotion },
   );
}

beforeEach(async () => {
   // The connections under test carry a setupSQL.
   restoreSettings = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
   ({ root, envPath, db, repo } = await openTempStorage(
      "environment-versions-",
      {
         id: ENV_ID,
         name: "testEnv",
      },
   ));
   sourcesPath = path.join(root, "sources");
});

afterEach(async () => {
   mock.restore();
   // Closing cancels the environment's re-derivation retries: left open, they
   // kept firing with backoff into later spec files, against a deleted root.
   for (const env of opened.splice(0)) await env.closeAllConnections();
   restoreSettings();
   await disposeTempStorage({ db, root });
});

/** The addresses the loaded package hands out (GET build-plan, validation). */
function planned(pkg: Package): string[] {
   return Object.values(pkg.getBuildPlan()?.sources ?? {}).map(
      (s) => s.sourceEntityId,
   );
}

/** The addresses a run computes: a fresh compile with the connections as they are now. */
async function compiled(pkg: Package): Promise<string[]> {
   const plan = await compilePackageBuildPlan(pkg);
   return Object.values(sourcesIn(plan)).map((s) =>
      plannedAddressOf(plan, s.sourceID, s),
   );
}

async function editConnection(
   env: Environment,
   fingerprint: string,
   extra: unknown[] = [],
) {
   await env.update({
      name: "testEnv",
      connections: [duck(fingerprint), ...extra],
   } as never);
}

/** A MaterializationService over `environment`, as main_server.ts wires it. */
function serviceOver(environment: Environment): MaterializationService {
   return serviceOverEnvironment(
      () => repo,
      () => environment,
   );
}

/** One instructed table for the package's persisted source at `address`. */
function instruction(address: string) {
   return {
      sourceEntityId: address,
      materializedTableId: "mt-1",
      generation: 1,
      physicalTableName: "daily_g1",
      realization: "COPY" as const,
   };
}

// ms2data/service#6145. A content address folds in the connection's identity,
// which reads connection config, so a connection edit can move it. The plan
// computed at load used to keep the old address: a host echoed ledger entries
// recorded under it, create-time validation passed against that same stale
// plan, and the run's own compile refused them as "measured under a different
// definition", failing every refresh until the package reloaded.

describe("a connection edit re-derives the loaded build plans", () => {
   it("a published version hands out the address a run computes", async () => {
      const env = await newEnvironment();
      const v1 = (await publish(env, source("1.0.0"))).loaded;
      const before = planned(v1);
      expect(before).toHaveLength(1);
      expect(await compiled(v1)).toEqual(before);

      await editConnection(env, "data-2");
      await v1.whenBuildPlanCurrent();

      // Re-derived; a fingerprint feeds no stored address, so it holds.
      const after = await compiled(v1);
      expect(after).toEqual(before);
      expect(planned(v1)).toEqual(after);
   });

   it("every loaded version follows, and identical content keeps one address across versions", async () => {
      const env = await newEnvironment();
      const v1 = (await publish(env, source("1.0.0"))).loaded;
      const v2 = (await publish(env, source("2.0.0"))).loaded;
      expect(planned(v2)).toEqual(planned(v1));

      await editConnection(env, "data-3");
      await Promise.all([v1.whenBuildPlanCurrent(), v2.whenBuildPlanCurrent()]);

      expect(planned(v1)).toEqual(await compiled(v1));
      expect(planned(v2)).toEqual(planned(v1));
   });

   it("the plan's indexes name the re-derived addresses, without walking the model again", async () => {
      const env = await newEnvironment();
      const indexed = `${MODEL}
source: daily_live is daily extend {
   #(index)
   dimension: id_label is concat('id-', cast(id as string))
}
`;
      const v1 = (await publish(env, source("1.0.0", indexed))).loaded;
      const reads = () =>
         v1.getBuildPlan().indexes?.map((e) => e.readsSourceEntityIds);
      const before = planned(v1);
      expect(reads()).toEqual([before]);

      await editConnection(env, "data-4");
      await v1.whenBuildPlanCurrent();

      expect(planned(v1)).toEqual(before);
      expect(reads()).toEqual([planned(v1)]);
   });

   it("an edit that changes nothing in the digest keeps the address", async () => {
      const env = await newEnvironment();
      const v1 = (await publish(env, source("1.0.0"))).loaded;
      const before = planned(v1);

      await editConnection(env, "data-1");
      await v1.whenBuildPlanCurrent();

      expect(planned(v1)).toEqual(before);
   });
});

// The review of #1620: a failed re-derivation, the cost of an edit, the wait,
// and loads an edit overtakes.
describe("re-deriving after a connection edit", () => {
   it("run creation waits for the re-derivation and validates against the new plan, end to end", async () => {
      const env = await newEnvironment();
      const v1 = (await publish(env, source("1.0.0"))).loaded;
      const unplanned = "0".repeat(64);

      await editConnection(env, "data-4");
      // Not awaited: run creation must wait for the re-derivation itself.
      const err = await serviceOver(env)
         .createMaterialization("testEnv", PKG, {
            buildInstructions: [instruction(unplanned)],
         })
         .catch((e: unknown) => e);
      // An address the plan does not hold is refused at validation, never
      // let through to fail later as "measured under a different definition".
      expect(err).toBeInstanceOf(BadRequestError);
      expect(String((err as Error).message)).toContain(unplanned);
      expect(planned(v1)).toEqual(await compiled(v1));
   });

   it("a burst of edits compiles none of the loaded versions again", async () => {
      const env = await newEnvironment();
      const makes = spyOn(getPackageLoadPool(), "makeSaves");
      const loaded: Package[] = [];
      for (const v of ["1.0.0", "2.0.0", "3.0.0"]) {
         loaded.push((await publish(env, source(v))).loaded);
      }
      // What compiles is counted.
      expect(makes.mock.calls.length).toBeGreaterThanOrEqual(loaded.length);
      makes.mockClear();

      await editConnection(env, "data-5");
      await editConnection(env, "data-6", [
         {
            name: "other",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         },
      ]);
      await Promise.all(loaded.map((p) => p.whenBuildPlanCurrent()));
      // Once what the edits began has ended.
      await publish(env, source("4.0.0"));

      const compiledFor = makes.mock.calls.map(([{ packagePath }]) =>
         path.basename(packagePath),
      );
      expect([...new Set(compiledFor)]).toEqual(["4.0.0"]);
      for (const p of loaded) expect(planned(p)).toEqual(await compiled(p));
   }, 60_000);

   it("a version published while an edit lands derives under the new connection", async () => {
      const env = await newEnvironment();
      await publish(env, source("1.0.0"));
      const publishing = publish(env, source("2.0.0"));
      await editConnection(env, "data-7");
      const v2 = (await publishing).loaded;
      await v2.whenBuildPlanCurrent();
      expect(planned(v2)).toEqual(await compiled(v2));
   });
});

describe("changedConnectionNames", () => {
   it("names added, removed and reconfigured connections, and nothing else", () => {
      const a = { name: "a", type: "duckdb", duckdbConnection: {} };
      const b = { name: "b", type: "duckdb", duckdbConnection: {} };
      const b2 = { ...b, duckdbConnection: { setupSQL: "SELECT 1" } };
      const c = { name: "c", type: "duckdb", duckdbConnection: {} };
      expect(
         [
            ...changedConnectionNames([a, b] as never, [a, b2, c] as never),
         ].sort(),
      ).toEqual(["b", "c"]);
      expect([
         ...changedConnectionNames([a, b] as never, [a] as never),
      ]).toEqual(["b"]);
      expect(changedConnectionNames([a] as never, [a] as never).size).toBe(0);
   });

   it("compares fingerprinted connections by fingerprint, so a credential rotation changes nothing", () => {
      const pg = {
         name: "wh",
         type: "postgres",
         fingerprint: "fp-1",
         postgresConnection: { host: "h", password: "old" },
      };
      const rotated = {
         ...pg,
         postgresConnection: { host: "h", password: "new" },
      };
      expect(
         changedConnectionNames([pg] as never, [rotated] as never).size,
      ).toBe(0);
      // A new fingerprint is a change (the digest is the fingerprint).
      expect([
         ...changedConnectionNames(
            [pg] as never,
            [{ ...rotated, fingerprint: "fp-2" }] as never,
         ),
      ]).toEqual(["wh"]);
      // Without a fingerprint the whole config is compared, secrets included.
      const bare = { ...pg, fingerprint: undefined };
      const bareRotated = { ...rotated, fingerprint: undefined };
      expect([
         ...changedConnectionNames([bare] as never, [bareRotated] as never),
      ]).toEqual(["wh"]);
   });
});
