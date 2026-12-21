// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// F-03 through a real package load (the load worker reads its containers
// on the main thread): a database `#(materialize)` whose `name=` names a schema
// its warehouse does not hold is refused at plan as `container_not_found`,
// with a `materialize-not-built` warning naming the schema, rather than planned
// and failing at build; one in a schema that exists is planned.
//
// Then the schema is created after the load. A run's own plan builds the
// table, and the run derives the package's plan again before it binds
// (Package.replanWhereRunPlans), so the table serves with no reload. With no
// run to compare (a host reading the plan, a rebind from the store), the
// package reads the refused containers again and re-derives only once one
// exists (Package.replanIfContainersAppeared).

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as path from "path";
import { __setPackageLoadPoolForTests } from "../../package/load/package_load_pool";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../test_helpers/temp_storage";
import type { ResourceRepository } from "../../../storage/DatabaseInterface";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";
import { unrecordedAudit } from "../../governance/access_record";
import { BuildPlanRefreshingError } from "../../../errors";
import { Environment } from "../../environment/environment";
import { BUILD_PLAN_REFRESH_WAIT_MS } from "../plan_lifecycle";
import { parsePackageName } from "../../core/identity";
import { QueryPrivileges } from "../../query/model_query_request";
import type { Package } from "../../package/package";

const ENV = "e1";
const PKG = "pc";

const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: {
      setupSQL:
         "CREATE SCHEMA IF NOT EXISTS present; CREATE TABLE IF NOT EXISTS ev AS SELECT * FROM (VALUES (1, 'east'), (2, 'west')) AS t(id, region)",
   },
} as const;

const MODEL = `##! experimental.persistence
source: ev is warehouse.table('ev')

#(materialize) name="no_such_schema.by_region"
source: missing is ev -> { group_by: region }

#(materialize) name="present.by_region"
source: placed is ev -> { group_by: region }
`;

describe("F-03: a package load refuses a table whose container does not exist", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment | undefined;
   let restoreSettings: () => void;

   beforeEach(async () => {
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await __setPackageLoadPoolForTests(null);
      ({ root, envPath, db, repo } = await openTempStorage(
         "target-container-",
         {
            id: "env-1",
            name: ENV,
         },
      ));
      writePackageFiles(
         path.join(envPath, PKG),
         { "model.malloy": MODEL },
         { manifest: { name: PKG, description: "fixture" } },
      );
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restoreSettings();
      await __setPackageLoadPoolForTests(null);
   });

   it("refuses it as container_not_found, naming the schema, and plans its sibling", async () => {
      env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
      await env.addPackage(PKG);
      const loaded = await env.getPackage(parsePackageName(PKG), false);
      const plan = loaded.getBuildPlan();
      expect(Object.values(plan?.sources ?? {}).map((s) => s.name)).toEqual([
         "placed",
      ]);
      const refused = Object.values(plan?.refusedSources ?? {});
      expect(refused.map((r) => [r.name, r.reason, r.tier])).toEqual([
         ["missing", "container_not_found", "database"],
      ]);
      expect(refused[0].message).toContain('schema "no_such_schema"');
      const warning = (loaded.getPackageMetadata().warnings ?? []).find(
         (w) => w.code === "materialize-not-built" && w.subject === "missing",
      );
      expect(warning?.message).toContain('schema "no_such_schema"');
      expect(warning?.message).toContain("or change name=");
   });
   async function loaded(): Promise<Package> {
      env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
      await env.addPackage(PKG);
      return env.getPackage(parsePackageName(PKG), false);
   }

   async function createSchema(): Promise<void> {
      const connection = await env!.getMalloyConnection("warehouse");
      await connection.runSQL("CREATE SCHEMA no_such_schema");
   }

   /** Count `pkg`'s plan re-derivations from here on. */
   function countDerivations(pkg: Package): { count: number } {
      const counter = { count: 0 };
      const refresh = pkg.refreshBuildPlan.bind(pkg);
      pkg.refreshBuildPlan = (options) => {
         counter.count++;
         return refresh(options);
      };
      return counter;
   }

   function refusedNames(pkg: Package): string[] {
      return Object.values(pkg.getBuildPlan()?.refusedSources ?? {}).map(
         (r) => r.name,
      );
   }

   function notBuilt(pkg: Package) {
      return (pkg.getPackageMetadata().warnings ?? []).find(
         (w) => w.code === "materialize-not-built" && w.subject === "missing",
      );
   }

   async function build(): Promise<string> {
      const service = serviceOverEnvironment(
         () => repo,
         () => env!,
      );
      const created = await service.createMaterialization(ENV, PKG, {});
      const running = (
         service as unknown as { runningAbortControllers: Map<string, unknown> }
      ).runningAbortControllers;
      const deadline = Date.now() + 60_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
         ) {
            while (running.has(created.id)) {
               await new Promise((r) => setTimeout(r, 10));
            }
            return m.status;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((r) => setTimeout(r, 20));
      }
   }

   it("serves the table a run built once the schema exists, with no reload", async () => {
      const pkg = await loaded();
      expect(refusedNames(pkg)).toEqual(["missing"]);
      await createSchema();
      const derivations = countDerivations(pkg);
      let isStale: (() => boolean) | undefined;
      const replan = pkg.replanWhereRunPlans.bind(pkg);
      pkg.replanWhereRunPlans = (planned, options) => {
         isStale = options?.isStale;
         return replan(planned, options);
      };

      expect(await build()).toBe("MANIFEST_FILE_READY");
      expect(derivations.count).toBe(1);
      expect(refusedNames(pkg)).toEqual([]);
      expect(notBuilt(pkg)).toBeUndefined();
      const model = pkg.getModel("model.malloy")!;
      const result = await model.runQuery(
         unrecordedAudit(),
         {
            query: "run: missing -> { select: region; order_by: region }",
         } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      expect(result.path?.servedBy).toMatchObject({
         kind: "materialized",
         tier: "database",
      });

      // The run judged the plan stale as a connection edit does: once the
      // package's last reload refused its files.
      expect(isStale?.()).toBe(false);
      const refusedReloads = env!.getRefusedReloads.bind(env!);
      env!.getRefusedReloads = () => new Map([[PKG, {} as never]]);
      expect(isStale?.()).toBe(true);
      env!.getRefusedReloads = refusedReloads;

      // A run whose plan agrees derives nothing.
      expect(await build()).toBe("MANIFEST_FILE_READY");
      expect(derivations.count).toBe(1);
   });

   it("re-derives for a host's read only once a refused container exists", async () => {
      const pkg = await loaded();
      const derivations = countDerivations(pkg);
      expect(await env!.replanIfContainersAppeared(pkg)).toBe(false);
      expect(derivations.count).toBe(0);
      expect(refusedNames(pkg)).toEqual(["missing"]);

      await createSchema();
      // A recent check is reused: a poll costs one read per window.
      expect(await env!.replanIfContainersAppeared(pkg)).toBe(false);
      (pkg as unknown as { containerRecheck: undefined }).containerRecheck =
         undefined;
      expect(await env!.replanIfContainersAppeared(pkg)).toBe(true);
      expect(derivations.count).toBe(1);
      expect(
         Object.values(pkg.getBuildPlan()?.sources ?? {})
            .map((s) => s.name)
            .sort(),
      ).toEqual(["missing", "placed"]);
      // Nothing refused so is left: no read, no derivation.
      (pkg as unknown as { containerRecheck: undefined }).containerRecheck =
         undefined;
      expect(await env!.replanIfContainersAppeared(pkg)).toBe(false);
      expect(derivations.count).toBe(1);
   });

   it("re-derives before a rebind from the store binds what another copy built", async () => {
      const pkg = await loaded();
      await createSchema();
      const derivations = countDerivations(pkg);
      await env!.rebindPackageFromStore(PKG, async () => ({ database: {} }));
      expect(derivations.count).toBe(1);
      expect(refusedNames(pkg)).toEqual([]);
   });
   it("bounds a request's wait for the re-derivation, as a 503 to retry", async () => {
      const pkg = await loaded();
      await createSchema();
      // A re-derivation that does not finish within the request's wait.
      pkg.refreshBuildPlan = () => new Promise<boolean>(() => {});
      const err = await pkg
         .replanIfContainersAppeared({ waitMs: 50 })
         .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(BuildPlanRefreshingError);
   });

   it("a bind reads the container again rather than reuse a recent not-found", async () => {
      const pkg = await loaded();
      // A check from before the schema existed, recent enough to reuse.
      expect(await env!.replanIfContainersAppeared(pkg)).toBe(false);
      await createSchema();
      const derivations = countDerivations(pkg);
      await env!.rebindPackageFromStore(PKG, async () => ({ database: {} }));
      expect(derivations.count).toBe(1);
      expect(refusedNames(pkg)).toEqual([]);
   });
   it("bounds a request's wait at BUILD_PLAN_REFRESH_WAIT_MS and passes its 503 through", async () => {
      const pkg = await loaded();
      let seen: { waitMs?: number } | undefined;
      pkg.replanIfContainersAppeared = async (options) => {
         seen = options;
         throw new BuildPlanRefreshingError("being re-derived");
      };
      const err = await env!
         .replanIfContainersAppeared(pkg, { bounded: true })
         .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(BuildPlanRefreshingError);
      expect(seen?.waitMs).toBe(BUILD_PLAN_REFRESH_WAIT_MS);
      // Any other failure never fails the caller: it reads as no re-derivation.
      pkg.replanIfContainersAppeared = async () => {
         throw new Error("catalog unreachable");
      };
      expect(
         await env!.replanIfContainersAppeared(pkg, { bounded: true }),
      ).toBe(false);
   });
});
