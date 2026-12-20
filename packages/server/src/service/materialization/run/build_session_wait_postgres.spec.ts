// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as path from "path";
import { __setPackageLoadPoolForTests } from "../../package/load/package_load_pool";
import type {
   Materialization,
   ResourceRepository,
} from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../test_helpers/temp_storage";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";
import { Environment } from "../../environment/environment";
import { buildSessionWaitUntil } from "./build_session_wait";
import { MaterializationService } from "./materialization_service";

/**
 * More builds on one Postgres connection than its `build` pool holds: the
 * ones past the pool wait for a build to finish and are admitted, rather
 * than failing CONNECTION_POOL_EXHAUSTED after the interactive
 * `sessions.waitMs`. Three packages share the environment's connection
 * (`build` pool 2), each building a table whose statement runs 3 s, past a
 * 1 s `sessions.waitMs`. Gated on PUBLISHER_TEST_POSTGRES_URL.
 */

const URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e1";
const SUFFIX = Math.random().toString(36).slice(2, 8);
const TARGET = `bsw_${SUFFIX}`;
const PKGS = ["pa", "pb", "pc"];

const model = (pkg: string) => `##! experimental.persistence
source: slow is warehouse.sql("""select 1 as x from pg_sleep(3)""")

#(materialize) name="${TARGET}.t_${pkg}"
source: t is slow -> { group_by: x }
`;

describe("buildSessionWaitUntil", () => {
   it("waits as long as a build statement may run, and the longest timer with none", () => {
      const restore = installSettings({
         env: { PUBLISHER_SESSIONS_BUILD_STATEMENT_TIMEOUT_MS: "120000" },
      }).restore;
      try {
         const wait = buildSessionWaitUntil() - performance.now();
         expect(wait).toBeGreaterThan(119_000);
         expect(wait).toBeLessThanOrEqual(120_000);
      } finally {
         restore();
      }
      const none = installSettings({
         env: { PUBLISHER_SESSIONS_BUILD_STATEMENT_TIMEOUT_MS: "0" },
      }).restore;
      try {
         expect(buildSessionWaitUntil() - performance.now()).toBeGreaterThan(
            2_000_000_000,
         );
      } finally {
         none();
      }
   });
});

describe.skipIf(!URL)("builds past a Postgres connection's build pool", () => {
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restore: () => void;

   async function sql(text: string) {
      const { Client } = await import("pg");
      const c = new Client({ connectionString: URL });
      await c.connect();
      try {
         return (await c.query(text)).rows;
      } finally {
         await c.end();
      }
   }

   beforeAll(async () => {
      restore = installSettings({
         env: { PUBLISHER_SESSIONS_WAIT_MS: "1000" },
      }).restore;
      await __setPackageLoadPoolForTests(null);
      ({ root, envPath, db, repo } = await openTempStorage("bsw-", {
         id: "env-1",
         name: ENV,
      }));
      await sql(`CREATE SCHEMA IF NOT EXISTS ${TARGET}`);
      for (const p of PKGS) {
         writePackageFiles(
            path.join(envPath, p),
            { "model.malloy": model(p) },
            { manifest: { name: p, description: "fixture" } },
         );
      }
      env = await Environment.create(ENV, envPath, [
         {
            name: "warehouse",
            type: "postgres",
            postgresConnection: { connectionString: URL },
         } as never,
      ]);
      for (const p of PKGS) await env.addPackage(p);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
   }, 120_000);

   afterAll(async () => {
      await sql(`DROP SCHEMA IF EXISTS ${TARGET} CASCADE`).catch(() => {});
      await env.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restore();
      await __setPackageLoadPoolForTests(null);
   });

   it("admits the build past the pool once a build finishes", async () => {
      const created = await Promise.all(
         PKGS.map((p) =>
            service.createMaterialization(ENV, p, {
               forceRefresh: true,
               trigger: "scheduler",
            }),
         ),
      );
      const running = (
         service as unknown as { runningAbortControllers: Map<string, unknown> }
      ).runningAbortControllers;
      const deadline = Date.now() + 60_000;
      while (created.some((c) => running.has(c.id))) {
         if (Date.now() > deadline) throw new Error("runs never settled");
         await new Promise((r) => setTimeout(r, 50));
      }
      const settled: (Materialization | null)[] = [];
      for (const c of created) {
         settled.push(await repo.getMaterializationById(c.id));
      }
      expect(settled.map((m) => [m?.packageName, m?.status, m?.error])).toEqual(
         PKGS.map((p) => [p, "MANIFEST_FILE_READY", null]),
      );
   }, 90_000);

   it("ends a stopped build's queued wait at once, and leaves the builds holding the pool to commit (#2786)", async () => {
      const running = (
         service as unknown as { runningAbortControllers: Map<string, unknown> }
      ).runningAbortControllers;
      const create = (p: string) =>
         service.createMaterialization(ENV, p, {
            forceRefresh: true,
            trigger: "scheduler",
         });
      // Two builds hold the `build` pool's two sessions for 3 s each.
      const holding = [await create("pa"), await create("pb")];
      await new Promise((r) => setTimeout(r, 500));
      const queued = await create("pc");
      await new Promise((r) => setTimeout(r, 300));
      const stoppedAt = Date.now();
      await service.stopMaterialization(ENV, "pc", queued.id);
      const deadline = Date.now() + 60_000;
      while (running.has(queued.id)) {
         if (Date.now() > deadline) throw new Error("the run never settled");
         await new Promise((r) => setTimeout(r, 20));
      }
      // Before the holders' statements end: its wait, not a session, ended it.
      expect(Date.now() - stoppedAt).toBeLessThan(1_500);
      expect((await repo.getMaterializationById(queued.id))?.status).toBe(
         "CANCELLED",
      );
      while (holding.some((c) => running.has(c.id))) {
         if (Date.now() > deadline) throw new Error("runs never settled");
         await new Promise((r) => setTimeout(r, 50));
      }
      for (const c of holding) {
         expect((await repo.getMaterializationById(c.id))?.status).toBe(
            "MANIFEST_FILE_READY",
         );
      }
   }, 90_000);
});
