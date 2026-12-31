// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { DuckDBConnection } from "./duckdb/DuckDBConnection";
import { MaterializationRepository } from "./duckdb/MaterializationRepository";
import {
   createRunLeasePolicy,
   LEASE_VALIDITY_MS,
   RunLeasePolicy,
} from "./duckdb/run_lease";
import { LEASE_SWEEP_INTERVAL_MS, StorageManager } from "./StorageManager";
import { materializationLeases } from "./migrations/0020_materialization_leases";

/** A policy on a clock the spec moves, so nothing sleeps. */
function policyAt(
   clock: { ms: number },
   overrides: Partial<RunLeasePolicy> = {},
): RunLeasePolicy {
   return createRunLeasePolicy({
      hostname: "host-a",
      pid: 100,
      bootId: "boot-1",
      now: () => clock.ms,
      ...overrides,
   });
}

let dir: string;
let dbPath: string;
const managers: StorageManager[] = [];

beforeEach(() => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "run-lease-"));
   dbPath = path.join(dir, "publisher.db");
});

afterEach(async () => {
   for (const m of managers.splice(0)) await m.close();
   fs.rmSync(dir, { recursive: true, force: true });
});

/** A manager whose sweep timer is the returned `tick`. */
async function open(
   policy: RunLeasePolicy,
): Promise<{ manager: StorageManager; tick: () => Promise<void> }> {
   let fn: (() => Promise<void>) | undefined;
   const manager = new StorageManager(
      { type: "duckdb", duckdb: { path: dbPath } },
      {
         policy,
         every: (ms, f) => {
            expect(ms).toBe(LEASE_SWEEP_INTERVAL_MS);
            fn = f;
            return () => {
               fn = undefined;
            };
         },
      },
   );
   managers.push(manager);
   await manager.initialize();
   return {
      manager,
      // Resolves once the tick has settled: nothing waits on a guess.
      tick: async () => {
         await fn?.();
      },
   };
}

async function newEnvironment(manager: StorageManager): Promise<string> {
   const env = await manager.getRepository().createEnvironment({
      name: "env",
      path: "/tmp/env",
      description: undefined,
      metadata: undefined,
   } as never);
   return env.id;
}

describe("a run's lease", () => {
   it("shows a run the sweep failed as failed in the next run-history read, not the history cached before the sweep", async () => {
      const clock = { ms: Date.parse("2030-01-01T00:00:00Z") };
      const { manager, tick } = await open(policyAt(clock));
      const repo = manager.getRepository();
      const envId = await newEnvironment(manager);
      const hung = await repo.createMaterialization(envId, "pkg");
      const before = await repo.listRunHistory!(envId, "pkg");
      expect(before.find((run) => run.id === hung.id)?.status).toBe("PENDING");

      clock.ms += LEASE_VALIDITY_MS + 1_000;
      await tick();

      const after = await repo.listRunHistory!(envId, "pkg");
      expect(after.find((run) => run.id === hung.id)?.status).toBe("FAILED");
   });

   it("fails a run whose heartbeat stopped once its lease expired, and the slot takes a new run without a restart", async () => {
      const clock = { ms: Date.parse("2030-01-01T00:00:00Z") };
      const { manager, tick } = await open(policyAt(clock));
      const repo = manager.getRepository();
      const envId = await newEnvironment(manager);
      const hung = await repo.createMaterialization(envId, "pkg");
      expect(hung.leaseOwner).toBe("host-a:100:boot-1");
      expect(hung.leaseExpiresAt?.getTime()).toBe(clock.ms + LEASE_VALIDITY_MS);
      await expect(repo.createMaterialization(envId, "pkg")).rejects.toThrow();

      clock.ms += LEASE_VALIDITY_MS + 1_000;
      await tick();

      const failed = await repo.getMaterializationById(hung.id);
      expect(failed?.status).toBe("FAILED");
      expect(failed?.error).toContain("lease");
      const next = await repo.createMaterialization(envId, "pkg");
      expect(next.status).toBe("PENDING");
   });

   it("never fails a run whose lease is fresh, and a renewal keeps it fresh", async () => {
      const clock = { ms: Date.parse("2030-01-01T00:00:00Z") };
      const { manager, tick } = await open(policyAt(clock));
      const repo = manager.getRepository();
      const envId = await newEnvironment(manager);
      const live = await repo.createMaterialization(envId, "pkg");

      clock.ms += LEASE_VALIDITY_MS - 1_000;
      await tick();
      expect((await repo.getMaterializationById(live.id))?.status).toBe(
         "PENDING",
      );

      // Renewed at 119 s, so it is still valid at 200 s.
      expect(await repo.renewMaterializationLease(live.id)).toBe(true);
      clock.ms += 80_000;
      await tick();
      expect((await repo.getMaterializationById(live.id))?.status).toBe(
         "PENDING",
      );
   });

   it("does not renew a lease for a run that is no longer active", async () => {
      const clock = { ms: Date.parse("2030-01-01T00:00:00Z") };
      const { manager } = await open(policyAt(clock));
      const repo = manager.getRepository();
      const envId = await newEnvironment(manager);
      const run = await repo.createMaterialization(envId, "pkg");
      await repo.updateMaterialization(run.id, { status: "CANCELLED" });
      expect(await repo.renewMaterializationLease(run.id)).toBe(false);
   });

   describe("the sweep at store open", () => {
      async function leave(
         owner: Partial<RunLeasePolicy>,
      ): Promise<{ runId: string; envId: string }> {
         const clock = { ms: Date.now() };
         const first = await open(policyAt(clock, owner));
         const envId = await newEnvironment(first.manager);
         const run = await first.manager
            .getRepository()
            .createMaterialization(envId, "pkg");
         await first.manager.close();
         return { runId: run.id, envId };
      }

      async function statusAfterReopen(
         runId: string,
         second: Partial<RunLeasePolicy>,
      ): Promise<string | undefined> {
         const { manager } = await open(
            policyAt({ ms: Date.now() }, { bootId: "boot-2", ...second }),
         );
         return (await manager.getRepository().getMaterializationById(runId))
            ?.status;
      }

      it("fails a fresh lease held by another process of this host, or by another host: one process opens a store", async () => {
         const other = await leave({ pid: 200, bootId: "other" });
         expect(await statusAfterReopen(other.runId, {})).toBe("FAILED");
         await managers.pop()!.close();
         // Another host's, as when the store comes back in a replaced
         // container or pod with a new hostname.
         fs.rmSync(dbPath);
         const away = await leave({ hostname: "host-b", pid: 100 });
         expect(await statusAfterReopen(away.runId, {})).toBe("FAILED");
      });

      it("leaves this boot's own run when the sweep is retried after the process started it", async () => {
         const { manager } = await open(policyAt({ ms: Date.now() }));
         const envId = await newEnvironment(manager);
         const repository = manager.getRepository();
         const run = await repository.createMaterialization(envId, "pkg");
         const settled = await new MaterializationRepository(
            manager.getDuckDbConnection(),
            policyAt({ ms: Date.now() }),
         ).failInterrupted("Interrupted");
         expect(settled.map((r) => r.id)).not.toContain(run.id);
         expect((await repository.getMaterializationById(run.id))?.status).toBe(
            "PENDING",
         );
      });

      it("fails a fresh lease from an earlier boot of this pid", async () => {
         const earlier = await leave({ pid: 100, bootId: "boot-1" });
         expect(await statusAfterReopen(earlier.runId, { pid: 100 })).toBe(
            "FAILED",
         );
      });

      it("fails a lease that expired, whoever held it", async () => {
         const clock = { ms: Date.parse("2030-01-01T00:00:00Z") };
         const first = await open(
            policyAt(clock, { hostname: "host-b", pid: 100 }),
         );
         const envId = await newEnvironment(first.manager);
         const run = await first.manager
            .getRepository()
            .createMaterialization(envId, "pkg");
         await first.manager.close();
         clock.ms += LEASE_VALIDITY_MS + 1;
         const { manager } = await open(
            policyAt(clock, { bootId: "boot-2", pid: 300 }),
         );
         expect(
            (await manager.getRepository().getMaterializationById(run.id))
               ?.status,
         ).toBe("FAILED");
      });
   });

   it("opens a store from the release before the lease columns, applies their migration, and still settles its interrupted runs", async () => {
      const first = await open(policyAt({ ms: Date.now() }));
      const envId = await newEnvironment(first.manager);
      await first.manager.close();

      // The store as a release without leases wrote it.
      const old = new DuckDBConnection(dbPath);
      await old.initialize();
      // DuckDB refuses to alter a table that has an index: take them off,
      // drop the columns, put them back.
      await old.run("DROP INDEX idx_materializations_active_key");
      await old.run("DROP INDEX idx_materializations_environment_package");
      await old.run("ALTER TABLE materializations DROP COLUMN lease_owner");
      await old.run(
         "ALTER TABLE materializations DROP COLUMN lease_expires_at",
      );
      await old.run(
         "CREATE INDEX idx_materializations_environment_package ON materializations(environment_id, package_name)",
      );
      await old.run(
         "CREATE UNIQUE INDEX idx_materializations_active_key ON materializations(active_key)",
      );
      // And its ledger, which ends before the lease migration.
      await old.run(
         `DELETE FROM schema_migrations WHERE version = ${materializationLeases.id}`,
      );
      await old.run(
         `INSERT INTO materializations (id, environment_id, package_name, status, active_key, created_at, updated_at)
          VALUES ('old-run', ?, 'pkg', 'PENDING', ?, now(), now())`,
         [envId, `${envId}|pkg`],
      );
      await old.close();

      const { manager } = await open(policyAt({ ms: Date.now() }));
      const run = await manager
         .getRepository()
         .getMaterializationById("old-run");
      expect(run?.status).toBe("FAILED");
      expect(run?.leaseOwner).toBeNull();
      expect(run?.leaseExpiresAt).toBeNull();
      // And the slot is free for a leased run.
      const next = await manager
         .getRepository()
         .createMaterialization(envId, "pkg");
      expect(next.leaseOwner).toBe("host-a:100:boot-1");
   });

   it("stops once another process has taken the store, and tells every listener, a late one too", async () => {
      const { manager, tick } = await open(
         policyAt({ ms: Date.parse("2030-01-01T00:00:00Z") }),
      );
      const heard: string[] = [];
      manager.onStoreTakenOver(() => heard.push("first"));
      manager.onStoreTakenOver(() => heard.push("second"));
      const sweep = spyOn(MaterializationRepository.prototype, "failExpired");
      try {
         await tick();
         expect(sweep).toHaveBeenCalledTimes(1);
         // As the Postgres driver reports it.
         (manager as unknown as { storeTakenOver(): void }).storeTakenOver();
         await tick();
         expect(sweep).toHaveBeenCalledTimes(1);
         manager.onStoreTakenOver(() => heard.push("late"));
         expect(heard).toEqual(["first", "second", "late"]);
      } finally {
         sweep.mockRestore();
      }
   });

   it("lets the periodic sweep free the slots when the open-time sweep failed", async () => {
      const clock = { ms: Date.parse("2030-01-01T00:00:00Z") };
      const first = await open(policyAt(clock));
      const envId = await newEnvironment(first.manager);
      const run = await first.manager
         .getRepository()
         .createMaterialization(envId, "pkg");
      await first.manager.close();

      const sweep = spyOn(
         MaterializationRepository.prototype,
         "failInterrupted",
      );
      sweep.mockImplementationOnce(() => Promise.reject(new Error("boom")));
      const second = await open(policyAt(clock, { bootId: "boot-2" }));
      const repo = second.manager.getRepository();
      expect((await repo.getMaterializationById(run.id))?.status).toBe(
         "PENDING",
      );
      await expect(repo.createMaterialization(envId, "pkg")).rejects.toThrow();

      await second.tick();
      sweep.mockRestore();

      expect((await repo.getMaterializationById(run.id))?.status).toBe(
         "FAILED",
      );
      await repo.createMaterialization(envId, "pkg");
   });
});
