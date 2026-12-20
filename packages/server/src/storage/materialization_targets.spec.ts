// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The `materialization_targets` table (migration 0032) through the repository,
// on DuckDB always and on Postgres when PUBLISHER_TEST_POSTGRES_URL names a
// superuser URL (the spec creates a database of its own and drops it): a
// run's targets, each phase written over the row before it, and the rows
// going with their run's record.

import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { Client } from "pg";
import { toApiTarget } from "./mappers/run";
import { StorageManager } from "./StorageManager";
import type {
   MaterializationTargetWrite,
   ResourceRepository,
} from "./DatabaseInterface";

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

/** The behaviour both stores share, against a fresh store from `open`. */
function targetsBehave(open: () => Promise<ResourceRepository>): void {
   async function runOf(repo: ResourceRepository) {
      const env = await repo.createEnvironment({
         name: `env-${Math.random().toString(36).slice(2, 8)}`,
         path: "/tmp/env",
      });
      const run = await repo.createMaterialization(env.id, "pkg");
      return { env, run };
   }

   function planned(
      materializationId: string,
      environmentId: string,
      sourceEntityId: string,
      physicalTableName = `t_${sourceEntityId}`,
   ): MaterializationTargetWrite {
      return {
         materializationId,
         environmentId,
         sourceEntityId,
         physicalTableName,
         phase: "planned",
         kind: "stored",
         address: sourceEntityId,
         generation: 3,
         statementHandles: { connectionName: "warehouse" },
      };
   }

   it("records a run's planned targets, then each phase over the row, keeping what a phase left out", async () => {
      const repo = await open();
      const { env, run } = await runOf(repo);
      await repo.writeMaterializationTargets([
         planned(run.id, env.id, "a"),
         planned(run.id, env.id, "b"),
      ]);
      const key = {
         materializationId: run.id,
         environmentId: env.id,
         sourceEntityId: "a",
         physicalTableName: "t_a",
      };
      await repo.writeMaterializationTarget({
         ...key,
         phase: "building",
         stagingTableName: "t_a_aaaaaaaaaaaa_g3",
      });
      await repo.writeMaterializationTarget({
         ...key,
         phase: "swapped",
         entry: { sourceEntityId: "a", generation: 3 },
      });

      const targets = await repo.listMaterializationTargets(run.id);
      expect(targets.map((t) => [t.sourceEntityId, t.phase])).toEqual([
         ["a", "swapped"],
         ["b", "planned"],
      ]);
      expect(targets[0]).toMatchObject({
         kind: "stored",
         address: "a",
         generation: 3,
         physicalTableName: "t_a",
         stagingTableName: "t_a_aaaaaaaaaaaa_g3",
         statementHandles: { connectionName: "warehouse" },
         entry: { sourceEntityId: "a", generation: 3 },
         deltaRange: null,
      });
      expect(targets[0].updatedAt).toBeInstanceOf(Date);
   });

   it("keeps two tables a host named for one source entity apart", async () => {
      const repo = await open();
      const { env, run } = await runOf(repo);
      await repo.writeMaterializationTargets([
         planned(run.id, env.id, "a", "first"),
         planned(run.id, env.id, "a", "second"),
      ]);
      await repo.writeMaterializationTarget({
         materializationId: run.id,
         environmentId: env.id,
         sourceEntityId: "a",
         physicalTableName: "second",
         phase: "failed",
      });
      expect(
         (await repo.listMaterializationTargets(run.id)).map((t) => [
            t.physicalTableName,
            t.phase,
         ]),
      ).toEqual([
         ["first", "planned"],
         ["second", "failed"],
      ]);
   });

   it("keeps a settle recorded as parked, with what it owes, answered on the wire as swapping (#2808)", async () => {
      const repo = await open();
      const { env, run } = await runOf(repo);
      await repo.writeMaterializationTargets([planned(run.id, env.id, "a")]);
      const key = {
         materializationId: run.id,
         environmentId: env.id,
         sourceEntityId: "a",
         physicalTableName: "t_a",
      };
      await repo.writeMaterializationTarget({
         ...key,
         phase: "parked",
         owes: ["t_a_rparked", "t_a_obackup"],
      });
      const [parked] = await repo.listMaterializationTargets(run.id);
      expect([parked.phase, parked.owes]).toEqual([
         "parked",
         ["t_a_rparked", "t_a_obackup"],
      ]);
      expect(
         (
            await repo.listOwingMaterializationTargets({
               environmentId: env.id,
               physicalTableName: "t_a",
            })
         ).map((t) => t.phase),
      ).toEqual(["parked"]);
      expect(toApiTarget(parked)).toMatchObject({
         phase: "swapping",
         owes: ["t_a_rparked", "t_a_obackup"],
      });
      // Cleared: back to the phase it was in, owing nothing.
      await repo.writeMaterializationTarget({
         ...key,
         phase: "planned",
         owes: [],
      });
      const [cleared] = await repo.listMaterializationTargets(run.id);
      expect([cleared.phase, cleared.owes]).toEqual(["planned", []]);
   });

   it("refuses a phase for a target the run never planned, writing nothing", async () => {
      const repo = await open();
      const { env, run } = await runOf(repo);
      await expect(
         repo.writeMaterializationTarget({
            materializationId: run.id,
            environmentId: env.id,
            sourceEntityId: "never",
            physicalTableName: "t_never",
            phase: "building",
         }),
      ).rejects.toThrow(/No target never/);
      expect(await repo.listMaterializationTargets(run.id)).toEqual([]);
   });

   it("deletes a run's targets with its record, and an environment's with it", async () => {
      const repo = await open();
      const { env, run } = await runOf(repo);
      const other = await repo.createMaterialization(env.id, "pkg-2");
      await repo.writeMaterializationTargets([
         planned(run.id, env.id, "a"),
         planned(other.id, env.id, "b"),
      ]);
      await repo.deleteMaterialization(run.id);
      expect(await repo.listMaterializationTargets(run.id)).toEqual([]);
      expect(await repo.listMaterializationTargets(other.id)).toHaveLength(1);

      await repo.deleteEnvironment(env.id);
      expect(await repo.listMaterializationTargets(other.id)).toEqual([]);
   });
}

describe("materialization targets (DuckDB)", () => {
   const managers: StorageManager[] = [];
   afterEach(async () => {
      for (const m of managers.splice(0)) await m.close();
   });
   targetsBehave(async () => {
      const sm = new StorageManager({
         type: "duckdb",
         duckdb: { path: ":memory:" },
      });
      managers.push(sm);
      await sm.initialize();
      return sm.getRepository();
   });
});

describe.skipIf(!PG_URL)("materialization targets (Postgres)", () => {
   const database = `targets_spec_${Date.now()}`;
   let postgresUrl: string;
   const managers: StorageManager[] = [];
   const dirs: string[] = [];

   async function admin(sql: string): Promise<void> {
      const c = new Client({ connectionString: PG_URL });
      await c.connect();
      try {
         await c.query(sql);
      } finally {
         await c.end();
      }
   }

   beforeAll(async () => {
      await admin(`CREATE DATABASE ${database}`);
      const url = new URL(PG_URL!);
      url.pathname = `/${database}`;
      postgresUrl = url.toString();
   });

   afterEach(async () => {
      for (const m of managers.splice(0)) await m.close();
   });

   afterAll(async () => {
      await admin(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`);
      for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
   });

   targetsBehave(async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "targets-pg-"));
      dirs.push(dir);
      const sm = new StorageManager({
         type: "duckdb",
         duckdb: { path: path.join(dir, "publisher.db") },
         postgresUrl,
      });
      managers.push(sm);
      await sm.initialize();
      return sm.getRepository();
   });
});
