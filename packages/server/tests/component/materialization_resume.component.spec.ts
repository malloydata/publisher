// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A standalone run resumed on boot (run_resume.ts), through a real
 * Environment and MaterializationService on DuckDB. A run interrupted part
 * way is made as the store's sweep leaves one: FAILED as interrupted, its
 * targets as the repair leaves them.
 *
 * - the resume keeps the table the interrupted run swapped into place
 *   (`reused: "resumed"`, the same generation, its rows untouched), builds
 *   the rest, and commits; the two runs name each other;
 * - a kept table rebuilt or dropped since is built again, at a new
 *   generation, and a kept table over it is built again too;
 * - a host-instructed run is never resumed, and a resume interrupted in turn
 *   is not resumed again (`RUN_INTERRUPTED_REPEATEDLY`, not retryable);
 * - off (`materialization.resumeOnBoot=false`), nothing is resumed.
 */

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import {
   INTERRUPTED_RUN_ERROR,
   INTERRUPTED_RUN_METADATA,
   type Materialization,
   type ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";
import {
   runToSettled,
   serviceOverEnvironment,
} from "../../src/test_helpers/materialization_service_harness";

setDefaultTimeout(120_000);

const ENV = "e1";
const PKG = "pkg";

const MODEL = `##! experimental.persistence
#(materialize) name="kept_t"
source: kept is duckdb.sql("""SELECT random() AS r""")

#(materialize) name="rest_t"
source: rest is duckdb.sql("""SELECT random() AS r""")
`;

type Row = Record<string, unknown>;
type Entry = Record<string, unknown> & {
   sourceName: string;
   generation?: number;
   reused?: string;
   builtAt?: string;
};

describe("a standalone run resumed on boot", () => {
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

   const value = async (table: string) =>
      (await sql(`SELECT r FROM ${table}`))[0]?.r as number;

   beforeEach(async () => {
      restore = installSettings({ env: {} }).restore;
      await __setPackageLoadPoolForTests(null);
      ({ root, envPath, db, repo } = await openTempStorage("mz-resume-", {
         id: "env-1",
         name: ENV,
      }));
      writePackageFiles(
         path.join(envPath, PKG),
         { "m.malloy": `source: none is duckdb.sql("SELECT 1 AS a")\n` },
         { manifest: { name: PKG, description: "fixture" } },
      );
      env = await Environment.create(ENV, envPath, []);
      await env.addPackage(PKG);
      fs.writeFileSync(path.join(envPath, PKG, "m.malloy"), MODEL);
      await env.getPackage(parsePackageName(PKG), true);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
      service.configureResume({ enabled: true });
   });

   afterEach(async () => {
      service?.resumer.stop();
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage({ db, root });
      restore?.();
      await __setPackageLoadPoolForTests(null);
   });

   const entryOf = (m: Materialization, name: string): Entry =>
      Object.values(
         (m.manifest as { entries: Record<string, Entry> }).entries,
      ).find((e) => e.sourceName === name)!;

   /**
    * Make `run` what the store's sweep and the standalone repair leave of a
    * run interrupted once `kept_t` was swapped in and while `rest_t` was
    * building: FAILED as interrupted, no manifest, `rest_t`'s target failed.
    */
   async function interrupt(run: Materialization): Promise<void> {
      for (const t of await repo.listMaterializationTargets(run.id)) {
         if (t.physicalTableName === "kept_t") continue;
         await repo.writeMaterializationTarget({
            materializationId: t.materializationId,
            environmentId: t.environmentId,
            sourceEntityId: t.sourceEntityId,
            physicalTableName: t.physicalTableName,
            phase: "failed",
         });
      }
      await repo.updateMaterialization(run.id, {
         status: "FAILED",
         error: INTERRUPTED_RUN_ERROR,
         manifest: null,
         completedAt: new Date(),
         metadata: { ...(run.metadata ?? {}), ...INTERRUPTED_RUN_METADATA },
      });
   }

   /** The runs of the package, newest first. */
   const runs = () => repo.listMaterializations("env-1", PKG);

   /** Resume what the package owes, and wait for the resume to settle. */
   async function resume(): Promise<Materialization | undefined> {
      const before = new Set((await runs()).map((m) => m.id));
      await service.resumer.resumePackage(ENV, PKG);
      const created = (await runs()).find((m) => !before.has(m.id));
      if (!created) return undefined;
      const deadline = Date.now() + 60_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status) &&
            service.runsInFlight === 0
         ) {
            return m;
         }
         if (Date.now() > deadline) throw new Error("resume never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   it("keeps the table the interrupted run swapped in, builds the rest, and commits", async () => {
      await runToSettled(service, repo, ENV, PKG, 60_000, {
         forceRefresh: true,
      });
      const interrupted = await runToSettled(service, repo, ENV, PKG, 60_000, {
         forceRefresh: true,
      });
      const keptGeneration = entryOf(interrupted, "kept").generation;
      const keptBuiltAt = entryOf(interrupted, "kept").builtAt;
      const keptValue = await value("kept_t");
      const restValue = await value("rest_t");
      await interrupt(interrupted);

      const resumed = await resume();
      expect(resumed?.status).toBe("MANIFEST_FILE_READY");
      expect(resumed!.metadata?.resumeOf).toBe(interrupted.id);
      expect(
         (await repo.getMaterializationById(interrupted.id))!.metadata
            ?.resumedBy,
      ).toBe(resumed!.id);
      // Kept: its rows, its generation and when it was built.
      const kept = entryOf(resumed!, "kept");
      expect(kept.reused).toBe("resumed");
      expect(kept.generation).toBe(keptGeneration);
      expect(kept.builtAt).toBe(keptBuiltAt);
      expect(await value("kept_t")).toBe(keptValue);
      // Built again.
      expect(entryOf(resumed!, "rest").reused).toBeUndefined();
      expect(await value("rest_t")).not.toBe(restValue);
      // The resume records the kept table as its own, swapped.
      const own = await repo.listMaterializationTargets(resumed!.id);
      expect(own.find((t) => t.physicalTableName === "kept_t")?.phase).toBe(
         "swapped",
      );
      // Decided: a second load resumes nothing more.
      expect(await resume()).toBeUndefined();
   });

   it("builds again a kept table dropped since", async () => {
      await runToSettled(service, repo, ENV, PKG, 60_000, {
         forceRefresh: true,
      });
      const interrupted = await runToSettled(service, repo, ENV, PKG, 60_000, {
         forceRefresh: true,
      });
      await interrupt(interrupted);
      await sql("DROP TABLE kept_t");
      const resumed = await resume();
      expect(resumed?.status).toBe("MANIFEST_FILE_READY");
      expect(entryOf(resumed!, "kept").reused).toBeUndefined();
      expect(typeof (await value("kept_t"))).toBe("number");
   });

   it("builds a dropped upstream of a kept chain at a new generation, and the table over it again", async () => {
      // A chain: `b` reads `a`'s table.
      fs.writeFileSync(
         path.join(envPath, PKG, "m.malloy"),
         `##! experimental.persistence
#(materialize) name="chain_a"
source: a is duckdb.sql("""SELECT random() AS r""")

#(materialize) name="chain_b"
source: b is a -> { select: r }
`,
      );
      await env.getPackage(parsePackageName(PKG), true);
      await runToSettled(service, repo, ENV, PKG, 60_000, {
         forceRefresh: true,
      });
      const interrupted = await runToSettled(service, repo, ENV, PKG, 60_000, {
         forceRefresh: true,
      });
      const aGeneration = entryOf(interrupted, "a").generation!;
      // Interrupted after both tables were swapped in, before its manifest.
      await repo.updateMaterialization(interrupted.id, {
         status: "FAILED",
         error: INTERRUPTED_RUN_ERROR,
         manifest: null,
         completedAt: new Date(),
         metadata: {
            ...(interrupted.metadata ?? {}),
            ...INTERRUPTED_RUN_METADATA,
         },
      });
      // `a`'s table is gone (an in-memory sandbox loses its tables on restart).
      await sql("DROP TABLE chain_a");
      // Every write record a run's metadata is given.
      const recorded: {
         id: string;
         writes: { physicalTableName: string; generation?: number }[];
      }[] = [];
      const update = repo.updateMaterialization.bind(repo);
      repo.updateMaterialization = (id, patch) => {
         const writes = (patch as { metadata?: { writes?: [] } }).metadata
            ?.writes;
         if (writes) recorded.push({ id, writes });
         return update(id, patch);
      };

      const resumed = await resume();
      expect(resumed?.status).toBe("MANIFEST_FILE_READY");
      // `a` built again, at a generation never minted before.
      const a = entryOf(resumed!, "a");
      expect(a.reused).toBeUndefined();
      expect(a.generation).toBe(aGeneration + 1);
      // `b` built again over it, not kept over the table that is gone.
      const b = entryOf(resumed!, "b") as Entry & {
         builtFrom?: { generation?: number }[];
      };
      expect(b.reused).toBeUndefined();
      expect(b.builtFrom?.map((f) => f.generation)).toEqual([aGeneration + 1]);
      expect(await value("chain_b")).toBe(await value("chain_a"));

      // It recorded writing `a` at the new generation before building it,
      // as every write record is, so a resume interrupted once that table
      // swapped in still leaves the generation taken for the next run.
      expect(
         recorded
            .filter((r) => r.id === resumed!.id)
            .flatMap((r) => r.writes)
            .filter((w) => w.physicalTableName === "chain_a")
            .map((w) => w.generation),
      ).toContain(aGeneration + 1);
   });

   it("does not resume a resume interrupted in turn: RUN_INTERRUPTED_REPEATEDLY, not retryable", async () => {
      const interrupted = await runToSettled(service, repo, ENV, PKG, 60_000, {
         forceRefresh: true,
      });
      await interrupt(interrupted);
      const resumed = await resume();
      await interrupt(resumed!);
      expect(await resume()).toBeUndefined();
      const again = (await repo.getMaterializationById(resumed!.id))!;
      expect(again.metadata).toMatchObject({
         errorCode: "RUN_INTERRUPTED_REPEATEDLY",
         errorRetryable: false,
         resumeSkipped: "repeated",
      });
   });

   it("never resumes a host-instructed run: the host re-sends it", async () => {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const source = Object.values(pkg.getBuildPlan()!.sources).find(
         (s) => s.name === "kept",
      )!;
      const created = await service.createMaterialization(ENV, PKG, {
         buildInstructions: [
            {
               sourceEntityId: source.sourceEntityId,
               sourceID: source.sourceID,
               materializedTableId: "mt-kept",
               generation: 4,
               physicalTableName: "host_kept",
               realization: "COPY",
            },
         ],
      } as never);
      let host: Materialization | null = null;
      const deadline = Date.now() + 60_000;
      while (
         !host ||
         !["MANIFEST_FILE_READY", "FAILED"].includes(host.status) ||
         service.runsInFlight > 0
      ) {
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
         host = await repo.getMaterializationById(created.id);
      }
      await interrupt(host);
      expect(await resume()).toBeUndefined();
      expect(
         (await repo.getMaterializationById(host.id))!.metadata?.resumeSkipped,
      ).toBe("host_instructed");
   });

   it("resumes nothing when resume on boot is off", async () => {
      const interrupted = await runToSettled(service, repo, ENV, PKG, 60_000, {
         forceRefresh: true,
      });
      await interrupt(interrupted);
      service.configureResume({ enabled: false });
      expect(await resume()).toBeUndefined();
      const after = (await repo.getMaterializationById(interrupted.id))!;
      expect(after.metadata?.resumedBy).toBeUndefined();
      expect(after.metadata?.resumeSkipped).toBeUndefined();
   });
});
