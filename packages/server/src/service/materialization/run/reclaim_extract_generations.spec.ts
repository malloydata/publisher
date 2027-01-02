// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version's reclaim over a DuckLake destination on local files
 * (test_helpers/extract_lake.ts): the extract generations its own auto-runs
 * wrote are dropped and their snapshots expired, while a generation another
 * run still names, its snapshot included, is kept; a reclaim of anything
 * else keeps every extract table.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { Materialization } from "../../../storage/DatabaseInterface";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../../test_helpers/metrics_harness";
import { resetMaterializationTelemetryForTesting } from "../../../materialization_metrics";
import { tagCommitSql } from "../domain/extract_snapshots";
import type { ManifestEntry } from "../domain/types";
import { Reclaimer } from "./reclaimer";
import { backupNameOf } from "./build_table_names";
import { ownedTableMarkSql, ownedTableMarkStatement } from "./table_ownership";

const OLD = "orders__x0123456789abcdef";
const KEPT = "events__x0123456789abcdef";

let lake: FileLake;
let harness: MetricsHarness;

beforeEach(async () => {
   lake = await fileLake();
   harness = await startMetricsHarness();
   resetMaterializationTelemetryForTesting();
});

afterEach(async () => {
   lake.restore();
   resetMaterializationTelemetryForTesting();
   await harness.shutdown();
});

/** Commit `sql` as generation `generation` of `address`, marked as `owner`'s when given; its snapshot. */
async function commitGeneration(
   address: string,
   generation: number,
   sql: string,
   owner?: string,
): Promise<number> {
   const [row] = await lake.query(
      "BEGIN TRANSACTION",
      sql,
      ...(owner
         ? [
              ownedTableMarkStatement(
                 { destinationName: "lake", schema: "main" },
                 `${address}__g1`,
                 owner,
              ),
           ]
         : []),
      tagCommitSql("lake", address, generation),
      "COMMIT",
      "SELECT max(snapshot_id)::BIGINT AS s FROM ducklake_snapshots('lake')",
   );
   return Number(row.s);
}

function entry(
   address: string,
   generation: number,
   snapshot: number,
): ManifestEntry {
   return {
      sourceEntityId: address,
      physicalTableName: `${address}__g1`,
      connectionName: "pg",
      storageDestinationName: "lake",
      generation,
      extract: { target: `credible.${address}`, address, snapshot },
   } as ManifestEntry;
}

function run(
   id: string,
   version: string,
   entries: ManifestEntry[],
): Materialization {
   return {
      id,
      environmentId: "env-1",
      packageName: "pkg",
      version,
      status: "MANIFEST_FILE_READY",
      manifest: {
         entries: Object.fromEntries(
            entries.map((e, i) => [`${e.sourceEntityId}-${i}`, e]),
         ),
      },
      metadata: { mode: "auto", scope: "version" },
      mode: "auto",
      scope: "version",
      error: null,
      createdAt: new Date(),
      completedAt: new Date(),
   } as unknown as Materialization;
}

async function reclaim(runs: Materialization[], versionId: string) {
   const deleted: string[] = [];
   const environment = {
      getEnvironmentName: () => "e1",
      getLoadedPackages: () => [],
      getVersionService: () => null,
      peekVersion: () => undefined,
      getMalloyConnection: async () => undefined,
      getStorageDestination: () => lake.destination,
      getEnvironmentPath: () => lake.environmentPath,
      getApiConnection: () => ({ name: "pg", type: "postgres" }),
   };
   const reclaimer: Reclaimer = new Reclaimer({
      repository: () =>
         ({
            getEnvironmentByName: async () => ({ id: "env-1" }),
            listMaterializations: async () =>
               runs.filter((r) => !deleted.includes(r.id)),
            deleteMaterialization: async (id: string) => {
               deleted.push(id);
            },
            listVersionsByEnvironment: async () => [],
         }) as never,
      host: {} as never,
      lifecycle: {} as never,
      dropManifestEntries: (...args) => reclaimer.dropManifestEntries(...args),
   });
   await reclaimer.reclaimOwedNow(environment as never, "pkg", versionId);
   return deleted;
}

const snapshots = async () =>
   (
      (
         await lake.query(
            "SELECT list(snapshot_id::BIGINT ORDER BY snapshot_id) AS l FROM ducklake_snapshots('lake')",
         )
      )[0].l as unknown[]
   ).map(Number);

const tables = async () =>
   (
      ((
         await lake.query(
            "SELECT list(table_name ORDER BY table_name) AS l FROM duckdb_tables() WHERE database_name = 'lake'",
         )
      )[0].l as unknown[] | null) ?? []
   ).map(String);

describe("a version's reclaim of its extract generations", () => {
   it("drops its own generations' table and expires their snapshots, keeping another run's", async () => {
      const g1 = await commitGeneration(
         OLD,
         1,
         `CREATE TABLE lake.main.${OLD}__g1 AS SELECT 1::BIGINT AS id`,
      );
      const g2 = await commitGeneration(
         OLD,
         2,
         `INSERT INTO lake.main.${OLD}__g1 VALUES (2)`,
      );
      const kept = await commitGeneration(
         KEPT,
         1,
         `CREATE TABLE lake.main.${KEPT}__g1 AS SELECT 1::BIGINT AS id`,
      );
      const deleted = await reclaim(
         [
            run("r1", "1.0.0", [entry(OLD, 1, g1)]),
            run("r2", "1.0.0", [entry(OLD, 2, g2)]),
            run("r3", "2.0.0", [entry(KEPT, 1, kept)]),
         ],
         "1.0.0",
      );
      expect(deleted.sort()).toEqual(["r1", "r2"]);
      expect(await tables()).toEqual([`${KEPT}__g1`]);
      const left = await snapshots();
      expect(left).not.toContain(g1);
      expect(left).not.toContain(g2);
      expect(left).toContain(kept);
      // Counted under the one word for the place an extract lives.
      expect(
         await harness.collectCounter(
            "publisher_materialization_drop_tables_total",
            { outcome: "success", tier: "extract", occasion: "reclaim" },
         ),
      ).toBe(2);
      expect(
         await harness.collectCounter(
            "publisher_materialization_drop_tables_total",
            { tier: "storage" },
         ),
      ).toBe(0);
   });

   it("keeps a generation's table another run of the package still names", async () => {
      const g1 = await commitGeneration(
         OLD,
         1,
         `CREATE TABLE lake.main.${OLD}__g1 AS SELECT 1::BIGINT AS id`,
      );
      const deleted = await reclaim(
         [
            run("r1", "1.0.0", [entry(OLD, 1, g1)]),
            run("r2", "2.0.0", [entry(OLD, 1, g1)]),
         ],
         "1.0.0",
      );
      expect(deleted).toEqual(["r1"]);
      expect(await tables()).toEqual([`${OLD}__g1`]);
      expect(await snapshots()).toContain(g1);
   });

   it("keeps the snapshot of a generation it drops while another run names it for its own table", async () => {
      const shared = await commitGeneration(
         OLD,
         1,
         `CREATE TABLE lake.main.${OLD}__g1 AS SELECT 1::BIGINT AS id; ` +
            `CREATE TABLE lake.main.${KEPT}__g1 AS SELECT 1::BIGINT AS id`,
      );
      const own = await commitGeneration(
         OLD,
         2,
         `INSERT INTO lake.main.${OLD}__g1 VALUES (2)`,
      );
      await reclaim(
         [
            run("r1", "1.0.0", [entry(OLD, 1, shared)]),
            run("r2", "1.0.0", [entry(OLD, 2, own)]),
            run("r3", "2.0.0", [entry(KEPT, 1, shared)]),
         ],
         "1.0.0",
      );
      expect(await tables()).toEqual([`${KEPT}__g1`]);
      const left = await snapshots();
      expect(left).not.toContain(own);
      expect(left).toContain(shared);
   });

   for (const [who, owner, dropped] of [
      ["this package", "e1/pkg", true],
      ["another package", "e1/other", false],
   ] as const) {
      it(`${dropped ? "drops" : "keeps"} a generation marked as ${who}'s`, async () => {
         const g1 = await commitGeneration(
            OLD,
            1,
            `CREATE TABLE lake.main.${OLD}__g1 AS SELECT 1::BIGINT AS id`,
            owner,
         );
         await reclaim([run("r1", "1.0.0", [entry(OLD, 1, g1)])], "1.0.0");
         expect(await tables()).toEqual(dropped ? [] : [`${OLD}__g1`]);
         expect((await snapshots()).includes(g1)).toBe(!dropped);
      });
   }
});

describe("a version's reclaim of a table an earlier release built in a destination", () => {
   const recorded = (physicalTableName: string): ManifestEntry =>
      ({
         sourceEntityId: "0123456789abcdef",
         physicalTableName,
         connectionName: "pg",
         storageDestinationName: "lake",
      }) as ManifestEntry;
   const NAMED = "daily_totals";
   const COPY = backupNameOf(NAMED, "0123456789abcdef");
   const create = (name: string) => `CREATE TABLE lake.main.${name} (id INT)`;

   it("keeps an unmarked one at an author's name, and does not owe it", async () => {
      await lake.query(create(NAMED), create(COPY), "SELECT 1");
      const deleted = await reclaim(
         [run("r1", "1.0.0", [recorded(NAMED)])],
         "1.0.0",
      );
      expect(deleted).toEqual(["r1"]);
      expect(await tables()).toEqual([NAMED, COPY].sort());
   });

   it("drops one at an author's name marked as the package's there", async () => {
      await lake.query(
         create(NAMED),
         create(COPY),
         ownedTableMarkSql(
            ["lake", "main", NAMED],
            "e1/pkg",
            "duckdb",
            `lake.main.${NAMED}`,
         ),
         "SELECT 1",
      );
      await reclaim([run("r1", "1.0.0", [recorded(NAMED)])], "1.0.0");
      expect(await tables()).toEqual([]);
   });

   it("keeps an unmarked copy beside one that is gone", async () => {
      await lake.query(create(COPY), "SELECT 1");
      await reclaim([run("r1", "1.0.0", [recorded(NAMED)])], "1.0.0");
      expect(await tables()).toEqual([COPY]);
   });

   it("drops the package's own copy beside one that is gone", async () => {
      await lake.query(
         create(COPY),
         ownedTableMarkSql(["lake", "main", COPY], "e1/pkg", "duckdb"),
         "SELECT 1",
      );
      await reclaim([run("r1", "1.0.0", [recorded(NAMED)])], "1.0.0");
      expect(await tables()).toEqual([]);
   });

   it("drops an unmarked one at a name Publisher chose, as before", async () => {
      const own = "pkg__m__daily__p0123abcd";
      await lake.query(create(own), "SELECT 1");
      await reclaim([run("r1", "1.0.0", [recorded(own)])], "1.0.0");
      expect(await tables()).toEqual([]);
   });
});
