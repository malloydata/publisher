// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What the bind of a held version counts, and what the plan that it adopts does. */

import { afterEach, beforeEach, expect, it } from "bun:test";
import { resetInstrumentsForTesting } from "../../telemetry";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import type { FreshnessManifest } from "../materialization";
import {
   type MetricsHarness,
   startMetricsHarness,
} from "../../test_helpers/metrics_harness";
import { writePackageFiles } from "../../test_helpers/temp_package";

const FILES = {
   "m.malloy": `##! experimental.givens
given: r :: string is 'east'
source: orders is warehouse.table('orders') extend { measure: n is count() }
#(materialize)
source: kept is orders -> { group_by: region; aggregate: n }
#(materialize)
source: reads_given is orders -> { group_by: region; aggregate: n; where: region = $r }`,
};
const KEY = ["pkg", "1.0.0"] as const;
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };
const metric = (name: string) => `publisher_materialization_${name}`;

let harness: MetricsHarness;
let stand: HeldServer;
beforeEach(async () => {
   harness = await startMetricsHarness();
   resetInstrumentsForTesting();
   stand = await heldServer();
});
afterEach(async () => {
   await stand.close();
   await harness.shutdown();
});

const counted = (name: string, labels?: Record<string, string>) =>
   harness.collectCounter(metric(name), labels);

/** The one table that a build makes, by its quoted path, and that path's last part. */
async function builtTable() {
   const { status } = await stand.server.build();
   expect(status).toBe("MANIFEST_FILE_READY");
   const [run] = await (
      stand.server.store as ResourceRepository
   ).listMaterializations("env-1", "pkg");
   const [[address, entry], ...others] = Object.entries(
      run!.manifest!.entries!,
   );
   expect(others).toEqual([]);
   const parts = entry!.physicalTableName.replaceAll('"', "").split(".");
   const pathOf = (name: string) =>
      [...parts.slice(0, -1), name].map((part) => `"${part}"`).join(".");
   const name = parts.at(-1)!;
   const runSQL = (sql: string) => stand.server.warehouse.runSQL(sql);
   return {
      address,
      entries: {
         [address]: { ...entry!, tableName: entry!.physicalTableName },
      } as unknown as FreshnessManifest,
      away: () => runSQL(`ALTER TABLE ${pathOf(name)} RENAME TO "gone"`),
      back: () => runSQL(`ALTER TABLE ${pathOf("gone")} RENAME TO "${name}"`),
      retype: () =>
         runSQL(`ALTER TABLE ${pathOf(name)} ALTER COLUMN n TYPE VARCHAR`),
   };
}

it("counts what a plan refuses, and how long it took, once at a publish and not at a dry run", async () => {
   const PLAN_MS = metric("build_plan_compute_duration_ms");
   await stand.server.environment.dryRunInstall(
      "pkg",
      async (staging) =>
         void writePackageFiles(staging, FILES, {
            manifest: { name: "pkg", version: "1.0.0" },
         }),
      { describe: () => undefined },
   );
   expect(await counted("eligibility_refused_total")).toBe(0);
   expect((await harness.collectHistogram(PLAN_MS)).count).toBe(0);

   await stand.server.publish(FILES);
   expect(await counted("eligibility_refused_total")).toBe(1);
   const plans = (await harness.collectHistogram(PLAN_MS)).count;
   expect(plans).toBeGreaterThan(0);
   await stand.held.rebind(NAME);
   expect(await counted("eligibility_refused_total")).toBe(1);
   expect((await harness.collectHistogram(PLAN_MS)).count).toBe(plans);
}, 60_000);

it("counts a table that a bind could not read, and the retry that read it", async () => {
   await stand.server.publish(FILES);
   const { away, back } = await builtTable();
   expect(await counted("read_retry_total")).toBe(0);
   await away();
   await stand.held.rebind(NAME);
   expect(await counted("read_retry_total", { outcome: "scheduled" })).toBe(1);
   await back();
   await stand.held.tryNow(NAME);
   expect(await counted("read_retry_total", { outcome: "recovered" })).toBe(1);
   expect(await counted("table_read_total", { trigger: "retry" })).toBe(1);
}, 60_000);

it("counts a table that no longer matches its contract, once for each read of it", async () => {
   await stand.server.publish(FILES);
   const { retype } = await builtTable();
   const found = () =>
      counted("incompatible_detected_total", { trigger: "bind" });
   expect(await found()).toBe(0);
   await retype();
   await stand.held.rebind(NAME);
   expect(await found()).toBe(1);
}, 60_000);

it("counts the bind that follows a stored read that failed", async () => {
   await stand.server.publish(FILES);
   const { address } = await builtTable();
   // Once the bind that follows the build has ended.
   await stand.held.rebind(NAME);
   stand.held.served(stand.held.versionOf("e1", ...KEY)!).incompatibleFound!([
      address,
   ]);
   const catalog = () => counted("rebind_total", { trigger: "catalog" });
   for (let i = 0; i < 300 && (await catalog()) === 0; i++) {
      await Bun.sleep(10);
   }
   expect(await catalog()).toBe(1);
}, 60_000);

it("holds a version in memory while its refused inputs are counted", async () => {
   await stand.server.publish({
      "m.malloy": `source: orders is warehouse.table('orders') extend { dimension: r is region }`,
   });
   await stand.server.warehouse.runSQL(
      "ALTER TABLE orders RENAME region TO area",
   );
   const { environment } = stand.server;
   await environment.checkVersionInputs(...KEY);
   expect(environment.refusedInputCount()).toBe(1);
   expect(environment.versionUnloadCandidates()).toMatchObject([
      { packageName: "pkg", pinned: true },
   ]);
}, 60_000);

it("counts no bind for what a version would answer from tables that it does not serve", async () => {
   await stand.server.publish(FILES);
   const { address, entries } = await builtTable();
   await stand.held.rebind(NAME);
   const binds = () =>
      harness.collectCounter("publisher_served_copy_bind_total", {
         scope: "source",
      });
   const before = await binds();
   expect(before).toBeGreaterThan(0);
   const over = await stand.held.served(stand.held.versionOf("e1", ...KEY)!)
      .overBuilt!(entries);
   expect(Object.keys(over!.entries)).toEqual([address]);
   expect(await binds()).toBe(before);
}, 60_000);
