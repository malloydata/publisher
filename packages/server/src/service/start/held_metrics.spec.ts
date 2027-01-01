// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What a publish, a dry run and a check of a held version count. */

import { afterEach, beforeEach, expect, it } from "bun:test";
import { resetInstrumentsForTesting } from "../../telemetry";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import {
   type MetricsHarness,
   startMetricsHarness,
} from "../../test_helpers/metrics_harness";
import { writePackageFiles } from "../../test_helpers/temp_package";
import type { WholeSaves } from "../compile/saves/whole_saves";

// An index cannot be made of a source that takes a parameter.
const UNFIT = {
   "m.malloy": `##! experimental.parameters
source: b(report_id::number) is warehouse.table('orders') extend {
   dimension:
      #(index)
      r is region
}
`,
};
/** Stands between the worker's answer and the capture. */
let change: (saves: WholeSaves) => WholeSaves;

let harness: MetricsHarness;
let stand: HeldServer;
beforeEach(async () => {
   change = (saves) => saves;
   harness = await startMetricsHarness();
   resetInstrumentsForTesting();
   stand = await heldServer(
      (makeSaves) => async (request) =>
         change((await makeSaves(request)) as WholeSaves),
   );
});
afterEach(async () => {
   await stand.close();
   await harness.shutdown();
});

const dryRun = (files: Record<string, string>) =>
   stand.server.environment.dryRunInstall(
      "pkg",
      async (staging) =>
         void writePackageFiles(staging, files, {
            manifest: { name: "pkg", version: "1.0.0" },
         }),
      { describe: () => undefined },
   );
const counted = (name: string) => harness.collectCounter(name);

it("counts what an index cannot be made of at a publish, and not at a dry run", async () => {
   const FINDINGS = "publisher_package_entities_findings_total";
   await dryRun(UNFIT);
   expect(await counted(FINDINGS)).toBe(0);
   await stand.server.publish(UNFIT);
   expect(await counted(FINDINGS)).toBe(1);
}, 60_000);

it("counts what the plan of the stored tables could not say, once, and names the file that it failed on", async () => {
   const PLAN = "publisher_materialization_plan_findings_total";
   const FILES = { "m.malloy": "source: a is warehouse.table('orders')" };
   change = (saves) => ({
      ...saves,
      ...(saves.storedTables && {
         storedTables: {
            ...saves.storedTables,
            facts: {
               failed: "m.malloy: it broke",
               refusing: [],
               sourceBases: {},
            },
         },
      }),
      diagnostics: [
         {
            code: "plan_failed_on_model",
            level: "error",
            message: "The build plan could not be derived",
            fields: { modelPath: "m.malloy" },
         },
      ],
   });
   await dryRun(FILES);
   expect(await counted(PLAN)).toBe(0);
   const pkg = await stand.server.publish(FILES);
   expect(await counted(PLAN)).toBe(1);
   expect(pkg.getPackageMetadata().warnings).toContainEqual(
      expect.objectContaining({
         code: "build-plan-unavailable",
         model: "m.malloy",
         message: expect.stringContaining("it broke"),
      }),
   );
}, 60_000);

it("counts an indexed field whose upstreams the plan cannot name, at a publish alone", async () => {
   const UNKNOWN = "publisher_index_upstreams_unknown_total";
   const FILES = {
      "m.malloy": `source: a is warehouse.table('orders') extend {
   dimension:
      #(index)
      r is region
}
#(materialize)
source: kept is a -> { group_by: region }`,
   };
   change = (saves) => {
      const facts = saves.storedTables?.facts;
      if (!facts || "failed" in facts) throw new Error("no plan");
      for (const index of facts.indexes) {
         index.reach = { unknown: "composite" };
      }
      return saves;
   };
   await dryRun(FILES);
   expect(await counted(UNKNOWN)).toBe(0);
   await stand.server.publish(FILES);
   expect(await harness.collectAttributes(UNKNOWN)).toEqual([
      { reason: "composite" },
   ]);
}, 60_000);

it("records how long each check took", async () => {
   const checks = async () =>
      (await harness.collectHistogram("publisher_input_check_duration_seconds"))
         .count;
   await stand.server.publish({
      "m.malloy": "source: a is warehouse.table('orders')",
   });
   const before = await checks();
   await stand.server.environment.checkVersionInputs("pkg", "1.0.0");
   expect(await checks()).toBe(before + 1);
}, 60_000);
