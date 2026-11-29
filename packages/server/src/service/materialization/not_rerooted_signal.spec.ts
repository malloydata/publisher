// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A bound source a model's served copy holds and leaves as written with no
 * reason (`not_rerooted`) is a Publisher defect: the verdict names it, a
 * counter counts it and one WARN log says so, once per source per compile of
 * the served copies, however often a status poll reads the verdicts.
 *
 * No author's model produces it, so the served copy's answer is stubbed to
 * re-root nothing while naming no problem, on a real package bound to a real
 * table.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import * as sinon from "sinon";
import { logger } from "../../logger";
import { resetMaterializationTelemetryForTesting } from "../../materialization_metrics";
import { contractFor } from "../../test_helpers/contract_fixture";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../test_helpers/metrics_harness";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment";
import { parsePackageName } from "../identity";
import { Model } from "../model";
import type { Package } from "../package";

const MODEL = `##! experimental.persistence
source: base is duckdb.sql("SELECT 1 AS a")

#@ persist name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}
`;

const WARNING = /not re-rooted on its table, for no named reason/;

describe("not_rerooted, a defect signal", () => {
   let rootDir: string;
   let pkg: Package;
   let harness: MetricsHarness;
   let warn: sinon.SinonStub;
   let rerooted: ReturnType<typeof spyOn>;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-reroot-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      const env = await Environment.create("signalEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, { "m.malloy": MODEL }),
      );
      pkg = await env.getPackage(parsePackageName("pkg"), false);
      const id = Object.values(pkg.getBuildPlan()?.sources ?? {})[0]
         ?.sourceEntityId as string;
      const duckdb = await pkg
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_t AS SELECT 1 AS a, 1::BIGINT AS n",
      );
      const columns = [
         { name: "a", type: "INTEGER" },
         { name: "n", type: "BIGINT" },
      ];
      await pkg.reloadAllModels({
         [id]: {
            tableName: "summary_t",
            contract: contractFor(columns),
            connectionName: "duckdb",
            schema: columns,
         },
      });
      await pkg.getModel("m.malloy")!.prepareServedCopy();
      harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      warn = sinon.stub(logger, "warn");
   });

   afterEach(async () => {
      rerooted?.mockRestore();
      warn.restore();
      resetMaterializationTelemetryForTesting();
      await harness.shutdown();
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   const signals = () =>
      warn.getCalls().filter((c) => WARNING.test(String(c.args[0])));

   it("is silent while the served copy reads the table", async () => {
      const [verdict] = pkg.materialization().serveVerdicts();
      expect(verdict.verdict).toBe("serves");
      expect(signals()).toHaveLength(0);
      expect(
         await harness.collectCounter(
            "publisher_materialization_not_rerooted_total",
         ),
      ).toBe(0);
   });

   it("names the reason, counts it and warns once per compile, however often the verdicts are read", async () => {
      // The copy compiled, re-rooted nothing, and named no problem.
      rerooted = spyOn(Model.prototype, "servedCopySourceIDs").mockReturnValue(
         new Set<string>(),
      );
      for (let i = 0; i < 3; i++) {
         const [verdict] = pkg.materialization().serveVerdicts();
         expect(verdict.verdict).toBe("live");
         expect(verdict.notServedIn).toEqual([
            { model: "m.malloy", reasons: ["not_rerooted"] },
         ]);
      }
      expect(signals()).toHaveLength(1);
      expect(signals()[0].args[1]).toEqual({
         environmentName: "signalEnv",
         packageName: "pkg",
         sourceName: "summary",
         models: ["m.malloy"],
         tier: "database",
         reason: "not_rerooted",
      });
      expect(
         await harness.collectCounter(
            "publisher_materialization_not_rerooted_total",
            { tier: "database" },
         ),
      ).toBe(1);
   });
});
