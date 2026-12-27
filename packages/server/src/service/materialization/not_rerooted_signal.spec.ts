// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A bound source a model's served copy holds and leaves as written with no
 * reason (`not_rerooted`) is a Publisher defect: the verdict names it, a
 * counter counts it and one WARN log says so, once per source per compile of
 * the copies that leave it, however often a status poll reads the verdicts.
 *
 * No author's model produces it, so the served copy's answer is stubbed to
 * re-root nothing while naming no problem, on a real package bound to real
 * tables. And a bind's commit, which compiles the copies over the new tables
 * before it swaps them in, never reads as one: mid-commit the verdicts judge
 * the tables queries read, by the copies compiled over them.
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
import { Environment } from "../environment/environment";
import { parsePackageName } from "../core/identity";
import { Model } from "../package/model";
import type { Package } from "../package/package";
import type { FreshnessManifest } from "./domain/types";

const MODEL = `##! experimental.persistence
source: base is duckdb.sql("SELECT 1 AS a")

#(materialize) name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}

#(materialize) name="other"
source: other is base -> {
  group_by: a
  aggregate: m is count()
}
`;

const WARNING = /not re-rooted on its table, for no named reason/;
const COUNTER = "publisher_materialization_not_rerooted_total";

describe("not_rerooted, a defect signal", () => {
   let rootDir: string;
   let pkg: Package;
   let harness: MetricsHarness;
   let warn: sinon.SinonStub;
   let stubs: { mockRestore(): void }[] = [];
   /** The database entry of each named source, on its own table. */
   let entries: (...names: string[]) => FreshnessManifest;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-reroot-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      const env = await Environment.create("signalEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, { "m.malloy": MODEL }),
      );
      pkg = await env.getPackage(parsePackageName("pkg"), false);
      const duckdb = await pkg
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      const plan = Object.values(pkg.getBuildPlan()?.sources ?? {});
      const tables: FreshnessManifest = {};
      for (const [name, measure] of [
         ["summary", "n"],
         ["other", "m"],
      ]) {
         const id = plan.find((s) => s.name === name)!.sourceEntityId;
         await duckdb.runSQL(
            `CREATE OR REPLACE TABLE ${name}_t AS SELECT 1 AS a, 1::BIGINT AS ${measure}`,
         );
         const columns = [
            { name: "a", type: "INTEGER" },
            { name: measure, type: "BIGINT" },
         ];
         tables[id] = {
            tableName: `${name}_t`,
            contract: contractFor(columns),
            connectionName: "duckdb",
            schema: columns,
         };
      }
      entries = (...names) =>
         Object.fromEntries(
            Object.entries(tables).filter(([, e]) =>
               names.some((n) => e.tableName === `${n}_t`),
            ),
         );
      await pkg
         .materialization()
         .bindCompiled({ database: entries("summary") });
      harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      warn = sinon.stub(logger, "warn");
   });

   afterEach(async () => {
      for (const stub of stubs) stub.mockRestore();
      stubs = [];
      warn.restore();
      resetMaterializationTelemetryForTesting();
      await harness.shutdown();
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   const signals = () =>
      warn.getCalls().filter((c) => WARNING.test(String(c.args[0])));
   const verdictOf = (name: string) =>
      pkg
         .materialization()
         .serveVerdicts()
         .find((v) => v.sourceName === name)!;

   it("is silent while the served copy reads the table", async () => {
      expect(verdictOf("summary").verdict).toBe("serves");
      expect(signals()).toHaveLength(0);
      expect(await harness.collectCounter(COUNTER)).toBe(0);
   });

   it("names the reason, counts it and warns once per compile, however often the verdicts are read", async () => {
      // The copy compiled, re-rooted nothing, and named no problem.
      stubs.push(
         spyOn(Model.prototype, "servedCopySourceIDs").mockReturnValue(
            new Set<string>(),
         ),
      );
      for (let i = 0; i < 3; i++) {
         const verdict = verdictOf("summary");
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
      expect(await harness.collectCounter(COUNTER, { tier: "database" })).toBe(
         1,
      );
   });

   it("never reads a bind's commit as one: the new table awaits its copy's compile", async () => {
      // Hold every model's compile over the new tables until released.
      let release!: () => void;
      const held = new Promise<void>((resolve) => (release = resolve));
      let compiling!: () => void;
      const started = new Promise<void>((resolve) => (compiling = resolve));
      const original = Model.prototype.prepareServedCopyOver;
      stubs.push(
         spyOn(Model.prototype, "prepareServedCopyOver").mockImplementation(
            async function (this: Model, snapshot) {
               compiling();
               await held;
               return original.call(this, snapshot);
            },
         ),
      );
      const commit = pkg
         .materialization()
         .bindCompiled({ database: entries("summary", "other") });
      await started;
      // Mid-commit: the bound state has moved, the copies have not.
      expect(verdictOf("summary").verdict).toBe("serves");
      expect(verdictOf("other").verdict).toBe("awaiting_build");
      expect(verdictOf("other").notServedIn).toBeUndefined();
      release();
      await commit;
      expect(verdictOf("other").verdict).toBe("serves");
      expect(signals()).toHaveLength(0);
      expect(await harness.collectCounter(COUNTER)).toBe(0);
   });
});
