// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A published version's target schemas are checked when it is published, as a
// warning, and by the build, never by a load: a schema its warehouse lacks
// leaves the source in the version's plan, so the plan does not depend on
// what the database holds the day the version loads.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import { compileRunPlan } from "../materialization/run/run_plan";
import { packageFromFolder } from "../package/load_package";
import type { Package } from "../package/package";
import type { PackageLoadInputs, VersionContract } from "./contract";

usePackageLoadPool();

const MODEL = `##! experimental.persistence
source: t is lake.table('t')
#(materialize) name="no_such_schema.by_k"
source: missing is t -> { group_by: k }
#(materialize) name="no_such_schema.never_live" freshness.window="1h" freshness.fallback="refuse"
source: never_live is t -> { group_by: k }
#(materialize) name="present.by_k"
source: placed is t -> { group_by: k }
`;

let dir: string;
let lake: DuckDBConnection;
const loaded: Package[] = [];
/** Kept open: a load can leave work running on the one before. */
const opened: DuckDBConnection[] = [];

function restart(): void {
   if (lake) opened.push(lake);
   lake = new DuckDBConnection("lake", path.join(dir, "lake.duckdb"));
}

async function load(
   versionId: string | undefined,
   inputs?: PackageLoadInputs,
): Promise<Package> {
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => ({
      lookupConnection: (name?: string) =>
         new FixedConnectionMap(
            new Map([["lake", lake]]),
            "lake",
         ).lookupConnection(name),
   }));
   const pkg = await packageFromFolder({
      environmentName: "env",
      packageName: "shop",
      packagePath: dir,
      connections: config,
      ...(versionId ? { versionId } : {}),
      ...(inputs ? { inputs } : {}),
   });
   loaded.push(pkg);
   return pkg;
}

const planned = (pkg: Package) =>
   Object.values(pkg.getBuildPlan()?.sources ?? {})
      .map((s) => s.name)
      .sort();
const refused = (pkg: Package) =>
   Object.values(pkg.getBuildPlan()?.refusedSources ?? {}).map((r) => [
      r.name,
      r.reason,
   ]);
const targetWarnings = (pkg: Package) =>
   (pkg.getPackageMetadata().warnings ?? []).filter(
      (w) => w.code === "materialize-not-built",
   );

/** Every statement `during` runs that reads the schema list. */
async function schemaReads(during: () => Promise<unknown>): Promise<string[]> {
   const run = spyOn(
      Object.getPrototypeOf(DuckDBConnection.prototype) as DuckDBConnection,
      "runSQL",
   );
   try {
      await during();
      return run.mock.calls
         .map(([sql]) => sql)
         .filter((sql) => /schemata|duckdb_schemas/i.test(sql));
   } finally {
      run.mockRestore();
   }
}

beforeAll(async () => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "contract-targets-"));
   writePackageFiles(
      dir,
      { "m.malloy": MODEL },
      { manifest: { name: "shop" } },
   );
   restart();
   await lake.runSQL("CREATE TABLE t AS SELECT 1::INTEGER AS k");
   await lake.runSQL("CREATE SCHEMA present");
});

afterAll(async () => {
   for (const p of loaded) await p.releaseConnections();
   for (const c of [...opened, lake]) await c.close();
   fs.rmSync(dir, { recursive: true, force: true });
});

describe("a published version whose target schema does not exist", () => {
   let first: Package;
   let contract: VersionContract;

   it("is published with a warning, its source planned", async () => {
      const reads = await schemaReads(async () => {
         first = await load("1.0.0");
      });
      contract = first.getInputContract()!;
      expect(reads.length).toBeGreaterThan(0);
      expect(planned(first)).toEqual(["missing", "never_live", "placed"]);
      expect(refused(first)).toEqual([]);
      const warnings = targetWarnings(first);
      expect(
         warnings.map((w) => [w.subject, w.reason, w.neverLive, w.severity]),
      ).toEqual([
         ["missing", "container_not_found", false, "warn"],
         ["never_live", "container_not_found", true, "warn"],
      ]);
      expect(warnings[0].message).toContain('schema "no_such_schema"');
      expect(warnings[0].message).toContain("a run that builds it fails");
   });

   it("loads again with the same plan and reads no schema list", async () => {
      restart();
      let again!: Package;
      const reads = await schemaReads(async () => {
         again = await load("1.0.0", { contract });
         again.markBuildPlanStale(["lake"]);
         expect(await again.refreshBuildPlan()).toBe(true);
      });
      expect(reads).toEqual([]);
      expect(planned(again)).toEqual(["missing", "never_live", "placed"]);
      expect(
         Object.values(again.getBuildPlan()!.sources!)
            .map((s) => s.sourceEntityId)
            .sort(),
      ).toEqual(
         Object.values(first.getBuildPlan()!.sources!)
            .map((s) => s.sourceEntityId)
            .sort(),
      );
      expect(targetWarnings(again)).toEqual([]);
   });

   it("is planned by a run, whose build then checks the schema", async () => {
      const reads = await schemaReads(async () => {
         const { packagePlan } = await compileRunPlan(first);
         expect(
            Object.values(packagePlan.plan?.sources ?? {})
               .map((s) => s.name)
               .sort(),
         ).toEqual(["missing", "never_live", "placed"]);
      });
      expect(reads).toEqual([]);
   });

   it("no longer warns once a run built the table", async () => {
      const source = Object.values(first.getBuildPlan()!.sources!).find(
         (s) => s.name === "missing",
      )!;
      first.noteRunOutcome([source.sourceEntityId!], {});
      expect(targetWarnings(first).map((w) => w.subject)).toEqual([
         "never_live",
      ]);
   });
});

it("an unversioned package still refuses the source at load", async () => {
   const pkg = await load(undefined);
   expect(planned(pkg)).toEqual(["placed"]);
   expect(refused(pkg)).toEqual([
      ["missing", "container_not_found"],
      ["never_live", "container_not_found"],
   ]);
   expect(targetWarnings(pkg).map((w) => [w.subject, w.neverLive])).toEqual([
      ["missing", false],
      ["never_live", true],
   ]);
});
