// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A package whose build plan could not be derived says so in its warnings,
// naming the file, so it never reads as a package with nothing to build
// (issue #2965).
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   mock,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import {
   PackageLoadPool,
   type LoadPackageOutcome,
} from "../package/load/package_load_pool";
import { Package } from "../package/package";

usePackageLoadPool();

const STORED = `##! experimental.persistence
#(materialize)
source: good is lake.table('t') -> { group_by: k }
`;
const NO_PRAGMA = `#(materialize)
source: bare is lake.table('t') -> { group_by: k }
`;

let dir: string;
let lake: DuckDBConnection;
const loaded: Package[] = [];

beforeAll(async () => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "plan-failure-warning-"));
   writePackageFiles(
      dir,
      { "bare.malloy": NO_PRAGMA, "good.malloy": STORED },
      { manifest: { name: "shop" } },
   );
   lake = new DuckDBConnection("lake", path.join(dir, "lake.duckdb"));
   await lake.runSQL("CREATE TABLE t AS SELECT 1 AS k");
});

afterEach(() => {
   mock.restore();
});

afterAll(async () => {
   for (const p of loaded) await p.releaseConnections();
   await lake.close();
   fs.rmSync(dir, { recursive: true, force: true });
});

async function load(): Promise<Package> {
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(
      () => new FixedConnectionMap(new Map([["lake", lake]]), "lake"),
   );
   const pkg = await Package.create("env", "shop", dir, config, false);
   loaded.push(pkg);
   return pkg;
}

/** Loads whose worker answers a plan derivation that threw `error`. */
function failPlans(error: string): void {
   const original = PackageLoadPool.prototype.loadPackage;
   spyOn(PackageLoadPool.prototype, "loadPackage").mockImplementation(
      async function (this: PackageLoadPool, request) {
         const outcome: LoadPackageOutcome = await original.call(this, request);
         return {
            ...outcome,
            buildPlan: {
               ok: false,
               error,
               durationMs: 0,
               diagnostics: [],
               eligibilityRefused: {},
            },
         };
      },
   );
}

function planWarnings(pkg: Package) {
   return (pkg.getPackageMetadata().warnings ?? []).filter((w) =>
      w.message?.includes("build plan could not be derived"),
   );
}

describe("a package whose build plan could not be derived", () => {
   it("warns, naming the file and the cause", async () => {
      failPlans("bare.malloy: could not read its sources");
      const pkg = await load();
      expect(pkg.isBuildPlanUnavailable()).toBe(true);
      expect(planWarnings(pkg)).toEqual([
         {
            model: "bare.malloy",
            message: expect.stringContaining(
               "bare.malloy: could not read its sources",
            ),
            severity: "warn",
         },
      ]);
   });

   it("names no file when the failure is no one file's, and shows no server path or secret", async () => {
      const outside = path.join(os.homedir(), "elsewhere", "lake.duckdb");
      failPlans(
         `cannot read ${path.join(dir, "lake.duckdb")} or ${outside} ` +
            "with postgresql://reader:hunter2@db/x",
      );
      const [warning, ...rest] = planWarnings(await load());
      expect(rest).toEqual([]);
      expect(warning.model).toBeUndefined();
      expect(warning.message).not.toContain(dir);
      expect(warning.message).not.toContain(outside);
      expect(warning.message).not.toContain("hunter2");
   });

   it("stops warning once a re-derivation succeeds", async () => {
      failPlans("bare.malloy: could not read its sources");
      const pkg = await load();
      expect(planWarnings(pkg)).toHaveLength(1);
      mock.restore();
      expect(await pkg.refreshBuildPlan({ retryFailed: true })).toBe(true);
      expect(planWarnings(pkg)).toEqual([]);
   });
});

it("a file without the persistence pragma costs no source its plan", async () => {
   const pkg = await load();
   expect(planWarnings(pkg)).toEqual([]);
   expect(
      Object.values(pkg.getBuildPlan().sources)
         .map((s) => s.name)
         .sort(),
   ).toEqual(["bare", "good"]);
});
