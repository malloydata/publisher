// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// P13's publish warning over a real Environment and Package: a database
// source on a connection that cannot hold a table is a coded package warning
// and a `live` serve verdict; the package still loads, and the warning is read
// live, so fixing the deployment clears it with no reload.
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { Environment } from "../../src/service/environment";
import { parsePackageName } from "../../src/service/identity";
import type { Package } from "../../src/service/package";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";

const CANNOT_HOLD_TABLE = "materialization-connection-cannot-hold-table";

const MODEL = `##! experimental.persistence
source: orders is duckdb.sql("SELECT 1 AS id, 'east' AS region")

#@ persist name="database"
source: database is orders -> { group_by: region }
`;

let rootDir: string;
let envPath: string;
let restoreSettings: () => void;

beforeEach(async () => {
   restoreSettings = installSettings({
      env: {},
   }).restore;
   rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-p13-"));
   envPath = path.join(rootDir, "env");
   await fs.mkdir(envPath, { recursive: true });
});

afterEach(async () => {
   restoreSettings();
   await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
});

async function load(): Promise<{ env: Environment; pkg: Package }> {
   writePackageFiles(
      path.join(envPath, "pkg"),
      { "model.malloy": MODEL },
      { manifest: { name: "pkg", description: "fixture" } },
   );
   const env = await Environment.create("testEnv", envPath, []);
   await env.addPackage("pkg");
   return { env, pkg: await env.getPackage(parsePackageName("pkg"), false) };
}

function warningsWith(pkg: Package, code: string) {
   return (pkg.getPackageMetadata().warnings ?? []).filter(
      (w) => w.code === code,
   );
}

function verdictOf(pkg: Package, sourceName: string) {
   return pkg
      .materialization()
      .serveVerdicts()
      .find((v) => v.sourceName === sourceName);
}

describe("a database source on a connection that cannot hold a table (P13)", () => {
   it("warns with a code naming the connection, serves live, and clears when the capability changes", async () => {
      const { pkg } = await load();
      // The environment answers from each connection's configured type; no
      // connection type this test can reach is read-only, so the package's
      // fact source is replaced with one that answers as a read-only type does.
      let canHold = false;
      pkg.materialization().setDeploymentFacts({
         destinationNames: () => [],
         connectionCanHoldTable: (name) => (name === "duckdb" ? canHold : true),
      });
      const [warning] = warningsWith(pkg, CANNOT_HOLD_TABLE);
      expect(warning).toMatchObject({
         subject: "database",
         severity: "warn",
      });
      expect(warning.message).toContain("'duckdb'");
      expect(verdictOf(pkg, "database")).toMatchObject({
         verdict: "live",
         reason: "connection_cannot_hold_table",
      });
      expect(
         warningsWith(pkg, CANNOT_HOLD_TABLE).map((w) => w.subject),
      ).toEqual(["database"]);
      canHold = true;
      expect(warningsWith(pkg, CANNOT_HOLD_TABLE)).toEqual([]);
   });

   it("reads a connection's configured type from the environment: a writable type warns nothing", async () => {
      const { pkg } = await load();
      expect(warningsWith(pkg, CANNOT_HOLD_TABLE)).toEqual([]);
      expect(verdictOf(pkg, "database")?.verdict).toBe("awaiting_build");
   });
});
