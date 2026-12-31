// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The load gate's text on each path that reads it: the load itself (through
 * `Package`), and the plan a run guard, a re-derivation and a package
 * compile derive from the files (`loadGateText`), held equal on the two
 * inputs where they once parted: a persisted view's invalid incremental
 * declaration, and a `name=` only the raw text reads.
 */

import {
   afterAll,
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { installSettings } from "../../../test_helpers/settings_env";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../../test_helpers/temp_package";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import { Environment } from "../../environment/environment";
import { computePackageBuildPlan } from "./build_plan_compile";
import { loadGateText } from "./load_gate_text";

const HEADER = `##! experimental { persistence composite_sources }\n`;
const ROWS = `duckdb.sql("""SELECT * FROM (VALUES (1, 'A', 10), (2, 'B', 20)) AS t(id, category, amount)""")`;

/** A persisted view whose incremental declaration is invalid: no watermark=. */
const VIEW_INCREMENTAL = `${HEADER}source: orders is ${ROWS} extend {
  measure: total is amount.sum()
  #(materialize) refresh="incremental"
  view: by_category is { group_by: category; aggregate: total }
}
`;

/** A `#(materialize)` whose `name=` is unsafe, which the raw text reads. */
const UNSAFE_NAME = `${HEADER}source: raw is ${ROWS}
#(materialize) name="t; drop"
source: daily is raw -> { group_by: category }
`;

/** An unsafe `name=` holding an escaped quote, as an injection would. */
const ESCAPED_QUOTE_NAME = `${HEADER}source: raw is ${ROWS}
#(materialize) name="t\\"; DROP TABLE x; --"
source: daily is raw -> { group_by: category }
`;

/** A retired `#@ persist` whose `name=` is not quoted, which only the raw text reads. */
const UNQUOTED_NAME = `${HEADER}source: raw is ${ROWS}
#@ persist name=t
source: daily is raw -> { group_by: category }
`;

let root: string;

beforeEach(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "gate-text-paths-")),
   );
});

afterEach(() => {
   fs.rmSync(root, { recursive: true, force: true });
});

/** The text a load of `model` fails with. */
async function loadText(model: string): Promise<string> {
   const envPath = path.join(root, "env");
   writePackageFiles(
      path.join(envPath, "pkg"),
      { "model.malloy": model },
      { manifest: { name: "pkg", description: "fixture" } },
   );
   const env = await Environment.create("testEnv", envPath, []);
   try {
      await env.addPackage("pkg");
   } catch (error) {
      return (error as Error).message;
   }
   throw new Error("expected the load to fail");
}

/** The text a plan derived from `model`'s files reads. */
async function planText(model: string): Promise<string> {
   const packages = tempBuildPlanPackages();
   try {
      const outcome = await computePackageBuildPlan(
         await packages.create({ "model.malloy": model }),
      );
      return loadGateText(outcome, {
         versionScoped: false,
      });
   } finally {
      await packages.cleanup();
   }
}

describe("the load gate's text on the load and on a derived plan", () => {
   const settings = installSettings({ env: {} });
   usePackageLoadPool();
   afterAll(() => settings.restore());

   it("names a persisted view's invalid incremental line by the author's view, under materialize-view-invalid, on both", async () => {
      const load = await loadText(VIEW_INCREMENTAL);
      expect(load).toContain("[materialize-view-invalid]");
      expect(load).toContain('view "by_category" of source "orders"');
      expect(load).not.toContain("orders__by_category__view");
      expect(await planText(VIEW_INCREMENTAL)).toBe(load);
   }, 60000);

   it("reads an unsafe name= as the raw text's one line on both", async () => {
      const load = await loadText(UNSAFE_NAME);
      expect(load.split("\n")).toHaveLength(1);
      expect(load).toContain('its name= "t; drop" is not a plain identifier');
      expect(load).toContain("[materialize-invalid]");
      expect(await planText(UNSAFE_NAME)).toBe(load);
   }, 60000);

   it("reads an unsafe name= holding an escaped quote as one line on both, and still fails", async () => {
      const load = await loadText(ESCAPED_QUOTE_NAME);
      expect(load.split("\n")).toHaveLength(1);
      expect(load).toContain("[materialize-invalid]");
      expect(load).toContain("DROP TABLE x");
      expect(await planText(ESCAPED_QUOTE_NAME)).toBe(load);
   }, 60000);

   it("fails a retired #@ persist line with an unquoted name= on both", async () => {
      const load = await loadText(UNQUOTED_NAME);
      expect(load).toContain("[persist-retired]");
      expect(await planText(UNQUOTED_NAME)).toBe(load);
   }, 60000);
});
