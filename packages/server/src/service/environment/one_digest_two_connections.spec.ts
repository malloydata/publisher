// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Two connections that a host gives one fingerprint: Malloy finds the table of one SQL
 * on either of them by one key. So a plan leaves out both tables, as the run that would
 * build them does, and what reads one of them.
 */

import { afterEach, beforeEach, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { parsePackageName } from "../core/identity";
import { Environment } from "./environment";

const MODEL = `##! experimental.persistence
#(materialize)
source: on_a is a.sql("SELECT 1 AS k") -> { select: k }
#(materialize)
source: on_b is b.sql("SELECT 1 AS k") -> { select: k }
#(materialize)
source: over_b is on_b -> { group_by: k; aggregate: n is count() }
#(materialize)
source: alone is b.sql("SELECT 2 AS k") -> { select: k }
`;

let settings: ReturnType<typeof installSettings>;
let root: string;
let env: Environment | undefined;

beforeEach(async () => {
   settings = installSettings({
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   });
   root = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-one-digest-"));
   writePackageFiles(path.join(root, "pkg"), { "m.malloy": MODEL });
});
afterEach(async () => {
   await env?.closeAllConnections().catch(() => {});
   await fs.rm(root, { recursive: true, force: true });
   settings.restore();
});

async function planned(fingerprints: Record<"a" | "b", string>) {
   env = await Environment.create(
      "testEnv",
      root,
      Object.entries(fingerprints).map(([name, fingerprint]) => ({
         name,
         type: "duckdb",
         fingerprint,
         duckdbConnection: { setupSQL: "SELECT 1" },
      })) as never,
   );
   const pkg = await env.getPackage(parsePackageName("pkg"), false);
   const plan = pkg.getBuildPlan()!;
   return {
      sources: Object.values(plan.sources)
         .map(({ name }) => name)
         .sort(),
      omitted: (plan.omittedSources ?? []).map(({ sourceID, reason }) => [
         sourceID.split("@")[0],
         reason,
      ]),
   };
}

it("plans each table where the two connections are told apart", async () => {
   expect(await planned({ a: "one", b: "two" })).toEqual({
      sources: ["alone", "on_a", "on_b", "over_b"],
      omitted: [],
   });
}, 60_000);

it("leaves out both tables of one SQL, and what reads one, where they are not", async () => {
   expect(await planned({ a: "one", b: "one" })).toEqual({
      sources: ["alone"],
      omitted: [
         ["on_a", "address_shared_across_connections"],
         ["on_b", "address_shared_across_connections"],
         ["over_b", "upstream_address_shared_across_connections"],
      ],
   });
}, 60_000);
