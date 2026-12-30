// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a bind serves is what a load passed: a package whose files changed since then,
 * by a save that its reload refused, say, keeps the models of its load over whatever
 * tables it is bound to. Where a model file itself changed, nothing can be compiled over
 * a new table, and the package answers live there until it is loaded again. And a version that a host takes over leaves the tables of
 * this server's own runs.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import path from "path";
import { withNativeSchema } from "../../test_helpers/host_manifest";
import { bindTables, heldModel } from "../../test_helpers/spec_environment";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { parsePackageName, VersionRef } from "../core/identity";
import { Environment } from "../environment/environment";
import { unrecordedAudit } from "../governance/access_record";
import { QueryPrivileges } from "../query/model_query_request";
import type { Package } from "./package";

const MODEL = `##! experimental { access_modifiers }
source: base is duckdb.sql("SELECT 1 AS a, '111' AS ssn") extend {
  #(classification) "phi.direct_identifier"
  dimension: social is ssn
  #(classification) "none"
  dimension: pid is a
}
#(carries) ["none"]
source: car is base include { internal: social; public: pid }

#(materialize) name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}
`;
const report = (query: string) =>
   `## artifact { layout="linear" tiles=["${query}"] }\nimport "m.malloy"\n`;
const PAST = report("car extend { dimension: z is social } -> { select: z }");

/** Each save that the load refuses: a field outside its source's `#(carries)`. */
const REFUSED: Record<string, [file: string, text: string]> = {
   "a model": [
      "m.malloy",
      `${MODEL}
#(carries) ["none"]
source: leaky is base extend {
  #(classification) "phi.direct_identifier"
  dimension: key is a
}
`,
   ],
   "a report": ["nb.malloy", PAST],
   "a report that was added": ["added.malloy", PAST],
};
const PKG = "pkg";

let root: string;
let envPath: string;
let db: Awaited<ReturnType<typeof openTempStorage>>["db"];
let repo: Awaited<ReturnType<typeof openTempStorage>>["repo"];
let env: Environment;

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage("gated-rebind-", {
      id: "env-1",
      name: "testEnv",
   }));
   env = await Environment.create("testEnv", envPath, []);
});

afterEach(async () => {
   await env.closeAllConnections().catch(() => {});
   await disposeTempStorage({ db, root });
});

/** `summary`'s total `n`: 1 live, else what its table says. */
async function total(pkg: Package): Promise<number> {
   const res = await (await heldModel(pkg, "m.malloy"))!.runQuery(
      unrecordedAudit(),
      { query: "run: summary -> { aggregate: t is n.sum() }" },
      QueryPrivileges.of({ bypassFilters: true }),
   );
   return Number((res.compactResult as unknown as { t: number }[])[0].t);
}

/** Binds `pkg` to a table that says `n` of `summary`. */
async function bindTo(pkg: Package, n: number): Promise<void> {
   const duckdb = await pkg.getMalloyConnection("duckdb");
   await duckdb.runSQL(
      `CREATE OR REPLACE TABLE summary_${n} AS SELECT 1 AS a, ${n}::BIGINT AS n`,
   );
   const { sourceEntityId } = Object.values(
      pkg.getBuildPlan()?.sources ?? {},
   )[0]!;
   await bindTables(pkg, {
      [sourceEntityId!]: withNativeSchema(
         { tableName: `summary_${n}`, connectionName: "duckdb" },
         [
            { name: "a", type: "INTEGER" },
            { name: "n", type: "BIGINT" },
         ],
      ),
   });
}

describe("a bind after the package's files changed", () => {
   const now = () => env.peekPackage(PKG)!;
   const write = (file: string, text: string) =>
      fs.writeFile(path.join(envPath, PKG, file), text);
   const shown = () => ({
      sources: (now().getEntities() ?? []).flatMap((model) =>
         (model.sources ?? []).map(({ name }) => name),
      ),
      reports: now()
         .listReports()
         .map(({ path: report }) => report),
   });

   beforeEach(async () => {
      writePackageFiles(
         path.join(envPath, PKG),
         {
            "m.malloy": MODEL,
            "nb.malloy": report("car -> { select: pid }"),
         },
         { manifest: { name: PKG } },
      );
      await env.addPackage(PKG);
   });

   it.each(Object.entries(REFUSED))(
      "never serves %s that the load refuses, before its reload or after",
      async (_, [file, text]) => {
         const answers = (n: number) => (file === "m.malloy" ? 1 : n);
         const before = shown();
         expect(before.reports).toEqual(["nb.malloy"]);
         await write(file, text);
         await bindTo(now(), 7);
         expect(await total(now())).toBe(answers(7));
         expect(shown()).toEqual(before);

         await expect(
            env.getPackage(parsePackageName(PKG), true),
         ).rejects.toThrow(/carries/);
         await bindTo(now(), 42);
         expect(await total(now())).toBe(answers(42));
         expect(shown()).toEqual(before);
         expect(env.getStaleCompileErrors().get(PKG)?.message).toContain(
            "carries",
         );
      },
   );

   it("serves a save that the load passes once the package reloads, not before", async () => {
      const before = shown();
      await write("m.malloy", `${MODEL}\nsource: added is base\n`);
      await fs.rm(path.join(envPath, PKG, "nb.malloy"));
      await bindTo(now(), 7);
      expect(shown()).toEqual(before);

      await env.getPackage(parsePackageName(PKG), true);
      // The report's own entities go with it.
      expect(shown().sources.sort()).toEqual(
         [...new Set(before.sources), "added"].sort(),
      );
      expect(shown().reports).toEqual([]);
   });
});

it("a version that a host takes over answers live, and says so", async () => {
   env.bindVersions(repo, "env-1", {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.cp(location, stagingPath, { recursive: true });
      },
   });
   const source = path.join(root, "src");
   writePackageFiles(
      source,
      { "m.malloy": MODEL },
      { manifest: { name: PKG, version: "1.0.0" } },
   );
   await env
      .getVersionService()!
      .publish(
         PKG,
         (stagingPath) => fs.cp(source, stagingPath, { recursive: true }),
         { sourceLocation: source, promotion: "on-publish" },
      );
   const version = () =>
      env.getPackage(parsePackageName(PKG), false, {
         versionId: VersionRef.parse("1.0.0"),
      });
   const bound = async () => {
      const pkg = await version();
      return [
         await total(pkg),
         pkg.getOperationalFields().manifestBindingStatus,
      ];
   };
   await bindTo(await version(), 42);
   expect((await bound())[0]).toBe(42);
   await env.markVersionHostOwned(PKG, "1.0.0");
   expect(await bound()).toEqual([1, "unbound"]);
});
