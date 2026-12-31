// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A manifest entry carries `builtAddress`, the content address its table was
 * built at, and a bind declines one filed under another key
 * (`address_moved`), so its source answers live. The case it closes: a
 * source's filter is edited, which moves its address, and a host files the
 * table built for the pre-edit definition (same columns, the old rows) under
 * the new address. Malloy substitutes a table by its key alone, so without
 * the field both a stored source and a `#(materialize)` query's leg answered the
 * old rows as current. An entry with no `builtAddress` (written before
 * 0.26.0) binds as before, and one whose `builtAddress` is its key binds.
 *
 * Driven on a real package in a real Environment, over its DuckDB, through
 * the manifest bind a host's `manifestLocation` reaches.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { withNativeSchema } from "../../test_helpers/host_manifest";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { unrecordedAudit } from "../governance/access_record";
import { Environment } from "../environment/environment";
import { parsePackageName } from "../core/identity";
import { QueryPrivileges } from "./model_query_request";
import type { Package } from "../package/package";
import { heldModel } from "../../test_helpers/spec_environment";

/** Three rows; the filter decides how many each definition counts. */
const BASE = `duckdb.sql("SELECT * FROM (VALUES (1, 'x'), (2, 'x'), (3, 'x')) AS t(a, k)")`;

const modelWith = (min: number) => `##! experimental.persistence
source: base is ${BASE}

#(materialize) name="summary"
source: summary is base -> {
  where: a >= ${min}
  group_by: k
  aggregate: n is count()
}

#(materialize)
query: counted is base -> {
  where: a >= ${min}
  group_by: k
  aggregate: n is count()
}
`;

const TYPES = [
   { name: "k", type: "VARCHAR" },
   { name: "n", type: "BIGINT" },
];

describe("a stored table filed under an address it was not built at", () => {
   let rootDir: string;
   let env: Environment;
   let pkg: Package;
   let manifest: string;
   let modelFile: string;
   /** Each planned table's address before and after the filter edit. */
   const before: Record<string, string> = {};
   const after: Record<string, string> = {};

   const addresses = (p: Package) =>
      Object.fromEntries(
         // A persisted query's build source is named `<query>__query`.
         Object.values(p.getBuildPlan()?.sources ?? {}).map((s) => [
            s.name.replace(/__query$/, ""),
            s.sourceEntityId!,
         ]),
      );

   beforeAll(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "built-address-"));
      const envPath = path.join(rootDir, "env");
      manifest = path.join(rootDir, "manifest.json");
      const pkgDir = path.join(envPath, "pkg");
      modelFile = path.join(pkgDir, "m.malloy");
      writePackageFiles(
         pkgDir,
         { "m.malloy": modelWith(1) },
         { manifest: { name: "pkg", manifestLocation: manifest } },
      );
      env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
      pkg = await env.getPackage(parsePackageName("pkg"), false);
      Object.assign(before, addresses(pkg));
      // What the builds wrote, each count a sentinel no live answer gives
      // (live counts 3 before the edit, 2 after): the pre-edit tables 30,
      // the post-edit ones 20.
      const duckdb = await pkg
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_old AS SELECT 'x' AS k, 30::BIGINT AS n",
      );
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE counted_old AS SELECT 'x' AS k, 30::BIGINT AS n",
      );
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE summary_new AS SELECT 'x' AS k, 20::BIGINT AS n",
      );
      await duckdb.runSQL(
         "CREATE OR REPLACE TABLE counted_new AS SELECT 'x' AS k, 20::BIGINT AS n",
      );
      // The author's filter edit: live now counts two rows.
      await fs.writeFile(modelFile, modelWith(2));
      pkg = await env.getPackage(parsePackageName("pkg"), true);
      Object.assign(after, addresses(pkg));
   });

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => {});
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("moves both tables' addresses with the filter edit", () => {
      expect(Object.keys(after).sort()).toEqual(["counted", "summary"]);
      for (const name of ["counted", "summary"]) {
         expect(before[name]).toBeDefined();
         expect(after[name]).not.toBe(before[name]);
      }
   });

   /**
    * Bind a host manifest filing `summary` and `counted` under their new
    * addresses, naming `tables`, each with `builtAddress` from `builtAt`
    * (absent: no field), and answer both.
    */
   async function bindAndAnswer(
      tables: "old" | "new",
      builtAt: Record<string, string> | undefined,
   ) {
      const entries = Object.fromEntries(
         ["summary", "counted"].map((name) => [
            after[name],
            withNativeSchema(
               {
                  sourceEntityId: after[name],
                  sourceName: name,
                  physicalTableName: `${name}_${tables}`,
                  connectionName: "duckdb",
                  ...(builtAt ? { builtAddress: builtAt[name] } : {}),
               },
               TYPES,
            ),
         ]),
      );
      await fs.writeFile(
         manifest,
         JSON.stringify({
            builtAt: new Date().toISOString(),
            strict: false,
            entries,
         }),
      );
      await env.updatePackage("pkg", {
         name: "pkg",
         manifestLocation: manifest,
      });
      pkg = await env.getPackage(parsePackageName("pkg"), false);
      const run = async (query: string) => {
         const res = await (await heldModel(pkg, "m.malloy"))!.runQuery(
            unrecordedAudit(),
            { query },
            QueryPrivileges.of({ bypassFilters: true }),
         );
         return {
            n: (res.compactResult as unknown as { n: number }[])[0]?.n,
            servedBy: res.path?.servedBy.kind ?? "live",
         };
      };
      // Each entry is handed under its address and the key the compiler
      // files it by; only the addresses are compared.
      const planned = new Set(Object.values(after));
      return {
         handed: Object.keys(
            pkg.materialization().binding.getBuildManifestEntries() ?? {},
         )
            .filter((k) => planned.has(k))
            .sort(),
         summary: await run("run: summary -> { select: n }"),
         counted: await run("run: counted"),
      };
   }

   it("declines the pre-edit table filed under the new address, and answers live", async () => {
      const got = await bindAndAnswer("old", before);
      // No compile or leg is handed either table.
      expect(got.handed).toEqual([]);
      expect(got.summary).toEqual({ n: 2, servedBy: "live" });
      expect(got.counted).toEqual({ n: 2, servedBy: "live" });
   });

   it("binds an entry with no builtAddress as before", async () => {
      // Without the field nothing says the table moved: it binds, and the
      // old rows answer. The field is what tells them apart.
      const got = await bindAndAnswer("old", undefined);
      expect(got.handed).toEqual([after.counted, after.summary].sort());
      expect(got.summary).toEqual({ n: 30, servedBy: "materialized" });
      expect(got.counted).toEqual({ n: 30, servedBy: "query" });
   });

   it("binds an entry whose builtAddress is its key", async () => {
      const got = await bindAndAnswer("new", after);
      expect(got.handed).toEqual([after.counted, after.summary].sort());
      expect(got.summary).toEqual({ n: 20, servedBy: "materialized" });
      expect(got.counted).toEqual({ n: 20, servedBy: "query" });
   });
});
