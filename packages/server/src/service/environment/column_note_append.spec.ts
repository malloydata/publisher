// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `compile_model` at its append scope checks the appended text's `#(column)`
 * notes as a load does: a key other than `compare=`, or a `compare=` other
 * than "exact", on a dimension or on a `select:` or `group_by:` output, is
 * an error, never accepted silently.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "./environment";

describe("#(column) at compile_model's append scope", () => {
   let rootDir: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-column-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, {
            "model.malloy": `source: raw is duckdb.sql("""SELECT 'A' AS category, 1 AS amount""")
`,
         }),
      );
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   const columnProblems = async (source: string) =>
      (
         await env.compileSource(
            "pkg",
            "model.malloy",
            source,
            false,
            undefined,
            "append",
         )
      ).problems
         .filter((p) => p.code?.startsWith("column-"))
         .map((p) => `${p.code} ${p.severity}`)
         .sort();

   it("#13: fails a misplaced key on a select: or group_by: output, as on a dimension", async () => {
      expect(
         await columnProblems(`query: q is raw -> {
  #(column) type="string"
  group_by: category
}
query: q2 is raw -> {
  #(column) compare="loose"
  select: amount
}
source: more is raw extend {
  #(column) compare="loose"
  dimension: c2 is category
}
`),
      ).toEqual([
         "column-bad-value error",
         "column-bad-value error",
         "column-unknown-key error",
      ]);
   });

   it('#13: leaves compare="exact" alone', async () => {
      expect(
         await columnProblems(`query: q is raw -> {
  #(column) compare="exact"
  group_by: category
}
`),
      ).toEqual([]);
   });
});
