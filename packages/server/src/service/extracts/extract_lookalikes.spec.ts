// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package that declares no extract loads, queries and compiles as any
 * other, whatever text in it only looks like an extract note: prose in a
 * notebook, a comment, a string, a tag on another route.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { unrecordedAudit } from "../access_record";
import { Environment } from "../environment";
import { parsePackageName } from "../identity";

const MODEL = `source: t is duckdb.sql("SELECT 1 AS a")\n`;

describe("a package with no extract, and text that looks like one", () => {
   let rootDir: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(
         path.join(os.tmpdir(), "publisher-lookalike-"),
      );
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("e", envPath, []);
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   async function install(files: Record<string, string>) {
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, files),
      );
      return env.getPackage(parsePackageName("pkg"));
   }

   it("loads and queries with a notebook whose prose and comments mention (extract)", async () => {
      const pkg = await install({
         "m.malloy": MODEL,
         "n.malloynb": [
            ">>>markdown",
            'The (extract) step, written #(extract) into="duckdb.x".',
            ">>>malloy",
            'import "m.malloy"',
            "// #(extract) is not declared here",
            "run: t -> { select: a }",
            "",
         ].join("\n"),
      });
      const ran = await pkg
         .getModel("m.malloy")!
         .runQuery(unrecordedAudit(), { query: "run: t -> { select: a }" });
      expect(ran.compactResult).toEqual([{ a: 1 }]);
   });
});
