// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a test note gets wrong that the model decides fails the load as
 * `test-invalid` (D1), never a run result: a `#(secure)` given set by a test
 * written `run_as="system"`, an `expect.file=` written outside the package,
 * a test name two model files declare, and a note above `primary_key:`.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";
import { parsePackageName } from "../core/identity";
import { packageTestFindings, readTestNotes } from "./test_discovery";

const SECURE = `##! experimental { givens }
#(secure)
given: ROLE :: string
`;
const SOURCE = `source: t is duckdb.sql("SELECT 1 AS a")`;

describe("the load refuses a test note the model decides is wrong", () => {
   let rootDir: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(
         path.join(os.tmpdir(), "publisher-test-load-"),
      );
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("e", envPath, []);
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   async function load(files: Record<string, string>): Promise<string> {
      return env
         .installPackage("pkg", async (stagingPath) =>
            writePackageFiles(stagingPath, files),
         )
         .then(() => env.getPackage(parsePackageName("pkg")))
         .then(
            () => "loaded",
            (error: unknown) => String((error as Error).message),
         );
   }

   it('a test that sets a #(secure) given while writing run_as="system"', async () => {
      const message = await load({
         "m.malloy": `${SECURE}${SOURCE}\n#(test) run_as="system" givens.ROLE="analyst" expect.empty\nquery: q is t -> { select: a }\n`,
      });
      expect(message).toContain("m.malloy line 5:");
      expect(message).toContain(
         'sets the #(secure) given ROLE but writes run_as="system"',
      );
      expect(message).toContain("[test-invalid]");
   });

   it('loads the same test written run_as="caller", or with run_as= left out', async () => {
      for (const runAs of ['run_as="caller" ', ""]) {
         expect(
            await load({
               "m.malloy": `${SECURE}${SOURCE}\n#(test) ${runAs}givens.ROLE="analyst" expect.empty\nquery: q is t -> { select: a }\n`,
            }),
         ).toBe("loaded");
         await fs.rm(path.join(rootDir, "env", "pkg"), {
            recursive: true,
            force: true,
         });
         env = await Environment.create("e", path.join(rootDir, "env"), []);
      }
   });

   it("an expect.file written outside the package", async () => {
      const message = await load({
         "m.malloy": `${SOURCE}\n#(test) expect.file="../elsewhere.csv"\nquery: q is t -> { select: a }\n`,
      });
      expect(message).toContain("m.malloy line 2:");
      expect(message).toContain("outside the package");
      expect(message).toContain("[test-invalid]");
   });

   it("a test name two model files declare", async () => {
      const message = await load({
         "a.malloy": `${SOURCE}\n#(test) name="same" expect.empty\nquery: q is t -> { select: a }\n`,
         "b.malloy": `source: u is duckdb.sql("SELECT 2 AS b")\n#(test) name="same" expect.empty\nquery: r is u -> { select: b }\n`,
      });
      expect(message).toContain(
         "b.malloy line 2: a.malloy also declares a test named `same`",
      );
      expect(message).toContain("[test-invalid]");
      expect(message).not.toContain("a.malloy line");
   });

   it("a #(test) note above primary_key:, which Malloy drops", async () => {
      const message = await load({
         "m.malloy": `source: t is duckdb.sql("SELECT 1 AS a") extend {\n  #(test) unique\n  primary_key: a\n}\n`,
      });
      expect(message).toContain("m.malloy line 2:");
      expect(message).toContain("above primary_key:");
      expect(message).toContain("[test-invalid]");
   });
});

describe("packageTestFindings", () => {
   const tests = (text: string, subject = "q") =>
      readTestNotes([{ text, placement: "query", subject }]).tests;

   it("leaves a test file's names and notes to the run", () => {
      expect(
         packageTestFindings([
            {
               modelPath: "a.malloy",
               tests: tests('#(test) name="x" expect.empty'),
            },
            {
               modelPath: "a.test.malloy",
               tests: tests('#(test) name="x" expect.empty'),
            },
            {
               modelPath: "tests/b.malloy",
               tests: tests('#(test) name="x" expect.empty'),
               text: "source: s is t extend {\n  #(test) unique\n  primary_key: a\n}\n",
            },
         ]),
      ).toEqual([]);
   });
});
