// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";

import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import { parsePackageName } from "../core/identity";
import { ExtractBinder } from "../extracts/extract_binding";
import { Environment } from "./environment";

describe("a compile check of a package whose database never answers", () => {
   usePackageLoadPool();
   let rootDir: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-csd-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("e", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, {
            "m.malloy": `source: t is duckdb.sql("SELECT 1 AS a")\n`,
         }),
      );
   });
   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   const check = (text: string, scope: "file" | "append" = "file") =>
      env.compileSource("pkg", "m.malloy", text, false, undefined, scope);

   /** Runs `fn` with each SQL text's columns read as `read` says, each limit a hundred times as fast. */
   async function reading(
      read: (sql: string) => Promise<{ error: string } | undefined>,
      fn: () => Promise<void>,
   ): Promise<void> {
      const pkg = await env.getPackage(parsePackageName("pkg"));
      const connection = await pkg
         .getMalloyConfig()
         .connections.lookupConnection("duckdb");
      const real = connection.fetchSchemaForSQLStruct.bind(connection);
      const reads = spyOn(
         connection,
         "fetchSchemaForSQLStruct",
      ).mockImplementation(
         async (text, options) =>
            (await read(text.selectStr)) ?? real(text, options),
      );
      const setReal = globalThis.setTimeout;
      const timers = spyOn(globalThis, "setTimeout").mockImplementation(((
         fn: () => void,
         ms = 0,
      ) => setReal(fn, ms >= 1_000 ? ms / 100 : ms)) as never);
      try {
         await fn();
         expect(reads).toHaveBeenCalled();
      } finally {
         timers.mockRestore();
         reads.mockRestore();
      }
   }
   const said = ({ problems }: Awaited<ReturnType<typeof check>>) =>
      problems.map((p) => `${p.severity}: ${p.message}`);

   it("ends at its limit, says why, and lets the next check in", async () => {
      await reading(
         () => new Promise(() => {}),
         async () => {
            const problems = said(
               await check(`source: u is duckdb.sql("SELECT 2 AS b")\n`),
            );
            expect(problems.join()).toContain("error: ");
            expect(problems.join()).toContain("duckdb did not answer");
         },
      );
      const after = await check(`source: v is duckdb.sql("SELECT 3 AS c")\n`);
      expect(after.problems).toEqual([]);
   });

   it("reports the one table that is missing, among sources of a slow database that answers each", async () => {
      await reading(
         async (sql) => {
            await new Promise((resolve) => setTimeout(resolve, 1_200));
            return sql.includes("gone")
               ? { error: "no table gone" }
               : undefined;
         },
         async () => {
            const problems = said(
               await check(
                  `source: g is duckdb.sql("SELECT 1 AS gone")
source: u is duckdb.sql("SELECT 2 AS b")
source: v is duckdb.sql("SELECT 3 AS c")
`,
               ),
            );
            expect(problems).toHaveLength(1);
            expect(problems[0]).toContain("no table gone");
         },
      );
   });

   it("warns of an extract that it could not check, and stays a success", async () => {
      const unchecked = { modelPath: "x.malloy", message: "not checked" };
      const whatIf = spyOn(
         ExtractBinder.prototype,
         "withWhatIf",
      ).mockImplementation((_, fn) => fn(() => [unchecked]));
      try {
         const text = `source: w is duckdb.sql("SELECT 4 AS d")\n`;
         expect((await check(text)).problems).toMatchObject([
            {
               severity: "warn",
               code: "extract-origin-unreachable",
               message: "not checked",
               model: "x.malloy",
            },
         ]);
         // Text to append declares no extract.
         const append = await check(
            "query: more is t -> { select: a }",
            "append",
         );
         expect(append.problems).toEqual([]);
         expect(whatIf).toHaveBeenCalledTimes(2);
      } finally {
         whatIf.mockRestore();
      }
   });
});
