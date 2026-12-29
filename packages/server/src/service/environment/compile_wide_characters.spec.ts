// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A compile problem's columns are a string's, as an editor counts them, on a
 * line with an emoji and after one, at each scope and in a package check.
 * Malloy counts an emoji as one character (service/core/text_span.ts).
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Package } from "../package/package";
import { Environment } from "./environment";

const RAW = `// \u{1F4C8}
source: raw is duckdb.sql("""SELECT 'A' AS category, 1 AS amount""")
`;
const BAD =
   "source: bad is raw extend { where: category != '\u{1F4C8}' dimension: q is nosuch }\n";

describe("a compile problem after an emoji", () => {
   let rootDir: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-wide-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, { "model.malloy": RAW }),
      );
   });

   afterEach(async () => {
      await env.closeAllConnections();
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   /** The text each problem points at in `text`, by its columns as they are. */
   const pointedAt = (
      text: string,
      problems: readonly unknown[],
   ): (string | undefined)[] =>
      problems.map((problem) => {
         const { start, end } = (
            problem as {
               at: {
                  range: Record<
                     "start" | "end",
                     { line: number; character: number }
                  >;
               };
            }
         ).at.range;
         expect(end.line).toBe(start.line);
         return text
            .split("\n")
            [start.line]?.slice(start.character, end.character);
      });

   for (const scope of ["append", "file", "package"] as const) {
      it(`points at the name at scope "${scope}"`, async () => {
         const { problems } = await env.compileSource(
            "pkg",
            "model.malloy",
            scope === "append" ? BAD : RAW + BAD,
            false,
            undefined,
            scope,
         );
         // Appended text is compiled after the model's own.
         const whole = problems.filter((p) => p.code === "field-not-found");
         const text = scope === "append" ? `${RAW}\n${BAD}` : RAW + BAD;
         expect(pointedAt(text, whole)).toEqual(["nosuch"]);
      });
   }

   it("points at the name in a package check", async () => {
      const dir = path.join(rootDir, "broken");
      await fs.mkdir(dir);
      writePackageFiles(dir, { "model.malloy": RAW + BAD });
      const [failed] = await Package.compileErrorsOf(
         "testEnv",
         "broken",
         dir,
         () => env.getEnvironmentMalloyConfig(),
      );
      expect(pointedAt(RAW + BAD, failed.problems)).toEqual(["nosuch"]);
   });
});
