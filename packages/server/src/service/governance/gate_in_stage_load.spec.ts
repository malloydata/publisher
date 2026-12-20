// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A gate (`#(authorize)`, `#(access_filter)`) written inside a view's or
 * query's stages, or before a `run:` statement, is read by nothing: it fails
 * the load as `<route>-invalid` with its file and line, a 400, as the load's
 * other refusals of an invalid annotation answer. It once loaded with no
 * finding.
 */

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { BadRequestError, errorMapping } from "../../errors";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";

const dirs: string[] = [];

afterEach(() => {
   for (const dir of dirs.splice(0)) {
      fs.rmSync(dir, { recursive: true, force: true });
   }
});

const HEADER = `##! experimental { givens }
given: ROLE :: string
source: raw is duckdb.sql("""SELECT 1 AS amount, 'A' AS category""")
`;

/** Load `model` as a package's only file; the error it fails with, if any. */
async function load(model: string): Promise<unknown> {
   const root = fs.mkdtempSync(path.join(os.tmpdir(), "gate-in-stage-"));
   dirs.push(root);
   const envPath = path.join(root, "env");
   fs.mkdirSync(envPath, { recursive: true });
   writePackageFiles(
      path.join(envPath, "pkg"),
      { "model.malloy": model },
      { manifest: { name: "pkg", version: "1.0.0" } },
   );
   try {
      const env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
      return undefined;
   } catch (error) {
      return error;
   }
}

/** Each shape: the model with `gate` written in it, and the gate's line. */
const SHAPES: [
   name: string,
   model: (gate: string) => string,
   line: number,
   where: string,
][] = [
   [
      "in a view's stage",
      (gate) =>
         `${HEADER}source: s is raw extend {\n  view: v is {\n    ${gate}\n    group_by: category\n  }\n}\n`,
      6,
      "in a query stage (before `group_by:`)",
   ],
   [
      "in a named query's stage",
      (gate) =>
         `${HEADER}query: q is raw -> {\n  ${gate}\n  group_by: category\n}\n`,
      5,
      "in a query stage (before `group_by:`)",
   ],
   [
      "before a nest:",
      (gate) =>
         `${HEADER}source: s is raw extend {\n  view: v is { group_by: category }\n  view: w is {\n    group_by: amount\n    ${gate}\n    nest: v\n  }\n}\n`,
      8,
      "in a query stage (before `nest:`)",
   ],
   [
      "in a run: query's stage",
      (gate) => `${HEADER}run: raw -> {\n  ${gate}\n  group_by: category\n}\n`,
      5,
      "in a query stage (before `group_by:`)",
   ],
   [
      "in a view nested in a run: query",
      (gate) =>
         `${HEADER}run: raw -> {\n  group_by: amount\n  nest: x is {\n    ${gate}\n    group_by: category\n  }\n}\n`,
      7,
      "in a query stage (before `group_by:`)",
   ],
   [
      "before run:",
      (gate) => `${HEADER}${gate}\nrun: raw -> { group_by: category }\n`,
      4,
      "before a `run:` statement",
   ],
];

describe("a gate where no gate is read", () => {
   for (const [route, code] of [
      ["authorize", "authorize-misplaced"],
      ["access_filter", "access-filter-misplaced"],
   ] as const) {
      for (const [name, model, line, where] of SHAPES) {
         it(`#(${route}) ${name} fails the load as ${code}, with its line`, async () => {
            const error = await load(model(`#(${route}) $ROLE = 'a'`));
            expect(error).toBeInstanceOf(BadRequestError);
            expect(errorMapping(error).status).toBe(400);
            expect((error as Error).message).toBe(
               `model.malloy line ${line}: \`#(${route})\` is written ${where}, ` +
                  `where a gate is never read; write it on the \`source:\` ` +
                  `statement it is for, or remove it. [${code}]`,
            );
         });
      }
   }

   it("reports a view's stage gate once when a run: reuses the view", async () => {
      const error = await load(
         `${HEADER}source: s is raw extend {\n  view: v is {\n    #(authorize) $ROLE = 'a'\n    group_by: category\n  }\n}\nrun: s -> v\n`,
      );
      expect(error).toBeInstanceOf(BadRequestError);
      expect((error as Error).message.split("\n")).toHaveLength(1);
      expect((error as Error).message).toContain("model.malloy line 6:");
   });

   it("still loads a gate on a source whose views and queries have stages", async () => {
      expect(
         await load(
            `${HEADER}#(authorize) $ROLE = 'a'\nsource: s is raw extend {\n  view: v is { group_by: category }\n  view: w is { group_by: amount; nest: v }\n}\nquery: q is s -> { group_by: category }\nrun: s -> { group_by: category }\n`,
         ),
      ).toBeUndefined();
   });
});
