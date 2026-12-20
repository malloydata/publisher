// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A gate with no condition (`#(authorize)` or `#(access_filter)` and nothing
 * after it) on a source fails the load as `<route>-invalid`, naming the file
 * and line, with a 400, as the load's other refusals of an invalid annotation
 * answer.
 * It once failed the publish with a 500 and no location.
 */

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   BadRequestError,
   errorMapping,
   ModelCompilationError,
} from "../../errors";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";
import { deserializeError, serializeError } from "../package/load/error_wire";

const dirs: string[] = [];

afterEach(() => {
   for (const dir of dirs.splice(0)) {
      fs.rmSync(dir, { recursive: true, force: true });
   }
});

const RAW = `source: raw is duckdb.sql("""SELECT 1 AS amount, 'A' AS category""")\n`;

/** Load `files` as a package; the error it fails with, if any. */
async function load(files: Record<string, string>): Promise<unknown> {
   const root = fs.mkdtempSync(path.join(os.tmpdir(), "empty-gate-"));
   dirs.push(root);
   const envPath = path.join(root, "env");
   fs.mkdirSync(envPath, { recursive: true });
   writePackageFiles(path.join(envPath, "pkg"), files, {
      manifest: { name: "pkg", version: "1.0.0" },
   });
   try {
      const env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
      return undefined;
   } catch (error) {
      return error;
   }
}

/** Assert `error` is the 400 refusal, with exactly `lines`. */
function expectRefusal(error: unknown, lines: string[]): void {
   expect(error).toBeInstanceOf(BadRequestError);
   expect(errorMapping(error).status).toBe(400);
   expect((error as Error).message.split("\n")).toEqual(lines);
}

const line = (file: string, n: number, route: string, code: string) =>
   `${file} line ${n}: \`#(${route})\` has no condition, so there is nothing to enforce; ` +
   `write the condition after it, such as \`#(${route}) $ROLE = 'analyst'\`, or remove it. [${code}]`;

describe("a gate with no condition", () => {
   for (const [route, code] of [
      ["authorize", "authorize-invalid"],
      ["access_filter", "access-filter-invalid"],
   ] as const) {
      it(`on a source fails the load as ${code}, with its line`, async () => {
         const error = await load({
            "model.malloy": `${RAW}#(${route})\nsource: s is raw\n`,
         });
         expectRefusal(error, [line("model.malloy", 2, route, code)]);
      });

      // A gate is enforced only on a source; one anywhere else is refused as
      // misplaced, condition or not, as before the empty-gate refusal.
      it(`on a field fails the load as misplaced, not as ${code}`, async () => {
         const error = await load({
            "model.malloy": `${RAW}source: s is raw extend {\n  #(${route})\n  dimension: c2 is category\n}\n`,
         });
         expect(error).toBeInstanceOf(ModelCompilationError);
         expect(errorMapping(error).status).toBe(424);
         const message = (error as Error).message;
         expect(message).toMatch(/never enforced.*field "c2" of source "s"/s);
         expect(message).not.toContain("has no condition");
      });

      it(`in an imported file names that file (${code})`, async () => {
         const error = await load({
            "base.malloy": `${RAW}#(${route})\nsource: s is raw\n`,
            "model.malloy": `import "base.malloy"\nsource: t is s\n`,
         });
         expect(error).toBeInstanceOf(BadRequestError);
         expect((error as Error).message).toContain(
            line("base.malloy", 2, route, code),
         );
      });
   }

   it("in a notebook cell names the cell's line, never an internal URL", async () => {
      const error = await load({
         "n.malloynb": `>>>malloy\n${RAW}#(authorize)\nsource: s is raw\n`,
      });
      expect(error).toBeInstanceOf(BadRequestError);
      expect(errorMapping(error).status).toBe(400);
      const message = (error as Error).message;
      expect(message).toContain(
         "a notebook cell, line 2 of the cell: `#(authorize)` has no condition",
      );
      expect(message).toContain("[authorize-invalid]");
      expect(message).not.toContain("internal://");
   });

   it("lists every empty gate in one refusal", async () => {
      const error = await load({
         "model.malloy": `${RAW}#(authorize)\nsource: s is raw\n#(access_filter)\nsource: t is raw\n`,
      });
      expectRefusal(error, [
         line("model.malloy", 2, "authorize", "authorize-invalid"),
         line("model.malloy", 4, "access_filter", "access-filter-invalid"),
      ]);
   });

   it("still loads a gate with a condition", async () => {
      expect(
         await load({
            "model.malloy": `##! experimental { givens }\ngiven: ROLE :: string\n${RAW}#(authorize) $ROLE = 'analyst'\nsource: s is raw\n`,
         }),
      ).toBeUndefined();
   });
});

describe("the load worker's error wire", () => {
   it("keeps a BadRequestError a 400 across the boundary", () => {
      const back = deserializeError(serializeError(new BadRequestError("no")));
      expect(back).toBeInstanceOf(BadRequestError);
      expect(back.message).toBe("no");
      expect(errorMapping(back).status).toBe(400);
   });

   it("does not widen a plain Error into a 400", () => {
      const back = deserializeError(serializeError(new Error("boom")));
      expect(back).not.toBeInstanceOf(BadRequestError);
   });
});
