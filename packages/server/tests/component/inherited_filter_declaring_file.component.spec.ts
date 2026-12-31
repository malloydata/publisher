// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The info line an unverified inherited `where:` logs names the file that
 * declares it on `/compile` as on the query route. Append scope compiles the
 * saved model and the caller's text as one virtual file
 * (`__compile_check.malloy`), which is no file an author can open: a
 * declaration in the saved model's text is logged under the model's own
 * file, and one in the caller's text as the request's.
 */

import { afterAll, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { AccessDeniedError } from "../../src/errors";
import { logger } from "../../src/logger";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { declaringFileOf } from "../../src/service/governance/query_governor";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { testFileURL } from "../../src/test_helpers/test_file_url";
import { heldModel } from "../../src/test_helpers/spec_environment";

const DENY = "Inherited where: could not be verified; denying";
const ROWS = `duckdb.sql("select 1 as deal_id, false as is_deleted union all select 2, false union all select 3, true")`;

/** `base` writes the where:; `derived` defines the field it reads again. */
const MODEL = `source: base is ${ROWS} extend {
   measure: n is count()
   where: not is_deleted
}
source: derived is base extend { rename: was_deleted is is_deleted } extend {
   dimension: is_deleted is false
}
`;

const roots: string[] = [];
afterAll(async () => {
   for (const root of roots) {
      await fs.rm(root, { recursive: true, force: true });
   }
});

/** Each info line the denial logs while `act` runs, and whether it denied. */
async function denials(
   act: () => Promise<unknown>,
): Promise<Record<string, unknown>[]> {
   const info = spyOn(logger, "info");
   try {
      await expect(act()).rejects.toBeInstanceOf(AccessDeniedError);
      return info.mock.calls
         .filter((c) => String(c[0]) === DENY)
         .map((c) => (c as unknown[])[1] as Record<string, unknown>);
   } finally {
      info.mockRestore();
   }
}

describe("an unverified inherited where:'s declaring file, logged", () => {
   it("names the saved model on /compile, as the query route does", async () => {
      const root = await fs.mkdtemp(path.join(os.tmpdir(), "declaring-file-"));
      roots.push(root);
      const envPath = path.join(root, "env");
      await fs.mkdir(envPath, { recursive: true });
      const env = await Environment.create("e", envPath, []);
      const pkg = await env.installPackage("pkg", async (staging) => {
         writePackageFiles(staging, { "index.malloy": MODEL });
      });
      const query = "run: derived -> { aggregate: n }";
      const ran = await denials(async () =>
         (await heldModel(pkg, "index.malloy"))!.runQuery(
            unrecordedAudit(),
            { query, filterParams: {}, givens: {} },
            QueryPrivileges.of({ bypassFilters: true }),
         ),
      );
      const compiled = await denials(() =>
         env.compileSource("pkg", "index.malloy", query, false, {}, "append"),
      );
      expect(ran.length).toBeGreaterThan(0);
      expect(compiled.length).toBeGreaterThan(0);
      const file = (lines: Record<string, unknown>[]) =>
         String(lines[0].declaringFile);
      expect(file(ran)).toEndWith("/index.malloy");
      expect(file(compiled)).not.toContain("__compile_check");
      expect(path.basename(file(compiled))).toBe("index.malloy");
      expect(compiled[0].reason).toBe("redefined_field");
   });

   it("tells the saved model's lines from the caller's in the virtual file", () => {
      const saved = testFileURL("p", "index.malloy");
      const other = testFileURL("p", "deals.malloy");
      const region = {
         kind: "span" as const,
         url: testFileURL("p", "__compile_check.malloy"),
         fromLine: 10,
         text: "",
         savedUrl: saved,
      };
      const at = (line?: number, file = region.url) =>
         declaringFileOf(
            {
               declaringFile: file,
               ...(line !== undefined ? { declaringLine: line } : {}),
            },
            region,
         );
      expect(at(3)).toEqual({ declaringFile: saved });
      expect(at(10)).toEqual({ declaringFile: "<request text>" });
      // A line it cannot place names no file rather than the virtual one.
      expect(at(undefined)).toEqual({});
      // Any other file, or the query route, is logged as it is.
      expect(at(3, other)).toEqual({ declaringFile: other });
      expect(declaringFileOf({ declaringFile: saved }, undefined)).toEqual({
         declaringFile: saved,
      });
   });
});
