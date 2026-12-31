// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "./environment";

/**
 * compile_model's diagnostics carry the schema read's error, which Malloy
 * wraps in its own words (`Invalid SQL, …`), so a check anchored at the
 * start of the message never saw it. A DuckDB INTERNAL or FATAL error's text,
 * which can quote a value or a server path, is fixed words there, as a load
 * records it (#2379); a Catalog or Binder Error keeps the text that says
 * what to fix.
 */
const VALUE = "alice@example.com";
const FATAL = `INTERNAL Error: Attempted to compare '${VALUE}'\nThis error signals an assertion failure within DuckDB.`;
const MODEL = `source: base is duckdb.sql("select 1 as id")`;

/** The object on `proto`'s chain that defines `name` itself. */
function prototypeOwning(proto: object, name: string): object {
   for (let p: object | null = proto; p; p = Object.getPrototypeOf(p)) {
      if (Object.hasOwn(p, name)) return p;
   }
   throw new Error(`${name} is not on the prototype chain`);
}

describe("a compile diagnostic for a DuckDB error", () => {
   let rootDir: string;
   let env: Environment;
   let fetch: ReturnType<typeof spyOn>;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-fatal-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, { "m.malloy": MODEL }),
      );
      // Spy on the prototype that owns the method: a spy on
      // DuckDBConnection.prototype restores as an own property there, which
      // duckdb_hard_close.spec's member audit then reads as a new member.
      const owner = prototypeOwning(
         DuckDBConnection.prototype,
         "fetchSchemaForSQLStruct",
      ) as typeof DuckDBConnection.prototype;
      const real = owner.fetchSchemaForSQLStruct;
      fetch = spyOn(owner, "fetchSchemaForSQLStruct").mockImplementation(
         function (this: DuckDBConnection, ...args: Parameters<typeof real>) {
            const [sql] = args;
            if (sql.selectStr.includes("fatal_marker"))
               return Promise.resolve({ error: FATAL });
            if (sql.selectStr.includes("catalog_marker"))
               return Promise.resolve({
                  error: 'Catalog Error: Table with name "ordrs" does not exist!',
               });
            return real.apply(this, args);
         },
      );
   });

   afterEach(async () => {
      fetch.mockRestore();
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   // File scope compiles the submitted text against this thread's
   // connections, which the spy answers; append refuses raw SQL first.
   const messages = async (marker: string) => {
      const { problems } = await env.compileSource(
         "pkg",
         "m.malloy",
         `${MODEL}\nsource: probe is duckdb.sql("select 1 as ${marker}")`,
         false,
         undefined,
         "file",
      );
      return problems.map((p) => p.message);
   };

   it("is fixed words after Malloy's own", async () => {
      const found = await messages("fatal_marker");
      expect(found.length).toBeGreaterThan(0);
      expect(JSON.stringify(found)).not.toContain(VALUE);
      expect(JSON.stringify(found)).not.toContain("assertion failure");
      expect(found).toContainEqual(
         expect.stringMatching(/^Invalid SQL, INTERNAL Error: .*withheld/),
      );
   });

   it("append: withholds it in the refusal for a base model that does not compile", async () => {
      // The saved model's own schema read hits the fatal error, so append
      // refuses with the base model's problems.
      await fs.writeFile(
         path.join(rootDir, "env", "pkg", "m.malloy"),
         `source: base is duckdb.sql("select 1 as id, 2 as fatal_marker")`,
      );
      const refusal = await env
         .compileSource(
            "pkg",
            "m.malloy",
            "query: q is base -> { select: id }",
            false,
            undefined,
            "append",
         )
         .then(
            () => undefined,
            (e: unknown) => e as Error,
         );
      expect(refusal).toBeInstanceOf(Error);
      expect(refusal?.message).not.toContain(VALUE);
      expect(refusal?.message).toContain(
         "Problems: Invalid SQL, INTERNAL Error: ",
      );
   });

   it("keeps a Catalog Error's text", async () => {
      expect(await messages("catalog_marker")).toContainEqual(
         'Invalid SQL, Catalog Error: Table with name "ordrs" does not exist!',
      );
   });
});
