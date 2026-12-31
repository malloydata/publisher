// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { CompileRefusedError } from "../../errors";
import { Environment } from "./environment";
import { writePackageFiles } from "../../test_helpers/temp_package";

/**
 * The fragment-checking advice in compile_model's tool description, pinned
 * against the REAL compiler.
 *
 * That description tells an agent how to validate part of a source: send a view
 * body as a top-level `query:`, or wrap a field in a throwaway `extend`, and do
 * not resubmit the source being edited. None of that is enforced by code, so
 * nothing but a test stops it from quietly becoming false. Asserting it against
 * a hand-written checker would be worthless: only Malloy decides what compiles.
 */

const MANIFEST = {
   name: "pkg",
   description: "fragments",
};

// `secret` is private on the base source, so nothing downstream may read it.
const MODEL = `##! experimental.access_modifiers
source: base is duckdb.sql("SELECT 1.5 as price, 90 as points, 'shh' as secret") include {
  public: price, points
  private: secret
}

source: sales is base extend {
  measure: record_count is count()
  measure: avg_price is avg(price)
  view: overview is { aggregate: record_count }
}
`;

describe("compile_model: checking part of a source", () => {
   let rootDir: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-frag-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(
            stagingPath,
            {
               "model.malloy": MODEL,
            },
            { manifest: MANIFEST },
         ),
      );
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   /** Error-severity messages from compiling `source` against the fixture. */
   async function errorsFor(source: string): Promise<string[]> {
      const result = await env.compileSource("pkg", "model.malloy", source);
      return (result.problems ?? [])
         .filter((p) => p.severity === "error")
         .map((p) => p.message);
   }

   /** The error a compile threw, or a failure when it unexpectedly succeeded. */
   async function refusalFor(source: string): Promise<Error> {
      try {
         await env.compileSource("pkg", "model.malloy", source);
      } catch (error) {
         return error as Error;
      }
      throw new Error(
         `Expected the compile to be refused, but it succeeded: ${source}`,
      );
   }

   describe("the two failures the description exists to explain", () => {
      /**
       * A bare `view:` is not a top-level statement, so it does not parse on
       * its own. It is REFUSED rather than reported as a diagnostic: the
       * append-scope gate reads the fragment by itself, and text it could not
       * parse is text it could not check, which is the same silence a
       * continuation fragment produces to get past it. The caller still learns
       * the fragment is the problem, through a 400 instead of a problems list.
       */
      it("refuses a bare view: fragment, which does not parse alone", async () => {
         const error = await refusalFor(
            "view: by_pts is { group_by: points, aggregate: record_count }",
         );
         expect(error).toBeInstanceOf(CompileRefusedError);
         expect(error.message).toContain("stands alone");
      });

      it("rejects resubmitting the source being edited", async () => {
         // The natural move when validating an edit, and it fails for a reason
         // that has nothing to do with the edit.
         const errors = await errorsFor(`source: sales is base extend {
  measure: record_count is count()
  view: by_pts is { group_by: points }
}`);
         expect(errors.join(" ")).toContain("Cannot redefine 'sales'");
      });
   });

   describe("the top-level query: form", () => {
      it("compiles a view body with no wrapper at all", async () => {
         expect(
            await errorsFor(
               "query: check is sales -> { group_by: points, aggregate: record_count }",
            ),
         ).toEqual([]);
      });

      it("still resolves measures the source inherits", async () => {
         expect(
            await errorsFor(
               "query: check is sales -> { aggregate: avg_price }",
            ),
         ).toEqual([]);
      });

      it("compiles clean with includeSql, and has no SQL to show", async () => {
         // A named query is not a `run:`, so the model has no final query.
         // This used to answer "Internal compiler error ... Model has no
         // queries." (code compiler-bug).
         const result = await env.compileSource(
            "pkg",
            "model.malloy",
            "query: check is sales -> { group_by: points, aggregate: record_count }",
            true,
         );
         expect(result.problems ?? []).toEqual([]);
         expect(result.sql).toBeUndefined();
      });

      it("still returns SQL with includeSql for a run: statement", async () => {
         const result = await env.compileSource(
            "pkg",
            "model.malloy",
            "run: sales -> { group_by: points, aggregate: record_count }",
            true,
         );
         expect(result.problems ?? []).toEqual([]);
         expect(result.sql).toContain("points");
      });

      it("shows no SQL for the saved model's own run: when the fragment declares only", async () => {
         // The saved model ends with a `run:`. The caller's fragment declares
         // a named query and runs nothing, so there is no SQL of theirs to
         // show: returning the saved `run:`'s SQL answers a question they
         // never asked.
         await env.installPackage("withrun", async (stagingPath) =>
            writePackageFiles(
               stagingPath,
               {
                  "model.malloy": `${MODEL}\nrun: sales -> { aggregate: saved_marker is count() }\n`,
               },
               { manifest: { name: "withrun", description: "fragments" } },
            ),
         );
         const declared = await env.compileSource(
            "withrun",
            "model.malloy",
            "query: check is sales -> { group_by: points, aggregate: record_count }",
            true,
         );
         expect(declared.problems ?? []).toEqual([]);
         expect(declared.sql).toBeUndefined();

         // A `run:` of the caller's own still returns its SQL, not the saved one.
         const ran = await env.compileSource(
            "withrun",
            "model.malloy",
            "run: sales -> { group_by: points, aggregate: record_count }",
            true,
         );
         expect(ran.sql).toContain("points");
         expect(ran.sql).not.toContain("saved_marker");
      });

      it("returns SQL for a run: of a query the saved model names", async () => {
         // Malloy places a reference to a saved query at the saved
         // definition, above the caller's text. The `run:` is still the
         // caller's, so its SQL comes back, refined or not.
         await env.installPackage("named", async (stagingPath) =>
            writePackageFiles(
               stagingPath,
               {
                  "model.malloy": `${MODEL}\nquery: saved_q is sales -> { group_by: points, aggregate: named_marker is count() }\n`,
               },
               { manifest: { name: "named", description: "fragments" } },
            ),
         );
         for (const text of [
            "run: saved_q",
            "run: saved_q + { limit: 1 }",
            "run: saved_q -> { select: points }",
         ]) {
            const result = await env.compileSource(
               "named",
               "model.malloy",
               text,
               true,
            );
            expect(result.problems ?? []).toEqual([]);
            expect(result.sql).toContain("points");
         }
      });
   });

   describe("the throwaway extend form", () => {
      const wrap = (fragment: string, into = "sales") =>
         `source: check is ${into} extend {\n${fragment}\n}`;

      it("compiles bare view, measure, and dimension fragments", async () => {
         expect(
            await errorsFor(
               wrap(
                  "view: by_pts is { group_by: points, aggregate: record_count }",
               ),
            ),
         ).toEqual([]);
         expect(
            await errorsFor(wrap("measure: max_price is max(price)")),
         ).toEqual([]);
         expect(
            await errorsFor(wrap("dimension: pricey is price > 1")),
         ).toEqual([]);
      });

      it("resolves measures the source inherits", async () => {
         expect(
            await errorsFor(wrap("view: v is { aggregate: avg_price }")),
         ).toEqual([]);
      });

      it("hides a private field exactly as an in-place extension does", async () => {
         // The fidelity claim in the description: the wrapper must not widen or
         // narrow visibility versus the edit it stands in for.
         const wrapped = await errorsFor(wrap("dimension: s is secret"));
         const inPlace = await errorsFor(
            "source: probe is base extend { dimension: s is secret }",
         );
         expect(wrapped.join(" ")).toContain("private");
         expect(inPlace.join(" ")).toContain("private");
      });

      it("reports a redefinition when the fragment reuses an existing name", async () => {
         // The documented caveat: an extension adds to the namespace rather
         // than overriding it, so checking an EDIT needs the fragment renamed.
         expect(
            await errorsFor(wrap("view: overview is { aggregate: avg_price }")),
         ).toEqual(["Cannot redefine 'overview'"]);

         expect(
            await errorsFor(
               wrap("view: overview__check is { aggregate: avg_price }"),
            ),
         ).toEqual([]);
      });
   });
});
