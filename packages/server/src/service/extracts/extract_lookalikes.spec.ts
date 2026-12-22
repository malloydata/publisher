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
import { unrecordedAudit } from "../governance/access_record";
import { Environment } from "../environment/environment";
import { parsePackageName } from "../core/identity";
import { heldModel } from "../../test_helpers/spec_environment";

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
      const ran = await (await heldModel(pkg, "m.malloy"))!.runQuery(
         unrecordedAudit(),
         { query: "run: t -> { select: a }" },
      );
      expect(ran.compactResult).toEqual([{ a: 1 }]);
   });

   for (const [what, lookalike] of [
      ["a comment", '// #(extract into="duckdb.x")'],
      ["a comment naming (extract)", "-- (extract) runs nightly"],
      ["a tag on another route", "#(extract-later)"],
   ]) {
      it(`queries and compiles a model holding ${what}, as read and as edited since`, async () => {
         const text = `${lookalike}\n${MODEL}`;
         const pkg = await install({ "m.malloy": text });
         const ran = await (await heldModel(pkg, "m.malloy"))!.runQuery(
            unrecordedAudit(),
            { query: "run: t -> { select: a }" },
         );
         expect(ran.compactResult).toEqual([{ a: 1 }]);
         const errors = async (
            source: string,
            scope: "append" | "file",
         ): Promise<unknown[]> =>
            (
               await env.compileSource(
                  "pkg",
                  "m.malloy",
                  source,
                  false,
                  undefined,
                  scope,
               )
            ).problems.filter((p) => p.severity === "error");
         expect(
            await errors("query: q is t -> { select: a }", "append"),
         ).toEqual([]);
         expect(
            await errors(`${text}query: q is t -> { select: a }\n`, "file"),
         ).toEqual([]);
         // Saved, not yet reloaded: the compile reads text the load never did.
         await fs.writeFile(
            path.join(pkg.getPackagePath(), "m.malloy"),
            `${text}source: u is t extend {}\n`,
         );
         expect(
            await errors("query: q is u -> { select: a }", "append"),
         ).toEqual([]);
      });
   }

   it("serves a model naming another package's extract table by no name", async () => {
      const pkg = await install({
         "m.malloy": `source: t is duckdb.sql("SELECT 'credible.extracts.orders__x0123456789abcdef__g2' AS a")\n`,
      });
      const served = (await (await heldModel(pkg, "m.malloy"))!.getModel()) as {
         modelDef?: string;
      };
      expect(served.modelDef).not.toContain("orders__x");
      expect(served.modelDef).toContain(
         "a table that is not one of this package's extracts",
      );
   });

   it("fails the load on a malformed #(extract), a near miss of the route", async () => {
      await expect(
         install({ "m.malloy": `#(extract into="duckdb.x")\n${MODEL}` }),
      ).rejects.toThrow(
         /did you mean `#\(extract\)`\?.*\[materialization-near-miss\]/,
      );
   });

   it("fails the load on a misspelled #(column), naming its file and line", async () => {
      await expect(
         install({
            "m.malloy": `${MODEL}source: q is t -> {\n  select:\n    #(colum) compare="exact"\n    a\n}\n`,
         }),
      ).rejects.toThrow(
         /^m\.malloy line 4: `#\(colum\) compare="exact"` is not read as `#\(column\)`, so it does nothing \(did you mean `#\(column\)`\?\); write `#\(column\)`\. \[materialization-near-miss\]$/,
      );
   });

   async function loadError(files: Record<string, string>): Promise<string> {
      return install(files).then(
         () => "loaded",
         (error: unknown) => String((error as Error).message),
      );
   }

   it("fails the load on a #(column) note on any field that cannot be read, naming file, line and fix", async () => {
      const message = await loadError({
         "m.malloy": `${MODEL}source: u is t extend {\n  #(column) type="int"\n  dimension: b is a + 1\n  view: v is {\n    group_by:\n      #(column) compare="nocase"\n      b\n  }\n}\nquery: q is u -> {\n  select:\n    #(colum) compare="exact"\n    a\n}\n`,
      });
      expect(message.split("\n")).toEqual([
         'm.malloy line 3: `#(column) type="int"`: `type=` is not a key `#(column)` reads, so it does nothing; remove it: #(column) reads only compare=. [column-unknown-key]',
         'm.malloy line 13: `#(colum) compare="exact"` is not read as `#(column)`, so it does nothing (did you mean `#(column)`?); write `#(column)`. [materialization-near-miss]',
         'm.malloy line 7: `#(column) compare="nocase"`: compare="nocase" is not read; write compare="exact" (origin, nocase, noaccent, pad and icu.<locale> are reserved), or remove the #(column) note. [column-invalid]',
      ]);
   });

   it("loads past an unreadable #(column) in a .malloynb, which a load ignores", async () => {
      const pkg = await install({
         "m.malloy": MODEL,
         "n.malloynb": `>>>malloy\nimport "m.malloy"\nquery: q is t -> {\n  select:\n    #(column) compare="exact\n    a\n}\n`,
      });
      expect(await heldModel(pkg, "n.malloynb")).toBeUndefined();
   });

   it('loads a valid #(column) compare="exact" on a field that is not an extract\'s, where it does nothing', async () => {
      const pkg = await install({
         "m.malloy": `${MODEL}source: u is t extend {\n  #(column) compare="exact"\n  dimension: b is a + 1\n}\n`,
      });
      expect(pkg).toBeDefined();
   });

   it("reports each #(column) problem on its own note's line", async () => {
      const message = await loadError({
         "m.malloy": `${MODEL}query: q is t -> {\n  select:\n    #(column) compare="exact"\n    #(column) type="int"\n    a\n}\n`,
      });
      expect(message).toBe(
         'm.malloy line 5: `#(column) type="int"`: `type=` is not a key `#(column)` reads, so it does nothing; remove it: #(column) reads only compare=. [column-unknown-key]',
      );
   });

   it("fails the load on a misspelled #(column) the same way on a dimension, a query's output and a view's output", async () => {
      const spellings = [
         '#(colum) compare="exact"',
         '#(Column) compare="exact"',
         '#(columns) compare="exact"',
         '#(column)compare="exact"',
      ];
      const dimension = spellings
         .map((n, i) => `  ${n}\n  dimension: d${i} is a`)
         .join("\n");
      const fields = spellings.map((n) => `      ${n}\n      a`);
      const message = await loadError({
         "m.malloy": `${MODEL}source: u is t extend {\n${dimension}\n  view: v is {\n    group_by:\n${fields.slice(0, 1).join("\n")}\n  }\n}\nquery: q is t -> {\n  select:\n${fields.slice(1, 2).join("\n")}\n}\nquery: r is t -> {\n  select:\n${fields.slice(2, 3).join("\n")}\n}\nquery: w is t -> {\n  select:\n${fields.slice(3).join("\n")}\n}\n`,
      });
      const lines = message.split("\n");
      // Four on the dimensions, one on each of the four outputs.
      expect(lines).toHaveLength(8);
      for (const line of lines) {
         expect(line).toMatch(
            /^m\.malloy line \d+: .*\[materialization-near-miss\]$/,
         );
      }
      for (const spelling of spellings) {
         expect(
            lines.filter((l) => l.includes(`\`${spelling}\``)),
         ).toHaveLength(2);
      }
   });

   for (const [route, payload] of [
      ["extract", 'into="duckdb.x"'],
      ["materialize", 'name="t"'],
      ["rollup", 'grain=["a"]'],
   ] as const) {
      for (const [where, definition] of [
         ["a query", "query: q is t -> { select: a }"],
         ["a source", "source: u is t -> { select: a }"],
      ] as const) {
         it(`fails the load on #(${route}) glued to its payload on ${where}`, async () => {
            const message = await loadError({
               "m.malloy": `${MODEL}#(${route})${payload}\n${definition}\n`,
            });
            expect(message).toBe(
               `m.malloy line 2: \`#(${route})${payload}\` is not read: nothing glued to \`#(${route})\` is, so it does nothing; put a space after \`#(${route})\`. [materialization-near-miss]`,
            );
         });
      }
   }

   it("loads a package whose fields carry the renderer's # column tag", async () => {
      const pkg = await install({
         "m.malloy": `${MODEL}query: q is t -> {\n  select:\n    # column { width=lg }\n    a\n}\n`,
      });
      expect(pkg).toBeDefined();
   });
});
