// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A report tile is one query expression. A linear report whose tile holds
 * more (an import, another statement, a definition) is refused at load as a
 * reader finding, and none of its tiles is compiled: text in a tile never
 * compiles outside what the report's model declares.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { attachedCells } from "../../test_helpers/attached_cells";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "./environment";
import { parsePackageName } from "../core/identity";
import { heldModel } from "../../test_helpers/spec_environment";

const MODEL = `source: t is duckdb.sql("SELECT 1 AS a") extend { view: v is { select: a } }\n`;

/** A linear report over `m.malloy` whose one tile is `tile`, as MOTLY quotes it. */
const report = (tile: string) =>
   `## artifact { layout="linear" title="x" tiles=[${JSON.stringify(tile)}] }\nimport "m.malloy"\n`;

describe("a linear report's tile", () => {
   let rootDir: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-tile-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("e", envPath, []);
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   for (const [what, tile] of [
      ["an import", 't -> v\nimport "i.txt"\nrun: q -> { select: a }'],
      ["a second run:", "t -> v\nrun: t -> { select: a }"],
      ["a definition", "t -> v\nsource: u is t"],
   ]) {
      it(`holding ${what} is refused at load, and no tile is compiled`, async () => {
         await env.installPackage("pkg", async (stagingPath) =>
            writePackageFiles(stagingPath, {
               "m.malloy": MODEL,
               "r.malloy": report(tile),
               "i.txt": `query: q is duckdb.sql("SELECT 2 AS a") -> { select: * }\n`,
            }),
         );
         const pkg = await env.getPackage(parsePackageName("pkg"));
         expect(pkg.getPackageMetadata().warnings).toContainEqual(
            expect.objectContaining({
               model: "r.malloy",
               severity: "error",
               code: "report-cells-unreadable",
               message: expect.stringContaining(
                  "holds more than one query expression",
               ),
            }),
         );
         expect(attachedCells((await heldModel(pkg, "r.malloy"))!)).toEqual([]);
      });
   }

   it("that is one expression is served", async () => {
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, {
            "m.malloy": MODEL,
            "r.malloy": report("t -> v"),
         }),
      );
      const pkg = await env.getPackage(parsePackageName("pkg"));
      expect(
         (pkg.getPackageMetadata().warnings ?? []).filter(
            (w) => w.code === "report-cells-unreadable",
         ),
      ).toEqual([]);
      expect(
         attachedCells((await heldModel(pkg, "r.malloy"))!).length,
      ).toBeGreaterThan(0);
   });
});
