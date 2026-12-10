// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Caller-supplied Malloy text with an annotation over MAX_ANNOTATION_CHARS is
 * refused with a 400 before anything parses it, on every route that takes
 * such text: a query (REST and MCP share the use case), `/compile` and
 * `compile_model` at every scope and in a `files` overlay, and the report
 * write. Each refusal is asserted fast, since the point is that no parse ran.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { execFileSync } from "child_process";
import fsSync from "fs";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { CompileController } from "../controller/compile.controller";
import { ReportController } from "../controller/report.controller";
import { BadRequestError } from "../errors";
import { registerCompileTool } from "../mcp/tools/compile_tool";
import { QuerySlots } from "../query_concurrency";
import { fakeOf } from "../test_helpers/store_fakes";
import { writePackageFiles } from "../test_helpers/temp_package";
import { QueryUseCase, REST_QUERY_OPTIONS } from "../usecases/query";
import {
   annotationsWithinLimit,
   assertAnnotationsWithinLimit,
} from "./annotation_size";
import { setMalloyParserLoaderForTest } from "./authorize";
import { Environment } from "./environment";
import type { EnvironmentStore } from "./environment_store";
import type { ConfigFreezeReader, PackageLookup } from "./environment_ports";
import { MAX_ANNOTATION_CHARS } from "./motly";

/** No parse ran: a 600 KB annotation takes seconds to parse, and this a few milliseconds. */
const FAST_MS = 200;

const MODEL = `source: s is duckdb.sql("select 1 as a") extend {
  measure: c is count()
}
`;

/** `n` MOTLY properties on one line, `k0=0 k1=1 …`: the shape whose parse is slowest. */
const properties = (n: number) =>
   Array.from({ length: n }, (_, i) => `k${i}=${i}`).join(" ");

/** One `#` tag of about 600 KB, on the run statement. */
const BIG_TAG = `# ${properties(60_000)}\n`;
const BIG_QUERY = `${BIG_TAG}run: s -> { aggregate: c }`;
const BIG_FLAG = `##! ${properties(60_000)}\n${MODEL}`;

/** A model of many small annotations, far longer in all than the limit. */
const MANY_SMALL = Array.from(
   { length: 400 },
   (_, i) => `# label="Field ${i}" ${properties(8)}
#(doc) The ${i}th field, documented at some length so the file is large.
source: s${i} is duckdb.sql("select ${i} as a") extend {
  #| description="a block note"
  #|   color=blue
  |#
  dimension: d${i} is a
}
`,
).join("");

async function refusedFast(run: () => Promise<unknown>): Promise<Error> {
   const started = performance.now();
   const error = await run().then(
      () => new Error("expected a refusal"),
      (e: Error) => e,
   );
   expect(performance.now() - started).toBeLessThan(FAST_MS);
   expect(error).toBeInstanceOf(BadRequestError);
   expect(error.message).toContain(`${MAX_ANNOTATION_CHARS} characters`);
   return error;
}

describe("annotationsWithinLimit", () => {
   it("refuses one long line note, and accepts one at the limit", () => {
      const at = `# x="${"a".repeat(MAX_ANNOTATION_CHARS - 7)}"\n`;
      expect(at.length).toBe(MAX_ANNOTATION_CHARS);
      expect(annotationsWithinLimit(`${at}${MODEL}`)).toBe(true);
      expect(annotationsWithinLimit(`#${at}${MODEL}`)).toBe(false);
   });

   it("measures a block note whole, though each of its lines is short", () => {
      const body = Array.from({ length: 2_000 }, (_, i) => `k${i}=${i}`);
      expect(annotationsWithinLimit(`#|\n${body.join("\n")}\n|#\n`)).toBe(
         false,
      );
      // A closer at a column other than its opener's does not close the
      // block, so it cannot split one long block into short pieces.
      const split = body.map((line, i) => (i % 50 ? line : `  |#`));
      expect(annotationsWithinLimit(`#|\n${split.join("\n")}\n|#\n`)).toBe(
         false,
      );
      // An opener hidden in a string is no opener; the real one is measured.
      const hidden = `run: duckdb.sql("select '#|' as a") -> { select: * }\n`;
      expect(
         annotationsWithinLimit(`${hidden}#|\n${body.join("\n")}\n|#\n`),
      ).toBe(false);
   });

   it("accepts prose of any length, which is read as text, never parsed as a tag", () => {
      const prose = "A long paragraph of report prose. ".repeat(1_000);
      expect(
         annotationsWithinLimit(`##|(markdown) intro\n${prose}\n|##\n`),
      ).toBe(true);
      expect(annotationsWithinLimit(`#(doc) ${prose}\n${MODEL}`)).toBe(true);
      expect(annotationsWithinLimit(`#" ${prose}\n${MODEL}`)).toBe(true);
   });

   it("accepts a large model of many small annotations", () => {
      expect(MANY_SMALL.length).toBeGreaterThan(10 * MAX_ANNOTATION_CHARS);
      expect(annotationsWithinLimit(MANY_SMALL)).toBe(true);
   });

   it("accepts every Malloy file in the repository", () => {
      const root = path.resolve(__dirname, "../../../..");
      const files = execFileSync(
         "git",
         ["-C", root, "-c", "core.quotePath=false", "ls-files", "-z"],
         { encoding: "utf8" },
      )
         .split("\0")
         .filter((f) => f.endsWith(".malloy") || f.endsWith(".malloynb"));
      expect(files.length).toBeGreaterThan(100);
      const refused = files.filter(
         (f) =>
            !annotationsWithinLimit(
               fsSync.readFileSync(path.join(root, f), "utf8"),
            ),
      );
      expect(refused).toEqual([]);
   });

   it("over-measures without Malloy's lexer, never under", () => {
      setMalloyParserLoaderForTest(() => null);
      try {
         const block = `#|\n${"k=1\n".repeat(MAX_ANNOTATION_CHARS / 4)}|#\n`;
         expect(annotationsWithinLimit(`${block}${MODEL}`)).toBe(false);
         expect(annotationsWithinLimit(`#${"a".repeat(9000)}\n`)).toBe(false);
         expect(annotationsWithinLimit(`# a=1\n${MODEL.repeat(1_000)}`)).toBe(
            true,
         );
      } finally {
         setMalloyParserLoaderForTest();
      }
   });

   it("is fast on a megabyte of annotation", () => {
      const text = `# ${properties(100_000)}\n`;
      const started = performance.now();
      expect(() => assertAnnotationsWithinLimit(text)).toThrow(BadRequestError);
      expect(performance.now() - started).toBeLessThan(FAST_MS);
   });
});

describe("routes that take caller Malloy text", () => {
   let rootDir: string;
   let env: Environment;

   beforeAll(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-annot-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("env", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, { "m.malloy": MODEL }),
      );
   });

   afterAll(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   const compile = (
      source: string | undefined,
      scope: "append" | "file" | "package",
      overlay?: { path: string; content: string }[],
   ) =>
      env.compileSource(
         "pkg",
         "m.malloy",
         source,
         false,
         undefined,
         scope,
         undefined,
         overlay,
      );

   it("refuses an oversized annotation at every compile scope", async () => {
      await refusedFast(() => compile(BIG_QUERY, "append"));
      await refusedFast(() => compile(BIG_FLAG, "file"));
      await refusedFast(() => compile(`${BIG_TAG}${MODEL}`, "file"));
      await refusedFast(() => compile(BIG_FLAG, "package"));
   });

   it("refuses one in a `files` overlay", async () => {
      await refusedFast(() =>
         compile(undefined, "package", [
            { path: "extra.malloy", content: BIG_FLAG },
         ]),
      );
      await refusedFast(() =>
         compile(undefined, "file", [{ path: "m.malloy", content: BIG_FLAG }]),
      );
   });

   it("compiles a large model of many small annotations", async () => {
      const { problems } = await compile(MANY_SMALL, "file");
      expect(problems.filter((p) => p.severity === "error")).toEqual([]);
   });

   it("refuses one through compile_model (MCP)", async () => {
      type Handler = (
         params: Record<string, unknown>,
      ) => Promise<{ isError?: boolean; content: { text?: string }[] }>;
      let handler: Handler | undefined;
      registerCompileTool(
         {
            registerTool: (_n: string, _c: unknown, h: Handler) => {
               handler = h;
            },
         } as never,
         new CompileController({
            getEnvironment: async () => env,
         } as unknown as EnvironmentStore),
         new QuerySlots(),
      );
      const started = performance.now();
      const result = await handler!({
         environmentName: "env",
         packageName: "pkg",
         modelPath: "m.malloy",
         source: BIG_FLAG,
         scope: "file",
      });
      expect(performance.now() - started).toBeLessThan(FAST_MS);
      expect(result.isError).toBe(true);
      expect(JSON.stringify(result.content)).toContain(
         `${MAX_ANNOTATION_CHARS} characters`,
      );
   });

   it("refuses one in a query's text or names, before the model is looked up", async () => {
      const useCase = new QueryUseCase(
         fakeOf<PackageLookup>({
            getEnvironment: async () => {
               throw new Error("looked up the model");
            },
         }),
         new QuerySlots(),
      );
      const command = {
         environmentName: "env",
         packageName: "pkg",
         modelPath: "m.malloy",
         identity: {},
      };
      const options = { ...REST_QUERY_OPTIONS, shape: "full" as const };
      await refusedFast(() =>
         useCase.run({ ...command, query: BIG_QUERY }, options, (o) => o),
      );
      await refusedFast(() =>
         useCase.run(
            { ...command, sourceName: `s\n${BIG_TAG}`, queryName: "v" },
            options,
            (o) => o,
         ),
      );
   });

   it("refuses one in a report write, before the package is read", async () => {
      const controller = new ReportController(
         fakeOf<PackageLookup & ConfigFreezeReader>({
            publisherConfigIsFrozen: false,
            getEnvironment: async () => {
               throw new Error("read the package");
            },
         }),
      );
      await refusedFast(() =>
         controller.putReportSource("env", "pkg", "r.malloy", {
            source: `## artifact { layout="grid" }\n${BIG_TAG}${MODEL}`,
         }),
      );
   });
});
