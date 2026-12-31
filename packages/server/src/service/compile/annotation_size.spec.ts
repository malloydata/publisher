// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Caller-supplied Malloy text whose annotations break a bound (one tag's
 * length or nesting, the request's tags in all, one prose note's length) is
 * refused with a 400 before anything parses it, on every route that takes
 * such text: a query (REST and MCP share the use case), `/compile` and
 * `compile_model` at every scope and in a `files` overlay, and the report
 * write. Each refusal is asserted fast, since the point is that no parse ran.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { execFileSync } from "child_process";
import fsSync from "fs";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { CompileController } from "../../controller/compile.controller";
import { ReportController } from "../../controller/report.controller";
import { BadRequestError } from "../../errors";
import { registerCompileTool } from "../../mcp/tools/compile_tool";
import { QuerySlots } from "../query/query_concurrency";
import { fakeOf } from "../../test_helpers/store_fakes";
import { testFileURL } from "../../test_helpers/test_file_url";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { QueryUseCase, REST_QUERY_OPTIONS } from "../../usecases/query";
import {
   annotationLimitProblem,
   assertAnnotationsWithinLimits,
   MAX_ANNOTATION_CHARS_TOTAL,
   MAX_ANNOTATION_DEPTH,
   MAX_PROSE_NOTE_CHARS,
} from "./annotation_size";
import { setMalloyParserLoaderForTest } from "../governance/authorize";
import { Environment } from "../environment/environment";
import type { EnvironmentStore } from "../server_root/environment_store";
import type {
   ConfigFreezeReader,
   PackageLookup,
} from "../server_root/environment_ports";
import { MAX_ANNOTATION_CHARS } from "../core/annotations/motly";

/** Refused before any parse ran: never held to less than this. */
const FAST_MS = 200;

const MODEL = `source: s is duckdb.sql("select 1 as a") extend {
  measure: c is count()
}
`;

/** `n` MOTLY properties on one line, `k0=0 k1=1 …`. */
const properties = (n: number) =>
   Array.from({ length: n }, (_, i) => `k${i}=${i}`).join(" ");

/** One `#` tag of about 600 KB, on the run statement. */
const BIG_TAG = `# ${properties(60_000)}\n`;
const BIG_QUERY = `${BIG_TAG}run: s -> { aggregate: c }`;
const BIG_FLAG = `##! ${properties(60_000)}\n${MODEL}`;

/** A tag nested `n` braces deep. */
const nested = (n: number) => `a{`.repeat(n) + "}".repeat(n);
/**
 * A hundred 7 KB tags, each of braces nested to the depth bound: each tag
 * passes the length and depth bounds, the request is far over its total.
 */
const NESTED_TAGS = Array.from(
   { length: 100 },
   () => `# ${`${nested(MAX_ANNOTATION_DEPTH)} `.repeat(140)}\n`,
).join("");
const NESTED_QUERY = `${NESTED_TAGS}run: s -> { aggregate: c }`;
const NESTED_FLAGS = `${NESTED_TAGS.replace(/^# /gm, "##! ")}${MODEL}`;

/** A model of many small annotations, much longer than one tag's bound. */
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

const ok = (text: string) => annotationLimitProblem([text]) === undefined;

/**
 * How long a refusal may take: under half of what compiling the nested tags
 * unguarded takes on this machine now, warm, so a refusal that parsed them first
 * could not pass, and never less than FAST_MS. A fixed bound alone measures
 * the machine: a macOS runner running three suites at once took 222-230 ms
 * for a refusal a laptop makes in under 10 ms. The compile slows with it.
 */
let fastMs = FAST_MS;

beforeAll(async () => {
   const duckdb = new DuckDBConnection("duckdb", ":memory:");
   try {
      // Each compile on a runtime of its own; the second, warm, is the one
      // measured, so a cold start does not inflate the bound.
      const compile = async () => {
         const runtime = new Runtime({
            urlReader: { readURL: async () => NESTED_FLAGS },
            connections: new FixedConnectionMap(
               new Map([["duckdb", duckdb]]),
               "duckdb",
            ),
         });
         const started = performance.now();
         await runtime.getModel(new URL(testFileURL("unguarded", "m.malloy")));
         return performance.now() - started;
      };
      await compile();
      fastMs = Math.max(FAST_MS, (await compile()) / 2);
   } finally {
      await duckdb.close();
   }
});

/**
 * The shortest of three tries, in ms. A refusal that parsed first is slow every
 * time, while a busy runner slows one try now and then: a single try failed a
 * macOS gate at 211 ms against 200 for one that a laptop makes in about 17 ms.
 */
async function bestOfThree(run: () => unknown): Promise<number> {
   let best = Infinity;
   for (let i = 0; i < 3; i++) {
      const started = performance.now();
      await run();
      best = Math.min(best, performance.now() - started);
   }
   return best;
}

async function refusedFast(
   run: () => Promise<unknown>,
   says: string,
): Promise<void> {
   const best = await bestOfThree(async () => {
      const error = await run().then(
         () => new Error("expected a refusal"),
         (e: Error) => e,
      );
      expect(error).toBeInstanceOf(BadRequestError);
      expect(error.message).toContain(says);
   });
   expect(best).toBeLessThan(fastMs);
}

const LONG = `${MAX_ANNOTATION_CHARS} characters`;
const TOTAL = `${MAX_ANNOTATION_CHARS_TOTAL} characters`;

describe("annotationLimitProblem", () => {
   it("refuses one long line note, and accepts one at the limit", () => {
      const at = `# x="${"a".repeat(MAX_ANNOTATION_CHARS - 7)}"\n`;
      expect(at.length).toBe(MAX_ANNOTATION_CHARS);
      expect(ok(`${at}${MODEL}`)).toBe(true);
      expect(annotationLimitProblem([`#${at}${MODEL}`])).toContain(LONG);
   });

   it("measures a block note whole, though each of its lines is short", () => {
      const body = Array.from({ length: 2_000 }, (_, i) => `k${i}=${i}`);
      expect(ok(`#|\n${body.join("\n")}\n|#\n`)).toBe(false);
      // A closer at a column other than its opener's does not close the
      // block, so it cannot split one long block into short pieces.
      const split = body.map((line, i) => (i % 50 ? line : `  |#`));
      expect(ok(`#|\n${split.join("\n")}\n|#\n`)).toBe(false);
      // An opener hidden in a string is no opener; the real one is measured.
      const hidden = `run: duckdb.sql("select '#|' as a") -> { select: * }\n`;
      expect(ok(`${hidden}#|\n${body.join("\n")}\n|#\n`)).toBe(false);
   });

   it("refuses tags that add up past the request's total, across texts", () => {
      const tag = `# ${properties(700)}\n`;
      const count = Math.ceil(MAX_ANNOTATION_CHARS_TOTAL / tag.length);
      expect(ok(tag.repeat(count - 1))).toBe(true);
      expect(annotationLimitProblem([tag.repeat(count)])).toContain(TOTAL);
      // An overlay's files are one request.
      const half = tag.repeat(Math.ceil(count / 2));
      expect(ok(half)).toBe(true);
      expect(annotationLimitProblem([half, half])).toContain(TOTAL);
   });

   it("refuses a tag nested past the depth bound, however short", () => {
      expect(ok(`# ${nested(MAX_ANNOTATION_DEPTH)}\n${MODEL}`)).toBe(true);
      expect(
         annotationLimitProblem([
            `# ${nested(MAX_ANNOTATION_DEPTH + 1)}\n${MODEL}`,
         ]),
      ).toContain(`${MAX_ANNOTATION_DEPTH} deep`);
      expect(
         annotationLimitProblem([`# a=${"[".repeat(40)}\n${MODEL}`]),
      ).toContain(`${MAX_ANNOTATION_DEPTH} deep`);
   });

   it("accepts prose under its own bound, outside the tag total, and refuses one over it", () => {
      const prose = "A long paragraph of report prose. ".repeat(3_000);
      expect(prose.length).toBeGreaterThan(MAX_ANNOTATION_CHARS_TOTAL);
      expect(ok(`##|(markdown) intro\n${prose}\n|##\n`)).toBe(true);
      expect(ok(`#(doc) ${prose}\n${MODEL}`)).toBe(true);
      expect(ok(`#" ${prose}\n${MODEL}`)).toBe(true);
      const over = "x".repeat(MAX_PROSE_NOTE_CHARS);
      for (const text of [
         `##|(markdown) intro\n${over}\n|##\n`,
         `#(doc) ${over}\n${MODEL}`,
         `#" ${over}\n${MODEL}`,
      ]) {
         expect(annotationLimitProblem([text])).toContain(
            `${MAX_PROSE_NOTE_CHARS} characters`,
         );
      }
   });

   it("accepts a large model of many small annotations", () => {
      expect(MANY_SMALL.length).toBeGreaterThan(10 * MAX_ANNOTATION_CHARS);
      expect(ok(MANY_SMALL)).toBe(true);
   });

   it("accepts every Malloy file in the repository, and each package's files together", () => {
      const root = path.resolve(__dirname, "../../../../..");
      const files = execFileSync(
         "git",
         ["-C", root, "-c", "core.quotePath=false", "ls-files", "-z"],
         { encoding: "utf8" },
      )
         .split("\0")
         .filter((f) => f.endsWith(".malloy") || f.endsWith(".malloynb"));
      expect(files.length).toBeGreaterThan(100);
      const byDir = new Map<string, string[]>();
      const refused: string[] = [];
      for (const f of files) {
         const text = fsSync.readFileSync(path.join(root, f), "utf8");
         if (!ok(text)) refused.push(f);
         const dir = f.split("/").slice(0, 2).join("/");
         byDir.set(dir, [...(byDir.get(dir) ?? []), text]);
      }
      expect(refused).toEqual([]);
      const examples = [...byDir].filter(([dir]) =>
         dir.startsWith("examples/"),
      );
      expect(examples.length).toBeGreaterThan(2);
      for (const [dir, texts] of examples) {
         expect([dir, annotationLimitProblem(texts)]).toEqual([dir, undefined]);
      }
   });

   it("over-measures without Malloy's lexer, never under", () => {
      setMalloyParserLoaderForTest(() => null);
      try {
         const block = `#|\n${"k=1\n".repeat(MAX_ANNOTATION_CHARS / 4)}|#\n`;
         expect(ok(`${block}${MODEL}`)).toBe(false);
         expect(ok(`#${"a".repeat(9000)}\n`)).toBe(false);
         expect(ok(NESTED_TAGS)).toBe(false);
         expect(ok(`# a=1\n${MODEL.repeat(1_000)}`)).toBe(true);
      } finally {
         setMalloyParserLoaderForTest();
      }
   });

   it("reads each character of the text a bounded number of times without Malloy's lexer", () => {
      const text = `${"\n".repeat(20_000)}# a=1\n${"x\n# b=2\n".repeat(50)}`;
      const indexOf = String.prototype.indexOf;
      let scanned = 0;
      setMalloyParserLoaderForTest(() => null);
      String.prototype.indexOf = function (
         this: string,
         search: string,
         from?: number,
      ): number {
         const found = indexOf.call(this, search, from);
         const begin = Math.max(0, from ?? 0);
         if (this.length === text.length)
            scanned += (found === -1 ? this.length : found + 1) - begin;
         return found;
      };
      try {
         expect(annotationLimitProblem([text])).toBeUndefined();
      } finally {
         String.prototype.indexOf = indexOf;
         setMalloyParserLoaderForTest();
      }
      expect(scanned).toBeGreaterThan(0);
      expect(scanned).toBeLessThanOrEqual(2 * text.length);
   });

   it("is fast on a megabyte of annotation", async () => {
      const text = `# ${properties(100_000)}\n`;
      const best = await bestOfThree(() =>
         expect(() => assertAnnotationsWithinLimits([text])).toThrow(
            BadRequestError,
         ),
      );
      expect(best).toBeLessThan(fastMs);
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
      await refusedFast(() => compile(BIG_QUERY, "append"), LONG);
      await refusedFast(() => compile(BIG_FLAG, "file"), LONG);
      await refusedFast(() => compile(`${BIG_TAG}${MODEL}`, "file"), LONG);
      await refusedFast(() => compile(BIG_FLAG, "package"), LONG);
   });

   it("refuses a hundred nested tags at every compile scope", async () => {
      await refusedFast(() => compile(NESTED_QUERY, "append"), TOTAL);
      await refusedFast(() => compile(NESTED_FLAGS, "file"), TOTAL);
      await refusedFast(() => compile(`${NESTED_TAGS}${MODEL}`, "file"), TOTAL);
      await refusedFast(() => compile(NESTED_FLAGS, "package"), TOTAL);
      await refusedFast(
         () => compile(`${NESTED_TAGS}${MODEL}`, "package"),
         TOTAL,
      );
   });

   it("refuses one in a `files` overlay, and counts the overlay's files together", async () => {
      await refusedFast(
         () =>
            compile(undefined, "package", [
               { path: "extra.malloy", content: BIG_FLAG },
            ]),
         LONG,
      );
      await refusedFast(
         () =>
            compile(undefined, "file", [
               { path: "m.malloy", content: BIG_FLAG },
            ]),
         LONG,
      );
      const half = NESTED_TAGS.slice(0, NESTED_TAGS.length / 2);
      await refusedFast(
         () =>
            compile(undefined, "package", [
               { path: "a.malloy", content: `${half}${MODEL}` },
               { path: "b.malloy", content: `${half}${MODEL}` },
            ]),
         TOTAL,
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
      for (const [source, says] of [
         [BIG_FLAG, LONG],
         [NESTED_FLAGS, TOTAL],
      ]) {
         const best = await bestOfThree(async () => {
            const result = await handler!({
               environmentName: "env",
               packageName: "pkg",
               modelPath: "m.malloy",
               source,
               scope: "file",
            });
            expect(result.isError).toBe(true);
            expect(JSON.stringify(result.content)).toContain(says);
         });
         expect(best).toBeLessThan(fastMs);
      }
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
      await refusedFast(
         () => useCase.run({ ...command, query: BIG_QUERY }, options, (o) => o),
         LONG,
      );
      await refusedFast(
         () =>
            useCase.run({ ...command, query: NESTED_QUERY }, options, (o) => o),
         TOTAL,
      );
      await refusedFast(
         () =>
            useCase.run(
               { ...command, sourceName: `s\n${BIG_TAG}`, queryName: "v" },
               options,
               (o) => o,
            ),
         LONG,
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
      for (const [body, says] of [
         [BIG_TAG, LONG],
         [NESTED_TAGS, TOTAL],
      ]) {
         await refusedFast(
            () =>
               controller.putReportSource("env", "pkg", "r.malloy", {
                  source: `## artifact { layout="grid" }\n${body}${MODEL}`,
               }),
            says,
         );
      }
   });
});
