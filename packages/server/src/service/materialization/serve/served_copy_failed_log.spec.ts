// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A served copy that fails to compile as a whole leaves every stored source
// of its model answering live. The caller's warning says so; the operator's
// log line names the model, package and version, with the error's code and
// never its text.
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../../logger";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { ServedCopyServe } from "./served_copy_serve";

type LoadCopy = (
   state: unknown,
   copy: unknown,
   overlay: ReadonlyMap<string, string>,
   load: () => Promise<never>,
) => Promise<unknown>;

const MESSAGE =
   "A served copy does not compile; its stored sources answer live";
const SECRET_TEXT = "SELECT * FROM secret_table";

function servedCopy(quiet = false): ServedCopyServe {
   const copy = new ServedCopyServe({
      modelPath: () => "m.malloy",
      modelDef: () => undefined,
      packageName: "pkg",
      versionId: () => "1.2.0",
      quiet,
   } as unknown as ConstructorParameters<typeof ServedCopyServe>[0]);
   copy.setContext("/pkg", { connections: {} } as never);
   return copy;
}

function codedError(): Error {
   return Object.assign(new Error(`compile failed near ${SECRET_TEXT}`), {
      code: "E_COPY",
   });
}

function failedLines(spy: ReturnType<typeof spyOn>) {
   return (spy.mock.calls as unknown as [string, Record<string, unknown>][])
      .filter(([message]) => message === MESSAGE)
      .map(([, fields]) => fields);
}

const spies: { mockRestore(): void }[] = [];
afterEach(() => {
   for (const s of spies.splice(0)) s.mockRestore();
});

function spy(level: "warn" | "debug") {
   const s = spyOn(logger, level).mockImplementation(() => logger);
   spies.push(s);
   return s;
}

describe("a served copy that fails to compile", () => {
   it("logs a warning with the package, version and error code when its load fails", async () => {
      const warn = spy("warn");
      const copy = servedCopy();
      const state = {
         withoutKept: new Map(),
         problems: [] as { reason: string }[],
         candidates: [],
         inlinedKept: [],
         pairsDropped: [],
         asOf: Date.now(),
      };
      const loadCopy = (
         copy as unknown as { loadCopy: LoadCopy }
      ).loadCopy.bind(copy);
      const result = await loadCopy(
         state,
         { files: new Map(), spans: [] },
         new Map([[testFileURL("pkg", "m.malloy"), "source: s is x"]]),
         async () => {
            throw codedError();
         },
      );
      expect(result).toBe("failed");
      expect(state.problems).toEqual([
         expect.objectContaining({ reason: "compile_failed" }),
      ]);
      expect(failedLines(warn)).toEqual([
         {
            modelPath: "m.malloy",
            packageName: "pkg",
            versionId: "1.2.0",
            code: "E_COPY",
         },
      ]);
      expect(JSON.stringify(warn.mock.calls)).not.toContain(SECRET_TEXT);
   });

   it("logs a warning when a failure escapes the passes", async () => {
      const warn = spy("warn");
      const copy = servedCopy();
      const internals = copy as unknown as {
         compileOver: (...args: unknown[]) => Promise<unknown>;
         compile: (
            key: string,
            generation: number,
            bindings: unknown[],
         ) => Promise<{ problems: { reason: string }[] }>;
      };
      spyOn(internals, "compileOver").mockImplementation(async () => {
         throw codedError();
      });
      const compiled = await internals.compile("k", 1, []);
      expect(compiled.problems).toEqual([
         expect.objectContaining({ reason: "compile_failed" }),
      ]);
      expect(failedLines(warn)).toEqual([
         {
            modelPath: "m.malloy",
            packageName: "pkg",
            versionId: "1.2.0",
            code: "E_COPY",
         },
      ]);
   });

   it("logs at debug for a quiet copy, which serves nothing", async () => {
      const warn = spy("warn");
      const debug = spy("debug");
      const copy = servedCopy(true);
      const internals = copy as unknown as {
         compileOver: (...args: unknown[]) => Promise<unknown>;
         compile: (k: string, g: number, b: unknown[]) => Promise<unknown>;
      };
      spyOn(internals, "compileOver").mockImplementation(async () => {
         throw codedError();
      });
      await internals.compile("k", 1, []);
      expect(failedLines(warn)).toEqual([]);
      expect(failedLines(debug)).toHaveLength(1);
   });
});
