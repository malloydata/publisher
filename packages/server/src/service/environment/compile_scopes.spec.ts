// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { unrecordedAudit } from "../governance/access_record";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import {
   BadRequestError,
   BuildPlanRefreshingError,
   CompileRefusedError,
   PackageLoadTimeoutError,
} from "../../errors";
import { PackageLoadPool } from "../package/load/package_load_pool";
import { logger } from "../../logger";
import { Environment } from "./environment";

// The compile scopes exist to close the gap between /compile and an LSP: the
// historical append-only behavior could validate NEW definitions but not an
// EDIT (resubmitting an existing definition collides with "Cannot redefine"),
// so the only way to validate the most common authoring action was to save
// first and learn from the reload. scope "file" validates the edit pre-save at
// true coordinates; scope "package" is a dry-run with reload's reach (imports
// across files) and none of its effects on the served model.
import { writePackageFiles } from "../../test_helpers/temp_package";
import { parsePackageName } from "../core/identity";
import * as extractQueryChecks from "../extracts/extract_query_checks";
import type { Permit } from "../inputs/permit_proof";
import type { Package } from "../package/package";
import { Model } from "../package/model";
import type { ModelServingHost } from "../query/model_serving";
import { heldModel } from "../../test_helpers/spec_environment";

/** The names of the grid reports a package lists. */
const gridReportNames = (pkg: Package) =>
   pkg
      .listReports()
      .filter((report) => report.layout === "grid")
      .map((report) => report.name);

const BASE_MODEL = `source: base_source is duckdb.sql("select 1 as id, 5 as n") extend {
  measure: c is count()
}`;

const TRACKS_MODEL = `import "base.malloy"
source: tracks is base_source extend {
  measure: total is n.sum()
  view: v is { aggregate: total }
}`;

describe("compile scopes (compileSource)", () => {
   let rootDir: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-scopes-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, {
            "base.malloy": BASE_MODEL,
            "tracks.malloy": TRACKS_MODEL,
         }),
      );
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   const compile = (
      modelPath: string,
      source: string | undefined,
      scope: "append" | "file" | "package",
      includeSql = false,
   ) =>
      env.compileSource("pkg", modelPath, source, includeSql, undefined, scope);

   // -- includeSql: SQL only from what governance admitted (K-1) ----------

   it("file: returns the governed query's SQL in a package that serves a model", async () => {
      const { sql, problems } = await compile(
         "tracks.malloy",
         `${TRACKS_MODEL}\nrun: tracks -> v`,
         "file",
         true,
      );
      expect(sql).toContain("SELECT");
      expect(problems.some((p) => p.code === "compile-sql-withheld")).toBe(
         false,
      );
   });

   it("withholds the SQL of a query that has no permit, and compiles it all the same", async () => {
      const pkg = await env.getPackage(parsePackageName("pkg"), false);
      const { host } = (
         (await heldModel(pkg, "tracks.malloy")) as unknown as {
            serving: { host: ModelServingHost };
         }
      ).serving;
      const run = "run: tracks -> v";
      const withheld = async (source: string, scope: "append" | "file") => {
         const { sql, problems } = await compile(
            "tracks.malloy",
            source,
            scope,
            true,
         );
         expect(problems.filter((p) => p.severity === "error")).toEqual([]);
         return [
            sql,
            problems.find((p) => p.code === "compile-sql-withheld")?.message,
         ];
      };
      host.askPermit = async () => ({ waiting: true });
      expect(await withheld(run, "append")).toEqual([
         undefined,
         expect.stringContaining("Source tracks cannot answer yet"),
      ]);
      expect(await withheld(`${TRACKS_MODEL}\n${run}`, "file")).toEqual([
         undefined,
         "sql is withheld: what the query reads is refused, is new in this text, or has not been checked yet.",
      ]);
      host.askPermit = async () => {
         throw new Error("not to be had");
      };
      expect((await withheld(run, "append"))[0]).toBeUndefined();
      const runs: boolean[] = [];
      host.askPermit = async (_compiled, how) => {
         runs.push(how.runs);
         return { permit: {} as Permit };
      };
      expect(await withheld(run, "append")).toEqual([
         expect.stringContaining("SELECT"),
         undefined,
      ]);
      expect(runs).toEqual([false]);
   });

   it("shows no SQL, and says so, when the SQL cannot be shown, never live's for a stored table's", async () => {
      const withheld = {
         sql: undefined,
         problems: [{ severity: "warn", code: "compile-sql-withheld" }],
      };
      const shown = spyOn(extractQueryChecks, "shownSQL");
      try {
         shown.mockResolvedValue(undefined);
         expect(
            await compile(
               "tracks.malloy",
               `${TRACKS_MODEL}\nrun: tracks -> v`,
               "file",
               true,
            ),
         ).toMatchObject(withheld);
      } finally {
         shown.mockRestore();
      }

      const pkg = await env.getPackage(parsePackageName("pkg"), false);
      const plans = spyOn(pkg, "getBuildPlan").mockImplementation(() => {
         throw new BuildPlanRefreshingError("pkg");
      });
      const routed = spyOn(Model.prototype, "routedSql");
      const ofRun = () =>
         compile("tracks.malloy", "run: tracks -> v", "append", true);
      try {
         routed.mockResolvedValue({ sql: undefined });
         expect(await ofRun()).toMatchObject(withheld);
         routed.mockResolvedValue({ sql: "SELECT stored" });
         expect(await ofRun()).toMatchObject({
            sql: "SELECT stored",
            problems: [],
         });
         routed.mockResolvedValue(undefined);
         expect(await ofRun()).toMatchObject({
            sql: expect.stringContaining("SELECT"),
            problems: [],
         });
      } finally {
         plans.mockRestore();
         routed.mockRestore();
      }
   });

   it("file: withholds the SQL, and says so, in a package that serves no model", async () => {
      await env.installPackage("empty", async (stagingPath) =>
         writePackageFiles(stagingPath, { "data.txt": "nothing to model" }),
      );
      const { sql, problems } = await env.compileSource(
         "empty",
         "new.malloy",
         `source: s is duckdb.sql("select 1 as x")\nrun: s -> { select: x }`,
         true,
         undefined,
         "file",
      );
      expect(sql).toBeUndefined();
      expect(
         problems.filter((p) => p.code === "compile-sql-withheld"),
      ).toMatchObject([{ severity: "warn" }]);
   });

   it("file: still binds the givens when it withholds the SQL: one with no value is an error", async () => {
      await env.installPackage("empty", async (stagingPath) =>
         writePackageFiles(stagingPath, { "data.txt": "nothing to model" }),
      );
      const { sql, problems } = await env.compileSource(
         "empty",
         "new.malloy",
         [
            "##! experimental { givens }",
            "given: LIMIT_N :: number",
            `source: s is duckdb.sql("select 1 as x")`,
            "run: s -> { select: x; where: x < $LIMIT_N }",
         ].join("\n"),
         true,
         undefined,
         "file",
      );
      expect(sql).toBeUndefined();
      expect(
         problems.filter((p) => p.code === "compiler-given-no-value"),
      ).toMatchObject([{ severity: "error" }]);
   });

   // -- scope "file": the edit validator ----------------------------------

   it("file: validates an EDIT to an existing definition, which append cannot", async () => {
      const edited = TRACKS_MODEL.replace("n.sum()", "n.avg()");
      // The append behavior this scope exists to escape: the edit collides
      // with the model's own copy of every definition it touches. Shown
      // without the model's `import` line, which append scope refuses outright
      // as a construct that reads a file of the caller's choosing (see
      // compile_restriction.spec.ts) -- the collision this asserts is about
      // the redefined source, not the import.
      const appendable = edited.replace('import "base.malloy"\n', "");
      const appended = await compile("tracks.malloy", appendable, "append");
      expect(
         appended.problems.some((p) => p.message.includes("Cannot redefine")),
      ).toBe(true);
      // At file scope the submitted text IS the file, so the edit just checks.
      const { problems } = await compile("tracks.malloy", edited, "file");
      expect(problems.filter((p) => p.severity === "error")).toEqual([]);
   });

   it("file: warns on an annotation reaching for a Publisher route, at its line", async () => {
      const edited = TRACKS_MODEL.replace(
         "  measure: total is n.sum()",
         "  #(docs) The total\n  measure: total is n.sum()",
      );
      const { problems } = await compile("tracks.malloy", edited, "file");
      const nearMiss = problems.filter(
         (p) => p.code === "annotation-near-miss",
      );
      expect(nearMiss).toHaveLength(1);
      expect(nearMiss[0]).toMatchObject({ severity: "warn" });
      expect(nearMiss[0]?.message).toContain("`#(doc)`");
      expect(nearMiss[0]?.at?.range.start.line).toBe(2);
      // Append text is not scanned: its positions are in the joined file.
      const appended = await compile(
         "tracks.malloy",
         `#(docs) The total\nsource: t2 is tracks`,
         "append",
      );
      expect(
         appended.problems.filter((p) => p.code === "annotation-near-miss"),
      ).toEqual([]);
   });

   it("file: reports a near miss of a classification route as an error, since the load refuses it", async () => {
      const edited = TRACKS_MODEL.replace(
         "  measure: total is n.sum()",
         '  #(clasification) "none"\n  measure: total is n.sum()',
      );
      const { problems } = await compile("tracks.malloy", edited, "file");
      const nearMiss = problems.filter(
         (p) => p.code === "annotation-access-near-miss",
      );
      expect(nearMiss).toHaveLength(1);
      expect(nearMiss[0]).toMatchObject({ severity: "error" });
      expect(nearMiss[0]?.message).toContain("`#(classification)`");
      expect(nearMiss[0]?.at?.range.start.line).toBe(2);
      // Append text is not scanned: its positions are in the joined file.
      const appended = await compile(
         "tracks.malloy",
         `#(clasification) "none"\nsource: t2 is tracks`,
         "append",
      );
      expect(
         appended.problems.filter(
            (p) => p.code === "annotation-access-near-miss",
         ),
      ).toEqual([]);
   });

   it("file: reports a misspelled gate as an error, since the load refuses it", async () => {
      const edited = TRACKS_MODEL.replace(
         "source: tracks is",
         "#(authorise) 'finance' = 'finance'\nsource: tracks is",
      );
      const { problems } = await compile("tracks.malloy", edited, "file");
      const gate = problems.filter(
         (p) => p.code === "annotation-gate-near-miss",
      );
      expect(gate).toHaveLength(1);
      expect(gate[0]).toMatchObject({ severity: "error" });
      expect(gate[0]?.message).toContain("never enforced");
      expect(gate[0]?.message).toContain("(meant `#(authorize)`?)");
      // Not also reported as an ordinary near-miss warning.
      expect(problems.filter((p) => p.code === "annotation-near-miss")).toEqual(
         [],
      );
   });

   // The oracle is a real reload of the same text: each refusal below is the
   // reload's own message, compared whole.
   const reloadRefusal = async (text: string): Promise<string> => {
      await fs.writeFile(
         path.join(rootDir, "env", "pkg", "tracks.malloy"),
         text,
      );
      const err = await env
         .getPackage(parsePackageName("pkg"), true)
         .catch((e: unknown) => e);
      await fs.writeFile(
         path.join(rootDir, "env", "pkg", "tracks.malloy"),
         TRACKS_MODEL,
      );
      return (err as Error).message;
   };

   it("file: reports a check the load runs on each compiled model, in the load's words", async () => {
      // A retired route marker is refused by the load's model checks
      // (model_load_checks.ts), not by the compiler.
      const marked = TRACKS_MODEL.replace(
         "source: tracks is",
         "#(partition) n\nsource: tracks is",
      );
      const { problems } = await compile("tracks.malloy", marked, "file");
      const errors = problems.filter((p) => p.severity === "error");
      expect(errors.map((p) => p.message)).toEqual([
         await reloadRefusal(marked),
      ]);
   });

   it("a gate the load's grammar refuses is named in the 400, at every scope that takes text", async () => {
      // A gate in submitted text is refused without compiling it; the grammar
      // reads the note's text alone, so the 400 still says what the load would.
      const gated = `##! experimental.givens
given:
  ROLE :: string
  STATES :: string[]
${TRACKS_MODEL.replace(
   "source: tracks is",
   "#(access_filter) $ROLE = 'coordinator' or n in $STATES\nsource: tracks is",
)}`;
      const loadSays = await reloadRefusal(gated);
      expect(loadSays).toContain("a compound boolean (`or`) is not allowed");
      for (const scope of ["file", "package"] as const) {
         const err = await compile("tracks.malloy", gated, scope).catch(
            (e: unknown) => e,
         );
         expect(err).toBeInstanceOf(BadRequestError);
         expect((err as Error).message.startsWith(`${loadSays}\n\n`)).toBe(
            true,
         );
         expect((err as Error).message).toContain(
            "not permitted in caller-submitted Malloy text",
         );
      }
      // A gate the grammar accepts is refused as before, with nothing added.
      const fine = gated.replace("$ROLE = 'coordinator' or ", "");
      const plain = await compile("tracks.malloy", fine, "file").catch(
         (e: unknown) => e,
      );
      expect((plain as Error).message).toStartWith(
         "An `authorize` annotation is not permitted",
      );
   });

   it("file: diagnostics land at true coordinates in the submitted text", async () => {
      // Error deliberately on 0-based line 2 of the submitted text. Append
      // scope would offset this by the on-disk file's line count; file scope
      // must not.
      const broken = `import "base.malloy"
source: tracks is base_source extend {
  measure: total is nope.sum()
}`;
      const { problems } = await compile("tracks.malloy", broken, "file");
      const error = problems.find((p) => p.severity === "error");
      expect(error?.message).toContain("nope");
      expect(
         (error as { at?: { range?: { start?: { line?: number } } } }).at?.range
            ?.start?.line,
      ).toBe(2);
      expect(error?.model).toBe("tracks.malloy");
   });

   it("file: a brand-new file compiles with package imports in scope", async () => {
      const { problems } = await compile(
         "analysis.malloy",
         `import "base.malloy"\nsource: analysis is base_source extend { measure: m is n.sum() }`,
         "file",
      );
      expect(problems.filter((p) => p.severity === "error")).toEqual([]);
   });

   // -- the load's materialization verdict (F-30) --------------------------

   // A rollup of an `avg` measure: the load refuses it, so neither whole-file
   // scope may pass it.
   const AVG_ROLLUP = TRACKS_MODEL.replace(
      "  measure: total is n.sum()",
      '  measure: total is n.sum()\n  #(rollup) grain=["id"]\n  measure: average is n.avg()',
   );

   it("file: reports the refusal the load gives an unmergeable rollup", async () => {
      const { problems } = await compile("tracks.malloy", AVG_ROLLUP, "file");
      const refused = problems.filter((p) => p.code === "rollup-not-mergeable");
      expect(refused).toHaveLength(1);
      expect(refused[0]).toMatchObject({
         severity: "error",
         model: "tracks.malloy",
      });
      expect(refused[0]?.message).toContain("its partials cannot be merged");
   });

   it("package: reports the refusal the load gives an unmergeable rollup", async () => {
      const { problems } = await compile(
         "tracks.malloy",
         AVG_ROLLUP,
         "package",
      );
      const refused = problems.filter((p) => p.code === "rollup-not-mergeable");
      expect(refused).toHaveLength(1);
      expect(refused[0]).toMatchObject({
         severity: "error",
         model: "tracks.malloy",
      });
      // Saved, the reload refuses it with the same line.
      await fs.writeFile(
         path.join(rootDir, "env", "pkg", "tracks.malloy"),
         AVG_ROLLUP,
      );
      await expect(
         env.getPackage(parsePackageName("pkg"), true),
      ).rejects.toThrow(refused[0]?.message as string);
   });

   it("file: runs the load's checks for a rollup in a bracket or block spelling", async () => {
      for (const spelled of [
         '  #[rollup] grain=["id"]',
         '  #<rollup> grain=["id"]',
         '  #|(rollup) grain=["id"]\n  |#',
      ]) {
         const { problems } = await compile(
            "tracks.malloy",
            AVG_ROLLUP.replace('  #(rollup) grain=["id"]', spelled),
            "file",
         );
         expect({
            spelled,
            refused: problems.filter((p) => p.code === "rollup-not-mergeable")
               .length,
         }).toEqual({ spelled, refused: 1 });
      }
   });

   it("file: names the exhausted budget when the load's checks ran out of time", async () => {
      const timedOut = spyOn(
         PackageLoadPool.prototype,
         "loadPackage",
      ).mockRejectedValue(
         new PackageLoadTimeoutError(
            "pkg",
            "compiling",
            "packageLoad.jobTimeoutMs",
            60_000,
         ),
      );
      try {
         const summed = AVG_ROLLUP.replace("n.avg()", "n.max()");
         const { problems } = await compile("tracks.malloy", summed, "file");
         const skipped = problems.filter(
            (p) => p.severity === "warn" && p.message.includes("did not run"),
         );
         expect(skipped).toHaveLength(1);
         expect(skipped[0].message).toContain("packageLoad.jobTimeoutMs");
         expect(skipped[0].message).not.toContain(
            "the package did not compile with this file in it",
         );
      } finally {
         timedOut.mockRestore();
      }
   });

   it("file: says the load's checks did not run when another file does not compile", async () => {
      await fs.writeFile(
         path.join(rootDir, "env", "pkg", "broken.malloy"),
         "source: broken is nope.table('x')",
      );
      const summed = AVG_ROLLUP.replace("n.avg()", "n.max()");
      const { problems } = await compile("tracks.malloy", summed, "file");
      expect(problems.filter((p) => p.severity === "error")).toEqual([]);
      expect(
         problems.filter(
            (p) =>
               p.severity === "warn" &&
               p.message.includes("did not run") &&
               p.message.includes(
                  "another file of the package does not compile",
               ),
         ),
      ).toHaveLength(1);
   });

   it("file: a mergeable rollup compiles clean", async () => {
      const summed = AVG_ROLLUP.replace("n.avg()", "n.max()");
      const { problems } = await compile("tracks.malloy", summed, "file");
      expect(problems.filter((p) => p.severity === "error")).toEqual([]);
   });

   // -- scope "package": the dry-run --------------------------------------

   it("reports a parameter default the load refuses (424) at file and package scope, and at append", async () => {
      const withDefault = (def: string, flag = true) =>
         `${flag ? "##! experimental { parameters givens }\n" : ""}given: REG :: string is 'east'
${BASE_MODEL}
source: q(p::number is ${def}) is base_source -> { group_by: id }
`;
      for (const [def, words] of [
         ["1 + 1", "has a computed default"],
         ["-1", "has the default -1, a negated number"],
      ] as const) {
         const file = await compile("base.malloy", withDefault(def), "file");
         const pkgScope = await compile(
            "base.malloy",
            withDefault(def),
            "package",
         );
         for (const [scope, { problems }] of [
            ["file", file],
            ["package", pkgScope],
         ] as const) {
            const hit = problems.filter(
               (p) =>
                  p.severity === "error" &&
                  p.message.includes(`Parameter 'p' of source 'q' ${words}`),
            );
            expect(hit.length, `${scope} ${def}`).toBeGreaterThan(0);
         }
         expect(
            file.problems.some(
               (p) => p.code === "parameter-default-not-literal",
            ),
         ).toBe(true);
      }
      // Append text may set no `##!` flag, so a parameter there compiles only
      // in a model that already turns parameters on; there, it is reported
      // the same way.
      await fs.writeFile(
         path.join(rootDir, "env", "pkg", "flagged.malloy"),
         `##! experimental { parameters }\n${BASE_MODEL.replace("base_source", "flagged_source")}\n`,
      );
      const appended = await compile(
         "flagged.malloy",
         "source: q2(p::number is -2) is flagged_source -> { group_by: id }",
         "append",
      );
      expect(
         appended.problems.filter(
            (p) => p.code === "parameter-default-not-literal",
         ),
      ).toHaveLength(1);
      // A literal default is not reported.
      const literal = await compile("base.malloy", withDefault("2"), "file");
      expect(literal.problems.filter((p) => p.severity === "error")).toEqual(
         [],
      );
   });

   it("package: catches cross-file breakage that file scope cannot see", async () => {
      // Rename base_source in the edit. The edited file is self-consistent, so
      // file scope is clean — but tracks.malloy imports the OLD name, so the
      // package dry-run (with the edit substituted for base.malloy) must
      // surface the importer's breakage. This is the import-graph reach that
      // previously required saving and reloading to discover.
      const renamed = BASE_MODEL.replace(/base_source/g, "base_renamed");
      const fileScoped = await compile("base.malloy", renamed, "file");
      expect(fileScoped.problems.filter((p) => p.severity === "error")).toEqual(
         [],
      );
      const { problems } = await compile("base.malloy", renamed, "package");
      const errors = problems.filter((p) => p.severity === "error");
      expect(errors.length).toBeGreaterThan(0);
      expect(errors.some((p) => p.model === "tracks.malloy")).toBe(true);
   });

   it("package: reports a lookback= the load refuses, as the load words it", async () => {
      // The incremental gate reads lookback= as it reads watermark= and
      // merge_key=: a lookback with no merge key fails the load, so the
      // dry-run says so before a reload finds out.
      const persisted = `##! experimental.persistence
${BASE_MODEL}
source: ev is duckdb.sql("select 1 as id, TIMESTAMP '2026-01-01 00:00:00' as loaded_at")
#(materialize) name="evs" refresh="incremental" watermark="loaded_at" lookback="2d"
source: events is ev -> { select: id, loaded_at }
`;
      const { problems } = await compile("base.malloy", persisted, "package");
      const lookback = problems.filter(
         (p) =>
            p.severity === "error" &&
            p.message.includes("lookback= without merge_key="),
      );
      expect(lookback).toHaveLength(1);
      expect(lookback[0]).toMatchObject({ code: "materialize-invalid" });
      // With the merge key it names, the declaration is valid (the dialect
      // cannot refresh it incrementally, which refuses it alone: a warning).
      const valid = await compile(
         "base.malloy",
         persisted.replace('lookback="2d"', 'merge_key="id" lookback="2d"'),
         "package",
      );
      expect(
         valid.problems.filter(
            (p) => p.severity === "error" && p.message.includes("lookback"),
         ),
      ).toEqual([]);
   });

   it("package: lists each materialized item the draft plans, judging no serving", async () => {
      const persisted = `##! experimental.persistence
${BASE_MODEL}
#(materialize) name="evs_t"
source: events is duckdb.sql("select 1 as id") -> { select: id }
`;
      const { materializationSummary } = await compile(
         "base.malloy",
         persisted,
         "package",
      );
      expect(materializationSummary).toMatchObject({
         mode: "local",
         counts: {
            bound: 0,
            awaiting_build: 1,
            not_buildable: 0,
            refused: 0,
            failed: 0,
         },
      });
      expect(materializationSummary?.items).toEqual([
         {
            name: "events",
            kind: "materialize",
            // Package-relative, as every compile answer names a file.
            sourceID: "events@base.malloy",
            sourceEntityId: expect.any(String),
            modelPath: "base.malloy",
            tier: "database",
            destination: "duckdb",
            mode: "local",
            state: "awaiting_build",
            serves: "not_judged",
            queries: ["events"],
         },
      ]);
      // A package that materializes nothing carries no summary.
      const clean = await compile("base.malloy", undefined, "package");
      expect(clean.materializationSummary).toBeUndefined();
   });

   it("package: with no source, validates the files as saved", async () => {
      const clean = await compile("base.malloy", undefined, "package");
      expect(clean.problems.filter((p) => p.severity === "error")).toEqual([]);

      // Break a file on disk; the dry-run reports it, tagged with the file.
      await fs.writeFile(
         path.join(rootDir, "env", "pkg", "tracks.malloy"),
         TRACKS_MODEL.replace("n.sum()", "nope.sum()"),
      );
      const broken = await compile("base.malloy", undefined, "package");
      const errors = broken.problems.filter((p) => p.severity === "error");
      expect(errors.some((p) => p.model === "tracks.malloy")).toBe(true);
   });

   it("package: a publisher.json the dry-run cannot use answers 424, not a worker outage", async () => {
      // The dry-run re-reads the manifest from disk, so an edit made since the
      // package loaded reaches it. That is the author's mistake to fix.
      await fs.writeFile(
         path.join(rootDir, "env", "pkg", "publisher.json"),
         '{"name":"pkg","scope":"shared"}',
      );
      const { PackageManifestError, internalErrorToHttpError } = await import(
         "../../errors"
      );
      const error = await compile("base.malloy", undefined, "package").then(
         () => undefined,
         (e: Error) => e,
      );
      expect(error).toBeInstanceOf(PackageManifestError);
      const http = internalErrorToHttpError(error!);
      expect(http.status).toBe(424);
      expect(http.json.message).toMatch(/Invalid "scope"/);
   });

   it("package: uses reload file selection for notebooks and dotfiles", async () => {
      await fs.mkdir(path.join(rootDir, "env", "pkg", ".git"), {
         recursive: true,
      });
      await fs.writeFile(
         path.join(rootDir, "env", "pkg", ".git", "ignored.malloy"),
         "this is not malloy",
      );
      await fs.writeFile(
         path.join(rootDir, "env", "pkg", "broken.malloynb"),
         `>>>malloy
##! experimental.givens
#(secure)
given:
  ROLE :: string is 'x'

#(access_filter) id = 1 and $ROLE = 'x'
source: broken is duckdb.sql("select 1 as id") extend {
}`,
      );
      const { problems } = await compile(
         "unused.malloynb",
         undefined,
         "package",
      );
      expect(problems.some((p) => p.model === "broken.malloynb")).toBe(true);
      expect(problems.some((p) => p.model?.includes(".git"))).toBe(false);
   });

   it("package: warns when a replacement path is treated as new", async () => {
      const { problems } = await compile("Base.malloy", BASE_MODEL, "package");
      expect(
         problems.some(
            (p) =>
               p.severity === "warn" &&
               p.model === "Base.malloy" &&
               p.message.includes("did not replace another model"),
         ),
      ).toBe(true);
   });

   it("package: does not touch the served model", async () => {
      // The whole point vs. reload: after a dry-run over a broken what-if, the
      // served model still answers, and no reload happened (the package would
      // otherwise be marked stale by a failing one).
      const pkg = await env.getPackage(parsePackageName("pkg"));
      const servedBefore = await heldModel(pkg, "tracks.malloy");
      await compile(
         "base.malloy",
         BASE_MODEL.replace(/base_source/g, "base_renamed"),
         "package",
      );
      expect(await heldModel(pkg, "tracks.malloy")).toBe(servedBefore);
      const { result } = await (await heldModel(
         pkg,
         "tracks.malloy",
      ))!.runQuery(unrecordedAudit(), { sourceName: "tracks", queryName: "v" });
      expect(result.data).toBeDefined();
      expect(env.getFailedPackages().size).toBe(0);
   });

   it("package: reports identical problems once, not once per importing entry", async () => {
      // base.malloy is compiled directly AND through tracks.malloy's import;
      // its defect must appear once.
      await fs.writeFile(
         path.join(rootDir, "env", "pkg", "base.malloy"),
         BASE_MODEL.replace("n, 5", "n; 5"), // parse error in base
      );
      const { problems } = await compile("tracks.malloy", undefined, "package");
      const inBase = problems.filter(
         (p) => p.severity === "error" && p.model === "base.malloy",
      );
      const keys = new Set(
         inBase.map(
            (p) =>
               `${(p as { at?: { range?: { start?: { line?: number } } } }).at?.range?.start?.line}|${p.message}`,
         ),
      );
      expect(inBase.length).toBe(keys.size);
   });

   // -- scope "package": the findings a reload adds after the worker --------

   // A dashboard with each kind of finding a reload reports on the main thread
   // and the worker compile never sees: a given annotation line that does not
   // parse, a suggest naming a field the source lacks, and a render tag the
   // renderer does not know.
   const BROKEN_DASHBOARD = `##! experimental.givens
import { base_source } from '../base.malloy'

# label="Department" control="select" suggest { source="sales" dimension="products.department" }
# placeholder=Pick one!
given: DEPARTMENT :: filter<string> is f''

source: sales is base_source extend {
  dimension: dept is 'a'
  view: by_n is {
    where: dept ~ $DEPARTMENT
    group_by: n
    # hidden
    aggregate: min_value is n.min()
  }
}

## artifact { layout="grid" title="X" tiles=["x"] }
# label="X"
query: x is sales -> by_n
`;
   const CLEAN_DASHBOARD = BROKEN_DASHBOARD.replace(
      'dimension="products.department"',
      'dimension="dept"',
   )
      .replace("# placeholder=Pick one!\n", "")
      .replace("    # hidden\n", "");

   const writeDashboard = async (text: string) => {
      const dir = path.join(rootDir, "env", "pkg", "dashboards");
      await fs.mkdir(dir, { recursive: true });
      await fs.writeFile(path.join(dir, "x.malloy"), text);
   };
   const reloadFindings = <T extends { code?: string }>(problems: T[]) =>
      problems.filter(
         (p) => p.code === "render-tag" || p.code?.startsWith("report-"),
      );
   const compilePackage = async () => {
      const { CompileController } = await import(
         "../../controller/compile.controller"
      );
      return new CompileController({
         getEnvironment: async () => env,
      } as never).compile(
         "testEnv",
         "pkg",
         "base.malloy",
         undefined,
         false,
         undefined,
         "package",
      );
   };
   // The oracle is a real reload of the same files. Compared both ways, so a
   // finding only one side reports, or one side reports twice, fails.
   const expectSameAsReload = async (
      problems: { severity?: string; message: string }[],
   ) => {
      const reloaded = await env.getPackage(parsePackageName("pkg"), true);
      // A compile finding has no subject field, so it leads the message.
      const served = (reloaded.getPackageMetadata().warnings ?? []).map(
         (w) =>
            `${w.severity} ${w.subject ? `${w.subject}: ` : ""}${w.message}`,
      );
      expect(problems.map((p) => `${p.severity} ${p.message}`).sort()).toEqual(
         served.sort(),
      );
   };

   it("package: reports the render-tag and dashboard findings a reload would", async () => {
      await writeDashboard(BROKEN_DASHBOARD);
      const result = await compilePackage();
      expect(result.status).toBe("error");
      expect(reloadFindings(result.problems)).toEqual([
         {
            severity: "warn",
            message: "x: Unknown render tag 'hidden' on field 'min_value'",
            code: "render-tag",
            model: "dashboards/x.malloy",
         },
         {
            severity: "error",
            message:
               'x: given "DEPARTMENT" suggests options from "sales -> ' +
               'products.department", but that source has no field "products.department".',
            code: "report-givens-suggest-dimension-missing",
            model: "dashboards/x.malloy",
         },
         {
            severity: "error",
            message:
               'DEPARTMENT: given "DEPARTMENT" has an annotation that does not parse ' +
               "(Expected an identifier), so the whole line is discarded and " +
               "the given loses any label, control, range or suggest it " +
               "declared. It still accepts values; only its presentation is " +
               "lost.",
            code: "report-givens-tag-unparsed",
         },
      ]);

      await expectSameAsReload(result.problems);
   });

   it("package: reports a dashboard tag that does not parse once, as a reload does", async () => {
      await writeDashboard(
         `## artifact { title="X" tiles: ["a -> v"] }\n` +
            `source: a is duckdb.sql("select 1 as x") extend { view: v is { select: x } }\n`,
      );
      const result = await compilePackage();
      expect(
         result.problems
            .filter((p) => p.model === "dashboards/x.malloy")
            .map((p) => p.code),
      ).toEqual(["report-artifact-unparsed"]);
      await expectSameAsReload(result.problems);
   });

   it("package: keeps the notebook lint's unparsed-tag finding when the dashboard lint did not report it", async () => {
      const unparsedOf = (problems: { code?: string; model?: string }[]) =>
         problems.filter(
            (p) =>
               p.model === "dashboards/x.malloy" &&
               p.code === "report-artifact-unparsed",
         );
      // The file also fails to compile, so the dashboard lint has no facts.
      await writeDashboard(
         `## artifact { title="X" tiles: ["a -> v"] }\n` +
            `source: a is duckdb.sql("select 1 as x") extend { view: v is { select: nope } }\n`,
      );
      expect(unparsedOf((await compilePackage()).problems).length).toBe(1);

      // A valid notebook tag after the broken one makes the file a notebook,
      // so the dashboard lint reports nothing. A reload keeps it too.
      await writeDashboard(
         `## artifact { layout="linear" title=Monthly sales! }\n` +
            `## artifact { layout="linear" tiles=[] }\n` +
            `source: a is duckdb.sql("select 1 as x")\n`,
      );
      const result = await compilePackage();
      expect(unparsedOf(result.problems).length).toBe(1);
      const reloaded = await env.getPackage(parsePackageName("pkg"), true);
      expect(
         (reloaded.getPackageMetadata().warnings ?? []).filter(
            (w) =>
               w.model === "dashboards/x.malloy" &&
               (w.message ?? "").includes("`## artifact` tag does not parse"),
         ).length,
      ).toBe(1);
   });

   it("package: two views with the same render-tag finding stay two findings", async () => {
      await writeDashboard(
         `source: s is duckdb.sql("select 1 as x") extend {\n` +
            `  measure: c is count()\n` +
            `  # big_value { value=missing }\n` +
            `  view: one is { aggregate: c }\n` +
            `  # big_value { value=missing }\n` +
            `  view: two is { aggregate: c }\n` +
            `}\n`,
      );
      const result = await compilePackage();
      const renderTags = result.problems.filter((p) => p.code === "render-tag");
      expect(renderTags.length).toBe(2);
      expect(renderTags.map((p) => p.message.split(":")[0]).sort()).toEqual([
         "s -> one",
         "s -> two",
      ]);
      await expectSameAsReload(result.problems);
   });

   it("reload: each render-tag finding is a package warning with code render-tag", async () => {
      await writeDashboard(
         `source: s is duckdb.sql("select 1 as x") extend {\n` +
            `  measure: c is count()\n` +
            `  # big_value { value=missing }\n` +
            `  view: v is { aggregate: c }\n` +
            `}\n`,
      );
      const reloaded = await env.getPackage(parsePackageName("pkg"), true);
      const findings = (reloaded.getPackageMetadata().warnings ?? []).filter(
         (w) => w.model === "dashboards/x.malloy",
      );
      expect(findings.length).toBeGreaterThan(0);
      expect(findings.map((w) => w.code)).toEqual(
         findings.map(() => "render-tag"),
      );
   });

   it("package: a file that does not compile is reported, not logged as a reload", async () => {
      await writeDashboard(
         `## artifact { title="X" tiles=["a -> v"] }\n` +
            `source: a is duckdb.sql("select 1 as x") extend { view: v is { select: nope } }\n`,
      );
      const warnSpy = spyOn(logger, "warn");
      try {
         const result = await compilePackage();
         expect(result.status).toBe("error");
         expect(
            warnSpy.mock.calls.map(([message]) => String(message)),
         ).not.toContain("Model compilation failed during reload");
      } finally {
         warnSpy.mockRestore();
      }
   });

   it("package: a clean dashboard adds no findings", async () => {
      await writeDashboard(CLEAN_DASHBOARD);
      const { problems } = await compile("base.malloy", undefined, "package");
      expect(problems.map((p) => p.code)).toEqual([]);
   });

   it("package: the dashboard lint leaves the served package untouched", async () => {
      await writeDashboard(CLEAN_DASHBOARD);
      const pkg = await env.getPackage(parsePackageName("pkg"), true);
      const before = pkg.getPackageMetadata().warnings;
      const servedModel = await heldModel(pkg, "dashboards/x.malloy");
      expect(gridReportNames(pkg)).toEqual(["x"]);

      // A what-if that breaks the dashboard: compile reports it, and the
      // served package keeps its models, dashboards and warnings as they were.
      const { problems } = await compile(
         "dashboards/x.malloy",
         BROKEN_DASHBOARD,
         "package",
      );
      expect(reloadFindings(problems).length).toBe(3);
      expect(await env.getPackage(parsePackageName("pkg"))).toBe(pkg);
      expect(await heldModel(pkg, "dashboards/x.malloy")).toBe(servedModel);
      expect(pkg.getPackageMetadata().warnings).toEqual(before);
      expect(gridReportNames(pkg)).toEqual(["x"]);
      expect(env.getFailedPackages().size).toBe(0);
   });

   // -- validation ---------------------------------------------------------

   it("rejects a missing source at append and file scope, naming the fix", async () => {
      for (const scope of ["append", "file"] as const) {
         await expect(
            compile("tracks.malloy", undefined, scope),
         ).rejects.toThrow(
            `Compile scope "${scope}" requires a source to compile`,
         );
      }
   });

   it("rejects includeSql at package scope", async () => {
      await expect(
         compile("tracks.malloy", undefined, "package", true),
      ).rejects.toThrow(`includeSql is not available at scope "package"`);
   });

   it("rejects an unknown scope instead of consuming it", async () => {
      await expect(
         env.compileSource(
            "pkg",
            "tracks.malloy",
            "run: tracks -> v",
            false,
            undefined,
            "buffer" as never,
         ),
      ).rejects.toThrow(
         'Invalid compile scope "buffer": expected one of "append", "file", "package".',
      );
   });

   it("rejects a caller #(authorize) annotation at file scope too", async () => {
      // At file scope the submitted text replaces the file, so a caller gate
      // would displace the author's — same rejection as append.
      await expect(
         compile("tracks.malloy", `#(authorize) true\n${TRACKS_MODEL}`, "file"),
      ).rejects.toThrow(/authorize` annotation is not permitted/);
   });

   // -- append scope unchanged ---------------------------------------------

   it("append: still validates a NEW definition against the model", async () => {
      const { problems } = await compile(
         "tracks.malloy",
         "run: tracks -> { aggregate: c2 is total }",
         "append",
      );
      expect(problems.filter((p) => p.severity === "error")).toEqual([]);
   });

   // -- append on a notebook -----------------------------------------------

   // DEPRECATED FEATURE COVERAGE: delete together with `.malloynb` notebooks.
   describe("append: a notebook path", () => {
      const writeNotebook = (name: string, text: string) =>
         fs.writeFile(path.join(rootDir, "env", "pkg", name), text);

      it("compiles a cell that only parses with the next one as /query does: it fails", async () => {
         // Each cell is compiled on its own, one extending the last. The
         // first cell opens a block the second closes, so neither cell
         // parses alone, though their joined text would.
         await writeNotebook(
            "split.malloynb",
            `>>>malloy
import "base.malloy"
source: split is base_source extend {
>>>malloy
  dimension: twice is n * 2
}
`,
         );
         const query = "run: split -> { group_by: twice }";
         const compiled = await compile("split.malloynb", query, "append").then(
            () => undefined,
            (error: Error) => error,
         );
         expect(compiled).toBeInstanceOf(CompileRefusedError);

         // /query runs on the model the package load builds, which refuses
         // this notebook with the same problem.
         const loadError = await env
            .getPackage(parsePackageName("pkg"), true)
            .then(
               () => undefined,
               (error: Error) => error,
            );
         const problem = "Missing '}' at '<EOF>'";
         expect(loadError?.message).toContain(problem);
         expect(compiled?.message).toContain(problem);
      });

      it("reports a problem in the caller's text at the caller's own line", async () => {
         await writeNotebook(
            "cells.malloynb",
            `>>>markdown
# Cells
>>>malloy
import "base.malloy"
>>>malloy
source: doubled is base_source extend {
  dimension: twice is n * 2
}
>>>malloy
run: doubled -> { group_by: twice }
`,
         );
         // Line 2 (0-based) of the caller's text names a field no cell defines.
         const { problems } = await compile(
            "cells.malloynb",
            "run: doubled -> {\n  group_by: twice\n  aggregate: nope\n}",
            "append",
         );
         const nope = problems.find((p) => p.message.includes("nope"));
         expect(nope).toMatchObject({
            severity: "error",
            model: "cells.malloynb",
            at: { range: { start: { line: 2 } } },
         });
      });

      it("returns SQL only for a run: in the caller's own text", async () => {
         // A notebook's cells are a model the caller's text extends. A run:
         // of a query a cell names is the caller's, and a fragment that only
         // declares runs nothing of theirs, though a cell ends with a run:.
         await writeNotebook(
            "named.malloynb",
            `>>>malloy
import "base.malloy"
query: cell_q is base_source -> { group_by: id, aggregate: cell_marker is c }
>>>malloy
run: base_source -> { aggregate: saved_run_marker is c }
`,
         );
         const ran = await compile(
            "named.malloynb",
            "run: cell_q",
            "append",
            true,
         );
         expect(ran.problems.filter((p) => p.severity === "error")).toEqual([]);
         expect(ran.sql).toContain("cell_marker");

         const declared = await compile(
            "named.malloynb",
            "query: mine is base_source -> { aggregate: mine_marker is c }",
            "append",
            true,
         );
         expect(
            declared.problems.filter((p) => p.severity === "error"),
         ).toEqual([]);
         expect(declared.sql).toBeUndefined();
      });

      it("refuses a notebook the load refuses with the load's own reason", async () => {
         // Not a Malloy compile error: the cells compile, and the load then
         // refuses a sql() that reads a gated source.
         await writeNotebook(
            "leak.malloynb",
            `>>>malloy
##! experimental.givens
given: ROLE :: string
#(authorize) 'a' = $ROLE
source: s is duckdb.sql("select 1 as n")
run: duckdb.sql("""select * from (%{ s -> { select: * } })""") -> { select: * }
`,
         );
         const compiled = await compile(
            "leak.malloynb",
            "run: s -> { select: n }",
            "append",
         ).then(
            () => undefined,
            (error: Error) => error,
         );
         expect(compiled).toBeInstanceOf(CompileRefusedError);
         const reason = "A sql() embeds a gated source";
         expect(compiled?.message).toContain(reason);
         expect(compiled?.message).not.toContain("could not be loaded");

         // /query answers from the package load, which refuses the
         // notebook with the same reason.
         const loadError = await env
            .getPackage(parsePackageName("pkg"), true)
            .then(
               () => undefined,
               (error: Error) => error,
            );
         expect(loadError?.message).toContain(reason);
      });
   });
});
