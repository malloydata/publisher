// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Mutation testing (T4): tests of the tests. A mutant is a copy of a
 * package with one small bug planted in one model file: a comparison
 * flipped, `and` for `or`, a `where:` dropped, `sum` for `max`, `lower` for
 * `upper`, or an `#(authorize)` or `#(access_filter)` line deleted. The
 * package's fixture tests run against each mutant in a check of its own. A
 * mutant some test fails is caught; one every test passes survived, and the
 * report names it: a bug of that shape would reach production unnoticed.
 *
 * Mutants are made from the model text, never a test file or a fixture, and
 * never inside a comment, a string or an annotation other than the two
 * access lines. One that does not compile is not counted: the compiler, not
 * a test, caught it.
 */

import fs from "fs";
import os from "os";
import path from "path";
import { shuffle } from "./runner";
import { isTestPath, isUnderTestsDirectory } from "../test_files";

export interface Mutant {
   /** Package-relative model file. */
   file: string;
   /** 1-based. */
   line: number;
   column: number;
   kind:
      | "comparison"
      | "logic"
      | "aggregate"
      | "case"
      | "drop-where"
      | "drop-access";
   /** The text replaced, and what replaced it (empty: deleted). */
   before: string;
   after: string;
}

export type MutantOutcome = "caught" | "survived" | "not_compiled" | "error";

export interface MutantResult extends Mutant {
   outcome: MutantOutcome;
   /** The tests that failed against it, when caught. */
   caughtBy: string[];
}

export interface MutationReport {
   seed: number;
   /** Every mutant the models allow, before sampling. */
   possible: number;
   results: MutantResult[];
   /** Why no mutant could be chosen (a model file could not be read). */
   problem?: string;
}

/** One test's result in a child check's JSON report (`--check-tests-json`). */
export interface ChildResult {
   name: string;
   status: string;
   severity: string;
}

const COMPARISONS: Record<string, string> = {
   ">=": ">",
   "<=": "<",
   "!=": "=",
   ">": ">=",
   "<": "<=",
   "=": "!=",
};

const AGGREGATES: Record<string, string> = {
   ".sum()": ".max()",
   ".avg()": ".max()",
   ".max()": ".min()",
   ".min()": ".max()",
};

/**
 * The line with every string literal's and backquoted name's contents
 * blanked, so an operator inside one is never mutated. Same length.
 */
function masked(line: string): string {
   return line.replace(
      /(["'`])(?:\\.|(?!\1).)*\1/g,
      (m) => m[0] + " ".repeat(m.length - 2) + m[m.length - 1],
   );
}

/** The mutants one model file allows. */
export function mutantsOf(file: string, text: string): Mutant[] {
   const out: Mutant[] = [];
   const lines = text.split("\n");
   let inBlockNote = false;
   // What spans lines: a triple-quoted string (`conn.sql("""…""")`), whose
   // body is SQL, and a block comment. Both are blanked, as a line comment
   // (`//`, `--`) is, so no mutant lands in either; a delimiter inside a
   // comment or a string changes no state.
   let inTriple = false;
   let inComment = false;
   const scan = (line: string): string => {
      let out = "";
      let quote: string | undefined;
      let i = 0;
      while (i < line.length) {
         if (inTriple || inComment) {
            const close = inTriple ? '"""' : "*/";
            const at = line.indexOf(close, i);
            const end = at < 0 ? line.length : at + close.length;
            out += " ".repeat(end - i);
            i = end;
            if (at >= 0) inTriple = inComment = false;
            continue;
         }
         const c = line[i];
         if (quote) {
            if (c === "\\" && quote !== "`" && i + 1 < line.length) {
               out += line.slice(i, i + 2);
               i += 2;
               continue;
            }
            if (c === quote) quote = undefined;
            out += c;
            i++;
         } else if (line.startsWith('"""', i)) {
            out += "   ";
            i += 3;
            inTriple = true;
         } else if (c === "'" || c === '"' || c === "`") {
            quote = c;
            out += c;
            i++;
         } else if (line.startsWith("/*", i)) {
            out += "  ";
            i += 2;
            inComment = true;
         } else if (line.startsWith("//", i) || line.startsWith("--", i)) {
            out += " ".repeat(line.length - i);
            i = line.length;
         } else {
            out += c;
            i++;
         }
      }
      return out;
   };
   lines.forEach((source, index) => {
      const line = index + 1;
      const continued = inTriple || inComment;
      const trimmed = source.trim();
      if (!continued) {
         if (inBlockNote) {
            if (trimmed.endsWith("|#")) inBlockNote = false;
            return;
         }
         if (trimmed.startsWith("#|")) {
            if (!trimmed.endsWith("|#")) inBlockNote = true;
            return;
         }
         if (/^#\((authorize|access_filter)\)/.test(trimmed)) {
            out.push({
               file,
               line,
               column: source.indexOf("#") + 1,
               kind: "drop-access",
               before: trimmed,
               after: "",
            });
            return;
         }
         if (trimmed.startsWith("#")) return;
      }
      // Code only: strings, comments and SQL bodies blanked.
      const code = masked(scan(source));
      if (code.trim() === "") return;
      if (/^\s*where:\s*\S/.test(code) && !/\b(and|or)\s*$/.test(code)) {
         out.push({
            file,
            line,
            column: code.indexOf("where:") + 1,
            kind: "drop-where",
            before: source.slice(code.indexOf("where:")).trim(),
            after: "",
         });
      }
      // `->` and `=>` are arrows, not comparisons.
      for (const m of code.matchAll(
         />=|<=|!=|(?<![-=!<>])>(?!=)|(?<![<!>])<(?![=-])|(?<![!<>=])=(?![=>])/g,
      )) {
         out.push({
            file,
            line,
            column: m.index! + 1,
            kind: "comparison",
            before: m[0],
            after: COMPARISONS[m[0]],
         });
      }
      for (const m of code.matchAll(/\b(and|or)\b/g)) {
         out.push({
            file,
            line,
            column: m.index! + 1,
            kind: "logic",
            before: m[0],
            after: m[0] === "and" ? "or" : "and",
         });
      }
      for (const m of code.matchAll(/\.(sum|avg|max|min)\(\)/g)) {
         out.push({
            file,
            line,
            column: m.index! + 1,
            kind: "aggregate",
            before: m[0],
            after: AGGREGATES[m[0]],
         });
      }
      for (const m of code.matchAll(/\b(lower|upper)\(/g)) {
         out.push({
            file,
            line,
            column: m.index! + 1,
            kind: "case",
            before: m[0],
            after: m[0] === "lower(" ? "upper(" : "lower(",
         });
      }
   });
   return out;
}

/** `text` with `mutant` applied. */
export function applyMutant(text: string, mutant: Mutant): string {
   const lines = text.split("\n");
   const raw = lines[mutant.line - 1];
   if (mutant.kind === "drop-access") {
      lines[mutant.line - 1] = "";
   } else if (mutant.kind === "drop-where") {
      const at = mutant.column - 1;
      lines[mutant.line - 1] = `${raw.slice(0, at)}// mutant: ${raw.slice(at)}`;
   } else {
      const at = mutant.column - 1;
      lines[mutant.line - 1] =
         raw.slice(0, at) + mutant.after + raw.slice(at + mutant.before.length);
   }
   return lines.join("\n");
}

function modelFiles(dir: string, base = dir): string[] {
   const out: string[] = [];
   for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      const rel = path.relative(base, full).split(path.sep).join("/");
      if (entry.isDirectory()) {
         if (entry.name === "node_modules" || entry.name.startsWith("."))
            continue;
         if (isUnderTestsDirectory(`${rel}/`)) continue;
         out.push(...modelFiles(full, base));
      } else if (
         entry.isFile() &&
         rel.endsWith(".malloy") &&
         !isTestPath(rel)
      ) {
         // A symlink is not a target: its copy points back at the original,
         // and writing a mutant through it would change the real package.
         out.push(rel);
      }
   }
   return out;
}

/**
 * The mutants to run in a package, `count` of them chosen by `seed`, the
 * access mutants first: whether the tests would notice a gate removed is
 * the question a governed package most needs answered.
 */
export function sampleMutants(
   packageDir: string,
   count: number,
   seed: number,
): { possible: number; chosen: Mutant[] } {
   const all = modelFiles(packageDir).flatMap((file) =>
      mutantsOf(file, fs.readFileSync(path.join(packageDir, file), "utf8")),
   );
   const access = all.filter((m) => m.kind === "drop-access");
   const rest = shuffle(
      all.filter((m) => m.kind !== "drop-access"),
      seed,
   );
   return {
      possible: all.length,
      chosen: [...access, ...rest].slice(0, count),
   };
}

/**
 * What a mutant's check said. `results` are the child's structured results
 * when it wrote them; `baselineFailed` the tests that already failed on the
 * unmodified package (a `warn` test a passing check still prints). A test
 * catches the mutant when it fails against it and did not on the baseline:
 * an `error` test, which fails the check, or a `warn` test, which does not.
 */
export function outcomeOf(
   exitCode: number,
   stdout: string,
   stderr: string,
   results?: readonly ChildResult[],
   baselineFailed: ReadonlySet<string> = new Set(),
): { outcome: MutantOutcome; caughtBy: string[] } {
   if (exitCode !== 0 && exitCode !== 1) {
      return { outcome: "error", caughtBy: [] };
   }
   const check = /PUBLISHER_CHECK_\w+ .*?load_errors=(\d+) errors=(\d+)/.exec(
      stderr,
   );
   if (
      exitCode === 1 &&
      check &&
      (Number(check[1]) > 0 || Number(check[2]) > 0)
   ) {
      return { outcome: "not_compiled", caughtBy: [] };
   }
   // Caught only by a test that failed: a test that did not run, or a
   // problem outside any test, fails the check without judging the mutant.
   const caughtBy = results
      ? results
           .filter((r) => r.status === "failed" && !baselineFailed.has(r.name))
           .map((r) => r.name)
      : [...stdout.matchAll(/: error: test (.+?) failed\b/g)].map((m) => m[1]);
   if (caughtBy.length > 0) {
      return { outcome: "caught", caughtBy: [...new Set(caughtBy)] };
   }
   return { outcome: exitCode === 0 ? "survived" : "error", caughtBy: [] };
}

/** One package to mutate, and the config entry that loads it. */
export interface MutationTarget {
   environment: string;
   packageName: string;
   packageDir: string;
   /** The config's environment entry, as written. */
   environmentConfig: Record<string, unknown>;
   /** The tests that failed on the unmodified package (`warn` ones). */
   baselineFailed?: ReadonlySet<string>;
}

/**
 * Run each chosen mutant of `target` as a check of its own: a copy of the
 * package with the mutant applied, loaded by a config naming only it.
 * `check` runs one check and answers its exit code and output.
 */
export async function runMutation(
   target: MutationTarget,
   count: number,
   seed: number,
   check: (configPath: string) => Promise<{
      exitCode: number;
      stdout: string;
      stderr: string;
      results?: ChildResult[];
   }>,
   concurrency = Math.max(1, Math.min(4, os.cpus().length - 1)),
): Promise<MutationReport> {
   // Report-only: a model that cannot be read leaves no score, never a
   // failed check.
   let sampled: { possible: number; chosen: Mutant[] };
   try {
      sampled = sampleMutants(target.packageDir, count, seed);
   } catch (error) {
      return {
         seed,
         possible: 0,
         results: [],
         problem: `its models could not be read: ${error instanceof Error ? error.message : String(error)}`,
      };
   }
   const { possible, chosen } = sampled;
   const results: MutantResult[] = new Array(chosen.length);
   let next = 0;
   const worker = async () => {
      for (;;) {
         const i = next++;
         if (i >= chosen.length) return;
         const mutant = chosen[i];
         let root: string | undefined;
         try {
            root = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-mutant-"));
            const copy = path.join(root, target.packageName);
            fs.cpSync(target.packageDir, copy, {
               recursive: true,
               // A relative link stays relative, so a model linked inside the
               // package resolves inside the copy, not back to the original.
               verbatimSymlinks: true,
               filter: (src) => !src.includes(`${path.sep}node_modules`),
            });
            const file = path.join(copy, mutant.file);
            // Write only a plain file inside the copy, never through a link.
            const real = fs.realpathSync(file);
            if (
               fs.lstatSync(file).isSymbolicLink() ||
               path.relative(fs.realpathSync(copy), real).startsWith("..")
            ) {
               throw new Error(`${mutant.file} is not a file of the copy`);
            }
            fs.writeFileSync(
               file,
               applyMutant(fs.readFileSync(file, "utf8"), mutant),
            );
            const configPath = path.join(root, "publisher.config.json");
            fs.writeFileSync(
               configPath,
               JSON.stringify({
                  environments: [
                     {
                        ...target.environmentConfig,
                        packages: [
                           { name: target.packageName, location: copy },
                        ],
                     },
                  ],
               }),
            );
            const run = await check(configPath);
            results[i] = {
               ...mutant,
               ...outcomeOf(
                  run.exitCode,
                  run.stdout,
                  run.stderr,
                  run.results,
                  target.baselineFailed,
               ),
            };
         } catch {
            results[i] = { ...mutant, outcome: "error", caughtBy: [] };
         } finally {
            // A copy that cannot be removed leaves litter, not a wrong
            // verdict: the mutant keeps the outcome it already has.
            try {
               if (root) fs.rmSync(root, { recursive: true, force: true });
            } catch {
               // left in the temp directory
            }
         }
      }
   };
   await Promise.all(Array.from({ length: concurrency }, worker));
   return { seed, possible, results };
}

/** The report's lines for stderr. */
export function mutationLines(
   label: string,
   report: MutationReport,
   color: boolean,
): string[] {
   const c = (code: number, text: string) =>
      color ? `\u001b[${code}m${text}\u001b[0m` : text;
   const caught = report.results.filter((r) => r.outcome === "caught");
   const survived = report.results.filter((r) => r.outcome === "survived");
   const notCompiled = report.results.filter(
      (r) => r.outcome === "not_compiled",
   ).length;
   const errors = report.results.filter((r) => r.outcome === "error").length;
   const judged = caught.length + survived.length;
   // No mutant judged: no score, rather than a perfect one.
   const score =
      judged === 0
         ? "no score"
         : `${Math.round((caught.length / judged) * 100)}%`;
   if (report.problem) {
      return [
         "",
         `  ${c(1, "mutation")}  ${label}: did not run, ${report.problem}`,
      ];
   }
   const lines = [
      "",
      `  ${c(1, "mutation")}  ${label}: ${caught.length} of ${judged} planted bugs caught (${score})` +
         `${notCompiled ? `, ${notCompiled} did not compile` : ""}${errors ? `, ${errors} could not run` : ""}` +
         `  (${report.results.length} of ${report.possible} possible, seed ${report.seed})`,
   ];
   for (const r of survived) {
      const change =
         r.after === ""
            ? `deleted \`${r.before}\``
            : `\`${r.before}\` → \`${r.after}\``;
      lines.push(
         `    ${c(31, "survived")}  ${r.file}:${r.line}:${r.column}  ${change}  ${c(2, "(no test failed)")}`,
      );
   }
   for (const r of caught.filter((r) => r.kind === "drop-access")) {
      lines.push(
         `    ${c(32, "caught")}    ${r.file}:${r.line}  deleted \`${r.before}\`  ${c(2, `by ${r.caughtBy.join(", ") || "a test"}`)}`,
      );
   }
   return lines;
}

/** The machine line: `PUBLISHER_MUTATION caught=… survived=… …`. */
export function mutationSummaryLine(reports: MutationReport[]): string {
   const all = reports.flatMap((r) => r.results);
   const n = (o: MutantOutcome) => all.filter((r) => r.outcome === o).length;
   const judged = n("caught") + n("survived");
   const score = judged === 0 ? "none" : (n("caught") / judged).toFixed(2);
   return `PUBLISHER_MUTATION caught=${n("caught")} survived=${n("survived")} not_compiled=${n("not_compiled")} errors=${n("error")} score=${score}`;
}
