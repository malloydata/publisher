// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Running one test. A test is a query (principle 4): a named query's test
 * runs the query; a field or source test runs the Malloy this module writes
 * for its check, on the source that declares it. Every query goes through a
 * {@link QueryPort}, which the runner backs with Publisher's own query path,
 * so a test sees what a caller sees: the gates, the givens and the access
 * record (D6).
 *
 * Nothing here decides a load, a publish or serving (D1): it returns a result.
 */

import fs from "fs";
import path from "path";
import {
   compareRows,
   expectedColumns,
   parseCsv,
   showCell,
   showRow,
   toCsv,
   type DiffEntry,
   type Row,
} from "./compare";
import type { GivenValue } from "@malloydata/malloy";
import { quotedIdentifier } from "../core/malloy_text";
import { safeJoinUnderRoot, stepsOutside } from "../../path_safety";
import { checkQueries, splitSubject } from "./check_queries";
import type { TestResult, TestStatus } from "./results";
import type { FieldCheck, TestDeclaration, TestScalar } from "./test_note";

/** What a query answered: its rows, or a refusal. */
export type QueryAnswer =
   | {
        rows: Row[];
        /** The SQL that ran, to find a clock the run did not pin. */
        sql?: string;
        /** The result's columns that were dimensions: the keys a diff aligns on. */
        keys: string[];
        /** Every column of the result, in order, rows or none. */
        columns?: string[];
        /** The dimensions typed as a date or a timestamp. */
        temporal?: string[];
        /** The connection the query ran on. */
        connection?: string;
        /** The server's default row cap, when the answer reached it. */
        capped?: number;
     }
   | { refused: { outcome: string; code?: string; message: string } };

export interface QueryRequest {
   modelPath: string;
   queryName?: string;
   query?: string;
   sourceName?: string;
   givens: Record<string, TestScalar>;
   /** Run as the system: `#(authorize)` skipped through the bypass (D6). */
   system: boolean;
   /** Lift the package's surface: a test file's own queries are never published. */
   liftSurface: boolean;
}

export interface QueryPort {
   run(request: QueryRequest): Promise<QueryAnswer>;
}

/** What the runner knows about the model a test is declared in. */
export interface TestContext {
   mode: "fixtures" | "data";
   packageDir: string;
   modelPath: string;
   /** Declared in a `*.test.malloy` file, which no load publishes. */
   inTestFile: boolean;
   /** The named query writes its own `order_by:`. */
   ordered: (queryName: string) => boolean;
   /** What a failure on `subject` affects. */
   affects: (subject: string) => string[];
   /** The frozen clock, when one is set (fixtures only). */
   now?: string;
   fixtureSet?: string;
   /** Default givens for data tests (`publisher.json` `tests.givens`). */
   defaultGivens: Record<string, TestScalar>;
   /**
    * Givens the run's request carries (a server run's body). They reach a
    * test that runs as the caller, never a system test (D6). Absent: none.
    */
   requestGivens?: Record<string, GivenValue>;
   /** The model's `#(secure)` givens, which a system run may not set (D6). */
   secureGivens: ReadonlySet<string>;
   /**
    * The run carries the data-management bypass. A server run without it
    * keeps the `#(secure)` givens its request carries: a test that would set
    * its own is not run. Absent: it does (the CLI's own run).
    */
   bypass?: boolean;
   /** `--check-tests-update`, honored outside CI. */
   update: boolean;
   /** Golden files a test named in this run, package-relative. */
   goldensRead: Set<string>;
}

/** A result's shape before the runner adds where it ran. */
export type Outcome = Pick<
   TestResult,
   | "status"
   | "failures"
   | "message"
   | "details"
   | "reproduce"
   | "reason"
   | "reasonCode"
   | "actual"
> & {
   /** Who it ran as, when the run decided it (a secure given: D6). */
   runAs?: TestResult["runAs"];
};

export { valueLiteral as malloyLiteral } from "./check_queries";

/** Run one test and judge it. Never throws: a crash is `not_run`. */
export async function executeTest(
   test: TestDeclaration,
   ctx: TestContext,
   port: QueryPort,
): Promise<Outcome> {
   if (test.setup.skip !== undefined) {
      return {
         status: "skipped",
         failures: 0,
         message: test.setup.skip,
         details: [],
      };
   }
   // D6: a test that sets a `#(secure)` given runs as a caller, since it
   // asks for the gates; written as a system run, it is refused.
   const secure = Object.keys(test.setup.givens).filter((g) =>
      ctx.secureGivens.has(g),
   );
   if (secure.length > 0 && ctx.bypass === false) {
      return {
         status: "not_run",
         failures: 0,
         message: `it sets the #(secure) given ${secure.join(", ")}, and a run without the data-management bypass keeps the secure givens its request carries; run it from CI, or over REST with the x-publisher-bypass-authorize header`,
         reason: "no_bypass",
         details: [],
      };
   }
   if (secure.length > 0 && test.runAs === "system") {
      // The load refuses this in a model file (secureSystemTestFindings);
      // a test file, which no load reads, gets it here.
      if (test.runAsWritten) {
         return {
            status: "invalid",
            failures: 0,
            message: `it sets the #(secure) given ${secure.join(", ")} but writes run_as="system"; a secure given is the caller's, so write run_as="caller"`,
            details: [],
         };
      }
      test = { ...test, runAs: "caller" };
   }
   // D6: a request's givens are the caller's, so they reach a caller test
   // only; a system test runs on the package's own givens and its note's.
   // Without the bypass a `#(secure)` given is the request's alone: the
   // package's default does not stand in for the caller's identity.
   const defaults =
      ctx.bypass === false
         ? Object.fromEntries(
              Object.entries(ctx.defaultGivens).filter(
                 ([g]) => !ctx.secureGivens.has(g),
              ),
           )
         : ctx.defaultGivens;
   const givens = {
      ...defaults,
      ...(test.runAs === "caller" ? ctx.requestGivens : {}),
      ...test.setup.givens,
   } as Record<string, TestScalar>;
   let outcome: Outcome;
   try {
      outcome =
         test.check.kind === "query"
            ? await runQueryTest(test, test.check.expect, givens, ctx, port)
            : await runFieldTest(test, test.check.check, givens, ctx, port);
   } catch (error) {
      outcome = {
         status: "not_run",
         failures: 0,
         message: `the run failed: ${firstLine(error instanceof Error ? error.message : String(error))}`,
         reason: "error",
         details: [],
      };
   }
   return { ...applyXfail(test, outcome), runAs: test.runAs };
}

function firstLine(text: string): string {
   return (
      text
         .split("\n")
         .find((l) => l.trim() !== "")
         ?.trim() ?? text
   );
}

/**
 * Why a query did not run, as codes a shared record may carry: the access
 * outcome as the reason (`denied_lock`, `error`), and Publisher's own reason
 * apart (`EXTRACT_NOT_BUILT`), never the database's text, which can quote a
 * value.
 */
function refusalReason(
   outcome: string,
   code: string | undefined,
): { reason: string; reasonCode?: string } {
   return { reason: outcome, ...(code ? { reasonCode: code } : {}) };
}

/** Strict xfail: a failure is expected, and a pass fails the run. */
function applyXfail(test: TestDeclaration, outcome: Outcome): Outcome {
   const reason = test.setup.xfail;
   if (reason === undefined) return outcome;
   if (outcome.status === "failed") {
      return {
         ...outcome,
         status: "xfailed",
         message: `${reason} (${outcome.message ?? "failed as expected"})`,
      };
   }
   if (outcome.status === "passed") {
      return {
         ...outcome,
         status: "xpassed",
         message: `it passes, so its xfail="${reason}" is stale: remove the marker`,
      };
   }
   return outcome;
}

/**
 * The connection a fixture run leaves as it is: the package's own DuckDB
 * sandbox, which fixtures do not replace and `now=` does not pin.
 */
const SANDBOX_CONNECTION = "duckdb";

/** The answer a run of a clock-reading query cannot be trusted with, or undefined. */
function clockProblem(
   answer: { sql?: string; connection?: string },
   ctx: TestContext,
): string | undefined {
   let sql = answer.sql;
   if (ctx.mode !== "fixtures" || !sql) return undefined;
   // Only SQL text reads the clock: a string literal or a quoted identifier
   // (a column aliased "current_date") does not.
   sql = sql.replace(/'(?:[^']|'')*'|"(?:[^"]|"")*"|`[^`]*`/g, "''");
   if (/\bLOCALTIMESTAMP\b/i.test(sql) && !ctx.now) {
      return 'the query reads the clock (Malloy\'s now), so its answer changes from day to day; set now="<ISO timestamp>" on the test, its case or its fixture set';
   }
   if (
      /\bLOCALTIMESTAMP\b/i.test(sql) &&
      answer.connection === SANDBOX_CONNECTION
   ) {
      return "the query reads the clock (Malloy's now) on the package's own duckdb connection, which fixtures do not replace, so now= cannot pin it";
   }
   if (
      /\b(current_timestamp|current_date|now\s*\(\s*\)|get_current_timestamp\s*\(\s*\))/i.test(
         sql,
      )
   ) {
      return "the query reads the clock inside hand-written SQL, which now= cannot pin";
   }
   return undefined;
}

async function runQueryTest(
   test: TestDeclaration,
   expect: Extract<TestDeclaration["check"], { kind: "query" }>["expect"],
   givens: Record<string, TestScalar>,
   ctx: TestContext,
   port: QueryPort,
): Promise<Outcome> {
   const answer = await port.run({
      modelPath: ctx.modelPath,
      queryName: test.subject,
      givens,
      system: test.runAs === "system",
      liftSurface: ctx.inTestFile,
   });
   const reproduce = `run: ${quotedIdentifier(test.subject)}`;
   if ("refused" in answer) {
      const { outcome, code, message } = answer.refused;
      if (expect.kind === "refused") {
         const outcomeOk =
            expect.outcome === undefined || expect.outcome === outcome;
         const codeOk = expect.error === undefined || expect.error === code;
         if (outcomeOk && codeOk) {
            return {
               status: "passed",
               failures: 0,
               details: [],
               actual: `refused (${[outcome, code].filter(Boolean).join(", ")})`,
            };
         }
         return {
            status: "failed",
            failures: 1,
            actual: `refused (${[outcome, code].filter(Boolean).join(", ")})`,
            message:
               `refused as ${outcome}${code ? ` (${code})` : ""}, not ${expect.outcome ?? ""}${expect.error ? ` (${expect.error})` : ""}`.trim(),
            details: [firstLine(message)],
         };
      }
      if (outcome === "refused_surface" && !ctx.inTestFile) {
         return notApplicable();
      }
      return {
         status: "not_run",
         failures: 0,
         message: `the query was refused (${outcome}${code ? `, ${code}` : ""}): ${firstLine(message)}`,
         ...refusalReason(outcome, code),
         details: [],
      };
   }
   const clock = clockProblem(answer, ctx);
   if (clock)
      return {
         status: "not_run",
         failures: 0,
         message: clock,
         reason: "clock",
         details: [],
      };
   if (answer.capped !== undefined && expect.kind !== "refused") {
      // The server's default cap cut the answer, so rows past it were never
      // compared; a limit the query writes is its own and is honored.
      return {
         status: "not_run",
         failures: 0,
         message: `the query returned ${answer.capped} rows, the server's default row cap, so its answer may be cut short; write a limit: in the query, or raise query.defaultRowLimit`,
         reason: "row_cap",
         details: [],
      };
   }
   if (expect.kind === "refused") {
      return {
         status: "failed",
         failures: 1,
         actual: `answered ${rows(answer.rows.length)}`,
         message: `it answered ${answer.rows.length} row${answer.rows.length === 1 ? "" : "s"}; expected a refusal${expect.outcome ? ` (${expect.outcome})` : ""}`,
         details: [],
         reproduce,
      };
   }
   if (expect.kind === "empty") {
      const n = answer.rows.length;
      return judge(test, n, {
         actual: String(n),
         message: `it returned ${n} row${n === 1 ? "" : "s"}; expected none`,
         details:
            ctx.mode === "fixtures" ? sample(answer.rows, test.limit) : [],
         reproduce,
      });
   }
   const ordered = ctx.ordered(test.subject);
   const tolerance = test.setup.tolerance;
   if (expect.kind === "rows") {
      const cmp = compareRows(expect.rows, answer.rows, {
         keys: answer.keys,
         ordered,
         tolerance,
         ...(answer.temporal ? { temporal: answer.temporal } : {}),
      });
      return judge(test, cmp.failures, {
         actual: String(cmp.failures),
         message: `${cmp.failures === 1 ? "1 row differs" : `${cmp.failures} rows differ`} from expect.rows (${answer.rows.length} returned, ${expect.rows.length} expected)`,
         details: renderDiff(cmp.diff, ctx.mode),
         reproduce,
      });
   }
   // A golden file.
   const rel = expect.file;
   ctx.goldensRead.add(rel);
   const file = goldenPath(ctx.packageDir, rel);
   // A path written outside the package fails the load (test_note.ts); one
   // a link inside it leads out of is found only here, on disk.
   if (file === undefined) {
      return {
         status: "not_run",
         failures: 0,
         message: `expect.file="${rel}" leads outside the package; a golden file lives in the package`,
         reason: "golden_outside_package",
         details: [],
      };
   }
   // The result's schema, which an empty answer has too.
   const actualColumns =
      answer.columns ?? (answer.rows[0] ? Object.keys(answer.rows[0]) : []);
   if (!fs.existsSync(file)) {
      const wrote = ctx.update
         ? writeNew(ctx.packageDir, rel, actualColumns, answer.rows)
         : undefined;
      if (wrote?.written) {
         return {
            status: "failed",
            failures: answer.rows.length,
            message: `${rel} does not exist; wrote ${rel}.new for review`,
            details: [`review it, then rename it to ${rel}`],
         };
      }
      return {
         status: "failed",
         failures: answer.rows.length,
         message: `${rel} does not exist`,
         details: [
            wrote?.line ??
               "run with --check-tests-update to write it as a .new file for review",
         ],
         reproduce,
      };
   }
   let golden: ReturnType<typeof parseCsv>;
   try {
      golden = parseCsv(fs.readFileSync(file, "utf8"));
   } catch (error) {
      return {
         status: "not_run",
         failures: 0,
         message: `${rel} is not a CSV golden: ${error instanceof Error ? error.message : String(error)}`,
         reason: "golden_unreadable",
         details: [],
      };
   }
   const missingColumns = golden.columns.filter(
      (c) => !actualColumns.includes(c),
   );
   const extraColumns = actualColumns.filter(
      (c) => !golden.columns.includes(c),
   );
   const columnsDiffer =
      (answer.columns !== undefined || answer.rows.length > 0) &&
      (missingColumns.length > 0 || extraColumns.length > 0);
   if (columnsDiffer) {
      // A golden is a snapshot of the whole result: other columns fail it
      // outright, outside the row allowance `max_failures=` gives.
      const details = [
         `columns: ${rel} has ${golden.columns.join(", ")}; the query returns ${actualColumns.join(", ")}`,
      ];
      if (ctx.update) {
         const wrote = writeNew(
            ctx.packageDir,
            rel,
            actualColumns,
            answer.rows,
         );
         if (wrote) details.push(wrote.line);
      }
      return {
         status: "failed",
         failures: Math.max(golden.rows.length, answer.rows.length, 1),
         actual: "columns differ",
         message: `${rel} names other columns than the query returns`,
         details,
         reproduce,
      };
   }
   const cmp = compareRows(golden.rows, answer.rows, {
      keys: answer.keys,
      ordered,
      tolerance,
      loose: true,
      columns: golden.columns,
      ...(answer.temporal ? { temporal: answer.temporal } : {}),
   });
   const failures = cmp.failures;
   const details = renderDiff(cmp.diff, ctx.mode);
   if (failures > 0 && ctx.update) {
      // A candidate that cannot be written is said beside the verdict,
      // which stands.
      const wrote = writeNew(ctx.packageDir, rel, actualColumns, answer.rows);
      if (wrote) details.push(wrote.line);
   }
   return judge(test, failures, {
      actual: String(failures),
      message: `${failures} row${failures === 1 ? "" : "s"} differ from ${rel}`,
      details,
      reproduce,
   });
}

/**
 * A golden file's path, when it is inside the package: lexically, and through
 * any symlink on the way. Undefined when it is not, so neither a comparison
 * nor a `.new` write reaches a file outside the package.
 */
export function goldenPath(
   packageDir: string,
   rel: string,
): string | undefined {
   let file: string;
   try {
      file = safeJoinUnderRoot(packageDir, rel);
   } catch {
      return undefined;
   }
   const root = realOrSelf(packageDir);
   // The deepest part of the path that exists, resolved: a symlinked folder
   // or file is followed to where it points.
   let probe = file;
   while (!fs.existsSync(probe) && path.dirname(probe) !== probe) {
      probe = path.dirname(probe);
   }
   const real = realOrSelf(probe);
   if (stepsOutside(path.relative(root, real))) return undefined;
   return file;
}

function realOrSelf(p: string): string {
   try {
      return fs.realpathSync(p);
   } catch {
      return path.resolve(p);
   }
}

/**
 * Write `<rel>.new` for review, when it is inside the package. A symlink
 * already at that path is replaced, not written through, so the write never
 * lands outside the package. Says whether it was written, as a detail line;
 * undefined when it is outside the package.
 */
function writeNew(
   packageDir: string,
   rel: string,
   columns: string[],
   rows: Row[],
): { written: boolean; line: string } | undefined {
   const file = goldenPath(packageDir, `${rel}.new`);
   if (file === undefined) return undefined;
   try {
      writeCandidate(file, columns, rows);
      return { written: true, line: `wrote ${rel}.new for review` };
   } catch (error) {
      return {
         written: false,
         line: `could not write ${rel}.new: ${firstLine(error instanceof Error ? error.message : String(error))}`,
      };
   }
}

function writeCandidate(file: string, columns: string[], rows: Row[]): void {
   fs.mkdirSync(path.dirname(file), { recursive: true });
   try {
      if (fs.lstatSync(file).isSymbolicLink()) fs.unlinkSync(file);
   } catch {
      // absent: nothing to replace
   }
   const noFollow = fs.constants.O_NOFOLLOW ?? 0;
   const fd = fs.openSync(
      file,
      fs.constants.O_WRONLY |
         fs.constants.O_CREAT |
         fs.constants.O_TRUNC |
         noFollow,
      0o644,
   );
   try {
      fs.writeFileSync(fd, toCsv(columns, rows));
   } finally {
      fs.closeSync(fd);
   }
}

function notApplicable(): Outcome {
   return {
      status: "not_applicable",
      failures: 0,
      message: "its object is not in the package's published set",
      details: [],
   };
}

/** Pass or fail by the test's threshold. */
function judge(
   test: TestDeclaration,
   failures: number,
   onFail: Omit<Outcome, "status" | "failures">,
): Outcome {
   if (failures <= test.maxFailures) {
      return {
         status: "passed",
         failures,
         details: [],
         ...(onFail.actual !== undefined ? { actual: onFail.actual } : {}),
         ...(failures > 0
            ? {
                 message: `${failures} failure${failures === 1 ? "" : "s"}, within max_failures=${test.maxFailures}`,
              }
            : {}),
      };
   }
   return {
      status: "failed",
      failures,
      ...onFail,
      message:
         test.maxFailures > 0
            ? `${onFail.message} (max_failures=${test.maxFailures})`
            : onFail.message,
   };
}

/** Failing rows, for a person: only ever on fixtures, never real data. */
function sample(rows: Row[], limit: number): string[] {
   const lines = rows.slice(0, limit).map((r) => `row: ${showRow(r)}`);
   if (rows.length > limit) lines.push(`… and ${rows.length - limit} more`);
   return lines;
}

/** A golden's text cell as the value it spells, for display. */
function looseCell(v: unknown): unknown {
   if (typeof v !== "string") return v;
   const n = Number(v);
   return v.trim() !== "" && !Number.isNaN(n) ? n : v;
}

/** A diff, line by line. On data, cells are not shown. */
export function renderDiff(
   diff: DiffEntry[],
   mode: "fixtures" | "data",
): string[] {
   const lines: string[] = [];
   const max = 20;
   for (const d of diff.slice(0, max)) {
      const shown = (row: Row) =>
         mode === "fixtures" ? showRow(row) : "(values hidden on data)";
      switch (d.kind) {
         case "column":
            lines.push(`column ${d.column} is not in the result`);
            break;
         case "missing":
            lines.push(`- expected, not returned: ${shown(d.row)}`);
            break;
         case "extra":
            lines.push(`+ returned, not expected: ${shown(d.row)}`);
            break;
         case "moved": {
            const cells = d.cells;
            lines.push(
               mode === "fixtures"
                  ? `~ row ${d.index + 1}: ${cells.map((c) => `${c} expected ${showCell(looseCell(d.expected[c]))}, got ${showCell(d.actual[c])}`).join("; ")}`
                  : `~ row ${d.index + 1}: ${cells.join(", ")} differ`,
            );
            break;
         }
         case "changed":
            lines.push(
               `~ ${Object.keys(d.key).length === 0 ? "row" : mode === "fixtures" ? showRow(d.key) : "(key hidden)"}: ` +
                  d.cells
                     .map((c) =>
                        mode === "fixtures"
                           ? `${c.column} expected ${showCell(looseCell(c.expected))}, got ${showCell(c.actual)}`
                           : `${c.column} differs`,
                     )
                     .join("; "),
            );
            break;
      }
   }
   if (diff.length > max)
      lines.push(`… and ${diff.length - max} more differences`);
   return lines;
}

/** The count a check's query answers, from its single `failures` column. */
function countOf(answer: QueryAnswer): number {
   if ("refused" in answer) return 0;
   const v = answer.rows[0]?.failures;
   return typeof v === "number" ? v : Number(v ?? 0);
}

async function runFieldTest(
   test: TestDeclaration,
   check: FieldCheck,
   givens: Record<string, TestScalar>,
   ctx: TestContext,
   port: QueryPort,
): Promise<Outcome> {
   const { source, field } =
      test.placement === "query"
         ? { source: test.subject, field: "" }
         : splitSubject(test.subject);
   const queries = checkQueries(test, check);
   const run = async (query: string) =>
      port.run({
         modelPath: ctx.modelPath,
         query,
         givens,
         system: test.runAs === "system",
         liftSurface: ctx.inTestFile,
      });
   const refused = (a: QueryAnswer): Outcome | undefined => {
      if (!("refused" in a)) {
         // A check's `where=` can read the clock as a named query can.
         const clock = clockProblem(a, ctx);
         return clock
            ? {
                 status: "not_run",
                 failures: 0,
                 message: clock,
                 reason: "clock",
                 details: [],
              }
            : undefined;
      }
      if (a.refused.outcome === "refused_surface" && !ctx.inTestFile) {
         return notApplicable();
      }
      return {
         status: "not_run",
         failures: 0,
         message: `the check's query was refused (${a.refused.outcome}): ${firstLine(a.refused.message)}`,
         ...refusalReason(a.refused.outcome, a.refused.code),
         details: [],
      };
   };
   /** Count the failures; on fixtures, show up to `limit` of them. */
   const counted = async (message: (n: number) => string): Promise<Outcome> => {
      const answer = await run(queries.count!);
      const r = refused(answer);
      if (r) return r;
      const n = countOf(answer);
      if (n <= test.maxFailures) {
         return judge(test, n, { message: "", details: [] });
      }
      let details: string[] = [];
      if (queries.rows && ctx.mode === "fixtures") {
         const shown = await run(queries.rows);
         if (!("refused" in shown)) details = sample(shown.rows, test.limit);
      }
      return judge(test, n, {
         message: message(n),
         details,
         ...(queries.rows ? { reproduce: queries.rows } : {}),
      });
   };
   /** The one value a scalar check answers, or the refusal. */
   const scalar = async (
      column: string,
   ): Promise<{ value: unknown } | { outcome: Outcome }> => {
      const answer = await run(queries.scalar!);
      const r = refused(answer);
      if (r) return { outcome: r };
      return { value: "rows" in answer ? answer.rows[0]?.[column] : undefined };
   };

   switch (check.kind) {
      case "not_null": {
         if (check.fields) {
            const shown = check.fields.join(", ");
            return counted((n) => `${rows(n)} where one of ${shown} is null`);
         }
         if (queries.scalar) {
            const got = await scalar("v");
            if ("outcome" in got) return got.outcome;
            const n = got.value === null || got.value === undefined ? 1 : 0;
            return judge(test, n, { message: `${field} is null`, details: [] });
         }
         return counted((n) => `${rows(n)} where ${field} is null`);
      }
      case "unique": {
         const keys = check.fields ?? [field];
         const shown = keys.length === 1 ? keys[0] : `(${keys.join(", ")})`;
         return counted(
            (n) =>
               `${n} value${n === 1 ? ` of ${shown} appears` : `s of ${shown} appear`} more than once`,
         );
      }
      case "accepted_values":
         return counted(
            (n) =>
               `${rows(n)} ${n === 1 ? "holds" : "hold"} a value of ${field} outside ${check.values.map((v) => showCell(v)).join(", ")}`,
         );
      case "relationships": {
         const from = check.fields ?? [field];
         const shown = from.length === 1 ? from[0] : `(${from.join(", ")})`;
         return counted(
            (n) =>
               `${rows(n)} ${n === 1 ? "names" : "name"} a ${shown} not found in ${check.to.join(", ")}`,
         );
      }
      case "range": {
         const shown = `${check.min ?? "-∞"}..${check.max ?? "∞"}`;
         if (queries.scalar) {
            const got = await scalar("v");
            if ("outcome" in got) return got.outcome;
            const v =
               got.value === null || got.value === undefined
                  ? undefined
                  : Number(got.value);
            const out =
               v !== undefined &&
               ((check.min !== undefined && v < check.min) ||
                  (check.max !== undefined && v > check.max));
            return judge(test, out ? 1 : 0, {
               message: `${field} is ${ctx.mode === "fixtures" ? v : "outside its range"}, outside ${shown}`,
               details: [],
            });
         }
         return counted(
            (n) =>
               `${rows(n)} ${n === 1 ? "holds" : "hold"} ${field} outside ${shown}`,
         );
      }
      case "rows": {
         const got = await scalar("n");
         if ("outcome" in got) return got.outcome;
         const n = Number(got.value ?? 0);
         const low = check.min !== undefined && n < check.min;
         const high = check.max !== undefined && n > check.max;
         const bounds = [
            ...(check.min !== undefined ? [`at least ${check.min}`] : []),
            ...(check.max !== undefined ? [`at most ${check.max}`] : []),
         ].join(" and ");
         const failed = low || high ? 1 : 0;
         // With max_failures= set, the result shows the failure it allows
         // against the failure it found (criteria.ts), not the row count.
         return judge(test, failed, {
            actual: test.maxFailures > 0 ? String(failed) : String(n),
            message: `${source} has ${rows(n)}; expected ${bounds}`,
            details: [],
         });
      }
      case "recency": {
         const nowIso =
            ctx.mode === "fixtures" ? ctx.now : new Date().toISOString();
         if (!nowIso) {
            return {
               status: "not_run",
               failures: 0,
               message:
                  'recency reads the clock; on fixtures, set now="<ISO timestamp>" on the test or its fixture set',
               reason: "clock",
               details: [],
            };
         }
         const got = await scalar("newest");
         if ("outcome" in got) return got.outcome;
         const raw = got.value;
         const newest =
            raw instanceof Date
               ? raw.getTime()
               : raw === null || raw === undefined
                 ? NaN
                 : Date.parse(
                      String(raw).replace(" ", "T") +
                         (/[zZ]|[+-]\d\d:?\d\d$/.test(String(raw)) ? "" : "Z"),
                   );
         if (Number.isNaN(newest)) {
            return judge(test, 1, {
               // With max_failures= set, the result holds the failure it
               // found, as for a stale row.
               actual: test.maxFailures > 0 ? "1" : "none",
               message: `${source} has no ${check.field}, so nothing is recent`,
               details: [],
            });
         }
         const age = Date.parse(nowIso) - newest;
         const stale = age > check.maxAgeMs ? 1 : 0;
         return judge(test, stale, {
            actual: test.maxFailures > 0 ? String(stale) : humanAge(age),
            message: `the newest ${check.field} is ${humanAge(age)} old; the bound is ${check.maxAge}`,
            details: [],
         });
      }
      case "join_fanout": {
         // Each row of the source, selected through the join: one row each,
         // unless the join matches more than one row of its target.
         const base = await scalar("n");
         if ("outcome" in base) return base.outcome;
         const selected = await run(queries.count!);
         const r = refused(selected);
         if (r) return r;
         const extra = Math.max(0, countOf(selected) - Number(base.value ?? 0));
         const reproduce = `${queries.rows!}  -- ${Number(base.value ?? 0)} ${source} rows; more here is a fan-out`;
         return judge(test, extra, {
            actual: String(extra),
            reproduce,
            message:
               extra === 0
                  ? ""
                  : `join_one ${check.join} repeats rows of ${source}: ${rows(extra)} more through it than without it, so a measure read through ${check.join} counts them twice: the key it joins ${check.target} on is not unique`,
            details: [],
         });
      }
      case "use":
         return counted(
            (n) =>
               `${check.target} returned ${n} failing row${n === 1 ? "" : "s"}`,
         );
   }
}

/** `1 row`, `3 rows`. */
function rows(n: number): string {
   return `${n} row${n === 1 ? "" : "s"}`;
}

function humanAge(ms: number): string {
   const abs = Math.abs(ms);
   const sign = ms < 0 ? "-" : "";
   if (abs < 3_600_000) return `${sign}${Math.round(abs / 60_000)}m`;
   if (abs < 172_800_000) return `${sign}${(abs / 3_600_000).toFixed(1)}h`;
   return `${sign}${(abs / 86_400_000).toFixed(1)}d`;
}

export type { TestStatus };
export { expectedColumns };
