// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A test run's results, and how they are reported (testing design, 3.7):
 *
 *  - stdout: one finding per test that did not pass, in check mode's format
 *    (`file:line:col: error: <message> (<code>) [env/package]`), each
 *    followed by indented detail lines (the diff); under GitHub Actions each
 *    is followed by its workflow command, so the annotation lands on the
 *    note that declares the test;
 *  - stderr: a summary block, then `PUBLISHER_TESTS key=value …`;
 *  - `--check-tests-json`: one record per test. A record never carries row
 *    values: what failed, how often, and what it affects (D5, D6);
 *  - `--check-tests-junit`: JUnit XML, one test case per test and per case.
 */

import {
   TEST_FAILED_CODE,
   TEST_INVALID_CODE,
   TEST_NOT_APPLICABLE_CODE,
   TEST_NOT_RUN_CODE,
   TEST_SKIPPED_CODE,
   TEST_XFAILED_CODE,
   TEST_XPASSED_CODE,
} from "../core/annotations/test_keys";

export type TestStatus =
   | "passed"
   | "failed"
   | "not_run"
   | "skipped"
   | "xfailed"
   | "xpassed"
   | "not_applicable"
   | "invalid";

/** The code a status reports under; a pass has none. */
export const STATUS_CODES: Record<TestStatus, string | undefined> = {
   passed: undefined,
   failed: TEST_FAILED_CODE,
   not_run: TEST_NOT_RUN_CODE,
   skipped: TEST_SKIPPED_CODE,
   xfailed: TEST_XFAILED_CODE,
   xpassed: TEST_XPASSED_CODE,
   not_applicable: TEST_NOT_APPLICABLE_CODE,
   invalid: TEST_INVALID_CODE,
};

/** One test's result: what a record holds, and what the console shows. */
export interface TestResult {
   name: string;
   /** A source, `source.field` or named query. */
   subject: string;
   /** `query`, or the check: `unique`, `not_null`, `recency`, `use`, … */
   kind: string;
   status: TestStatus;
   severity: "error" | "warn";
   /** Rows (or values) that failed; 0 on a pass. */
   failures: number;
   maxFailures: number;
   description?: string;
   audience: "readers" | "maintainers";
   runAs: "system" | "caller";
   on: "fixtures" | "data";
   tags: string[];
   environment: string;
   package: string;
   /** Package-relative model file that declares the test. */
   model?: string;
   /** For display: relative to the working directory. */
   file?: string;
   line?: number;
   column?: number;
   fixtureSet?: string;
   caseId?: string;
   durationMs: number;
   /** One line: what happened. For the run's caller: it may quote the data. */
   message?: string;
   /**
    * Why a test did not run, in lower_snake (`clock`, `error`, `no_bypass`,
    * `fixture_set_incomplete`, or the access outcome of a refused query such
    * as `denied_lock`): what a shared record says in place of the message.
    */
   reason?: string;
   /** A refused query's Publisher reason (`EXTRACT_NOT_BUILT`), when it has one. */
   reasonCode?: string;
   /**
    * The source the test reads: its subject's, or a named query's own. A
    * shared record withholds its counts from a reader its gate refuses (D6).
    */
   source?: string;
   /**
    * Other sources its check reads: a relationship's target, a join test's
    * joined source. Its record answers to their gates too (D6).
    */
   alsoReads?: string[];
   /** Detail lines for a person: the diff, the failing rows (fixtures only). */
   details: string[];
   /**
    * The fields, views and named queries a failure affects, from Malloy's own
    * field usage: a consumer caveats exactly the answers that touch them.
    */
   affects: string[];
   /** Malloy that shows the failing rows, to run by hand. */
   reproduce?: string;
   /** Its content address (T6): the state `changed` compares against. */
   address?: string;
   /** The settings its name does not say ("Columns order_id"). */
   settings?: { label: string; value: string }[];
   /** The value it allows ("0", "≥ 1", "≤ 24h"). */
   expected?: string;
   /** The value the run found: a count or an age, never a row value. */
   actual?: string;
   /** What `expected` and `actual` hold (criteria.ts). */
   measure?: "failures" | "value" | "outcome";
}

/** Whether a result fails the run. */
export function failsRun(r: TestResult): boolean {
   if (r.status === "invalid" || r.status === "xpassed") return true;
   if (r.status === "failed" || r.status === "not_run") {
      return r.severity === "error";
   }
   return false;
}

export interface RunSummary {
   seed: number;
   on: "fixtures" | "data";
   durationMs: number;
   results: TestResult[];
   /** Problems outside any one test: a fixture set that does not read, an orphan golden. */
   problems: RunProblem[];
}

/** A problem outside any one test, at the check format's severities. */
export interface RunProblem {
   severity: "error" | "warn";
   code: string;
   message: string;
   environment?: string;
   package?: string;
   /** Package-relative file it is about. */
   model?: string;
   /** For display: relative to the working directory. */
   file?: string;
   line?: number;
   column?: number;
}

const ORDER: TestStatus[] = [
   "passed",
   "failed",
   "xfailed",
   "xpassed",
   "skipped",
   "not_run",
   "not_applicable",
   "invalid",
];

export function countByStatus(results: readonly TestResult[]) {
   const counts = Object.fromEntries(ORDER.map((s) => [s, 0])) as Record<
      TestStatus,
      number
   >;
   for (const r of results) counts[r.status]++;
   return counts;
}

/** Whether the run as a whole passed. */
export function runPassed(summary: RunSummary): boolean {
   return (
      !summary.results.some(failsRun) &&
      !summary.problems.some((p) => p.severity === "error")
   );
}

/** The machine-readable summary line on stderr. */
export function testsSummaryLine(summary: RunSummary): string {
   const c = countByStatus(summary.results);
   return (
      `PUBLISHER_TESTS ${runPassed(summary) ? "ok" : "failed"} ` +
      `on=${summary.on} seed=${summary.seed} tests=${summary.results.length} ` +
      `passed=${c.passed} failed=${c.failed} xfailed=${c.xfailed} xpassed=${c.xpassed} ` +
      `skipped=${c.skipped} not_run=${c.not_run} not_applicable=${c.not_applicable} ` +
      `invalid=${c.invalid} problems=${summary.problems.length} ` +
      `duration_ms=${Math.round(summary.durationMs)}`
   );
}

// ── The console ─────────────────────────────────────────────────────────

const STATUS_WORDS: Record<TestStatus, string> = {
   passed: "passed",
   failed: "failed",
   not_run: "not run",
   skipped: "skipped",
   xfailed: "xfailed",
   xpassed: "xpassed",
   not_applicable: "not applicable",
   invalid: "invalid",
};

/** `models/orders.malloy:12:3` or the package. */
function where(r: {
   file?: string;
   line?: number;
   column?: number;
   environment?: string;
   package?: string;
}): string {
   if (r.file) {
      return r.line !== undefined
         ? `${r.file}:${r.line}:${r.column ?? 1}`
         : r.file;
   }
   return `${r.environment ?? ""}/${r.package ?? ""}`;
}

/** The severity a result is printed at: what it does to the run. */
function printedSeverity(r: TestResult): "error" | "warning" | "note" {
   if (failsRun(r)) return "error";
   if (r.status === "failed" || r.status === "not_run") return "warning";
   return "note";
}

/** stdout: a finding line per result that is not a pass, and its details. */
export function resultLines(summary: RunSummary, github: boolean): string[] {
   const lines: string[] = [];
   const shown = summary.results.filter(
      (r) => r.status !== "passed" && r.status !== "not_applicable",
   );
   for (const r of sortForDisplay(shown)) {
      const sev = printedSeverity(r);
      const code = STATUS_CODES[r.status];
      const text =
         `test ${r.name} ${STATUS_WORDS[r.status]}` +
         (r.message ? `: ${r.message}` : "") +
         (code ? ` (${code})` : "");
      lines.push(
         `${where(r)}: ${sev}: ${text}${r.file ? ` [${r.environment}/${r.package}]` : ""}`,
      );
      for (const d of r.details) lines.push(`    ${d}`);
      if (r.reproduce && (r.status === "failed" || r.status === "xfailed")) {
         lines.push(`    reproduce: ${r.reproduce}`);
      }
      if (r.affects.length > 0 && r.status === "failed") {
         lines.push(`    affects: ${r.affects.join(", ")}`);
      }
      if (github && sev !== "note") lines.push(githubCommand(sev, r, text));
   }
   for (const p of summary.problems) {
      const text = `${p.message} (${p.code})`;
      // The console's word for a warn-level problem, as check mode prints it.
      const sev = p.severity === "error" ? "error" : "warning";
      lines.push(
         `${where(p)}: ${sev}: ${text}${p.file ? ` [${p.environment ?? ""}/${p.package ?? ""}]` : ""}`,
      );
      if (github) lines.push(githubCommand(sev, p, text));
   }
   return lines;
}

function sortForDisplay(results: TestResult[]): TestResult[] {
   return [...results].sort(
      (a, b) =>
         (a.file ?? "").localeCompare(b.file ?? "") ||
         (a.line ?? 0) - (b.line ?? 0) ||
         a.name.localeCompare(b.name),
   );
}

function escapeData(text: string): string {
   return text.replace(/%/g, "%25").replace(/\r/g, "%0D").replace(/\n/g, "%0A");
}

function escapeProperty(text: string): string {
   return escapeData(text).replace(/:/g, "%3A").replace(/,/g, "%2C");
}

function githubCommand(
   severity: "error" | "warning",
   r: { file?: string; line?: number; column?: number; details?: string[] },
   text: string,
): string {
   const props = r.file
      ? [
           `file=${escapeProperty(r.file.split("\\").join("/"))}`,
           ...(r.line !== undefined ? [`line=${r.line}`] : []),
           ...(r.column !== undefined ? [`col=${r.column}`] : []),
        ]
      : [];
   props.push(`title=${escapeProperty("Malloy test")}`);
   const body = [text, ...(r.details ?? [])].join("\n");
   return `::${severity} ${props.join(",")}::${escapeData(body)}`;
}

/** stderr: the summary a person reads at the end of a run. */
export function summaryBlock(summary: RunSummary, color: boolean): string[] {
   const paint = (code: number, s: string) =>
      color ? `\u001b[${code}m${s}\u001b[0m` : s;
   const c = countByStatus(summary.results);
   const parts: string[] = [];
   const add = (n: number, word: string, code: number) => {
      if (n > 0) parts.push(paint(code, `${n} ${word}`));
   };
   add(c.passed, "passed", 32);
   add(c.failed, "failed", 31);
   add(c.invalid, "invalid", 31);
   add(c.xpassed, "xpassed", 31);
   add(c.xfailed, "xfailed", 33);
   add(c.not_run, "not run", 33);
   add(c.skipped, "skipped", 2);
   add(c.not_applicable, "not applicable", 2);
   const packages = new Map<string, TestResult[]>();
   for (const r of summary.results) {
      const k = `${r.environment}/${r.package}`;
      const into = packages.get(k);
      if (into) into.push(r);
      else packages.set(k, [r]);
   }
   const out: string[] = [""];
   const mark: Record<TestStatus, string> = {
      passed: paint(32, "✓"),
      failed: paint(31, "✗"),
      invalid: paint(31, "!"),
      xpassed: paint(31, "✗"),
      xfailed: paint(33, "x"),
      not_run: paint(33, "?"),
      skipped: paint(2, "-"),
      not_applicable: paint(2, "·"),
   };
   for (const [pkg, results] of [...packages].sort()) {
      out.push(paint(1, `  ${pkg}`));
      const byFile = new Map<string, TestResult[]>();
      for (const r of results) {
         const f = r.model ?? "(package)";
         const into = byFile.get(f);
         if (into) into.push(r);
         else byFile.set(f, [r]);
      }
      for (const [file, list] of [...byFile].sort()) {
         out.push(`    ${paint(2, file)}`);
         for (const r of list.sort(
            (a, b) =>
               (a.line ?? 0) - (b.line ?? 0) || a.name.localeCompare(b.name),
         )) {
            const sev = r.severity === "warn" ? paint(2, " (warn)") : "";
            const time = paint(2, ` ${Math.round(r.durationMs)}ms`);
            const short =
               r.message && r.message.length > 90
                  ? `${r.message.slice(0, 89)}…`
                  : r.message;
            const note =
               r.status === "passed" || !short ? "" : paint(2, ` — ${short}`);
            out.push(`      ${mark[r.status]} ${r.name}${sev}${time}${note}`);
         }
      }
   }
   out.push("");
   const verdict = runPassed(summary) ? paint(32, "PASS") : paint(31, "FAIL");
   out.push(
      `  ${verdict}  ${parts.join(paint(2, " · ")) || "no tests ran"}  ${paint(2, `(${summary.results.length} tests, ${(summary.durationMs / 1000).toFixed(1)}s, on ${summary.on}, seed ${summary.seed})`)}`,
   );
   if (summary.problems.length > 0) {
      out.push(
         paint(
            33,
            `  ${summary.problems.length} problem${summary.problems.length === 1 ? "" : "s"} outside the tests, printed above`,
         ),
      );
   }
   out.push(
      paint(2, `  replay this order with --check-tests-seed ${summary.seed}`),
   );
   out.push("");
   return out;
}

// ── Records and JUnit ───────────────────────────────────────────────────

/**
 * `--check-tests-json`'s document: the run, then one record per test, never
 * a row value. It is the CLI's own document, not the check format's, and its
 * records carry the CLI's fields (`environmentName`, `fixtureSet`, the run's
 * `message`); a server's `GET …/test-results` serves {@link SharedTestResult}.
 * A field with nothing to say is absent, never null.
 */
export function resultsDocument(summary: RunSummary, runId: string) {
   return {
      run: {
         id: runId,
         on: summary.on,
         seed: summary.seed,
         durationMs: Math.round(summary.durationMs),
         passed: runPassed(summary),
         counts: countByStatus(summary.results),
      },
      results: summary.results.map((r) => ({
         name: r.name,
         subject: r.subject,
         kind: r.kind,
         status: r.status,
         ...present("code", STATUS_CODES[r.status]),
         severity: r.severity,
         failures: r.failures,
         maxFailures: r.maxFailures,
         ...present("description", r.description),
         audience: r.audience,
         runAs: r.runAs,
         on: r.on,
         tags: r.tags,
         environmentName: r.environment,
         packageName: r.package,
         ...present("model", r.model),
         ...present("line", r.line),
         ...present("fixtureSet", r.fixtureSet),
         ...present("caseName", r.caseId),
         durationMs: Math.round(r.durationMs),
         ...present("message", r.message),
         ...present("reason", r.reason),
         ...present("reasonCode", r.reasonCode),
         ...(r.settings && r.settings.length > 0
            ? { settings: r.settings }
            : {}),
         ...present("expected", r.expected),
         ...present("actual", r.actual),
         ...present("measure", r.measure),
         affects: r.affects,
         runId,
      })),
      problems: summary.problems.map(problemRecord),
   };
}

/** `{ [key]: value }` when there is a value, else nothing: fields are absent, never null. */
function present<K extends string, V>(
   key: K,
   value: V | undefined,
): { [P in K]?: V } {
   return (value === undefined ? {} : { [key]: value }) as { [P in K]?: V };
}

/** A problem as a record carries it: the API's names, absent-only. */
export function problemRecord(p: RunProblem): TestRunProblem {
   return {
      severity: p.severity,
      code: p.code,
      message: p.message,
      ...present("environmentName", p.environment),
      ...present("packageName", p.package),
      ...present("model", p.model),
      ...present("line", p.line),
      ...present("column", p.column),
   };
}

/** A problem outside any one test, as `TestRunProblem` in the API. */
export interface TestRunProblem {
   severity: "error" | "warn";
   code: string;
   message: string;
   environmentName?: string;
   packageName?: string;
   model?: string;
   line?: number;
   column?: number;
}

function xml(text: string): string {
   return text
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
}

/**
 * JUnit XML: a suite per package, a case per test, and an error case per
 * error-level problem outside any test (an orphan golden), so the report
 * fails when the run does.
 */
export function junitXml(summary: RunSummary): string {
   const suites = new Map<string, TestResult[]>();
   const problems = new Map<string, RunProblem[]>();
   for (const r of summary.results) {
      const k = `${r.environment}/${r.package}`;
      const into = suites.get(k);
      if (into) into.push(r);
      else suites.set(k, [r]);
   }
   for (const p of summary.problems) {
      if (p.severity !== "error") continue;
      const k =
         p.environment !== undefined || p.package !== undefined
            ? `${p.environment ?? ""}/${p.package ?? ""}`
            : "run";
      const into = problems.get(k);
      if (into) into.push(p);
      else problems.set(k, [p]);
      if (!suites.has(k)) suites.set(k, []);
   }
   const lines = ['<?xml version="1.0" encoding="UTF-8"?>'];
   const errorCount = [...problems.values()].reduce((n, p) => n + p.length, 0);
   const total = summary.results.length + errorCount;
   const failed = summary.results.filter(failsRun).length;
   lines.push(
      `<testsuites name="malloy" tests="${total}" failures="${failed}" errors="${errorCount}" time="${(summary.durationMs / 1000).toFixed(3)}">`,
   );
   for (const [name, results] of [...suites].sort()) {
      const own = problems.get(name) ?? [];
      const f = results.filter(failsRun).length;
      const s = results.filter((r) =>
         ["skipped", "xfailed", "not_applicable"].includes(r.status),
      ).length;
      const time = results.reduce((t, r) => t + r.durationMs, 0) / 1000;
      lines.push(
         `  <testsuite name="${xml(name)}" tests="${results.length + own.length}" failures="${f}" errors="${own.length}" skipped="${s}" time="${time.toFixed(3)}">`,
      );
      for (const p of own) {
         lines.push(
            `    <testcase name="${xml(p.code)}" classname="${xml(name)}"${p.file ? ` file="${xml(p.file)}"` : ""}${p.line !== undefined ? ` line="${p.line}"` : ""} time="0.000"><error type="${xml(p.code)}" message="${xml(p.message)}"/></testcase>`,
         );
      }
      for (const r of results) {
         const attrs = `name="${xml(r.name)}" classname="${xml(`${r.package}.${(r.model ?? "").replace(/\//g, ".")}`)}" time="${(r.durationMs / 1000).toFixed(3)}"${r.file ? ` file="${xml(r.file)}"` : ""}${r.line !== undefined ? ` line="${r.line}"` : ""}`;
         const body = [r.message ?? "", ...r.details]
            .filter(Boolean)
            .join("\n");
         if (r.status === "passed") {
            lines.push(`    <testcase ${attrs}/>`);
         } else if (
            ["skipped", "xfailed", "not_applicable"].includes(r.status)
         ) {
            lines.push(
               `    <testcase ${attrs}><skipped message="${xml(STATUS_WORDS[r.status] + (r.message ? `: ${r.message}` : ""))}"/></testcase>`,
            );
         } else if (failsRun(r)) {
            lines.push(
               `    <testcase ${attrs}><failure type="${STATUS_CODES[r.status]}" message="${xml(r.message ?? STATUS_WORDS[r.status])}">${xml(body)}</failure></testcase>`,
            );
         } else {
            // A warn test that failed: reported, not failed.
            lines.push(
               `    <testcase ${attrs}><system-out>${xml(`${STATUS_WORDS[r.status]} (severity warn): ${body}`)}</system-out></testcase>`,
            );
         }
      }
      lines.push("  </testsuite>");
   }
   lines.push("</testsuites>");
   return `${lines.join("\n")}\n`;
}

/**
 * A result as everyone who can read the package sees it: the results read,
 * the package warnings and `get_context`. Built from the result's structured
 * fields only, never its message or details, which are for the run's caller
 * and may quote the data (D6: a result never carries row values). A field
 * with nothing to say is absent, never null.
 */
export interface SharedTestResult {
   name: string;
   subject: string;
   /** `query`, or the check. An open set: a generated join test is `join_fanout`. */
   kind: string;
   status: TestStatus;
   code?: string;
   severity: "error" | "warn";
   /**
    * Rows (or values) that failed. Absent when {@link withheld}: a count of a
    * gated source is the source's data.
    */
   failures?: number;
   maxFailures: number;
   description?: string;
   audience: "readers" | "maintainers";
   runAs: "system" | "caller";
   model?: string;
   line?: number;
   caseName?: string;
   /** What happened, in words built from the fields above. */
   message: string;
   /** Why it did not run, in lower_snake (`no_bypass`, `clock`, `denied_lock`, …). */
   reason?: string;
   /** A refused query's Publisher reason (`EXTRACT_NOT_BUILT`). */
   reasonCode?: string;
   /** The settings its name does not say ("Columns order_id"). */
   settings: { label: string; value: string }[];
   /** The value it allows ("0", "≥ 1", "≤ 24h"). */
   expected?: string;
   /** The value the run found: a count or an age, never a row value. */
   actual?: string;
   /** What `expected` and `actual` hold: `failures`, `value` or `outcome` (criteria.ts). */
   measure?: "failures" | "value" | "outcome";
   /**
    * True when the source the test reads is gated and this reader does not
    * pass its gate: `failures`, `actual` and the counts in `message` are
    * left out (D6). The status stands.
    */
   withheld?: true;
   /** The fields, views and named queries a failure affects. */
   affects: string[];
   runId: string;
   /** When the run that produced it started (ISO). */
   ranAt: string;
   durationMs: number;
}

/**
 * A shared result as the store keeps it: with the gate of the source it
 * read, decided when the run recorded it, so each read can withhold that
 * source's counts from a reader the gate refuses. Never served as is.
 */
export type StoredTestResult = SharedTestResult & {
   gate?: ResultGate;
};

/** The gate on the source a result read: its lock, its row filter or both. */
export interface ResultGate {
   /** The source, as the model names it. */
   source: string;
   /** It has an `#(authorize)` lock, which a reader's givens may pass. */
   lock: boolean;
   /** It has an `#(access_filter)`: a system run counted rows a reader may not see. */
   rowFilter: boolean;
   /**
    * Every locked source the check reads (a relationship's target too), each
    * of which a reader must pass. Absent: `source` alone, when `lock`.
    */
   locks?: string[];
}

/**
 * Whether a reader passes a result's gate: the bypass passes any; a
 * reader's givens pass a lock (and never a row filter, since the counts are
 * every row's); `passesLock` answers for one source.
 */
export interface ResultReader {
   bypass: boolean;
   passesLock?: (model: string, source: string) => boolean | Promise<boolean>;
}

/**
 * Stored results as `reader` may read them: a result of a gated source this
 * reader does not pass keeps its status and loses its counts (D6).
 */
export async function forReader(
   results: readonly StoredTestResult[],
   reader: ResultReader,
): Promise<SharedTestResult[]> {
   const out: SharedTestResult[] = [];
   for (const { gate, ...r } of results) {
      let passes =
         gate === undefined ||
         reader.bypass ||
         (!gate.rowFilter && reader.passesLock !== undefined && !!r.model);
      // A reader passes every lock the count depends on, or sees no count.
      if (passes && gate !== undefined && !reader.bypass) {
         for (const source of gate.locks ?? [gate.source]) {
            if (!(await reader.passesLock!(r.model!, source))) {
               passes = false;
               break;
            }
         }
      }
      out.push(passes ? r : withholdCounts(r));
   }
   return out;
}

/** A result without its counts: status, codes and bounds only. */
export function withholdCounts(r: SharedTestResult): SharedTestResult {
   const { failures: _failures, actual: _actual, ...rest } = r;
   return {
      ...rest,
      message: countFreeMessage(r),
      withheld: true,
   };
}

/**
 * A result as a package warning carries it: `test-failed` or
 * `test-not-run`, with the test's name, what happened and what a failure
 * means. Counts and codes only (docs/testing-design.md, "No row values in
 * a warning"); the run and its time are on the results read.
 */
export function testWarningMessage(r: SharedTestResult): string {
   return `Test ${r.name} ${r.message}${r.description ? `. ${r.description}` : ""}`;
}

/** {@link SharedTestResult}'s message: counts and codes, no data. */
export function sharedMessage(r: TestResult): string {
   const n = (k: number, word: string) => `${k} ${word}${k === 1 ? "" : "s"}`;
   if (r.status === "failed") {
      const over =
         r.kind === "query"
            ? "the rows differ from the expected ones"
            : r.kind === "recency"
              ? "the newest row is older than the bound"
              : r.kind === "rows"
                ? "the row count is outside its bounds"
                : `${n(r.failures, "failing row")}, ${r.maxFailures} allowed`;
      return `failed: ${over}`;
   }
   return countFreeMessage(r);
}

/** The message with no count in it, for every status. */
function countFreeMessage(r: {
   status: TestStatus;
   kind: string;
   reason?: string;
}): string {
   switch (r.status) {
      case "passed":
         return "passed";
      case "failed":
         return r.kind === "query"
            ? "failed: the rows differ from the expected ones"
            : r.kind === "recency"
              ? "failed: the newest row is older than the bound"
              : r.kind === "rows"
                ? "failed: the row count is outside its bounds"
                : "failed: rows fail the check, more than it allows";
      case "xfailed":
         return "failed, as its xfail marker expects";
      case "xpassed":
         return "passed, so its xfail marker is stale";
      case "skipped":
         return "skipped by its skip marker";
      case "not_run":
         return `did not run (${r.reason ?? "error"})`;
      case "not_applicable":
         return "its object is not in the package's published set";
      case "invalid":
         return "the test is written wrong; a check run names the problem";
   }
}

/** One result, as {@link SharedTestResult}. */
export function sharedResult(
   r: TestResult,
   run: { id: string; startedAt: string },
): SharedTestResult {
   return {
      name: r.name,
      subject: r.subject,
      kind: r.kind,
      status: r.status,
      ...present("code", STATUS_CODES[r.status]),
      severity: r.severity,
      failures: r.failures,
      maxFailures: r.maxFailures,
      ...present("description", r.description),
      audience: r.audience,
      runAs: r.runAs,
      ...present("model", r.model),
      ...present("line", r.line),
      ...present("caseName", r.caseId),
      message: sharedMessage(r),
      ...present("reason", r.reason),
      ...present("reasonCode", r.reasonCode),
      settings: r.settings ?? [],
      ...present("expected", r.expected),
      ...present("actual", r.actual),
      ...present("measure", r.measure),
      affects: r.affects,
      runId: run.id,
      ranAt: run.startedAt,
      durationMs: Math.round(r.durationMs),
   };
}
