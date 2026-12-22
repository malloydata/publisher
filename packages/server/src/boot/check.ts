// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Check mode (`--check`, `PUBLISHER_CHECK`): load and compile every package
 * the config names, print each problem, and exit. Binds no port. What
 * server.ts runs instead of the server when `check` is on.
 *
 * It reads the config as written, never stored state and never the bundled
 * samples: the config is the `--config` file, or the one in the server root,
 * and without either it does not check. It loads into a fresh temporary
 * server root that it deletes on the way out, so the real root is never
 * written and a running server's storage is never touched.
 *
 * Output, so CI can read it:
 * - stdout: findings only, one line each, `<where>: <severity>: <message>`,
 *   where `<where>` is `file:line:col` (the file relative to the working
 *   directory) when the finding has a position, and `<env>/<package>` when
 *   it has none. A finding in a file ends with ` [<env>/<package>]`. Under
 *   GitHub Actions each is followed by its `::error`/`::warning` workflow
 *   command, so the annotation lands on the file. The log goes to stderr.
 * - stderr: one summary line, `PUBLISHER_CHECK_OK`, `PUBLISHER_CHECK_FAILED`
 *   (with the counts as `key=value` pairs, like `PUBLISHER_READY`) or
 *   `PUBLISHER_CHECK_ERROR error="…"`.
 * - exit code: 0 checked and clean, 1 checked and found problems, 2 could
 *   not check.
 */

import path from "path";
import { fileURLToPath } from "url";
import type { components } from "../api";
import { CHECK_COULD_NOT_RUN, checkErrorLine } from "./check_signals";
import { type TemporaryLoadMode, withTemporaryLoad } from "./load_and_exit";
import { logger } from "../logger";
import { redactSecrets } from "../redaction";
import { externalEnv, Settings } from "../settings";
import type { EnvironmentStore } from "../service/server_root/environment_store";
import type { MaterializationSummary } from "../service/materialization";
import { testFileParseFindings } from "../service/testing/run/test_file_check";

type LoadError = NonNullable<
   components["schemas"]["ServerStatus"]["loadErrors"]
>[number];

export interface CheckFinding {
   /**
    * `note`: a materialized item's state, one line each; never fails the
    * check (its problems are the package's warnings, printed beside it).
    */
   severity: "error" | "warning" | "note";
   /** Absent for a finding about the server itself (its storage, its config). */
   environment?: string;
   package?: string;
   /** Relative to the working directory when the package is local; else package-relative. */
   file?: string;
   /** One-based. */
   line?: number;
   /** One-based. */
   column?: number;
   message: string;
   code?: string;
}

export interface CheckReport {
   findings: CheckFinding[];
   /** Environments that loaded. */
   environments: number;
   /** Packages serving. */
   packages: number;
   /** Configured environments and packages that did not load, and stale ones. */
   loadErrors: number;
   /**
    * Why the check could not look at the packages at all (no config, a config
    * with no environments, storage that would not open), or undefined when it
    * did.
    */
   couldNotCheck?: string;
}

export interface CheckOptions {
   /** Fail on a `warn`-severity package finding too (`checkFailOnWarnings`). */
   failOnWarnings: boolean;
}

/** One line of text, redacted: a load error's message spans several. */
function oneLine(text: string): string {
   return redactSecrets(text)
      .split("\n")
      .map((line) => line.trim())
      .filter((line) => line.length > 0)
      .join(" / ");
}

function owner(finding: CheckFinding): string | undefined {
   if (finding.environment === undefined) return undefined;
   return finding.package === undefined
      ? finding.environment
      : `${finding.environment}/${finding.package}`;
}

/** One finding as one line: `file:line:col: error: message [env/pkg]`. */
export function formatFinding(finding: CheckFinding): string {
   const message =
      oneLine(finding.message) +
      (finding.code !== undefined ? ` (${finding.code})` : "");
   const who = owner(finding);
   if (finding.file !== undefined) {
      const where = [finding.file, finding.line, finding.column]
         .filter((part) => part !== undefined)
         .join(":");
      return `${where}: ${finding.severity}: ${message}${who ? ` [${who}]` : ""}`;
   }
   return `${who ?? "publisher"}: ${finding.severity}: ${message}`;
}

function count(report: CheckReport, severity: CheckFinding["severity"]) {
   return report.findings.filter((f) => f.severity === severity).length;
}

/** Whether the check passed: nothing failed to load, nothing is an error. */
export function checkPassed(
   report: CheckReport,
   options: CheckOptions,
): boolean {
   if (report.couldNotCheck !== undefined || report.loadErrors > 0) {
      return false;
   }
   if (count(report, "error") > 0) return false;
   return !(options.failOnWarnings && count(report, "warning") > 0);
}

export type CheckExitCode = 0 | 1 | typeof CHECK_COULD_NOT_RUN;

/** 0 checked and clean, 1 checked and found problems, 2 could not check. */
export function checkExitCode(
   report: CheckReport,
   options: CheckOptions,
): CheckExitCode {
   if (report.couldNotCheck !== undefined) return CHECK_COULD_NOT_RUN;
   return checkPassed(report, options) ? 0 : 1;
}

/** The summary line, printed last, to stderr. */
export function checkSummaryLine(
   report: CheckReport,
   options: CheckOptions,
): string {
   if (report.couldNotCheck !== undefined) {
      return checkErrorLine(report.couldNotCheck).trimEnd();
   }
   return (
      `${checkPassed(report, options) ? "PUBLISHER_CHECK_OK" : "PUBLISHER_CHECK_FAILED"} ` +
      `environments=${report.environments} packages=${report.packages} ` +
      `load_errors=${report.loadErrors} errors=${count(report, "error")} ` +
      `warnings=${count(report, "warning")}`
   );
}

/** A workflow command's data: `%`, CR and LF escaped, as GitHub reads them. */
function escapeData(text: string): string {
   return text.replace(/%/g, "%25").replace(/\r/g, "%0D").replace(/\n/g, "%0A");
}

/** A workflow command's property value: also `:` and `,`. */
function escapeProperty(text: string): string {
   return escapeData(text).replace(/:/g, "%3A").replace(/,/g, "%2C");
}

/**
 * One finding as a GitHub Actions workflow command, `::error file=…,line=…,
 * col=…::message`, so the annotation lands on the file in the pull request.
 * A finding with no file is titled with its package instead. The file is
 * written with `/` separators whatever the platform: GitHub documents `file`
 * only as a filename and shows no Windows form, so a `\`-separated path from a
 * Windows runner is not known to attach. The human-readable line keeps the
 * native separator.
 */
export function githubAnnotation(
   finding: CheckFinding,
   separator: string = path.sep,
): string {
   const properties: string[] = [];
   if (finding.file !== undefined) {
      const file =
         separator === "/"
            ? finding.file
            : finding.file.split(separator).join("/");
      properties.push(`file=${escapeProperty(file)}`);
      if (finding.line !== undefined) properties.push(`line=${finding.line}`);
      if (finding.column !== undefined) {
         properties.push(`col=${finding.column}`);
      }
   }
   const who = owner(finding);
   if (who !== undefined) {
      properties.push(`title=${escapeProperty(`Malloy check: ${who}`)}`);
   }
   const message =
      oneLine(finding.message) +
      (finding.code !== undefined ? ` (${finding.code})` : "");
   const command = finding.severity === "note" ? "notice" : finding.severity;
   return `::${command}${properties.length > 0 ? ` ${properties.join(",")}` : ""}::${escapeData(message)}`;
}

/**
 * A file as a finding names it: relative to `cwd` when it is inside it (a
 * CI checkout, so an annotation lands on the file), else absolute.
 */
export function displayPath(cwd: string, absolute: string): string {
   const relative = path.relative(cwd, absolute);
   return relative === "" ||
      relative.startsWith("..") ||
      path.isAbsolute(relative)
      ? absolute
      : relative;
}

interface MalloyProblemShape {
   severity?: string;
   message?: string;
   code?: string;
   at?: {
      url?: string;
      range?: { start?: { line?: number; character?: number } };
   };
}

/**
 * A Malloy problem as a finding. Its file comes from `at.url` when that is a
 * file, else the model it was reported on; either way relative to `cwd`, so
 * a CI annotation lands on the file in the checkout.
 */
export function problemFinding(
   raw: unknown,
   where: {
      environment: string;
      package: string;
      packageDir: string;
      modelPath: string;
      cwd: string;
   },
): CheckFinding {
   const problem = (raw ?? {}) as MalloyProblemShape;
   const url = problem.at?.url;
   let absolute = path.join(where.packageDir, where.modelPath);
   if (url?.startsWith("file:")) {
      try {
         absolute = fileURLToPath(url);
      } catch {
         // An unparseable url: the model the problem was reported on stands.
      }
   }
   const start = problem.at?.range?.start;
   return {
      severity: problem.severity === "error" ? "error" : "warning",
      environment: where.environment,
      package: where.package,
      file: displayPath(where.cwd, absolute),
      ...(typeof start?.line === "number" ? { line: start.line + 1 } : {}),
      ...(typeof start?.character === "number"
         ? { column: start.character + 1 }
         : {}),
      message: problem.message ?? "The model did not compile.",
      ...(problem.code !== undefined ? { code: problem.code } : {}),
   };
}

/** De-duplicated: two models importing one broken file report it twice. */
function dedupe(findings: CheckFinding[]): CheckFinding[] {
   const seen = new Set<string>();
   return findings.filter((finding) => {
      const key = formatFinding(finding);
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
   });
}

/**
 * A package that did not load, as findings. Where it is published from a
 * local directory, every model there is compiled, so each error is reported
 * at its file, line and column rather than only the first the load stopped
 * at. Otherwise, or when that compile finds nothing (the load failed for
 * another reason, such as its publisher.json), the load error itself.
 */
async function failedPackageFindings(
   store: EnvironmentStore,
   loadError: LoadError,
   cwd: string,
): Promise<CheckFinding[]> {
   const environmentName = loadError.environment;
   const packageName = loadError.package;
   const fallback: CheckFinding = {
      severity: "error",
      ...(environmentName !== undefined
         ? { environment: environmentName }
         : {}),
      ...(packageName !== undefined ? { package: packageName } : {}),
      message:
         (loadError.stale
            ? "Serving an older model: its latest reload failed. "
            : "") + (loadError.message ?? "Did not load."),
   };
   if (
      environmentName === undefined ||
      packageName === undefined ||
      loadError.stale
   ) {
      return [fallback];
   }
   const environment = store.peekEnvironment(environmentName);
   const packageDir = await store.configuredLocalSource(
      environmentName,
      packageName,
   );
   if (!environment || !packageDir) return [fallback];
   try {
      const { Package } = await import("../service/package/package");
      const models = await Package.compileErrorsOf(
         environmentName,
         packageName,
         packageDir,
         () => environment.getEnvironmentMalloyConfig(),
         // A reader of an extract compiles against its binding, as the
         // load does, so an unbuilt extract is no compile error here.
         environment.extractEnvironment(),
      );
      const findings = models.flatMap(({ modelPath, problems }) =>
         problems.map((problem) =>
            problemFinding(problem, {
               environment: environmentName,
               package: packageName,
               packageDir,
               modelPath,
               cwd,
            }),
         ),
      );
      return findings.some((f) => f.severity === "error")
         ? findings
         : [fallback, ...findings];
   } catch (error) {
      logger.info(
         `Check: could not compile ${environmentName}/${packageName} model by model; reporting its load error`,
         { error: error instanceof Error ? error.message : String(error) },
      );
      return [fallback];
   }
}

/**
 * The findings of a loaded package's `warnings`, which carry no position. A
 * finding's model is named relative to `cwd` when the package is local, as a
 * compile error's file is, else package-relative.
 */
function warningFindings(
   environmentName: string,
   pkg: components["schemas"]["Package"],
   packageDir: string | undefined,
   cwd: string,
): CheckFinding[] {
   const fileOf = (model: string) =>
      packageDir ? displayPath(cwd, path.join(packageDir, model)) : model;
   return (pkg.warnings ?? []).map((warning) => ({
      severity: warning.severity === "error" ? "error" : "warning",
      environment: environmentName,
      package: pkg.name,
      ...(warning.model !== undefined ? { file: fileOf(warning.model) } : {}),
      message:
         (warning.subject ? `${warning.subject}: ` : "") +
         (warning.message ?? ""),
      ...(warning.code !== undefined ? { code: warning.code } : {}),
   }));
}

/** How a note says whether an item's queries are answered from its table. */
const SERVES_TEXT: Record<
   MaterializationSummary["items"][number]["serves"],
   string
> = {
   serves: "served from its table",
   after_build: "served from its table once built",
   live: "answered live",
   extract: "answered from the extract it reads",
   not_judged: "serving not judged",
};

/**
 * How many notes get their own `::notice` annotation; past it, one notice
 * says how many more are in the log. GitHub shows at most ten notices per
 * step, so the overflow notice is the tenth.
 */
export const MAX_NOTE_ANNOTATIONS = 9;

/**
 * One `note` per materialized item of a loaded package: what it is, where its
 * table lives, its state and whether queries are answered from it, as
 * `<model>: note: <kind> <name> (<tier> on <connection>): <state>;
 * <serves>[, reason <code>] (materialization-summary) [<env>/<package>]`.
 */
export function materializationNotes(
   environmentName: string,
   packageName: string,
   summary: MaterializationSummary,
   packageDir: string | undefined,
   cwd: string,
): CheckFinding[] {
   return summary.items.map((item) => {
      // A summary item's `destination` is the connection its table is on.
      const connection = item.destination;
      const where = connection ? `${item.tier} on ${connection}` : item.tier;
      const named =
         item.kind === "view" && item.source
            ? `${item.source} -> ${item.name}`
            : item.name;
      const serves = SERVES_TEXT[item.serves];
      return {
         severity: "note",
         environment: environmentName,
         package: packageName,
         ...(item.modelPath !== undefined && {
            file: packageDir
               ? displayPath(cwd, path.join(packageDir, item.modelPath))
               : item.modelPath,
         }),
         message:
            `${item.kind} ${named} (${where}): ${item.state.replace(/_/g, " ")}; ${serves}` +
            (item.reason !== undefined ? `, reason ${item.reason}` : ""),
         code: "materialization-summary",
      };
   });
}

/** Read the store, once initialization has settled, into a report. */
export async function collectCheckReport(
   store: EnvironmentStore,
   cwd: string,
   /** The config read, to name in a message. */
   configName?: string,
   options: {
      /**
       * Parse each local package's test files' `#(test)` notes too, which
       * the load skips: plain check mode, where no test run reads them.
       */
      testFileNotes?: boolean;
   } = {},
): Promise<CheckReport> {
   await store.finishedInitialization;
   const findings: CheckFinding[] = [];
   const initError = store.getInitError();
   if (initError) {
      return couldNotCheck(initError);
   }
   const status = await store.getStatus();
   const loadErrors = store.getLoadProblems();
   for (const loadError of loadErrors) {
      findings.push(...(await failedPackageFindings(store, loadError, cwd)));
   }
   // Each configured local package's test files, read once, loaded or not.
   const testFilesRead = new Set<string>();
   const testFileNotes = async (
      environmentName: string,
      packageName: string | undefined,
   ) => {
      if (!options.testFileNotes || packageName === undefined) return;
      const packageDir = await store.configuredLocalSource(
         environmentName,
         packageName,
      );
      if (!packageDir || testFilesRead.has(packageDir)) return;
      testFilesRead.add(packageDir);
      findings.push(
         ...testFileParseFindings(packageDir).map(
            (f): CheckFinding => ({
               severity: "error",
               environment: environmentName,
               package: packageName,
               file: displayPath(cwd, path.join(packageDir, f.file)),
               line: f.line,
               column: f.column,
               message: f.message,
               code: f.code,
            }),
         ),
      );
   };
   for (const loadError of loadErrors) {
      if (loadError.environment !== undefined && !loadError.stale) {
         await testFileNotes(loadError.environment, loadError.package);
      }
   }
   let packages = 0;
   for (const { name } of status.environments) {
      if (name === undefined) continue;
      const environment = store.peekEnvironment(name);
      if (!environment) continue;
      packages += environment.getServingPackageCount();
      for (const pkg of await environment.listPackages()) {
         await testFileNotes(name, pkg.name);
         if ((pkg.warnings ?? []).length === 0) continue;
         const packageDir =
            pkg.name === undefined
               ? undefined
               : await store.configuredLocalSource(name, pkg.name);
         findings.push(...warningFindings(name, pkg, packageDir, cwd));
      }
      for (const copy of environment.materializationSummaries()) {
         const packageDir = await store.configuredLocalSource(
            name,
            copy.packageName,
         );
         findings.push(
            ...materializationNotes(
               name,
               copy.packageName,
               copy.summary,
               packageDir,
               cwd,
            ),
         );
      }
   }
   // Nothing was checked: a config with no environments must not read as a pass.
   if (status.environments.length === 0 && loadErrors.length === 0) {
      return couldNotCheck(
         `Nothing to check: ${configName ?? "the config"} declares no environments.`,
      );
   }
   return {
      findings: dedupe(findings),
      environments: status.environments.length,
      packages,
      loadErrors: loadErrors.length,
   };
}

/** The report of a check that could not look at the packages. */
export function couldNotCheck(message: string): CheckReport {
   return {
      findings: [],
      environments: 0,
      packages: 0,
      loadErrors: 0,
      couldNotCheck: message,
   };
}

function write(stream: NodeJS.WriteStream, text: string): Promise<void> {
   return new Promise((resolve) => {
      if (text.length === 0) return resolve();
      stream.write(text, () => resolve());
   });
}

/**
 * Print the report, findings to stdout then the summary to stderr, and
 * return the exit code. Waits for both streams to drain, since the caller
 * exits straight after and a pipe on macOS is written asynchronously.
 * `github`: follow each finding with its workflow command.
 */
export async function printCheckReport(
   report: CheckReport,
   options: CheckOptions,
   github: boolean = externalEnv("GITHUB_ACTIONS") === "true",
): Promise<CheckExitCode> {
   let notes = 0;
   const lines = report.findings.flatMap((f) => {
      if (!github) return [formatFinding(f)];
      if (f.severity === "note" && ++notes > MAX_NOTE_ANNOTATIONS) {
         return [formatFinding(f)];
      }
      return [formatFinding(f), githubAnnotation(f)];
   });
   if (github && notes > MAX_NOTE_ANNOTATIONS) {
      lines.push(
         `::notice title=Malloy check::${notes - MAX_NOTE_ANNOTATIONS} more materialization notes are in the log.`,
      );
   }
   if (report.couldNotCheck !== undefined) {
      lines.push(`publisher: error: ${oneLine(report.couldNotCheck)}`);
      if (github) {
         lines.push(
            githubAnnotation({
               severity: "error",
               message: report.couldNotCheck,
            }),
         );
      }
   }
   await write(process.stdout, lines.map((line) => `${line}\n`).join(""));
   await write(process.stderr, `${checkSummaryLine(report, options)}\n`);
   return checkExitCode(report, options);
}

/**
 * The config check mode reads, or why there is none: the `--config` file,
 * else the server root's `publisher.config.json`. Never the bundled samples.
 */
export function checkConfigPath(
   loaded: Settings,
   cwd: string,
): { path: string } | { missing: string } {
   if (loaded.configPath !== undefined) return { path: loaded.configPath };
   const explicit = loaded.get("config");
   if (explicit) {
      return {
         missing: `The --config path ${path.resolve(cwd, explicit)} was not found, so there is nothing to check.`,
      };
   }
   const expected = path.join(
      path.resolve(cwd, loaded.get("root")),
      "publisher.config.json",
   );
   return {
      missing: `No publisher.config.json at ${expected}, so there is nothing to check. Pass --config <path>, or --root the directory that holds it.`,
   };
}

/** Check mode, as the load-report-exit seam runs it. */
export const CHECK_MODE: TemporaryLoadMode = {
   name: "Check mode",
   prefix: "publisher-check-",
   errorLine: checkErrorLine,
   crashCode: CHECK_COULD_NOT_RUN,
};

/**
 * What server.ts runs when `check` is on: find the config, load it into a
 * fresh temporary server root with no listener, report, delete the root, and
 * return the exit code.
 */
export async function runCheck(loaded: Settings): Promise<CheckExitCode> {
   const options: CheckOptions = {
      failOnWarnings: loaded.get("checkFailOnWarnings"),
   };
   const config = checkConfigPath(loaded, process.cwd());
   if ("missing" in config) {
      return printCheckReport(couldNotCheck(config.missing), options);
   }
   try {
      return await withTemporaryLoad(
         loaded,
         config.path,
         CHECK_MODE,
         async (store) =>
            printCheckReport(
               await collectCheckReport(store, process.cwd(), config.path, {
                  testFileNotes: true,
               }),
               options,
            ),
      );
   } catch (error) {
      return printCheckReport(
         couldNotCheck(error instanceof Error ? error.message : String(error)),
         options,
      );
   }
}
