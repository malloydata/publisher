// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `publisher --check --check-tests`: check mode, with the packages' tests run
 * on the same load. What check mode prints, then each test that did not pass,
 * then a summary. Exits 0 when the check and every error-severity test pass,
 * 1 when either does not, and 2 when it could not run.
 */

import { coverageLines, coverageOf } from "../service/testing/coverage";
import {
   mutationLines,
   mutationSummaryLine,
   runMutation,
   type ChildResult,
   type MutationReport,
} from "../service/testing/run/mutation";
import { loadErrorKey } from "../service/testing/run/runner";
import {
   CHANGED,
   defaultStatePath,
   LAST_FAILED,
   parseShard,
   readState,
   stateKey,
   writeState,
   type StateEntry,
} from "../service/testing/selection";
import { spawn } from "child_process";
import fs from "fs";
import path from "path";
import {
   type CheckExitCode,
   type CheckFinding,
   type CheckOptions,
   type CheckReport,
   CHECK_MODE,
   checkConfigPath,
   checkPassed,
   checkSummaryLine,
   collectCheckReport,
   couldNotCheck,
   formatFinding,
   githubAnnotation,
   printCheckReport,
} from "./check";
import { CHECK_COULD_NOT_RUN } from "./check_signals";
import { withTemporaryLoad } from "./load_and_exit";
import {
   childEnvironmentWithout,
   externalEnv,
   type Settings,
} from "../settings";
import {
   junitXml,
   resultLines,
   resultsDocument,
   runPassed,
   summaryBlock,
   testsSummaryLine,
   type RunProblem,
   type RunSummary,
} from "../service/testing/results";
import {
   freshSeed,
   planRun,
   prepareFixtureLoad,
   runId,
   runPlanned,
   scratchDirectory,
   type TestRunOptions,
} from "../service/testing/run/runner";

function write(stream: NodeJS.WriteStream, text: string): Promise<void> {
   return new Promise((resolve) => {
      if (text.length === 0) return resolve();
      stream.write(text, () => resolve());
   });
}

export async function runCheckWithTests(
   loaded: Settings,
): Promise<CheckExitCode> {
   const checkOptions: CheckOptions = {
      failOnWarnings: loaded.get("checkFailOnWarnings"),
   };
   const mode = CHECK_MODE;
   const config = checkConfigPath(loaded, process.cwd());
   if ("missing" in config) {
      return printCheckReport(couldNotCheck(config.missing), checkOptions);
   }
   const configPath = config.path;
   const cwd = process.cwd();
   const github = externalEnv("GITHUB_ACTIONS") === "true";
   const ci = (externalEnv("CI") ?? "") !== "" && externalEnv("CI") !== "false";
   // One id for the run: on its JSON records and each query's access record.
   const id = runId();
   const options: TestRunOptions = {
      on: loaded.get("checkTestsOn") as "fixtures" | "data",
      select: loaded.get("checkTestsSelect"),
      seed: loaded.get("checkTestsSeed") ?? freshSeed(),
      update: loaded.get("checkTestsUpdate"),
      ci,
      cwd,
      identity: { testRunId: id },
   };
   // T6: the last run's state, for `changed` and `last-failed`, and a shard.
   const statePath =
      loaded.get("checkTestsState") ?? defaultStatePath(configPath);
   options.state = readState(statePath);
   const shardText = loaded.get("checkTestsShard");
   if (shardText !== undefined) {
      try {
         options.shard = parseShard(shardText);
      } catch (error) {
         return printCheckReport(
            couldNotCheck(
               error instanceof Error ? error.message : String(error),
            ),
            checkOptions,
         );
      }
   }
   if (options.update && ci) {
      return printCheckReport(
         couldNotCheck(
            "--check-tests-update is refused under CI: an expectation is never accepted by the run that checks it. Run it locally and commit the reviewed file.",
         ),
         checkOptions,
      );
   }
   const scratch = scratchDirectory();
   let planned: Awaited<ReturnType<typeof planRun>>;
   try {
      planned = await planRun(configPath, options, scratch);
   } catch (error) {
      fs.rmSync(scratch, { recursive: true, force: true });
      return printCheckReport(
         couldNotCheck(
            `The test run could not read its packages: ${error instanceof Error ? error.message : String(error)}`,
         ),
         checkOptions,
      );
   }
   fs.rmSync(scratch, { recursive: true, force: true });
   const { plans, groups, problems } = planned;
   const groupProblems = new Map<string, string[]>();
   // A group's environment name, back to the config's.
   const original = new Map<string, string>(
      groups.map((g) => [g.name, g.plan.environment]),
   );
   const baseNames = new Set(groups.filter((g) => g.base).map((g) => g.name));

   let report: CheckReport;
   let summary: RunSummary;
   try {
      [report, summary] = await withTemporaryLoad(
         loaded,
         configPath,
         mode,
         async (store) => {
            const collected = await collectCheckReport(store, cwd, configPath);
            const loadErrors = new Map<string, string>();
            for (const e of store.getLoadProblems()) {
               if (e.environment === undefined) continue;
               // A package's failure is its own; one with no package is the
               // whole environment's.
               loadErrors.set(
                  loadErrorKey(e.environment, e.package),
                  (e.message ?? "it failed to load").split("\n")[0],
               );
            }
            const run = await runPlanned(
               store,
               plans,
               groups,
               options,
               groupProblems,
               loadErrors,
               problems,
            );
            return [collected, run] as const;
         },
         options.on === "fixtures"
            ? {
                 prepare: (root) =>
                    prepareFixtureLoad(root, groups, problems, groupProblems),
                 pins: { "allow.duckdbSetupSql": true },
                 // Fixtures stand in for the warehouse: a contract read
                 // from them would describe the fixtures.
                 captureContracts: false,
              }
            : {},
      );
   } catch (error) {
      return printCheckReport(
         couldNotCheck(error instanceof Error ? error.message : String(error)),
         checkOptions,
      );
   }

   // Check findings come from each package's base environment only, named as
   // the config names it: a test group's copy repeats them.
   if (options.on === "fixtures") {
      const keep = (f: CheckFinding) =>
         f.environment === undefined || baseNames.has(f.environment);
      report = {
         ...report,
         findings: report.findings.filter(keep).map((f) => ({
            ...f,
            ...(f.environment
               ? { environment: original.get(f.environment) ?? f.environment }
               : {}),
         })),
         environments: new Set(plans.map((p) => p.environment)).size,
         packages: plans.length,
         loadErrors: report.findings.filter(
            (f) => keep(f) && f.severity === "error" && f.file === undefined,
         ).length,
      };
   }

   const lines = [
      ...report.findings.flatMap((f) =>
         github ? [formatFinding(f), githubAnnotation(f)] : [formatFinding(f)],
      ),
      ...resultLines(summary, github),
   ];
   if (report.couldNotCheck !== undefined) {
      lines.push(`publisher: error: ${report.couldNotCheck}`);
   }
   await write(process.stdout, lines.map((l) => `${l}\n`).join(""));

   // What this run learned, kept beside what it did not run.
   const now = new Date().toISOString();
   const learned: Record<string, StateEntry> = {};
   for (const r of summary.results) {
      if (r.address === undefined) continue;
      learned[stateKey(options.on, r.environment, r.package, r.name)] = {
         address: r.address,
         status: r.status,
         ranAt: now,
      };
   }
   try {
      writeState(statePath, learned);
   } catch (error) {
      await write(
         process.stderr,
         `publisher: warning: the test state did not write to ${statePath}: ${error instanceof Error ? error.message : String(error)}\n`,
      );
   }

   // Which sources and named queries no test is written on (T4).
   const coverage = planned.plans.map((p) =>
      coverageOf(p.environment, p.name, p.models),
   );

   const writeReport = async (
      setting: string | undefined,
      text: () => string,
   ) => {
      if (!setting) return;
      const file = path.resolve(cwd, setting);
      fs.mkdirSync(path.dirname(file), { recursive: true });
      fs.writeFileSync(file, text());
   };
   const reportProblems: RunProblem[] = [];
   try {
      await writeReport(loaded.get("checkTestsJunit"), () => junitXml(summary));
      await writeReport(
         loaded.get("checkTestsJson"),
         () =>
            `${JSON.stringify({ ...resultsDocument(summary, id), coverage }, null, 2)}\n`,
      );
   } catch (error) {
      reportProblems.push({
         severity: "error",
         code: "test-report-unwritable",
         message: `a report could not be written: ${error instanceof Error ? error.message : String(error)}`,
      });
      await write(
         process.stdout,
         `publisher: error: ${reportProblems[0].message}\n`,
      );
   }

   const color =
      process.stderr.isTTY === true && externalEnv("NO_COLOR") === undefined;
   await write(
      process.stderr,
      [
         ...summaryBlock(summary, color),
         ...coverageLines(coverage),
         testsSummaryLine(summary),
         checkSummaryLine(report, checkOptions),
      ]
         .map((l) => `${l}\n`)
         .join(""),
   );
   await mutate(loaded, options, summary, planned.plans, configPath, color);
   if (report.couldNotCheck !== undefined) return CHECK_COULD_NOT_RUN;
   const ok =
      checkPassed(report, checkOptions) &&
      runPassed(summary) &&
      reportProblems.length === 0;
   return ok ? 0 : 1;
}

/**
 * `--check-tests-mutate N` (T4): after a passing fixture run, plant up to N
 * small bugs in each package's models, one per check, and report the ones
 * no test caught. Informational: the exit code stays the tests' own.
 */
async function mutate(
   loaded: Settings,
   options: TestRunOptions,
   summary: RunSummary,
   plans: { environment: string; name: string; dir: string }[],
   configPath: string,
   color: boolean,
): Promise<void> {
   const count = loaded.get("checkTestsMutate");
   if (!count) return;
   if (options.on !== "fixtures" || !runPassed(summary)) {
      await write(
         process.stderr,
         `publisher: note: mutation testing runs after a passing fixture run, so it did not run\n`,
      );
      return;
   }
   let raw: { environments?: { name: string }[] };
   try {
      raw = JSON.parse(fs.readFileSync(configPath, "utf8")) as typeof raw;
   } catch (error) {
      // Informational: a config that no longer reads leaves the tests'
      // verdict as it is.
      await write(
         process.stderr,
         `publisher: note: mutation testing did not run: ${configPath} did not read again (${error instanceof Error ? error.message : String(error)})\n`,
      );
      return;
   }
   const reports: MutationReport[] = [];
   for (const plan of plans) {
      const environmentConfig = (raw.environments ?? []).find(
         (e) => e.name === plan.environment,
      );
      if (!environmentConfig) continue;
      const own = summary.results.filter(
         (r) => r.environment === plan.environment && r.package === plan.name,
      );
      // A mutant runs the suite the baseline ran: a selected or sharded
      // baseline is replayed by its tests' names, so a test the baseline
      // never ran cannot be credited with a catch.
      const narrowed = options.select.length > 0 || options.shard !== undefined;
      const names = [...new Set(own.map((r) => r.name))];
      // The baseline ran none of this package's tests: nothing to replay.
      if (narrowed && names.length === 0) continue;
      if (narrowed && names.some((n) => !replayable(n))) {
         await write(
            process.stderr,
            `publisher: note: mutation testing of ${plan.environment}/${plan.name} did not run: a selected test's name reads as a selector (it holds * ? or , or is changed, last-failed, tag:, path: or source:), so its selection cannot be replayed\n`,
         );
         continue;
      }
      let report: MutationReport;
      try {
         report = await runMutation(
            {
               environment: plan.environment,
               packageName: plan.name,
               packageDir: plan.dir,
               environmentConfig: {
                  ...environmentConfig,
                  connections: (
                     environmentConfig as { connections?: unknown[] }
                  ).connections?.map((c) => resolveRelative(c, configPath)),
               },
               baselineFailed: new Set(
                  own.filter((r) => r.status === "failed").map((r) => r.name),
               ),
            },
            count,
            options.seed,
            (mutantConfig) =>
               checkOnce(mutantConfig, options.seed, narrowed ? names : []),
         );
      } catch (error) {
         // Informational: a failure here never changes the tests' verdict.
         report = {
            seed: options.seed,
            possible: 0,
            results: [],
            problem: error instanceof Error ? error.message : String(error),
         };
      }
      reports.push(report);
      await write(
         process.stderr,
         mutationLines(`${plan.environment}/${plan.name}`, report, color)
            .map((l) => `${l}\n`)
            .join(""),
      );
   }
   await write(process.stderr, `${mutationSummaryLine(reports)}\n`);
}

/**
 * Whether `--check-tests-select <name>` selects exactly the test `name`:
 * not a glob, a list, a state selector or a prefixed selector.
 */
function replayable(name: string): boolean {
   return (
      !/[*?,]/.test(name) &&
      name !== CHANGED &&
      name !== LAST_FAILED &&
      !/^(tag|path|source):/.test(name)
   );
}

/** A connection whose config names a relative file path keeps reading it. */
function resolveRelative(connection: unknown, configPath: string): unknown {
   const base = path.dirname(path.resolve(configPath));
   const walk = (v: unknown, key?: string): unknown => {
      if (typeof v === "string") {
         return key &&
            /path$/i.test(key) &&
            !path.isAbsolute(v) &&
            !v.includes("://")
            ? path.resolve(base, v)
            : v;
      }
      if (Array.isArray(v)) return v.map((x) => walk(x));
      if (v && typeof v === "object") {
         return Object.fromEntries(
            Object.entries(v).map(([k, x]) => [k, walk(x, k)]),
         );
      }
      return v;
   };
   return walk(connection);
}

/**
 * One mutant's check: this same server, as a child process. Through
 * `node:child_process` and the running entry point, so it works under the
 * published Node build as under Bun.
 */
function checkOnce(
   configPath: string,
   seed: number,
   select: readonly string[],
): Promise<{
   exitCode: number;
   stdout: string;
   stderr: string;
   results?: ChildResult[];
}> {
   const dir = path.dirname(configPath);
   const state = path.join(dir, "state.json");
   const json = path.join(dir, "results.json");
   return new Promise((resolve, reject) => {
      const child = spawn(
         process.execPath,
         [
            process.argv[1],
            "--check",
            "--check-tests",
            "--config",
            configPath,
            "--check-tests-seed",
            String(seed),
            "--check-tests-state",
            state,
            "--check-tests-json",
            json,
            "--check-tests-mutate",
            "0",
            ...select.flatMap((name) => ["--check-tests-select", name]),
         ],
         {
            stdio: ["ignore", "pipe", "pipe"],
            // The child is told what to run by its arguments: a selection,
            // shard or report path the parent was launched with stays the
            // parent's, so no mutant overwrites the parent's reports.
            env: childEnvironmentWithout("PUBLISHER_CHECK_TESTS_"),
         },
      );
      let stdout = "";
      let stderr = "";
      child.stdout.setEncoding("utf8").on("data", (d: string) => (stdout += d));
      child.stderr.setEncoding("utf8").on("data", (d: string) => (stderr += d));
      child.on("error", reject);
      child.on("close", (code) => {
         let results: ChildResult[] | undefined;
         try {
            results = (
               JSON.parse(fs.readFileSync(json, "utf8")) as {
                  results: ChildResult[];
               }
            ).results;
         } catch {
            // No report (the check stopped before writing one): the output decides.
         }
         resolve({
            exitCode: code ?? 2,
            stdout,
            stderr,
            ...(results ? { results } : {}),
         });
      });
   });
}
