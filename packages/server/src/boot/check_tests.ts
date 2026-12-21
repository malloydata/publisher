// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `publisher --check --check-tests`: check mode, with the packages' tests run
 * on the same load. What check mode prints, then each test that did not pass,
 * then a summary. Exits 0 when the check and every error-severity test pass,
 * 1 when either does not, and 2 when it could not run.
 */

import { loadErrorKey } from "../service/testing/run/runner";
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
import { externalEnv, type Settings } from "../settings";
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
         () => `${JSON.stringify(resultsDocument(summary, id), null, 2)}\n`,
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
         testsSummaryLine(summary),
         checkSummaryLine(report, checkOptions),
      ]
         .map((l) => `${l}\n`)
         .join(""),
   );
   if (report.couldNotCheck !== undefined) return CHECK_COULD_NOT_RUN;
   const ok =
      checkPassed(report, checkOptions) &&
      runPassed(summary) &&
      reportProblems.length === 0;
   return ok ? 0 : 1;
}
