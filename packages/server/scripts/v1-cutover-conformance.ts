// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The v1 cutover's conformance runner, from the command line. Three modes:
 *
 *   bun scripts/v1-cutover-conformance.ts --package <dir> --queries <file.json> [--json]
 *
 * answers each query of a package snapshot live and served, and prints one
 * row per query. `<dir>` is a package whose connections are DuckDB (a data
 * snapshot); `<file.json>` is an array of `{ "name", "model", "malloy",
 * "givens"? }`. Exits 0 when no row's verdict is `bug`, 1 when one is (the
 * cutover's answer differs from live), 2 on a usage error or unreadable
 * input, and 3 when the run itself fails; a `live` row is printed for review,
 * not failed.
 *
 *   bun scripts/v1-cutover-conformance.ts --plan-diff --base-publisher <root> --package <dir> [--profile <p>] [--allow <file.json>] [--flip] [--json]
 *
 * plans the package with the base checkout at `<root>` and with this one, and
 * classes each difference in the build plans (see scripts/README.md).
 * Exits 0 when every difference is an expected class, 1 when one is
 * `unexpected`, and 2 when the diff could not run.
 *
 *   bun scripts/v1-cutover-conformance.ts --plan-snapshot --package <dir> --stage <dir> [--profile <p>]
 *
 * prints this checkout's plan of the package as JSON, staged under
 * `<stage>`: the side of a plan-diff each checkout runs.
 *
 * The server's log lines go to stderr, so stdout holds only the output
 * (`--json` parses as is).
 */

// An environment has the holder that a spec's has.
import "../src/test_helpers/held_by_default";
import * as fs from "fs";
import * as path from "path";
import winston from "winston";
import { logger } from "../src/logger";
import {
   type CutoverQuery,
   runV1CutoverConformance,
} from "../src/test_helpers/conformance/v1_cutover_runner";
import {
   PlanDiffCannotRun,
   runPlanDiff,
} from "../src/test_helpers/conformance/plan_diff_runner";
import {
   parseProfile,
   planSnapshot,
} from "../src/test_helpers/conformance/plan_snapshot";
import type { AcceptedRow } from "../src/test_helpers/conformance/plan_diff";

const USAGE = `usage:
  bun scripts/v1-cutover-conformance.ts --package <dir> --queries <file.json> [--json]
      Answer each query live and served; one row per query.
  bun scripts/v1-cutover-conformance.ts --plan-diff --base-publisher <root> --package <dir>
      [--profile address-dest=<true|false>]
      [--allow <file.json>] [--flip] [--json]
      Plan the package with the base Publisher checkout at <root> and with this
      one, and class each difference (E1..E10 expected from a v1 to a v2 planner, or unexpected). Exits 0
      when only expected classes differ, 1 on an unexpected difference, 2 when
      the diff could not run. --json prints a list of {sourceID, class, detail, digest}.
      --profile is the settings profile passed to both sides; only a base
      release reads it (address-dest= is retired here). --allow names a JSON list of {package, sourceID, class,
      digest} rows accepted by hand (digest as a row prints it): an exactly
      matching row is marked accepted and does not fail the diff. --flip
      compares across the address flip: the candidate's address is its text
      address, its move is F1, F2 to F4 are the other changes of that release
      (scripts/README.md), and every other fact must be byte-identical.
  bun scripts/v1-cutover-conformance.ts --plan-snapshot --package <dir> --stage <dir> [--profile <p>]
      Print this checkout's build plan of the package as JSON (one side of a
      plan-diff).
  bun scripts/v1-cutover-conformance.ts --help`;

// Every log line to stderr: stdout is the output.
for (const transport of logger.transports) {
   if (transport instanceof winston.transports.Console) {
      logger.remove(transport);
      logger.add(
         new winston.transports.Console({
            format: transport.format,
            stderrLevels: Object.keys(logger.levels),
         }),
      );
   }
}

function arg(name: string): string | undefined {
   const at = process.argv.indexOf(`--${name}`);
   return at >= 0 ? process.argv[at + 1] : undefined;
}

function flag(name: string): boolean {
   return process.argv.includes(`--${name}`);
}

function usage(message: string): never {
   console.error(`v1-cutover-conformance: ${message}`);
   console.error(USAGE);
   process.exit(2);
}

function errorText(error: unknown): string {
   return error instanceof Error ? error.message : String(error);
}

async function planDiffMode(): Promise<never> {
   const baseRoot = arg("base-publisher");
   const packageDir = arg("package");
   if (!baseRoot || !packageDir) {
      usage("--plan-diff needs --base-publisher <root> and --package <dir>");
   }
   let result: Awaited<ReturnType<typeof runPlanDiff>>;
   try {
      const profile = arg("profile");
      if (profile !== undefined) parseProfile(profile);
      const allow = arg("allow");
      const accepted: AcceptedRow[] =
         allow !== undefined ? JSON.parse(fs.readFileSync(allow, "utf8")) : [];
      if (
         !Array.isArray(accepted) ||
         !accepted.every(
            (a) =>
               a &&
               typeof a.package === "string" &&
               typeof a.sourceID === "string" &&
               typeof a.class === "string" &&
               typeof a.digest === "string",
         )
      ) {
         throw new Error(
            'the --allow file must be a JSON list of { "package", "sourceID", "class", "digest" }',
         );
      }
      result = await runPlanDiff({
         ...(profile !== undefined ? { profile } : {}),
         accepted,
         baseRoot,
         candidateRoot: path.resolve(import.meta.dir, "../../.."),
         packageDir,
         flip: flag("flip"),
      });
   } catch (error) {
      console.error(
         `v1-cutover-conformance: the plan-diff could not run: ${errorText(error)}`,
      );
      if (!(error instanceof PlanDiffCannotRun) && error instanceof Error) {
         console.error(error.stack);
      }
      process.exit(2);
   }
   if (flag("json")) {
      console.log(JSON.stringify(result.rows, null, 2));
   } else {
      console.log(
         `plan-diff: base ${result.base.version}, candidate ${result.candidate.version}`,
      );
      console.log("| sourceID | class | detail |");
      console.log("| --- | --- | --- |");
      for (const r of result.rows) {
         console.log(
            `| ${r.sourceID} | ${r.class}${r.accepted ? " (accepted)" : ""} | ${r.detail} |`,
         );
      }
   }
   process.exit(result.exitCode);
}

async function planSnapshotMode(): Promise<never> {
   const packageDir = arg("package");
   const stage = arg("stage");
   if (!packageDir || !stage) {
      usage("--plan-snapshot needs --package <dir> and --stage <dir>");
   }
   try {
      // A plan-diff passes its profile to both sides; only a base release
      // reads it (see SnapshotProfile). Checked, so a misspelling still fails.
      if (arg("profile") !== undefined) parseProfile(arg("profile")!);
      const snapshot = await planSnapshot({
         packageDir: path.resolve(packageDir),
         stage: path.resolve(stage),
      });
      console.log(JSON.stringify(snapshot, null, 2));
   } catch (error) {
      console.error(
         `v1-cutover-conformance: the plan snapshot failed: ${errorText(error)}`,
      );
      process.exit(3);
   }
   process.exit(0);
}

async function queriesMode(): Promise<never> {
   const packageDir = arg("package");
   const queriesFile = arg("queries");
   if (!packageDir || !queriesFile) {
      usage("--package and --queries are required");
   }
   let queries: CutoverQuery[];
   try {
      queries = JSON.parse(fs.readFileSync(queriesFile, "utf8"));
   } catch (error) {
      usage(`cannot read the queries file: ${errorText(error)}`);
   }
   if (
      !Array.isArray(queries) ||
      !queries.every(
         (q) =>
            q &&
            typeof q.name === "string" &&
            typeof q.model === "string" &&
            typeof q.malloy === "string",
      )
   ) {
      usage(
         'the queries file must be an array of { "name", "model", "malloy" }',
      );
   }
   if (
      !fs
         .statSync(path.resolve(packageDir), { throwIfNoEntry: false })
         ?.isDirectory()
   ) {
      usage(`no package directory at ${packageDir}`);
   }
   let rows: Awaited<ReturnType<typeof runV1CutoverConformance>>;
   try {
      rows = await runV1CutoverConformance({
         package: { packageDir: path.resolve(packageDir) },
         queries,
      });
   } catch (error) {
      console.error(
         `v1-cutover-conformance: the run failed: ${errorText(error)}`,
      );
      process.exit(3);
   }
   if (flag("json")) {
      console.log(JSON.stringify(rows, null, 2));
   } else {
      console.log("| query | cutover | path | verdict | detail |");
      console.log("| --- | --- | --- | --- | --- |");
      for (const r of rows) {
         console.log(
            `| ${r.query} | ${r.cutover} | ${r.cutoverPath} | ${r.verdict} | ${r.detail ?? ""} |`,
         );
      }
   }
   process.exit(rows.some((r) => r.verdict === "bug") ? 1 : 0);
}

if (flag("help")) {
   console.log(USAGE);
   process.exit(0);
}
if (flag("plan-diff")) await planDiffMode();
if (flag("plan-snapshot")) await planSnapshotMode();
await queriesMode();
