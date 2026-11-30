// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The plan-diff runner: plans one package with two Publisher checkouts (a
 * base and this candidate) and classes every difference
 * (`plan_diff.ts`). Each side runs its own conformance runner with
 * `--plan-snapshot`, in its own process and checkout, over one staged copy of
 * the package, one side after the other, so both read the package at the
 * same path.
 *
 * Exit codes, as the conformance job reads them: 0 when every difference is
 * an expected class (or there is none), 1 when one is `unexpected`, 2 when
 * the diff could not run (a missing checkout or package, a base that
 * predates `--plan-snapshot`, a side that crashed).
 */

import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   type AcceptedRow,
   diffPlans,
   incrementalRejectionsOf,
   incrementalTwinRows,
   onlyExpectedOrAccepted,
   rollupTwinDifferences,
   strippedBaseRows,
   withAccepted,
   type DiffRow,
} from "./plan_diff";
import {
   incrementalTwinText,
   preaggregateStrippedText,
   rollupTwinText,
   writeTwin,
} from "./plan_diff_twins";
import { normalizer, type PlanSnapshot } from "./plan_snapshot";

/** The conformance runner, relative to a checkout's root. */
const RUNNER = path.join(
   "packages",
   "server",
   "scripts",
   "v1-cutover-conformance.ts",
);

/**
 * The package's identity for hand-accepted rows: its `publisher.json` name,
 * else its directory's name.
 */
export function packageNameOf(packageDir: string): string {
   try {
      const manifest = JSON.parse(
         fs.readFileSync(path.join(packageDir, "publisher.json"), "utf8"),
      ) as { name?: unknown };
      if (typeof manifest.name === "string" && manifest.name !== "") {
         return manifest.name;
      }
   } catch {
      // No readable manifest: the directory names it.
   }
   return path.basename(packageDir);
}

/** Why the diff could not run; the runner exits 2 on it. */
export class PlanDiffCannotRun extends Error {}

/** The outcome of a plan-diff. */
export interface PlanDiffResult {
   rows: (DiffRow & { accepted?: true })[];
   exitCode: 0 | 1;
   /** Each side's release, and how many sources it planned. */
   base: { version: string; sources: number };
   candidate: { version: string; sources: number };
}

/** Run `args` with Bun in `cwd`; the process's stdout, or why it failed. */
async function runSide(
   label: string,
   cwd: string,
   args: string[],
): Promise<string> {
   const child = Bun.spawn([process.execPath, ...args], {
      cwd,
      stdout: "pipe",
      stderr: "inherit",
      stdin: "ignore",
   });
   const [out, code] = await Promise.all([
      new Response(child.stdout).text(),
      child.exited,
   ]);
   if (code !== 0) {
      throw new PlanDiffCannotRun(
         `the ${label} Publisher's run exited ${code} (its log is above)`,
      );
   }
   return out;
}

/** Whether the checkout at `root` has a runner that takes `--plan-snapshot`. */
async function supportsSnapshot(root: string): Promise<boolean> {
   const runner = path.join(root, RUNNER);
   if (!fs.existsSync(runner)) return false;
   const child = Bun.spawn([process.execPath, runner, "--help"], {
      cwd: path.dirname(path.dirname(runner)),
      stdout: "pipe",
      stderr: "pipe",
      stdin: "ignore",
   });
   const [out] = await Promise.all([
      new Response(child.stdout).text(),
      child.exited,
   ]);
   return out.includes("--plan-snapshot");
}

/** Plan the package with `root`'s Publisher over `stage`. */
async function snapshotWith(
   label: string,
   root: string,
   packageDir: string,
   stage: string,
   profile: string | undefined,
): Promise<PlanSnapshot> {
   const out = await runSide(label, path.join(root, "packages", "server"), [
      path.join(root, RUNNER),
      "--plan-snapshot",
      "--package",
      packageDir,
      "--stage",
      stage,
      ...(profile !== undefined ? ["--profile", profile] : []),
   ]);
   try {
      // An older side's snapshot may name the staged package by its path,
      // which differs on every run (a base from before string reads were
      // normalized): read it as `<pkg>`, as this checkout writes it.
      return JSON.parse(
         normalizer(path.join(stage, "env", "pkg"))(out),
      ) as PlanSnapshot;
   } catch {
      throw new PlanDiffCannotRun(
         `the ${label} Publisher's snapshot is not JSON`,
      );
   }
}

/**
 * The rows the twins add, proving E11 and E12 rather than assuming them
 * (plan_diff_twins.ts): for an E11 package, every difference between the
 * candidate's plan and its plan of the `#(rollup)` twin; for an E12 package,
 * every unexpected difference between the base's plan and the candidate's
 * plan of the package with those sources' incremental keys removed. A twin
 * that cannot be written is itself an unexpected row.
 */
async function twinRows(args: {
   rows: readonly DiffRow[];
   base: PlanSnapshot;
   candidate: PlanSnapshot;
   baseRoot: string;
   candidateRoot: string;
   packageDir: string;
   stage: string;
   profile: string | undefined;
}): Promise<DiffRow[]> {
   const out: DiffRow[] = [];
   const twinOf = async (
      label: string,
      rewrite: (text: string) => string | undefined,
   ): Promise<PlanSnapshot | undefined> => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-twin-"));
      try {
         const twin = path.join(dir, path.basename(args.packageDir));
         if (!writeTwin(args.packageDir, twin, rewrite)) return undefined;
         return await snapshotWith(
            label,
            args.candidateRoot,
            twin,
            args.stage,
            args.profile,
         );
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   };
   if (args.rows.some((r) => r.class === "E11_preaggregate_judged_as_rollup")) {
      const twin = await twinOf("candidate (#(rollup) twin)", rollupTwinText);
      out.push(
         ...(twin === undefined
            ? [
                 {
                    sourceID: "",
                    class: "unexpected" as const,
                    detail:
                       "E11 is not proven: a #@ preaggregate line has no #(rollup) twin (a clearing line or the nested form)",
                 },
              ]
            : rollupTwinDifferences(twin, args.candidate)),
      );
   }
   // A base that failed to load only on the dropped rules compared none of
   // the package's other sources: plan it without its #@ preaggregate lines.
   if (
      args.base.loadFailed &&
      !args.candidate.loadFailed &&
      args.rows.some(
         (r) =>
            r.class === "E11_preaggregate_judged_as_rollup" &&
            r.sourceID === "",
      )
   ) {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-twin-"));
      try {
         const twin = path.join(dir, path.basename(args.packageDir));
         writeTwin(args.packageDir, twin, preaggregateStrippedText);
         const baseTwin = await snapshotWith(
            "base (#@ preaggregate lines removed)",
            args.baseRoot,
            twin,
            args.stage,
            args.profile,
         );
         out.push(
            ...(baseTwin.loadFailed
               ? [
                    {
                       sourceID: "",
                       class: "unexpected" as const,
                       detail:
                          "E11 is not proven: the base still fails to load with its #@ preaggregate lines removed",
                    },
                 ]
               : strippedBaseRows(baseTwin, args.candidate)),
         );
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   }
   if (args.rows.some((r) => r.class === "E12_incremental_judged_on_refused")) {
      const names = incrementalRejectionsOf(args.candidate);
      const twin = await twinOf("candidate (incremental keys removed)", (t) =>
         incrementalTwinText(t, names),
      );
      out.push(
         ...(twin === undefined
            ? []
            : twin.loadFailed
              ? [
                   {
                      sourceID: "",
                      class: "unexpected" as const,
                      detail:
                         "E12 is not proven: the package still fails to load with the incremental keys removed",
                   },
                ]
              : incrementalTwinRows(args.base, twin)),
      );
   }
   return out;
}

/**
 * Plan `packageDir` with the base checkout at `baseRoot` and with
 * `candidateRoot` (this checkout), and diff the plans.
 */
export async function runPlanDiff(args: {
   baseRoot: string;
   candidateRoot: string;
   packageDir: string;
   /** The settings profile both sides plan under (`--profile`). */
   profile?: string;
   /** Hand-accepted rows (`--allow`), matched exactly. */
   accepted?: readonly AcceptedRow[];
}): Promise<PlanDiffResult> {
   const baseRoot = path.resolve(args.baseRoot);
   const packageDir = path.resolve(args.packageDir);
   if (!fs.statSync(packageDir, { throwIfNoEntry: false })?.isDirectory()) {
      throw new PlanDiffCannotRun(`no package directory at ${packageDir}`);
   }
   if (!fs.existsSync(path.join(baseRoot, RUNNER))) {
      throw new PlanDiffCannotRun(
         `no Publisher checkout at ${baseRoot} (expected ${RUNNER})`,
      );
   }
   if (!(await supportsSnapshot(baseRoot))) {
      throw new PlanDiffCannotRun(
         `the base Publisher at ${baseRoot} predates --plan-snapshot, so its plan cannot be read; a plan-diff needs a base release that carries it`,
      );
   }
   const stage = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-plan-diff-"));
   try {
      const base = await snapshotWith(
         "base",
         baseRoot,
         packageDir,
         stage,
         args.profile,
      );
      const candidate = await snapshotWith(
         "candidate",
         path.resolve(args.candidateRoot),
         packageDir,
         stage,
         args.profile,
      );
      const diffed: DiffRow[] = diffPlans(base, candidate);
      diffed.push(
         ...(await twinRows({
            rows: diffed,
            base,
            candidate,
            baseRoot,
            candidateRoot: path.resolve(args.candidateRoot),
            packageDir,
            stage,
            profile: args.profile,
         })),
      );
      const rows = withAccepted(
         diffed,
         args.accepted ?? [],
         packageNameOf(packageDir),
      );
      return {
         rows,
         exitCode: onlyExpectedOrAccepted(rows) ? 0 : 1,
         base: {
            version: base.publisherVersion,
            sources: Object.keys(base.sources).length,
         },
         candidate: {
            version: candidate.publisherVersion,
            sources: Object.keys(candidate.sources).length,
         },
      };
   } finally {
      fs.rmSync(stage, { recursive: true, force: true });
   }
}
