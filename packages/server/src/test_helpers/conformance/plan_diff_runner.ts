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
   onlyExpectedOrAccepted,
   withAccepted,
   type DiffRow,
} from "./plan_diff";
import type { PlanSnapshot } from "./plan_snapshot";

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
      return JSON.parse(out) as PlanSnapshot;
   } catch {
      throw new PlanDiffCannotRun(
         `the ${label} Publisher's snapshot is not JSON`,
      );
   }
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
      const rows = withAccepted(
         diffPlans(base, candidate),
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
