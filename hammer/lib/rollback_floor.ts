// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The rollback floor a release plan declares, and whether the upgrade test's
// downgrade step applies (hammer/upgrade/run.ts).
//
// A plan (docs/plans/<x.y.z>-plan.md) declares its floor, the oldest release
// that can still serve what this release wrote, on a line of its own in part 9:
//
//   Rollback floor: v0.29.0
//
// The `v`, bold markup around the version, a trailing `.x` (read as `.0`) and
// prose after the version are all accepted, so `Rollback floor: **0.28.x**
// for Publisher's own files` reads as 0.28.0. The first such line counts. A
// plan without one, or with the template's empty `Rollback floor:`, declares
// none.
//
// The downgrade step starts the release the test upgraded FROM again on the
// data this tree wrote. On a `release/<x.y>` branch, headed for `x.y.0`, it
// is skipped when that release is below the floor of a plan between it and
// `x.y.0`: rolling back there is declared unsupported (`floorFor`). On main
// no floor applies: main ships patches of the line npm's `latest` is on until
// the minor lands, and a patch must stay readable by the release before it,
// so the downgrade always runs there.

import { readdirSync, readFileSync } from "fs";
import path from "path";

/** One plan file and what it declares. */
export interface PlanFloor {
   /** The plan's path, relative to the repository root, for messages. */
   file: string;
   /** The release the plan is for, from its file name. */
   release: string;
   /** The declared floor, or undefined. */
   floor?: string;
}

const FLOOR_LINE =
   /^Rollback floor:[ \t]*(?:\*\*|__)?v?(\d+)\.(\d+)\.(\d+|x)(?![\w.-])/im;
const PLAN_FILE = /^(\d+\.\d+\.\d+)-plan\.md$/;

/** The floor a plan's text declares, as `x.y.z`, or undefined. */
export function parseRollbackFloor(text: string): string | undefined {
   const m = FLOOR_LINE.exec(text);
   if (!m) return undefined;
   return `${Number(m[1])}.${Number(m[2])}.${m[3] === "x" ? 0 : Number(m[3])}`;
}

/** Each `<x.y.z>-plan.md` under `dir`, with its declared floor. */
export function readPlanFloors(
   repoRoot: string,
   dir = "docs/plans",
): PlanFloor[] {
   let names: string[];
   try {
      names = readdirSync(path.join(repoRoot, dir));
   } catch {
      return [];
   }
   return names.flatMap((name) => {
      const m = PLAN_FILE.exec(name);
      if (!m) return [];
      const file = `${dir}/${name}`;
      const floor = parseRollbackFloor(
         readFileSync(path.join(repoRoot, file), "utf8"),
      );
      return [{ file, release: m[1], ...(floor ? { floor } : {}) }];
   });
}

/** -1, 0 or 1 as release `a` is below, equal to or above `b` (major, minor, patch; a prerelease is below its release). */
export function compareRelease(a: string, b: string): number {
   const parts = (v: string) => v.split(/[-+]/)[0].split(".").map(Number);
   const [x, y] = [parts(a), parts(b)];
   for (let i = 0; i < 3; i++) if (x[i] !== y[i]) return x[i] < y[i] ? -1 : 1;
   const [pa, pb] = [a.includes("-"), b.includes("-")];
   return pa === pb ? 0 : pa ? -1 : 1;
}

/** The release a `release/<x.y>` branch is headed for (`x.y.0`), or undefined. */
export function targetOfRef(ref: string | undefined): string | undefined {
   const m = /^(?:refs\/heads\/)?release\/(\d+)\.(\d+)$/.exec(ref ?? "");
   return m ? `${Number(m[1])}.${Number(m[2])}.0` : undefined;
}

export type FloorVerdict =
   | { skip: false; floor?: PlanFloor }
   | { skip: true; floor: PlanFloor; reason: string };

/**
 * Whether the downgrade back to `from` applies to this tree.
 *
 * With no target (main), no floor applies and the step always runs. On a
 * release branch, the plans between are those for a release above `from` and
 * at or below the target (`targetOfRef`); the highest floor among them
 * decides: the step is skipped when `from` is below it.
 */
export function floorFor(
   from: string,
   plans: PlanFloor[],
   target?: string,
): FloorVerdict {
   if (!target) return { skip: false };
   const between = plans.filter(
      (p) =>
         compareRelease(p.release, from) > 0 &&
         compareRelease(p.release, target) <= 0,
   );
   let strictest: PlanFloor | undefined;
   for (const p of between)
      if (
         p.floor &&
         (!strictest || compareRelease(p.floor, strictest.floor!) > 0)
      )
         strictest = p;
   if (strictest && compareRelease(from, strictest.floor!) < 0)
      return {
         skip: true,
         floor: strictest,
         reason: `rollback floor v${strictest.floor} declared in ${strictest.file}`,
      };
   return { skip: false, ...(strictest ? { floor: strictest } : {}) };
}
