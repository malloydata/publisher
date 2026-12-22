// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import path from "path";
import {
   compareRelease,
   floorFor,
   parseRollbackFloor,
   readPlanFloors,
   targetOfRef,
   type PlanFloor,
} from "./rollback_floor";

describe("parseRollbackFloor", () => {
   it("reads the plain form", () => {
      expect(parseRollbackFloor("x\nRollback floor: v0.29.0\ny")).toBe(
         "0.29.0",
      );
      expect(parseRollbackFloor("Rollback floor: 0.29.1")).toBe("0.29.1");
   });

   it("reads the forms the plans already use", () => {
      expect(
         parseRollbackFloor(
            "Rollback floor: **0.28.x** for Publisher's own files; 0.29.0 stays",
         ),
      ).toBe("0.28.0");
      expect(
         parseRollbackFloor("Rollback floor: **0.29.0** (the strictest row)."),
      ).toBe("0.29.0");
   });

   it("declares none for the template's empty line or prose", () => {
      expect(parseRollbackFloor("Rollback floor:\n\nProven by (test):")).toBe(
         undefined,
      );
      expect(
         parseRollbackFloor("this release has one rollback floor, **0.29.0**"),
      ).toBe(undefined);
      expect(parseRollbackFloor("  Rollback floor: v0.29.0")).toBe(undefined);
      expect(parseRollbackFloor("Rollback floor: v0.29")).toBe(undefined);
   });

   it("takes the first line", () => {
      expect(
         parseRollbackFloor("Rollback floor: v0.28.0\nRollback floor: v0.29.0"),
      ).toBe("0.28.0");
   });
});

describe("compareRelease", () => {
   it("orders by major, minor and patch, a prerelease below its release", () => {
      expect(compareRelease("0.28.3", "0.29.0")).toBe(-1);
      expect(compareRelease("0.29.0", "0.28.10")).toBe(1);
      expect(compareRelease("0.29.0", "0.29.0")).toBe(0);
      expect(compareRelease("0.29.0-rc.1", "0.29.0")).toBe(-1);
   });
});

describe("targetOfRef", () => {
   it("reads a release branch", () => {
      expect(targetOfRef("release/0.30")).toBe("0.30.0");
      expect(targetOfRef("refs/heads/release/0.29")).toBe("0.29.0");
   });
   it("has none for main or other branches", () => {
      expect(targetOfRef("main")).toBe(undefined);
      expect(targetOfRef("release/sdk-0.0.191")).toBe(undefined);
      expect(targetOfRef(undefined)).toBe(undefined);
   });
});

describe("floorFor", () => {
   const plans: PlanFloor[] = [
      { file: "docs/plans/0.28.0-plan.md", release: "0.28.0", floor: "0.27.0" },
      { file: "docs/plans/0.29.0-plan.md", release: "0.29.0", floor: "0.28.0" },
      { file: "docs/plans/0.30.0-plan.md", release: "0.30.0", floor: "0.29.0" },
   ];

   it("on main (no target), applies no floor: the downgrade always runs", () => {
      // 0.30.0's floor is above 0.28.3, and 0.29.0's above 0.27.4: main's
      // next release is a patch of the baseline's line all the same.
      expect(floorFor("0.28.3", plans)).toEqual({ skip: false });
      expect(floorFor("0.27.4", plans)).toEqual({ skip: false });
   });

   it("skips when the baseline is below a floor up to the target", () => {
      expect(floorFor("0.27.4", [plans[1]], "0.29.0")).toEqual({
         skip: true,
         floor: plans[1],
         reason: "rollback floor v0.28.0 declared in docs/plans/0.29.0-plan.md",
      });
      expect(floorFor("0.29.0-rc.1", [plans[2]], "0.30.0").skip).toBe(true);
   });

   it("on a release branch, takes the strictest plan up to its target", () => {
      // Upgrading 0.28.3 straight to 0.30.0 crosses 0.30.0's floor.
      const v = floorFor("0.28.3", plans, "0.30.0");
      expect(v.skip).toBe(true);
      expect(v.floor).toEqual(plans[2]);
      expect(floorFor("0.28.3", plans, "0.29.0")).toEqual({
         skip: false,
         floor: plans[1],
      });
   });

   it("runs when nothing above the baseline declares a floor", () => {
      expect(floorFor("0.30.0", plans, "0.30.0")).toEqual({ skip: false });
      expect(
         floorFor(
            "0.28.3",
            [{ file: "p", release: "0.29.0" }, plans[2]],
            "0.29.0",
         ),
      ).toEqual({ skip: false });
   });
});

describe("readPlanFloors", () => {
   it("reads the repository's plans, skipping the template", () => {
      const root = path.resolve(import.meta.dir, "..", "..");
      const read = readPlanFloors(root);
      expect(read.some((p) => p.file.endsWith("TEMPLATE-plan.md"))).toBe(false);
      for (const p of read) expect(p.release).toMatch(/^\d+\.\d+\.\d+$/);
   });

   it("reads nothing from a missing directory", () => {
      expect(readPlanFloors("/nonexistent-root")).toEqual([]);
   });
});
