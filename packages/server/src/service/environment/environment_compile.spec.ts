// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import path from "path";
import { packageRelativeModelPath } from "../compile/compile_source";
import { isReportEligiblePath } from "../reports/report";

describe("packageRelativeModelPath", () => {
   it("joins a Windows-separated path with `/` so report classification recognizes it", () => {
      const notebook = packageRelativeModelPath(
         "C:\\pkg",
         "C:\\pkg\\notebooks\\refused.malloy",
         path.win32,
      );
      expect(notebook).toBe("notebooks/refused.malloy");
      expect(isReportEligiblePath(notebook!)).toBe(true);
      const dashboard = packageRelativeModelPath(
         "C:\\pkg",
         "C:\\pkg\\dashboards\\sales.malloy",
         path.win32,
      );
      expect(dashboard).toBe("dashboards/sales.malloy");
      expect(isReportEligiblePath(dashboard!)).toBe(true);
   });

   it("is undefined outside the package", () => {
      expect(
         packageRelativeModelPath("C:\\pkg", "C:\\other\\x.malloy", path.win32),
      ).toBeUndefined();
      expect(
         packageRelativeModelPath("/pkg", "/other/x.malloy", path.posix),
      ).toBeUndefined();
   });

   it("leaves a POSIX path unchanged", () => {
      expect(
         packageRelativeModelPath(
            "/pkg",
            "/pkg/notebooks/x.malloy",
            path.posix,
         ),
      ).toBe("notebooks/x.malloy");
   });
});
