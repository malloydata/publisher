// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as path from "path";
import { probeProgram, SRC, srcRel } from "./server_program";

describe("probeProgram", () => {
   // TypeScript asks its host for a path in its own spelling: forward
   // slashes on Windows, no `.` segments. A probe spelled otherwise is the
   // same file, and the specs that check their scan with one rely on it.
   it("finds the probe however its path is spelled", () => {
      const file = [SRC, "service", ".", "zz_server_program_probe.ts"].join(
         path.sep,
      );
      const probe = probeProgram(
         file,
         `import { SRC } from "../test_helpers/server_program";\nexport const at = SRC;`,
      );
      expect(srcRel(probe.sourceFile.fileName)).toBe(
         "service/zz_server_program_probe.ts",
      );
      expect(
         probe.sourceFile.statements.map((s) => s.getText(probe.sourceFile)),
      ).toHaveLength(2);
   });
});
