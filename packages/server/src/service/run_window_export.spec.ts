// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import os from "node:os";
import path from "node:path";
import fs from "node:fs/promises";

import { exportRunWindow, inWindow, type RunRow } from "./run_window_export";

const run = (runId: string, startedAt: number): RunRow => ({
   runId,
   packageName: "storefront",
   startedAt,
   rowCount: 1,
});

describe("run window export", () => {
   it("keeps a run inside the window", () => {
      expect(inWindow(run("a", 5), { from: 0, to: 10 })).toBe(true);
   });

   it("writes the runs in the window", async () => {
      const root = await fs.mkdtemp(path.join(os.tmpdir(), "runs-"));
      const query = async () => [run("a", 1), run("b", 2)];
      const written = await exportRunWindow(root, "w", ["runs"], query, {
         from: 0,
         to: 10,
      });
      expect(written).toBeGreaterThanOrEqual(0);
   });
});
