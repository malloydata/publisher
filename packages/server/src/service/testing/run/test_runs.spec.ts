// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * TestRunService's read rules and run state, over a stub server root and a
 * stub runner: who reads a run's detail and error, who learns the id of the
 * run in flight, which runs become the version's shared results, a package
 * saved mid-run, and how many runs the server keeps.
 */

import {
   afterAll,
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   spyOn,
   type Mock,
} from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { TestRunActiveError, TestRunNotFoundError } from "../../../errors";
import type { EnvironmentStore } from "../../server_root/environment_store";
import type { RunSummary, TestResult } from "../results";
import { testResults } from "../results_store";
import * as runner from "./runner";
import { TestRunService } from "./test_runs";

const dir = fs.mkdtempSync(path.join(os.tmpdir(), "test-runs-spec-"));
fs.writeFileSync(
   path.join(dir, "publisher.json"),
   JSON.stringify({ name: "pkg", version: "1.0.0" }),
);
afterAll(() => fs.rmSync(dir, { recursive: true, force: true }));

/** The content the stub package serves: change it to save mid-run. */
let content = "sha-1";

/** A server root whose every package is one version of `dir`. */
const store = {
   getEnvironment: async () => ({
      getPackage: async () => ({
         getVersionId: () => "1.0.0",
         getSourceContentSha: () => content,
         getPackagePath: () => dir,
         getModel: () => ({ getSources: () => [{ name: "orders" }] }),
      }),
   }),
} as unknown as EnvironmentStore;

function result(over: Partial<TestResult> = {}): TestResult {
   return {
      name: "orders.unique",
      subject: "orders",
      kind: "unique",
      status: "failed",
      severity: "error",
      failures: 1,
      maxFailures: 0,
      audience: "readers",
      runAs: "system",
      on: "data",
      tags: [],
      environment: "env",
      package: "pkg",
      model: "orders.malloy",
      source: "orders",
      durationMs: 1,
      message: "order_id=42 appears twice",
      details: [],
      affects: [],
      ...over,
   } as TestResult;
}

function summary(results: TestResult[] = [result()]): RunSummary {
   return { seed: 1, on: "data", durationMs: 1, results, problems: [] };
}

let run: Mock<typeof runner.runDataTests>;
let record: Mock<typeof testResults.record>;

beforeEach(() => {
   content = "sha-1";
   run = spyOn(runner, "runDataTests").mockResolvedValue(summary());
   record = spyOn(testResults, "record").mockImplementation(() => {});
});

afterEach(() => {
   run.mockRestore();
   record.mockRestore();
});

/** Start a run and wait for it to end. */
async function finished(
   service: TestRunService,
   options: {
      pkg?: string;
      body?: object;
      caller?: string;
      bypass?: boolean;
      surface?: "rest" | "mcp";
   } = {},
) {
   const pkg = options.pkg ?? "pkg";
   const started = await service.start(
      "env",
      pkg,
      options.body ?? {},
      options.surface ?? "rest",
      options.caller,
      options.bypass ?? false,
   );
   return service.wait("env", pkg, started.id, 5000, {
      ...(options.caller ? { caller: options.caller } : {}),
      bypass: options.bypass ?? false,
   });
}

describe("TestRunService", () => {
   it("gives a run's detail to the caller that started it, and not to another caller", async () => {
      const service = new TestRunService(store);
      const mine = await finished(service, { caller: "alice" });
      expect(mine.status).toBe("completed");
      expect(mine.results?.[0].detail).toBe("order_id=42 appears twice");

      const theirs = await service.get("env", "pkg", mine.id, {
         caller: "bob",
      });
      expect(theirs.results).toHaveLength(1);
      expect(theirs.results?.[0]).not.toHaveProperty("detail");
      expect(JSON.stringify(theirs)).not.toContain("order_id=42");
      // No caller is another caller, too.
      const nobody = await service.get("env", "pkg", mine.id);
      expect(nobody.results?.[0]).not.toHaveProperty("detail");
   });

   it("withholds a failed run's error from another caller, and says it did", async () => {
      run.mockRejectedValue(new Error("refused: region='emea' is not yours"));
      const service = new TestRunService(store);
      const mine = await finished(service, { caller: "alice" });
      expect(mine.status).toBe("failed");
      expect(mine.error).toContain("emea");
      const theirs = await service.get("env", "pkg", mine.id, {
         caller: "bob",
      });
      expect(theirs.error).toBeUndefined();
      expect(theirs.errorWithheld).toBe(true);
   });

   it("withholds a bypass run's detail from its own caller without the bypass", async () => {
      const service = new TestRunService(store);
      const mine = await finished(service, { caller: "alice", bypass: true });
      expect(mine.results?.[0].detail).toBeDefined();
      const without = await service.get("env", "pkg", mine.id, {
         caller: "alice",
      });
      expect(without.results?.[0]).not.toHaveProperty("detail");
   });

   it("refuses a second run of a version in flight, naming the running id to its starter only", async () => {
      let release: (s: RunSummary) => void = () => {};
      run.mockImplementation(
         () => new Promise<RunSummary>((resolve) => (release = resolve)),
      );
      const service = new TestRunService(store);
      const first = await service.start("env", "pkg", {}, "rest", "alice");
      expect(first.status).toBe("running");

      const refused = (caller?: string) =>
         service.start("env", "pkg", {}, "rest", caller).then(
            () => undefined,
            (e: unknown) => e as TestRunActiveError,
         );
      const own = await refused("alice");
      expect(own).toBeInstanceOf(TestRunActiveError);
      expect(own?.activeRunId).toBe(first.id);
      expect(own?.message).toContain(first.id);
      const other = await refused("bob");
      expect(other).toBeInstanceOf(TestRunActiveError);
      expect(other?.activeRunId).toBeUndefined();
      expect(other?.message).not.toContain(first.id);
      // A run with no caller is nobody's to name.
      expect((await refused(undefined))?.activeRunId).toBeUndefined();

      release(summary());
      await service.wait("env", "pkg", first.id, 5000);
      // Once it ends, another may start.
      const next = await service.start("env", "pkg", {}, "rest", "bob");
      expect(next.status).toBe("running");
      release(summary());
      await service.wait("env", "pkg", next.id, 5000);
   });

   it("records only a bypass run with the package's own givens as the version's results", async () => {
      const service = new TestRunService(store);
      const shared = await finished(service, { bypass: true });
      expect(shared.recorded).toBe(true);
      expect(record).toHaveBeenCalledTimes(1);

      const narrowed = await finished(service, {
         bypass: true,
         body: { givens: { REGION: "emea" } },
      });
      expect(narrowed.status).toBe("completed");
      expect(narrowed.recorded).toBe(false);

      const noBypass = await finished(service, {});
      expect(noBypass.recorded).toBe(false);

      // MCP never carries the bypass, whatever the request said.
      const mcp = await finished(service, { bypass: true, surface: "mcp" });
      expect(mcp.recorded).toBe(false);
      expect(record).toHaveBeenCalledTimes(1);
   });

   it("fails a run whose package changed while it read it, and drops its results", async () => {
      run.mockImplementation(async () => {
         content = "sha-2";
         return summary();
      });
      const service = new TestRunService(store);
      const changed = await finished(service, {
         caller: "alice",
         bypass: true,
      });
      expect(changed.status).toBe("failed");
      expect(changed.recorded).toBe(false);
      expect(changed.results).toBeUndefined();
      expect(changed.counts).toBeUndefined();
      expect(changed.passed).toBeUndefined();
      expect(changed.error).toContain("changed while the run read it");
      expect(record).not.toHaveBeenCalled();
      // Nor does another reader see the dropped results.
      const theirs = await service.get("env", "pkg", changed.id, {
         bypass: true,
      });
      expect(theirs.results).toBeUndefined();
   });

   it("keeps the newest 100 runs, and answers an older one as not found", async () => {
      const service = new TestRunService(store);
      const ids: string[] = [];
      for (let i = 0; i < 101; i++) {
         ids.push((await finished(service, { pkg: `pkg${i}` })).id);
      }
      await expect(service.get("env", "pkg0", ids[0])).rejects.toBeInstanceOf(
         TestRunNotFoundError,
      );
      expect((await service.get("env", "pkg1", ids[1])).id).toBe(ids[1]);
      expect((await service.get("env", "pkg100", ids[100])).id).toBe(ids[100]);
   });
});
