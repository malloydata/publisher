// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { TestResultsStore, testsConfigSha } from "./results_store";
import {
   forReader,
   sharedMessage,
   sharedResult,
   type SharedTestResult,
   type TestResult,
} from "./results";

function result(over: Partial<TestResult> = {}): TestResult {
   return {
      name: "orders.order_id.unique",
      subject: "orders.order_id",
      kind: "unique",
      status: "failed",
      severity: "error",
      failures: 3,
      maxFailures: 0,
      audience: "readers",
      runAs: "system",
      on: "data",
      tags: [],
      environment: "e",
      package: "p",
      durationMs: 4.2,
      message: "3 rows: order_id=7 (×2), order_id=9 (×2)",
      details: ["order_id=7"],
      affects: ["orders.revenue"],
      ...over,
   };
}

const run = { id: "run-1", startedAt: "2026-12-10T00:00:00.000Z" };
const shared = (over: Partial<TestResult> = {}): SharedTestResult =>
   sharedResult(result(over), run);

describe("a shared result", () => {
   it("carries counts and codes, never the executor's message or details", () => {
      const r = shared();
      expect(r).toMatchObject({
         status: "failed",
         code: "test-failed",
         failures: 3,
         message: "failed: 3 failing rows, 0 allowed",
         runId: "run-1",
      });
      expect(JSON.stringify(r)).not.toContain("order_id=7");
   });

   it("says why a test did not run by its reason code", () => {
      expect(
         sharedMessage(
            result({
               status: "not_run",
               reason: "error/EXTRACT_NOT_BUILT",
               message: "the query was refused: value 'secret' …",
            }),
         ),
      ).toBe("did not run (error/EXTRACT_NOT_BUILT)");
   });
});

describe("TestResultsStore", () => {
   const roots: string[] = [];
   afterEach(() => {
      for (const r of roots.splice(0))
         fs.rmSync(r, { recursive: true, force: true });
   });

   it("keeps the latest result per test, per package version, against its content", () => {
      const store = new TestResultsStore();
      store.configure(undefined);
      const v1 = { environment: "e", package: "p", versionId: "1.0.0" };
      store.record(v1, "sha-a", [shared()]);
      store.record(v1, "sha-a", [
         shared({ name: "orders.rows", status: "passed", failures: 0 }),
      ]);
      expect(
         store.latest("e", "p", "1.0.0", "sha-a").map((r) => r.name),
      ).toEqual(["orders.order_id.unique", "orders.rows"]);
      // Another version, and other content, start with none.
      expect(store.latest("e", "p", "2.0.0", "sha-a")).toEqual([]);
      expect(store.latest("e", "p", "1.0.0", "sha-b")).toEqual([]);
      // A run on new content replaces the old content's results.
      store.record(v1, "sha-b", [shared({ status: "passed", failures: 0 })]);
      expect(store.latest("e", "p", "1.0.0", "sha-b")).toHaveLength(1);
      expect(store.latest("e", "p", "1.0.0", "sha-a")).toEqual([]);
   });

   it("keeps results across a restart, and forgets a deleted package's", () => {
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "test-results-"));
      roots.push(root);
      const first = new TestResultsStore();
      first.configure(root);
      first.record({ environment: "e", package: "p/../x" }, "sha", [shared()]);
      const second = new TestResultsStore();
      second.configure(root);
      expect(second.latest("e", "p/../x", undefined, "sha")).toHaveLength(1);
      // The name cannot leave the root.
      expect(
         fs.existsSync(
            path.join(root, "e", "p%2F%2E%2E%2Fx", "_unversioned.json"),
         ),
      ).toBe(true);
      second.forget("e", "p/../x");
      const third = new TestResultsStore();
      third.configure(root);
      expect(third.latest("e", "p/../x", undefined, "sha")).toEqual([]);
   });
});

describe("names that are not plain", () => {
   it("writes a name that would climb out of the root inside it", () => {
      const parent = fs.mkdtempSync(path.join(os.tmpdir(), "test-results-"));
      try {
         const root = path.join(parent, "root");
         const store = new TestResultsStore();
         store.configure(root);
         store.record({ environment: "..", package: "../escape" }, "sha", [
            shared(),
         ]);
         expect(
            fs.existsSync(
               path.join(
                  root,
                  "%2E%2E",
                  "%2E%2E%2Fescape",
                  "_unversioned.json",
               ),
            ),
         ).toBe(true);
         expect(fs.readdirSync(parent)).toEqual(["root"]);
      } finally {
         fs.rmSync(parent, { recursive: true, force: true });
      }
   });

   it("keeps a test named __proto__ as a result", () => {
      const store = new TestResultsStore();
      const where = { environment: "e", package: "p" };
      store.record(where, "sha", [shared({ name: "__proto__" })]);
      store.record(where, "sha", [shared({ name: "orders.rows" })]);
      expect(
         store.latest("e", "p", undefined, "sha").map((r) => r.name),
      ).toEqual(["__proto__", "orders.rows"]);
   });
});

describe("the tests block", () => {
   it("stops serving results once publisher.json's tests block changes", () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "tests-config-"));
      try {
         const file = path.join(dir, "publisher.json");
         const write = (tests: unknown) =>
            fs.writeFileSync(file, JSON.stringify({ name: "p", tests }));
         write({ givens: { REGION: "emea" } });
         const store = new TestResultsStore();
         store.record({ environment: "e", package: "p" }, "sha", [shared()], {
            packageDir: dir,
            sha: testsConfigSha(dir),
         });
         expect(store.latest("e", "p", undefined, "sha")).toHaveLength(1);
         // Another field of the file changes nothing.
         fs.writeFileSync(
            file,
            JSON.stringify({
               name: "p",
               description: "edited",
               tests: { givens: { REGION: "emea" } },
            }),
         );
         expect(store.latest("e", "p", undefined, "sha")).toHaveLength(1);
         write({ givens: { REGION: "amer" } });
         expect(store.latest("e", "p", undefined, "sha")).toEqual([]);
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});

describe("expected and actual", () => {
   it("carries the test's criteria and the run's count on the shared record", () => {
      const r = sharedResult(
         result({ expected: "no repeated order_id", actual: "3 rows failing" }),
         run,
      );
      expect([r.expected, r.actual]).toEqual([
         "no repeated order_id",
         "3 rows failing",
      ]);
   });
});

describe("forReader (D6)", () => {
   const gated = {
      ...shared({ model: "m.malloy", source: "orders", actual: "3" }),
      gate: { source: "orders", lock: true, rowFilter: false },
   };
   const filtered = {
      ...shared({ model: "m.malloy" }),
      name: "filtered",
      gate: { source: "orders", lock: false, rowFilter: true },
   };
   const open = { ...shared({ model: "m.malloy" }), name: "open" };

   it("withholds a gated source's counts from a reader its gate refuses", async () => {
      const [g, f, o] = await forReader([gated, filtered, open], {
         bypass: false,
      });
      expect(g).toMatchObject({ status: "failed", withheld: true });
      expect(gated.actual).toBe("3");
      expect(g.failures).toBeUndefined();
      expect(g.actual).toBeUndefined();
      expect(g.message).not.toMatch(/\d/);
      expect("gate" in g).toBe(false);
      expect(f.withheld).toBe(true);
      expect(o.withheld).toBeUndefined();
      expect(o.failures).toBe(3);
   });

   it("shows a count that reads two locked sources only to givens that pass both", async () => {
      const both = {
         ...shared({ model: "m.malloy", source: "orders", actual: "2" }),
         name: "both",
         gate: {
            source: "orders",
            lock: true,
            rowFilter: false,
            locks: ["orders", "customers"],
         },
      };
      const [one] = await forReader([both], {
         bypass: false,
         passesLock: (_model, source) => source === "orders",
      });
      expect(one.withheld).toBe(true);
      const [all] = await forReader([both], {
         bypass: false,
         passesLock: () => true,
      });
      expect(all.withheld).toBeUndefined();
   });

   it("shows them to the bypass, and a lock (never a row filter) to givens that pass it", async () => {
      const all = await forReader([gated, filtered], { bypass: true });
      expect(all.map((r) => r.withheld)).toEqual([undefined, undefined]);
      expect(all[0].actual).toBe("3");
      const asked: string[] = [];
      const byLock = await forReader([gated, filtered], {
         bypass: false,
         passesLock: (model, source) => {
            asked.push(`${model}:${source}`);
            return true;
         },
      });
      expect(byLock.map((r) => r.withheld)).toEqual([undefined, true]);
      expect(asked).toEqual(["m.malloy:orders"]);
   });
});
