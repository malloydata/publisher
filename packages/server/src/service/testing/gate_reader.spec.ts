// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import { readerTestNotes } from "./context_notes";
import { forReader, sharedResult, type TestResult } from "./results";
import { testResults } from "./results_store";
import { gateReader } from "./run/test_runs";

// D6 across two locks: a relationship test between two #(authorize)
// sources counts rows of both, so a reader sees its counts only when its
// givens pass both locks, on every shared read.

const MODEL = "orders.malloy";

/** A model of two locked sources, each with its own lock. */
const pkg = {
   getModel: () => ({
      getSources: () => [
         { name: "orders", authorize: ["'analyst' = $ROLE"] },
         { name: "customers", authorize: ["'crm' = $TEAM"] },
      ],
      // The caller's givens pass the orders lock only.
      lockOutcome: async (source: string) =>
         source === "orders" ? "admit" : "denied",
   }),
   getVersionId: () => undefined,
   getSourceContentSha: () => "sha-1",
};

const relationship: TestResult = {
   name: "orders.customer_id.relationships",
   subject: "orders.customer_id",
   kind: "relationships",
   status: "failed",
   severity: "error",
   failures: 2,
   maxFailures: 0,
   audience: "readers",
   runAs: "system",
   on: "data",
   tags: [],
   environment: "e",
   package: "p",
   model: MODEL,
   source: "orders",
   alsoReads: ["customers"],
   durationMs: 3,
   details: [],
   affects: ["orders.by_customer"],
   actual: "2",
};

const run = { id: "run-1", startedAt: "2026-12-12T00:00:00.000Z" };

afterEach(() => testResults.forget("e", "p"));

describe("a count that reads two locked sources (D6)", () => {
   it("records both locks, so a reader must pass each", async () => {
      const gate = gateReader(pkg as never)(relationship);
      expect(gate).toMatchObject({
         lock: true,
         rowFilter: false,
         locks: ["orders", "customers"],
      });
      const stored = { ...sharedResult(relationship, run), gate };
      const [onlyFirst] = await forReader([stored], {
         bypass: false,
         passesLock: (_model, source) => source === "orders",
      });
      expect(onlyFirst.withheld).toBe(true);
      expect(onlyFirst.failures).toBeUndefined();
      expect(onlyFirst.actual).toBeUndefined();
      const [both] = await forReader([stored], {
         bypass: false,
         passesLock: () => true,
      });
      expect(both.failures).toBe(2);
   });

   it("keeps the counts out of get_context for a caller who passes only the first lock", async () => {
      const gate = gateReader(pkg as never)(relationship);
      testResults.record({ environment: "e", package: "p" }, "sha-1", [
         { ...sharedResult(relationship, run), ...(gate ? { gate } : {}) },
      ]);
      const notes = await readerTestNotes("e", "p", pkg as never, {
         ROLE: "analyst",
      });
      expect(notes).toHaveLength(1);
      expect(notes[0]).toContain("orders.customer_id.relationships failed");
      expect(notes[0]).not.toMatch(/\b2 failing rows?\b/);
   });
});
