// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckDB instance's exclusive lane (`duckdbInstance`, rank 93,
 * docs/design/server-domain.md §2.1) is a ranked lock: the test-only held set
 * sees it, so a step taken under a connection's statement gate fails the
 * order check, and a statement gate taken inside a step passes.
 */
import { describe, expect, it } from "bun:test";
import { runExclusiveOnNativeInstance } from "./duckdb/duckdb_lockdown";
import { heldLocks, Lock, LockOrderError } from "./locks";

describe("a DuckDB instance's exclusive lane", () => {
   it("is held as duckdbInstance, and a statement gate may be taken inside it", async () => {
      const instance = {};
      const gate = new Lock("statementGate");
      const seen = await runExclusiveOnNativeInstance(instance, () =>
         gate.run(async () => heldLocks()),
      );
      expect(seen).toHaveLength(2);
      expect(seen[0]).toMatch(/^duckdbInstance\(\d+\)$/);
      expect(seen[1]).toBe("statementGate");
   });

   it("refuses a step taken under a statement gate, before it waits", async () => {
      const gate = new Lock("statementGate");
      const taken = gate.run(() =>
         runExclusiveOnNativeInstance({}, async () => "ran"),
      );
      await expect(taken).rejects.toBeInstanceOf(LockOrderError);
   });

   it("runs a nested step on its own instance at once, and serializes two steps on one instance", async () => {
      const instance = {};
      const order: string[] = [];
      let releaseFirst!: () => void;
      const first = runExclusiveOnNativeInstance(instance, async () => {
         order.push("first");
         await runExclusiveOnNativeInstance(instance, async () => {
            order.push("nested");
         });
         await new Promise<void>((resolve) => (releaseFirst = resolve));
         order.push("first done");
      });
      const second = runExclusiveOnNativeInstance(instance, async () => {
         order.push("second");
      });
      await new Promise((resolve) => setTimeout(resolve, 10));
      expect(order).toEqual(["first", "nested"]);
      releaseFirst();
      await Promise.all([first, second]);
      expect(order).toEqual(["first", "nested", "first done", "second"]);
   });
});
