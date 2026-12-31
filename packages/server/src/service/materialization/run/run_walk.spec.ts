// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   extractKey,
   storedKey,
   walkBuildGraph,
   walkOrder,
   type MechanismBuilder,
   type WalkNode,
} from "./run_walk";

/** A builder of named nodes that records the order it is asked to build in. */
function builder(
   mechanism: string,
   nodes: (WalkNode & { name: string })[],
   log: string[],
): MechanismBuilder<WalkNode & { name: string }> {
   return {
      mechanism,
      nodes: () => nodes,
      build: async (node) => {
         log.push(node.name);
      },
      built: () => 0,
      entries: () => ({}),
      failures: () => ({}),
   };
}

const node = (name: string, key: string, upstreams: string[] = []) => ({
   name,
   keys: [key],
   upstreams,
});

describe("the run's one walk of its build graph", () => {
   it("builds an extract over a stored table after that table, whatever order the builders come in", async () => {
      const log: string[] = [];
      const extracts = builder(
         "extract",
         [node("e_over_s", extractKey("E"), [storedKey("s")])],
         log,
      );
      const stored = builder("stored", [node("s", storedKey("s"))], log);
      await walkBuildGraph([extracts, stored]);
      expect(log).toEqual(["s", "e_over_s"]);
   });

   it("builds a node of a third mechanism before the stored table that reads it", () => {
      // A dbt relation built in place, read by a stored table: no third pass.
      const log: string[] = [];
      const stored = builder(
         "stored",
         [node("reader", storedKey("reader"), ["pipeline:rel"])],
         log,
      );
      const pipeline = builder("pipeline", [node("rel", "pipeline:rel")], log);
      const order = walkOrder([stored, pipeline]).map(
         (s) => (s.node as WalkNode & { name: string }).name,
      );
      expect(order).toEqual(["rel", "reader"]);
   });

   it("keeps the builders' order, then each builder's own, where the graph allows", () => {
      const log: string[] = [];
      const stored = builder(
         "stored",
         [node("a", storedKey("a")), node("b", storedKey("b"))],
         log,
      );
      const extracts = builder(
         "extract",
         [
            node("x", extractKey("x")),
            node("y", extractKey("y"), [extractKey("x")]),
         ],
         log,
      );
      const order = walkOrder([stored, extracts]).map(
         (s) => (s.node as WalkNode & { name: string }).name,
      );
      expect(order).toEqual(["a", "b", "x", "y"]);
   });

   it("ignores an upstream no node of the walk answers to (carried, referenced or live)", () => {
      const log: string[] = [];
      const stored = builder(
         "stored",
         [node("a", storedKey("a"), [storedKey("not_in_this_run")])],
         log,
      );
      expect(walkOrder([stored]).length).toBe(1);
   });

   it("orders a reader after the first node answering to a key several nodes share", () => {
      // A source named by several builds is kept at each place, as the
      // stored order (sourcesInDependencyOrder) keeps it.
      const log: string[] = [];
      const stored = builder(
         "stored",
         [
            node("s@1", storedKey("s")),
            node("r", storedKey("r"), [storedKey("s")]),
            node("s@2", storedKey("s")),
         ],
         log,
      );
      const order = walkOrder([stored]).map(
         (s) => (s.node as WalkNode & { name: string }).name,
      );
      expect(order).toEqual(["s@1", "r", "s@2"]);
   });

   it("breaks a cycle by taking the first pending node in the stable order, rather than dropping one", () => {
      const log: string[] = [];
      const stored = builder(
         "stored",
         [
            node("a", storedKey("a"), [storedKey("b")]),
            node("b", storedKey("b"), [storedKey("a")]),
         ],
         log,
      );
      const order = walkOrder([stored]).map(
         (s) => (s.node as WalkNode & { name: string }).name,
      );
      expect(order).toEqual(["a", "b"]);
   });
});
