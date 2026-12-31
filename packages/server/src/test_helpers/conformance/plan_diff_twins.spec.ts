// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The twin that proves E12: its text rewriter, and the comparison a
 * plan-diff makes against its plan.
 */

import { describe, expect, it } from "bun:test";
import { incrementalTwinRows } from "./plan_diff";
import { incrementalTwinText } from "./plan_diff_twins";
import type { PlanSnapshot, SnapshotSource } from "./plan_snapshot";

const ADDR = "a".repeat(64);

function source(over: Partial<SnapshotSource> = {}): SnapshotSource {
   return {
      name: "s",
      origin: "persist",
      kind: "persist",
      modelPath: "m.malloy",
      sourceEntityId: ADDR,
      compilerKey: ADDR,
      sql: "SELECT 1",
      annotationFields: {},
      freshness: null,
      refresh: null,
      dependsOn: [],
      ...over,
   };
}

function snapshot(over: Partial<PlanSnapshot> = {}): PlanSnapshot {
   return {
      publisherVersion: "0.0.0",
      persistLeg: "v2",
      loadFailed: false,
      planUnavailable: false,
      sources: {},
      refused: {},
      omittedSources: [],
      omittedFiles: [],
      findings: [],
      ...over,
   };
}

describe("incrementalTwinText", () => {
   it("drops the incremental keys above the named sources only", () => {
      const text = [
         '#(materialize) refresh="incremental" storage=lake merge_key="a"',
         "source: q(p::number) is t -> { group_by: a }",
         '#(materialize) refresh="incremental" watermark="a"',
         "source: r is t -> { group_by: a }",
      ].join("\n");
      expect(incrementalTwinText(text, new Set(["q"]))).toBe(
         [
            "#(materialize) storage=lake",
            "source: q(p::number) is t -> { group_by: a }",
            '#(materialize) refresh="incremental" watermark="a"',
            "source: r is t -> { group_by: a }",
         ].join("\n"),
      );
   });
});

describe("the twin comparisons", () => {
   it("E12: every other source is still compared with the base's plan", () => {
      const base = snapshot({
         persistLeg: "v1",
         sources: { "other@<pkg>/m.malloy": source({ name: "other" }) },
         refused: {
            "q@<pkg>/m.malloy": { name: "q", reason: "free_parameter" },
         },
      });
      const same = snapshot({
         sources: { "other@<pkg>/m.malloy": source({ name: "other" }) },
         refused: {
            "q@<pkg>/m.malloy": { name: "q", reason: "free_parameter" },
         },
      });
      expect(incrementalTwinRows(base, same)).toEqual([]);
      const moved = snapshot({
         ...same,
         sources: {
            "other@<pkg>/m.malloy": source({ name: "other", sql: "SELECT 2" }),
         },
      });
      expect(incrementalTwinRows(base, moved).map((r) => r.sourceID)).toEqual([
         "other@<pkg>/m.malloy",
      ]);
   });
});
