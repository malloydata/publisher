// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The router and the serve verdict, each held to an oracle neither computes:
 * the gate policy's frozen leg rows (`test_helpers/gate_policy_frozen_rows.ts`),
 * which only the security review changes. For every leg and read the rows
 * name, read with exact facts (every probe answers that the
 * table compares as its source does, no composite row filter):
 *
 * - `admitRead` admits exactly the reads a frozen row keeps;
 * - the serve verdict's keep-gate path (`verdictKeepsGate`) says a source's
 *   own table keeps its gates exactly where the frozen `served` rows do for
 *   that one table, and a rollup's exactly where the frozen rows let the
 *   rollup leg past a gate and its plan proved the variant.
 *
 * A change that loosens or tightens the router and the verdict together, or
 * moves the verdict onto another leg, disagrees with the rows and fails here.
 */

import { describe, expect, it } from "bun:test";
import { admitRead, type ReadFacts } from "./domain/admission";
import {
   FROZEN_LEG_ROWS,
   GATE_READS,
} from "../../test_helpers/gate_policy_frozen_rows";
import { LEGS } from "./domain/vocabulary";
import { computeServeVerdicts } from "./serve/serve_verdict";
import { verdictKeepsGate } from "./serve_verdicts";

/** A read past an entry point's gate whose every probe finds it exact. */
const EXACT: ReadFacts = {
   pastEntryPointGate: true,
   compositeRowFilter: false,
   reads: { scoped: false, gated: true },
   columnsListed: true,
   probes: { scope: { refusal: undefined } },
};

/** The position every frozen row was reviewed at, as the rows spell it. */
const POSITION = "mz=1 gs=0 g3=1";
const keeps = (leg: string, read: string, position: string) =>
   FROZEN_LEG_ROWS.includes(`keeps ${leg} read=${read} ${position}`);
const mayPass = (leg: string, position: string) =>
   FROZEN_LEG_ROWS.includes(`may ${leg} ${position}`);

describe("admission and the serve verdict agree with the frozen gate policy", () => {
   it("admitRead admits exactly the reads a frozen row keeps", () => {
      const wrong: string[] = [];
      let admitted = 0;
      for (const leg of LEGS) {
         for (const [read, tables] of Object.entries(GATE_READS)) {
            const verdict = admitRead(leg, tables, EXACT);
            expect(verdict.admit).not.toBe("needs_probe");
            const expected = keeps(leg, read, POSITION);
            if (verdict.admit === true) admitted++;
            if ((verdict.admit === true) !== expected) {
               wrong.push(`${leg} read=${read} ${POSITION}: ${verdict.admit}`);
            }
         }
      }
      expect(wrong).toEqual([]);
      expect(admitted).toBeGreaterThan(0);
   });

   it("the verdict's keep-gate path says what the frozen served rows say of a source's own table", () => {
      const wrong: string[] = [];
      const outcomes = new Set<boolean>();
      for (const [read, tables] of Object.entries(GATE_READS)) {
         // The verdict asks of one table: the source's own.
         if (tables.length !== 1) continue;
         const said = verdictKeepsGate({ rollup: false, table: tables[0] });
         outcomes.add(said);
         const expected = keeps("served", read, POSITION);
         if (said !== expected) wrong.push(`read=${read} ${POSITION}: ${said}`);
      }
      expect(wrong).toEqual([]);
      expect([...outcomes].sort()).toEqual([false, true]);
   });

   it("a rollup keeps its gates where its plan proved the variant and the frozen rollup rows keep its own table", () => {
      const wrong: string[] = [];
      const outcomes = new Set<boolean>();
      for (const [read, tables] of Object.entries(GATE_READS)) {
         // The verdict asks of one table: the rollup's own.
         if (tables.length !== 1) continue;
         for (const keptAtPlan of [false, true]) {
            const said = verdictKeepsGate({
               rollup: true,
               keptAtPlan,
               table: tables[0],
            });
            outcomes.add(said);
            const expected =
               keptAtPlan &&
               mayPass("rollup", POSITION) &&
               keeps("rollup", read, POSITION);
            if (said !== expected) {
               wrong.push(
                  `read=${read} keptAtPlan=${keptAtPlan} ${POSITION}: ${said}`,
               );
            }
         }
      }
      expect(wrong).toEqual([]);
      expect([...outcomes].sort()).toEqual([false, true]);
   });

   // The verdict over a whole plan: a bound database table of a source, its
   // gate kept exactly where admitRead admits the read of that table.
   it("judges a bound database table as admitRead does, gated and ungated", () => {
      const sourceID = "orders@file:///pkg/m.malloy";
      const plan = {
         graphs: [],
         sources: {
            [sourceID]: {
               name: "orders",
               sourceID,
               connectionName: "duckdb",
               sourceEntityId: "entity-orders",
               sql: "SELECT 1",
               columns: [],
               modelPath: "m.malloy",
            },
         },
      };
      const wrong: string[] = [];
      const outcomes = new Set<string>();
      for (const table of [GATE_READS.database, GATE_READS.database_inexact]) {
         for (const gated of [false, true]) {
            const asked: string[] = [];
            const [verdict] = computeServeVerdicts({
               plan: plan as never,
               reachable: () => true,
               gated: () => gated,
               keepsGate: (id) => {
                  asked.push(id);
                  return verdictKeepsGate({ rollup: false, table: table[0] });
               },
               refusedAtBind: () => undefined,
               boundEntityIds: new Set(["entity-orders"]),
               materialize: () => undefined,
               persistedViewOf: () => undefined,
               connectionCanHoldTable: () => undefined,
            });
            outcomes.add(verdict.verdict);
            const admitted = admitRead("served", table, EXACT).admit === true;
            const expected = gated && !admitted ? "live" : "serves";
            if (verdict.tier !== "database" || verdict.verdict !== expected) {
               wrong.push(
                  `gated=${gated} ${POSITION}: ${verdict.tier} ${verdict.verdict}`,
               );
            }
            if (asked.some((id) => id !== sourceID)) {
               wrong.push(`gated=${gated} ${POSITION}: asked ${asked}`);
            }
         }
      }
      expect(wrong).toEqual([]);
      expect([...outcomes].sort()).toEqual(["live", "serves"]);
   });
});
