// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The gate policy, frozen until the security review (plan question 14): no
 * new leg, tier or kind may keep its gates without it.
 *
 * Every input the policy reads is enumerated, and the inputs it answers
 * `true` for are compared with the literal lists in
 * `gate_policy_frozen_rows.ts`. Adding a row, or loosening one, changes a
 * list and fails here; the fix is that review's sign-off, not an edit to the
 * list. A tightened row fails too, so a list edited down is visible in review.
 *
 * Each row ends with the switch position it was reviewed at (`mz=1 gs=0`,
 * and `g3=1` for a leg): materialize on, gated sources off, own-gate keeping
 * at read. That was the one position any deployment read, and the policy now
 * reads no switch, so it is the only one; the suffix keeps every row
 * byte-identical to its reviewed text. The lists were cut to that position's
 * rows with a proof that they equal the full lists' slice there, row for row.
 */

import { writeFileSync } from "node:fs";
import { describe, expect, it } from "bun:test";
import {
   answerKeepsGates,
   GATE_KINDS,
   GATE_LEGS,
   GATE_TIERS,
   type GatedTable,
   legMayPassGate,
   type TableRead,
   tableKeepsGates,
} from "./gate_policy";
import {
   FROZEN_LEG_ROWS,
   FROZEN_TABLE_ROWS,
   GATE_READS,
} from "../../../test_helpers/gate_policy_frozen_rows";

const REVIEW =
   "The gate policy is frozen until the security review (plan question 14): " +
   "a leg, tier or kind that keeps its gates, or a row loosened, needs that " +
   "review's sign-off before this list changes.";

/** The position every row was reviewed at, as the rows spell it. */
const TABLE_POSITION = "mz=1 gs=0";
const LEG_POSITION = "mz=1 gs=0 g3=1";

const KINDS = GATE_KINDS;
const TIERS = GATE_TIERS;
const LEGS = GATE_LEGS;
const BOOLS = [false, true] as const;

// Every input the policy can read is one this spec enumerates: a new kind,
// tier or leg is a new array value (iterated below), and a new parameter
// (a switch, say) or table field fails to compile here until the
// enumeration covers it.
type Exactly<A, B> = [A] extends [B] ? ([B] extends [A] ? true : never) : never;
const TABLE_FIELDS: Exactly<
   keyof GatedTable,
   "kind" | "tier" | "declaredByPersist" | "gate" | "baseGateProven"
> = true;
const GATE_FIELDS: Exactly<
   keyof NonNullable<GatedTable["gate"]>,
   "rowLevel" | "attributed" | "inheritedRowFilter" | "lockOnly"
> = true;
const KIND_UNION: Exactly<GatedTable["kind"], (typeof GATE_KINDS)[number]> =
   true;
const TIER_UNION: Exactly<GatedTable["tier"], (typeof GATE_TIERS)[number]> =
   true;
const LEG_UNION: Exactly<
   Parameters<typeof legMayPassGate>[0],
   (typeof GATE_LEGS)[number]
> = true;
const TABLE_PARAMS: Exactly<
   Parameters<typeof tableKeepsGates>,
   [GatedTable]
> = true;
const LEG_PARAMS: Exactly<
   Parameters<typeof legMayPassGate>,
   [(typeof GATE_LEGS)[number]]
> = true;
const ANSWER_PARAMS: Exactly<
   Parameters<typeof answerKeepsGates>,
   [(typeof GATE_LEGS)[number], readonly TableRead[]]
> = true;
// A table an answer read: a new field fails to compile here until the reads
// enumerate it.
const READ_FIELDS: Exactly<
   keyof TableRead,
   | "tier"
   | "ownGateKept"
   | "holdsOnlyUngatedRows"
   | "gateColumnTypes"
   | "gatesReadNoColumn"
   | "gateColumnsExactRecorded"
> = true;
void [
   TABLE_FIELDS,
   GATE_FIELDS,
   KIND_UNION,
   TIER_UNION,
   LEG_UNION,
   TABLE_PARAMS,
   LEG_PARAMS,
   ANSWER_PARAMS,
   READ_FIELDS,
];

/** Every table the policy keeps gates for. */
function tableRows(): string[] {
   const out: string[] = [];
   for (const kind of KINDS)
      for (const tier of TIERS)
         for (const persist of BOOLS)
            for (const gate of [
               undefined,
               ...BOOLS.flatMap((rowLevel) =>
                  BOOLS.flatMap((attributed) =>
                     BOOLS.flatMap((inheritedRowFilter) =>
                        [undefined, ...BOOLS].map((lockOnly) => ({
                           rowLevel,
                           attributed,
                           inheritedRowFilter,
                           ...(lockOnly !== undefined ? { lockOnly } : {}),
                        })),
                     ),
                  ),
               ),
            ])
               for (const baseGateProven of [undefined, ...BOOLS]) {
                  const t = {
                     kind,
                     tier,
                     declaredByPersist: persist,
                     ...(gate ? { gate } : {}),
                     ...(baseGateProven !== undefined
                        ? { baseGateProven }
                        : {}),
                  } as GatedTable;
                  if (!tableKeepsGates(t)) continue;
                  const g = gate
                     ? `gate=${+gate.rowLevel}${+gate.attributed}${+gate.inheritedRowFilter}${gate.lockOnly === undefined ? "" : ` lock=${+gate.lockOnly}`}`
                     : "gate=-";
                  // `v1=` is `declaredByPersist`, spelled as the reviewed
                  // rows spell it, so they stay byte-identical.
                  out.push(
                     `${kind} ${tier} v1=${+persist} ${g} proven=${baseGateProven === undefined ? "-" : +baseGateProven} ${TABLE_POSITION}`,
                  );
               }
   return out;
}

/** Every leg, and tables read, the router lets past a gate. */
function legRows(
   reads: Readonly<Record<string, readonly TableRead[]>> = GATE_READS,
): string[] {
   const out: string[] = [];
   for (const leg of LEGS) {
      if (legMayPassGate(leg)) out.push(`may ${leg} ${LEG_POSITION}`);
      for (const [read, tables] of Object.entries(reads))
         if (answerKeepsGates(leg, tables))
            out.push(`keeps ${leg} read=${read} ${LEG_POSITION}`);
   }
   return out;
}

/** Fails naming the review, with what was added or dropped. */
function expectFrozen(actual: string[], frozen: readonly string[]): void {
   const added = actual.filter((r) => !frozen.includes(r));
   const dropped = frozen.filter((r) => !actual.includes(r));
   if (added.length > 0 || dropped.length > 0) {
      throw new Error(
         `${REVIEW}\nAdded: ${JSON.stringify(added, null, 1)}\nDropped: ${JSON.stringify(dropped, null, 1)}`,
      );
   }
   expect([...actual].sort()).toEqual([...frozen].sort());
}

const DUMP = process.env.GATE_POLICY_FROZEN_DUMP;

/** Writes the rows for a reviewed update, and fails: a dump is never a pass. */
function dumpAndFail(file: string, rows: string[]): never {
   writeFileSync(file, JSON.stringify(rows, null, 3));
   throw new Error(
      `Wrote ${rows.length} rows to ${file}. ${REVIEW} This run fails so a dump never passes.`,
   );
}

describe("the gate policy, frozen until the security review (plan question 14)", () => {
   it("keeps gates for exactly these tables", () => {
      if (DUMP) dumpAndFail(`${DUMP}.tables.json`, tableRows());
      expectFrozen(tableRows(), FROZEN_TABLE_ROWS);
      expect(FROZEN_TABLE_ROWS).toHaveLength(128);
   });

   it("lets exactly these legs past a gate, and keeps it for exactly these answers", () => {
      if (DUMP) dumpAndFail(`${DUMP}.legs.json`, legRows());
      expectFrozen(legRows(), FROZEN_LEG_ROWS);
      expect(FROZEN_LEG_ROWS).toHaveLength(18);
   });

   it("never lets the view leg past a gate", () => {
      expect(legMayPassGate("view")).toBe(false);
      for (const tables of Object.values(GATE_READS))
         expect(answerKeepsGates("view", tables)).toBe(false);
   });

   // F-14 (P4-03): a rollup with no `storage=` that a host instructed into a
   // destination is read from its storage binding (storageLookupOf), and the
   // rollup leg reports that binding as the table it read, so the answer is
   // judged as a `storage=` rollup's: under own-gate keeping it keeps no
   // gate, and the gated query is answered live. Not a row of its own: the
   // binding's tier puts it in the `read=storage` rows, which keep nothing.
   it("F-14: refuses a rollup with no storage= read from a host's storage binding", () => {
      const hostChosen = { tier: "storage" as const };
      expect(answerKeepsGates("rollup", [hostChosen])).toBe(false);
      // The same rollup read database keeps its gates.
      expect(answerKeepsGates("rollup", [{ tier: "database" }])).toBe(true);
   });
});
