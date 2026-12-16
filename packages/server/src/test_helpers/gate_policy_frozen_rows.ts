// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The gate policy's frozen rows, and the reads its leg rows are judged over:
 * the lists `gate_policy_frozen.spec.ts` holds the policy to, and
 * `admission_characterization.spec.ts` holds admission and the serve
 * verdict to. Data for specs; read by nothing at run time. A row
 * changes only with the security review's sign-off.
 *
 * Each row ends with the switch position it was reviewed at (`mz=1 gs=0`,
 * and `g3=1` for a leg), the one position any deployment read; the policy
 * now reads no switch, and the suffix keeps each row byte-identical to its
 * reviewed text.
 */

import type { TableRead } from "../service/materialization/domain/gate_policy";

const inexact = (type: string) => ({
   gateColumnTypes: [type],
   gateColumnsExactRecorded: false,
});
/** The tables each named read of a frozen row read. */
export const GATE_READS: Readonly<Record<string, readonly TableRead[]>> = {
   none: [],
   database: [{ tier: "database" as const }],
   database_inexact: [{ tier: "database" as const, ...inexact("DOUBLE") }],
};

/**
 * Every table the policy keeps gates for.
 *
 * Rows added outside the review, by maintainer decision, for consistency
 * ahead of it: own-gate keeping, which serves a `#@ persist` database
 * table past its entry point's own row-level gate (`gate=110`), applies to a
 * database `#(materialize)` table (the `materialize database` and
 * `pair database` rows). The `persist database` rows are plan's database
 * `#@ persist` rule, decided here
 * rather than restated in plan. A database rollup over a base whose gates are
 * all its own (`gate=110`), each proven exact on the rollup (`proven=1`), is
 * kept the same way. Pending the review's sign-off: a rollup whose base gates
 * are all locks reading no row field (`lock=1`), own or inherited. The
 * lock-only input (`lock=`) is enumerated: where a row was kept
 * without it, it is kept with either value.
 */
// prettier-ignore
export const FROZEN_TABLE_ROWS: readonly string[] = [
   "persist database v1=0 gate=110 proven=- mz=1 gs=0",
   "persist database v1=0 gate=110 proven=0 mz=1 gs=0",
   "persist database v1=0 gate=110 proven=1 mz=1 gs=0",
   "persist database v1=1 gate=110 proven=- mz=1 gs=0",
   "persist database v1=1 gate=110 proven=0 mz=1 gs=0",
   "persist database v1=1 gate=110 proven=1 mz=1 gs=0",
   "materialize database v1=0 gate=110 proven=- mz=1 gs=0",
   "materialize database v1=0 gate=110 proven=0 mz=1 gs=0",
   "materialize database v1=0 gate=110 proven=1 mz=1 gs=0",
   "materialize database v1=1 gate=110 proven=- mz=1 gs=0",
   "materialize database v1=1 gate=110 proven=0 mz=1 gs=0",
   "materialize database v1=1 gate=110 proven=1 mz=1 gs=0",
   "pair database v1=0 gate=110 proven=- mz=1 gs=0",
   "pair database v1=0 gate=110 proven=0 mz=1 gs=0",
   "pair database v1=0 gate=110 proven=1 mz=1 gs=0",
   "pair database v1=1 gate=110 proven=- mz=1 gs=0",
   "pair database v1=1 gate=110 proven=0 mz=1 gs=0",
   "pair database v1=1 gate=110 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=110 proven=1 mz=1 gs=0",
   "persist database v1=0 gate=110 lock=0 proven=- mz=1 gs=0",
   "persist database v1=0 gate=110 lock=0 proven=0 mz=1 gs=0",
   "persist database v1=0 gate=110 lock=0 proven=1 mz=1 gs=0",
   "persist database v1=0 gate=110 lock=1 proven=- mz=1 gs=0",
   "persist database v1=0 gate=110 lock=1 proven=0 mz=1 gs=0",
   "persist database v1=0 gate=110 lock=1 proven=1 mz=1 gs=0",
   "persist database v1=1 gate=110 lock=0 proven=- mz=1 gs=0",
   "persist database v1=1 gate=110 lock=0 proven=0 mz=1 gs=0",
   "persist database v1=1 gate=110 lock=0 proven=1 mz=1 gs=0",
   "persist database v1=1 gate=110 lock=1 proven=- mz=1 gs=0",
   "persist database v1=1 gate=110 lock=1 proven=0 mz=1 gs=0",
   "persist database v1=1 gate=110 lock=1 proven=1 mz=1 gs=0",
   "materialize database v1=0 gate=110 lock=0 proven=- mz=1 gs=0",
   "materialize database v1=0 gate=110 lock=0 proven=0 mz=1 gs=0",
   "materialize database v1=0 gate=110 lock=0 proven=1 mz=1 gs=0",
   "materialize database v1=0 gate=110 lock=1 proven=- mz=1 gs=0",
   "materialize database v1=0 gate=110 lock=1 proven=0 mz=1 gs=0",
   "materialize database v1=0 gate=110 lock=1 proven=1 mz=1 gs=0",
   "materialize database v1=1 gate=110 lock=0 proven=- mz=1 gs=0",
   "materialize database v1=1 gate=110 lock=0 proven=0 mz=1 gs=0",
   "materialize database v1=1 gate=110 lock=0 proven=1 mz=1 gs=0",
   "materialize database v1=1 gate=110 lock=1 proven=- mz=1 gs=0",
   "materialize database v1=1 gate=110 lock=1 proven=0 mz=1 gs=0",
   "materialize database v1=1 gate=110 lock=1 proven=1 mz=1 gs=0",
   "pair database v1=0 gate=110 lock=0 proven=- mz=1 gs=0",
   "pair database v1=0 gate=110 lock=0 proven=0 mz=1 gs=0",
   "pair database v1=0 gate=110 lock=0 proven=1 mz=1 gs=0",
   "pair database v1=0 gate=110 lock=1 proven=- mz=1 gs=0",
   "pair database v1=0 gate=110 lock=1 proven=0 mz=1 gs=0",
   "pair database v1=0 gate=110 lock=1 proven=1 mz=1 gs=0",
   "pair database v1=1 gate=110 lock=0 proven=- mz=1 gs=0",
   "pair database v1=1 gate=110 lock=0 proven=0 mz=1 gs=0",
   "pair database v1=1 gate=110 lock=0 proven=1 mz=1 gs=0",
   "pair database v1=1 gate=110 lock=1 proven=- mz=1 gs=0",
   "pair database v1=1 gate=110 lock=1 proven=0 mz=1 gs=0",
   "pair database v1=1 gate=110 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=110 lock=0 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=110 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=000 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=001 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=010 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=011 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=100 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=101 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=111 lock=1 proven=1 mz=1 gs=0",
];

/**
 * Every leg the router lets past a gate (`may`), and every answer it keeps
 * the gate for (`keeps`), by the tables the answer read ({@link GATE_READS}).
 * The view leg is never let past a gate.
 */
// prettier-ignore
export const FROZEN_LEG_ROWS: readonly string[] = [
   // Own-gate keeping for a database rollup: the rollup leg past a gate,
   // kept only for an answer that read a database rollup.
   "may rollup mz=1 gs=0 g3=1",
   "keeps rollup read=database mz=1 gs=0 g3=1",
   // The served copy past a gate: an answer reading a database table.
   "may served mz=1 gs=0 g3=1",
   "keeps served read=database mz=1 gs=0 g3=1",
];
