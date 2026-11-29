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

// A `storage=` read carries the stored types of its gate columns, as the
// router lists them, and whether its column contract records every one of
// them exact (`gateExact`); exact unless the row's name says otherwise.
const exact = {
   gateColumnTypes: ["BIGINT", "VARCHAR"],
   gateColumnsExactRecorded: true,
};
const inexact = (type: string) => ({
   gateColumnTypes: [type],
   gateColumnsExactRecorded: false,
});
/** The tables each named read of a frozen row read. */
export const GATE_READS: Readonly<Record<string, readonly TableRead[]>> = {
   none: [],
   database: [{ tier: "database" as const }],
   storage: [{ tier: "storage" as const, ...exact }],
   mixed: [
      { tier: "database" as const },
      { tier: "storage" as const, ...exact },
   ],
   // A `storage=` table plan admitted past its own gate (own-gate keeping), alone,
   // beside a database one, and beside one it did not admit.
   own: [{ tier: "storage" as const, ownGateKept: true, ...exact }],
   own_database: [
      { tier: "database" as const },
      { tier: "storage" as const, ownGateKept: true, ...exact },
   ],
   own_storage: [
      { tier: "storage" as const, ownGateKept: true, ...exact },
      { tier: "storage" as const, ...exact },
   ],
   // A gate column stored as a float or a 128-bit
   // integer, or one whose type was not listed, keeps no answer under any
   // switch, on either tier.
   own_inexact: [
      {
         tier: "storage" as const,
         ownGateKept: true,
         ...inexact("DOUBLE"),
      },
   ],
   own_hugeint: [
      {
         tier: "storage" as const,
         ownGateKept: true,
         ...inexact("HUGEINT"),
      },
   ],
   own_unlisted: [{ tier: "storage" as const, ownGateKept: true }],
   // A gate column stored as a DuckDB DOUBLE that its build recorded
   // `gateExact` (a copy of a warehouse double compared as DuckDB compares
   // it): exact, kept as `own` is. One the build recorded not exact (a copy
   // of an exact number, of a 4-byte float, or a column it computed) is not.
   // (What a build records: column_contract.spec.ts and gate_policy.spec.ts.)
   own_binary64: [
      {
         tier: "storage" as const,
         ownGateKept: true,
         gateColumnTypes: ["DOUBLE"],
         gateColumnsExactRecorded: true,
      },
   ],
   own_double_of_decimal: [
      {
         tier: "storage" as const,
         ownGateKept: true,
         gateColumnTypes: ["DOUBLE"],
         gateColumnsExactRecorded: false,
      },
   ],
   own_double_of_float4: [
      {
         tier: "storage" as const,
         ownGateKept: true,
         gateColumnTypes: ["DOUBLE"],
         gateColumnsExactRecorded: false,
      },
   ],
   own_double_computed: [
      {
         tier: "storage" as const,
         ownGateKept: true,
         gateColumnTypes: ["DOUBLE"],
         gateColumnsExactRecorded: false,
      },
   ],
   database_inexact: [{ tier: "database" as const, ...inexact("DOUBLE") }],
   // A `storage=` table proven to hold only ungated rows (the ungated-rows rule),
   // alone, beside a database one, beside one admitted past its own
   // gate, and beside one proven neither way.
   ungated: [
      { tier: "storage" as const, holdsOnlyUngatedRows: true, ...exact },
   ],
   ungated_database: [
      { tier: "database" as const },
      { tier: "storage" as const, holdsOnlyUngatedRows: true, ...exact },
   ],
   ungated_own: [
      { tier: "storage" as const, ownGateKept: true, ...exact },
      { tier: "storage" as const, holdsOnlyUngatedRows: true, ...exact },
   ],
   ungated_storage: [
      { tier: "storage" as const, holdsOnlyUngatedRows: true, ...exact },
      { tier: "storage" as const, ...exact },
   ],
   // The entry point's gates are locks reading no column: alone, beside
   // a database table, beside a `storage=` one without the mark, and
   // with an inexact column listed anyway (never kept).
   locks: [
      {
         tier: "storage" as const,
         gatesReadNoColumn: true,
         gateColumnTypes: [],
         gateColumnsExactRecorded: true,
      },
   ],
   locks_database: [
      { tier: "database" as const },
      {
         tier: "storage" as const,
         gatesReadNoColumn: true,
         gateColumnTypes: [],
         gateColumnsExactRecorded: true,
      },
   ],
   locks_storage: [
      {
         tier: "storage" as const,
         gatesReadNoColumn: true,
         gateColumnTypes: [],
         gateColumnsExactRecorded: true,
      },
      { tier: "storage" as const, ...exact },
   ],
   locks_inexact: [
      {
         tier: "storage" as const,
         gatesReadNoColumn: true,
         ...inexact("DOUBLE"),
      },
   ],
   locks_unlisted: [{ tier: "storage" as const, gatesReadNoColumn: true }],
};

/**
 * Every table the policy keeps gates for.
 *
 * Rows added outside the review, by maintainer decision, for consistency
 * ahead of it: own-gate keeping, which serves a `#@ persist` database
 * table past its entry point's own row-level gate (`gate=110`), applies to a
 * database `#(materialize)` table (the `materialize database` and
 * `pair database` rows), and on the same conditions to a `storage=` table
 * (the `materialize storage`, `pair storage` and `persist storage` rows). The
 * `persist database` rows are plan's database `#@ persist` rule, decided here
 * rather than restated in plan. A database rollup over a base whose gates are
 * all its own (`gate=110`), each proven exact on the rollup (`proven=1`), is
 * kept the same way. Pending the review's sign-off: a rollup whose base gates
 * are all locks reading no row field (`lock=1`), own or inherited, on either
 * tier, and a `storage=` rollup keeping its base's own gates on the database
 * terms. The lock-only input (`lock=`) is enumerated: where a row was kept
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
   "persist storage v1=0 gate=110 proven=- mz=1 gs=0",
   "persist storage v1=0 gate=110 proven=0 mz=1 gs=0",
   "persist storage v1=0 gate=110 proven=1 mz=1 gs=0",
   "persist storage v1=1 gate=110 proven=- mz=1 gs=0",
   "persist storage v1=1 gate=110 proven=0 mz=1 gs=0",
   "persist storage v1=1 gate=110 proven=1 mz=1 gs=0",
   "materialize database v1=0 gate=110 proven=- mz=1 gs=0",
   "materialize database v1=0 gate=110 proven=0 mz=1 gs=0",
   "materialize database v1=0 gate=110 proven=1 mz=1 gs=0",
   "materialize database v1=1 gate=110 proven=- mz=1 gs=0",
   "materialize database v1=1 gate=110 proven=0 mz=1 gs=0",
   "materialize database v1=1 gate=110 proven=1 mz=1 gs=0",
   "materialize storage v1=0 gate=110 proven=- mz=1 gs=0",
   "materialize storage v1=0 gate=110 proven=0 mz=1 gs=0",
   "materialize storage v1=0 gate=110 proven=1 mz=1 gs=0",
   "materialize storage v1=1 gate=110 proven=- mz=1 gs=0",
   "materialize storage v1=1 gate=110 proven=0 mz=1 gs=0",
   "materialize storage v1=1 gate=110 proven=1 mz=1 gs=0",
   "pair database v1=0 gate=110 proven=- mz=1 gs=0",
   "pair database v1=0 gate=110 proven=0 mz=1 gs=0",
   "pair database v1=0 gate=110 proven=1 mz=1 gs=0",
   "pair database v1=1 gate=110 proven=- mz=1 gs=0",
   "pair database v1=1 gate=110 proven=0 mz=1 gs=0",
   "pair database v1=1 gate=110 proven=1 mz=1 gs=0",
   "pair storage v1=0 gate=110 proven=- mz=1 gs=0",
   "pair storage v1=0 gate=110 proven=0 mz=1 gs=0",
   "pair storage v1=0 gate=110 proven=1 mz=1 gs=0",
   "pair storage v1=1 gate=110 proven=- mz=1 gs=0",
   "pair storage v1=1 gate=110 proven=0 mz=1 gs=0",
   "pair storage v1=1 gate=110 proven=1 mz=1 gs=0",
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
   "persist storage v1=0 gate=110 lock=0 proven=- mz=1 gs=0",
   "persist storage v1=0 gate=110 lock=0 proven=0 mz=1 gs=0",
   "persist storage v1=0 gate=110 lock=0 proven=1 mz=1 gs=0",
   "persist storage v1=0 gate=110 lock=1 proven=- mz=1 gs=0",
   "persist storage v1=0 gate=110 lock=1 proven=0 mz=1 gs=0",
   "persist storage v1=0 gate=110 lock=1 proven=1 mz=1 gs=0",
   "persist storage v1=1 gate=110 lock=0 proven=- mz=1 gs=0",
   "persist storage v1=1 gate=110 lock=0 proven=0 mz=1 gs=0",
   "persist storage v1=1 gate=110 lock=0 proven=1 mz=1 gs=0",
   "persist storage v1=1 gate=110 lock=1 proven=- mz=1 gs=0",
   "persist storage v1=1 gate=110 lock=1 proven=0 mz=1 gs=0",
   "persist storage v1=1 gate=110 lock=1 proven=1 mz=1 gs=0",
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
   "materialize storage v1=0 gate=110 lock=0 proven=- mz=1 gs=0",
   "materialize storage v1=0 gate=110 lock=0 proven=0 mz=1 gs=0",
   "materialize storage v1=0 gate=110 lock=0 proven=1 mz=1 gs=0",
   "materialize storage v1=0 gate=110 lock=1 proven=- mz=1 gs=0",
   "materialize storage v1=0 gate=110 lock=1 proven=0 mz=1 gs=0",
   "materialize storage v1=0 gate=110 lock=1 proven=1 mz=1 gs=0",
   "materialize storage v1=1 gate=110 lock=0 proven=- mz=1 gs=0",
   "materialize storage v1=1 gate=110 lock=0 proven=0 mz=1 gs=0",
   "materialize storage v1=1 gate=110 lock=0 proven=1 mz=1 gs=0",
   "materialize storage v1=1 gate=110 lock=1 proven=- mz=1 gs=0",
   "materialize storage v1=1 gate=110 lock=1 proven=0 mz=1 gs=0",
   "materialize storage v1=1 gate=110 lock=1 proven=1 mz=1 gs=0",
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
   "pair storage v1=0 gate=110 lock=0 proven=- mz=1 gs=0",
   "pair storage v1=0 gate=110 lock=0 proven=0 mz=1 gs=0",
   "pair storage v1=0 gate=110 lock=0 proven=1 mz=1 gs=0",
   "pair storage v1=0 gate=110 lock=1 proven=- mz=1 gs=0",
   "pair storage v1=0 gate=110 lock=1 proven=0 mz=1 gs=0",
   "pair storage v1=0 gate=110 lock=1 proven=1 mz=1 gs=0",
   "pair storage v1=1 gate=110 lock=0 proven=- mz=1 gs=0",
   "pair storage v1=1 gate=110 lock=0 proven=0 mz=1 gs=0",
   "pair storage v1=1 gate=110 lock=0 proven=1 mz=1 gs=0",
   "pair storage v1=1 gate=110 lock=1 proven=- mz=1 gs=0",
   "pair storage v1=1 gate=110 lock=1 proven=0 mz=1 gs=0",
   "pair storage v1=1 gate=110 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=110 lock=0 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=110 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=000 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=001 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=010 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=011 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=100 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=101 lock=1 proven=1 mz=1 gs=0",
   "rollup database v1=0 gate=111 lock=1 proven=1 mz=1 gs=0",
   "rollup storage v1=0 gate=000 lock=1 proven=1 mz=1 gs=0",
   "rollup storage v1=0 gate=001 lock=1 proven=1 mz=1 gs=0",
   "rollup storage v1=0 gate=010 lock=1 proven=1 mz=1 gs=0",
   "rollup storage v1=0 gate=011 lock=1 proven=1 mz=1 gs=0",
   "rollup storage v1=0 gate=100 lock=1 proven=1 mz=1 gs=0",
   "rollup storage v1=0 gate=101 lock=1 proven=1 mz=1 gs=0",
   "rollup storage v1=0 gate=110 lock=1 proven=1 mz=1 gs=0",
   "rollup storage v1=0 gate=111 lock=1 proven=1 mz=1 gs=0",
   "rollup storage v1=0 gate=110 proven=1 mz=1 gs=0",
   "rollup storage v1=0 gate=110 lock=0 proven=1 mz=1 gs=0",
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
   // The served copy past a gate: an answer reading only gate-keeping
   // tables, database or `storage=` admitted past its own gate. A `storage=`
   // table plan did not admit keeps no answer (`read=own_storage`).
   "may served mz=1 gs=0 g3=1",
   "keeps served read=database mz=1 gs=0 g3=1",
   "keeps served read=own mz=1 gs=0 g3=1",
   "keeps served read=own_database mz=1 gs=0 g3=1",
   // Pending the security review's sign-off: an entry point whose gates are
   // locks reading no column (`gatesReadNoColumn`), on the rollup leg under
   // own-gate keeping alone, on any tier.
   "keeps rollup read=locks mz=1 gs=0 g3=1",
   "keeps rollup read=locks_database mz=1 gs=0 g3=1",
   // Pending the security review's sign-off: the rollup leg keeps an answer
   // that read a `storage=` rollup plan admitted past its base's own gates
   // (read=own, own_database); the router's comparison rules refuse the rest.
   "keeps rollup read=own mz=1 gs=0 g3=1",
   "keeps rollup read=own_database mz=1 gs=0 g3=1",
   // The ungated-rows rule: a served answer reading a `storage=` table proven
   // to hold only ungated rows keeps the gates, as one reading a database
   // table does, alone or beside a database table or a table admitted past
   // its own gate. Beside a `storage=` table proven neither way
   // (`read=ungated_storage`) it does not. Reviewed in the security review,
   // including the lock-gated join widening.
   "keeps served read=ungated mz=1 gs=0 g3=1",
   "keeps served read=ungated_database mz=1 gs=0 g3=1",
   "keeps served read=ungated_own mz=1 gs=0 g3=1",
   // The ungated-rows rule for a `storage=` rollup: a join branch over a
   // rollup of an ungated joined source, beside the query source's own table
   // in that destination. Needs the security review's sign-off.
   "keeps rollup read=ungated mz=1 gs=0 g3=1",
   "keeps rollup read=ungated_database mz=1 gs=0 g3=1",
   "keeps rollup read=ungated_own mz=1 gs=0 g3=1",
   // A gate column stored as a DuckDB DOUBLE its build recorded `gateExact`
   // is exact, kept as `own` is.
   "keeps served read=own_binary64 mz=1 gs=0 g3=1",
   "keeps rollup read=own_binary64 mz=1 gs=0 g3=1",
];
