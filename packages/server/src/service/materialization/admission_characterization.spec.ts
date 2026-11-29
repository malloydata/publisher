// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Characterization of read admission: whether a routed answer that read
 * stored tables is used, or declined and answered live, and why, for each
 * leg x table read x gate shape x switch. It drives the router's own
 * candidates (`variantsOf` and `routeQuery`) over a real author compile, so
 * every rule an answer passes today is in it at once: the gate policy
 * (`domain/gate_policy.ts`, through `domain/admission.ts`), the bind's
 * marks (`ownGateKept`, `holdsOnlyUngatedRows`), and query_serving's
 * exactness, zone, collation, composite and row-scope checks.
 *
 * This table is what a single pure `admitRead` must reproduce exactly. The
 * bind's marks are pinned at their own rule below it
 * (`keptTableAddresses`, OR over sharers; `ungatedTableAddresses`, AND over
 * every source at an address). The serve verdict's narrower question is
 * asked of the same rows in the last block, so where it and the router
 * disagree today is visible.
 *
 * `ADMISSION_DUMP=<file>` writes the observed table instead of comparing it.
 */

import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   type QueryMaterializer,
   SingleConnectionRuntime,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { installSettings } from "../../test_helpers/settings_env";
import { type ConsideredVariant, routeQuery } from "../query_router";
import { variantsOf } from "../query_serving";
import { type Binding, makeSnapshot, pin } from "./domain/binding";
import type { ColumnContract } from "./domain/column_contract";
import {
   readStringCapabilities,
   recordStringCapabilities,
} from "./serve/source_capability";
import {
   admitRead,
   keepsGatesWhenReadExact,
   type ReadFacts,
} from "./domain/admission";
import { gateColumnTypeExact, type TableRead } from "./domain/gate_policy";
import { keptTableAddresses, ungatedTableAddresses } from "./serve/bind";
import * as gateReads from "./serve/gate_reads";
import { type LegContext, makeLegs } from "./serve/leg";
import {
   type CollationLookup,
   collationLookup,
} from "./serve/admission_lookup";
import { ReadAdmission } from "./serve/read_admission";

const DUMP = process.env.ADMISSION_DUMP;
const dumped: Record<string, unknown> = {};

// ---------------------------------------------------------------------------
// The author's model: one source per gate shape, over the same columns.
// ---------------------------------------------------------------------------

const COLUMNS = `duckdb.sql("SELECT 1 AS id, 'east' AS region, CAST(1.5 AS DOUBLE) AS amount, TIMESTAMPTZ '2026-01-01 00:00:00+00' AS at")`;
const MODEL = `##! experimental { givens composite_sources }
given: N :: number
given: S :: string
given: FLAG :: boolean
given: ROLE :: string
source: base is ${COLUMNS} extend { dimension: late is region > 'M' }
source: open is base
source: scoped is base extend { where: amount > 1 }
source: scoped_str is base extend { where: region > 'M' }
#(access_filter) id = $N
source: num_gate is base
#(access_filter) region = $S
source: str_eq_gate is base
#(access_filter) region > $S
source: str_order_gate is base
#(access_filter) late = $FLAG
source: bool_over_str_gate is base
#(authorize) 'analyst' = $ROLE
source: lock_gate is base
#(access_filter) amount = $N
source: float_gate is base
#(access_filter) at > @2020-01-01
source: zoned_gate is base
#(access_filter) id = $N
source: composite_gate is compose(base, base)
`;

/**
 * The gate shapes, by the author source that has each. `str_order_gate`
 * (`region > $S`) and `zoned_gate` (`at > @2020-01-01`) cannot exist in a
 * real package: the access-filter grammar admits only `field = $GIVEN` and
 * `field in $GIVEN`, and refuses an ordering at load. They are kept here, as
 * this compile reads them without that check, to pin how admission judges an
 * ordering and a zoned column past a gate.
 */
const SHAPES = {
   "no gate": "open",
   "no gate, a where: on a float column": "scoped",
   "no gate, a where: ordering a string": "scoped_str",
   "row filter, number": "num_gate",
   "row filter, string equality": "str_eq_gate",
   "row filter, string ordering": "str_order_gate",
   "row filter, boolean over a string": "bool_over_str_gate",
   "lock only": "lock_gate",
   "row filter, float column": "float_gate",
   "row filter, zoned timestamp column": "zoned_gate",
   "row filter on a composite": "composite_gate",
} as const;
type Shape = keyof typeof SHAPES;
const GATED = (shape: Shape) => !shape.startsWith("no gate");

/** An author compile per collation of the author's instance. */
const authors: Record<"binary" | "nocase", SingleConnectionRuntime> =
   {} as never;
const connections: DuckDBConnection[] = [];
// Each author instance in a database file of its own: `:memory:` instances
// are shared across the process, so a `default_collation` set on one would
// reach every other spec's.
const dir = mkdtempSync(join(tmpdir(), "admission-"));
beforeAll(async () => {
   for (const collation of ["binary", "nocase"] as const) {
      const connection = new DuckDBConnection(
         "duckdb",
         join(dir, `${collation}.duckdb`),
      );
      connections.push(connection);
      if (collation === "nocase") {
         await connection.runSQL("SET default_collation = 'nocase'");
      }
      authors[collation] = new SingleConnectionRuntime({ connection });
      // What a bind reads for the model, for the lookups (shadow and lookup
      // admission).
      const materializer = authors[collation].loadModel(MODEL);
      recordStringCapabilities(
         authors[collation],
         await readStringCapabilities({
            modelDef: (await materializer.getModel())._modelDef,
            load: (q) => materializer.loadQuery(q),
            connection: async () => connection,
         }),
      );
   }
});
afterAll(async () => {
   for (const c of connections) await c.close();
   rmSync(dir, { recursive: true, force: true });
   if (DUMP) writeFileSync(DUMP, JSON.stringify(dumped, null, 3));
});

const authorOf = (
   source: string,
   collation: "binary" | "nocase" = "binary",
   query = "{ select: id }",
): QueryMaterializer =>
   authors[collation].loadModel(MODEL).loadQuery(`run: ${source} -> ${query}`);

// ---------------------------------------------------------------------------
// The tables an answer read, and the stored side's collation.
// ---------------------------------------------------------------------------

/** The stored table's columns: the zone and the float are stored as such. */
const SCHEMA = [
   { name: "id", type: "BIGINT" },
   { name: "region", type: "VARCHAR" },
   { name: "amount", type: "DOUBLE" },
   { name: "at", type: "TIMESTAMP WITH TIME ZONE" },
];

const table = (tier: "database" | "storage", extra: Partial<Binding> = {}) =>
   ({
      kind: "persist",
      tier,
      sourceName: "base",
      destinationName: tier === "storage" ? "lake" : "duckdb",
      virtualHandle: `addr-${tier}`,
      tablePath: `t_${tier}`,
      schema: SCHEMA,
      ...extra,
   }) as unknown as Binding;

const READS: Record<string, Binding[]> = {
   database: [table("database")],
   storage: [table("storage")],
   "storage, kept past its own gate": [table("storage", { ownGateKept: true })],
   "storage, holding only ungated rows": [
      table("storage", { holdsOnlyUngatedRows: true }),
   ],
};

/** An answer's runtime whose every stored table compares as `collation`. */
function storedRuntime(collation: "binary" | "nocase"): unknown {
   const connection = {
      runSQL: async (sql: string) => ({
         rows: /default_collation/.test(sql)
            ? [{ c: collation === "nocase" ? "nocase" : "" }]
            : /duckdb_tables\(\)/.test(sql)
              ? [{ sql: "CREATE TABLE t(c VARCHAR);", n: 0 }]
              : [],
      }),
   };
   return { connections: { lookupConnection: async () => connection } };
}

/** The tables' contracts, their strings stored as `storedCollation`. */
function contractsOf(args: {
   tables: Binding[];
   storedCollation?: "binary" | "nocase";
}): Map<string, ColumnContract> {
   const collation =
      (args.storedCollation ?? "binary") === "binary"
         ? "binary"
         : "duckdb:nocase";
   return new Map(
      args.tables.map((t) => [
         t.virtualHandle,
         {
            v: 1,
            dialect: "duckdb",
            columns: SCHEMA.map((c) => ({
               name: c.name,
               nativeType: c.type,
               collation: c.type === "VARCHAR" ? collation : null,
               compare: "exact" as const,
               // As a build records it (`deriveContract`): a `storage=`
               // column is exact by its type and the warehouse column it
               // copies (none here); a database column unless held as a
               // double.
               gateExact:
                  t.tier === "storage"
                     ? gateColumnTypeExact(c.type, undefined)
                     : !(t.retypedColumns ?? []).some(
                          (r) =>
                             r.name === c.name &&
                             !gateColumnTypeExact(r.type, undefined),
                       ),
            })),
         },
      ]),
   );
}

// ---------------------------------------------------------------------------
// One routed answer.
// ---------------------------------------------------------------------------

const LEGS = ["served", "rollup", "view", "query"] as const;
type Leg = (typeof LEGS)[number];

/** A leg host whose one leg answers with `tables` read. */
function legHost(
   leg: Leg,
   tables: Binding[],
   runnable: QueryMaterializer,
): LegContext {
   const answer = {
      runnable,
      graftScope: {},
      ...(tables[0] ? { binding: tables[0] } : {}),
   };
   switch (leg) {
      case "served":
         return {
            servedCopy: {
               hasBindings: () => true,
               loadQuery: async () => ({
                  runnable,
                  virtualMap: new Map(),
                  bindings: tables,
                  tablesRead: tables,
               }),
            },
         } as unknown as LegContext;
      case "rollup":
         return {
            rollupVariants: {
               attempt: async () => ({
                  ...answer,
                  rollupSourceName: "r",
                  bindings: tables,
                  ...(tables.some((t) => t.tier === "storage")
                     ? { virtualMap: new Map() }
                     : {}),
               }),
            },
         } as unknown as LegContext;
      case "view":
         return {
            persistedViews: {
               calledView: () => "v",
               attempt: async () => ({ ...answer, table: { sourceName: "v" } }),
            },
         } as unknown as LegContext;
      case "query":
         return {
            persistedQueries: {
               calledQuery: () => "q",
               attempt: async () => ({ ...answer, table: { sourceName: "q" } }),
            },
         } as unknown as LegContext;
   }
}

/** The router's outcome for one leg's answer, as a short string. */
async function routed(args: {
   leg: Leg;
   shape: Shape;
   tables: Binding[];
   authorCollation?: "binary" | "nocase";
   storedCollation?: "binary" | "nocase";
   /** The router cannot read what the gates and row scope read. */
   unreadable?: boolean;
   /** The caller's query after its source; `{ select: id }` when absent. */
   query?: string;
   /** Add a declined candidate's internal detail to the outcome. */
   withDetail?: boolean;
   /** How collation is judged; the real lookups when absent. */
   collation?: CollationLookup;
   /** Told each candidate the router skipped. */
   onSkipped?: (c: ConsideredVariant) => void;
}): Promise<string> {
   // Each stored table's contract, as its build would record its strings:
   // byte-wise, or under the stored side's collation.
   const pinned = pin(
      makeSnapshot(
         [],
         {},
         undefined,
         undefined,
         contractsOf({
            ...args,
            storedCollation: args.storedCollation ?? "binary",
         }),
      ),
      new Date(0),
   );
   const authorRunnable = authorOf(
      SHAPES[args.shape],
      args.authorCollation,
      args.query,
   );
   // The routed compile: the author's own query (so a composite resolves to
   // the same member), read through a runtime whose stored tables compare
   // as `storedCollation`.
   // A database table sits in its source's own warehouse: its instance is
   // the author's, so an author instance's collation is the stored side's
   // too (no deployment reads a database table on another instance).
   const storedCollation =
      args.storedCollation ??
      (args.tables.some((t) => t.tier === "database")
         ? args.authorCollation
         : undefined) ??
      "binary";
   const runnable = {
      runtime: storedRuntime(storedCollation),
      getPreparedQuery: () => authorRunnable.getPreparedQuery(),
   } as unknown as QueryMaterializer;
   const candidates = variantsOf(
      makeLegs(pinned, legHost(args.leg, args.tables, runnable)),
      {
         queryString: args.query
            ? `run: ${SHAPES[args.shape]} -> ${args.query}`
            : `run: ${SHAPES[args.shape]} -> v`,
         givens: undefined,
         authorRunnable,
      },
      pinned,
      {
         modelPath: "m.malloy",
         ...(args.collation ? { collation: args.collation } : {}),
      },
   );
   const unreadable = args.unreadable
      ? spyOn(gateReads, "gateReadsOfQuery").mockResolvedValue(undefined)
      : undefined;
   const decision = await routeQuery(
      candidates,
      async () => (GATED(args.shape) ? "entry_point" : false),
      { recordMetrics: false },
   ).finally(() => unreadable?.mockRestore());
   const c = decision.considered[0];
   if (c.outcome !== "used") args.onSkipped?.(c);
   if (c.outcome === "used") {
      return decision.served === "variant" && decision.pastEntryPointGate
         ? "used, past the gate"
         : "used";
   }
   return `skipped ${c.reason}${c.code ? ` (${c.code})` : ""}${
      args.withDetail && c.detail
         ? // The lookups name why a stored side is unknown; the probes do
           // not. Compared without it, so the table holds in every mode.
           `: ${c.detail.replace(/ collation \([^()]*\)$/, " collation")}`
         : ""
   }`;
}

/**
 * Run `fn` with the default settings, restoring them after. A deployment
 * runs with gated sources off; a pure rule is handed the switch directly.
 */
async function withDefaults<T>(fn: () => Promise<T>): Promise<T> {
   const { restore } = installSettings({});
   try {
      return await fn();
   } finally {
      restore();
   }
}

// ---------------------------------------------------------------------------
// The table: leg x table read, per gate shape and switch.
// ---------------------------------------------------------------------------

// "gated sources off" is the gate policy's G3 row (gate_policy.ts): past a
// gate, only a database table, or a `storage=` table kept past its own gate
// or holding only ungated rows, keeps the gates.
const SWITCHES = [
   ["gated sources off", false],
   ["gated sources on", true],
] as const;

/** shape -> switch -> "leg, table read" -> outcome. */
const ADMISSION: Record<string, Record<string, Record<string, string>>> = {
   "no gate": {
      "gated sources off": {
         "served, database": "used",
         "served, storage": "used",
         "served, storage, kept past its own gate": "used",
         "served, storage, holding only ungated rows": "used",
         "rollup, database": "used",
         "rollup, storage": "used",
         "rollup, storage, kept past its own gate": "used",
         "rollup, storage, holding only ungated rows": "used",
         "view, database": "used",
         "view, storage": "used",
         "view, storage, kept past its own gate": "used",
         "view, storage, holding only ungated rows": "used",
         "query, database": "used",
         "query, storage": "used",
         "query, storage, kept past its own gate": "used",
         "query, storage, holding only ungated rows": "used",
      },
      "gated sources on": {
         "served, database": "used",
         "served, storage": "used",
         "served, storage, kept past its own gate": "used",
         "served, storage, holding only ungated rows": "used",
         "rollup, database": "used",
         "rollup, storage": "used",
         "rollup, storage, kept past its own gate": "used",
         "rollup, storage, holding only ungated rows": "used",
         "view, database": "used",
         "view, storage": "used",
         "view, storage, kept past its own gate": "used",
         "view, storage, holding only ungated rows": "used",
         "query, database": "used",
         "query, storage": "used",
         "query, storage, kept past its own gate": "used",
         "query, storage, holding only ungated rows": "used",
      },
   },
   "no gate, a where: on a float column": {
      "gated sources off": {
         "served, database": "used",
         "served, storage":
            "skipped does_not_answer (served_copy_row_scope_inexact)",
         "served, storage, kept past its own gate":
            "skipped does_not_answer (served_copy_row_scope_inexact)",
         "served, storage, holding only ungated rows":
            "skipped does_not_answer (served_copy_row_scope_inexact)",
         "rollup, database": "used",
         "rollup, storage": "used",
         "rollup, storage, kept past its own gate": "used",
         "rollup, storage, holding only ungated rows": "used",
         "view, database": "used",
         "view, storage": "used",
         "view, storage, kept past its own gate": "used",
         "view, storage, holding only ungated rows": "used",
         "query, database": "used",
         "query, storage": "used",
         "query, storage, kept past its own gate": "used",
         "query, storage, holding only ungated rows": "used",
      },
      "gated sources on": {
         "served, database": "used",
         "served, storage":
            "skipped does_not_answer (served_copy_row_scope_inexact)",
         "served, storage, kept past its own gate":
            "skipped does_not_answer (served_copy_row_scope_inexact)",
         "served, storage, holding only ungated rows":
            "skipped does_not_answer (served_copy_row_scope_inexact)",
         "rollup, database": "used",
         "rollup, storage": "used",
         "rollup, storage, kept past its own gate": "used",
         "rollup, storage, holding only ungated rows": "used",
         "view, database": "used",
         "view, storage": "used",
         "view, storage, kept past its own gate": "used",
         "view, storage, holding only ungated rows": "used",
         "query, database": "used",
         "query, storage": "used",
         "query, storage, kept past its own gate": "used",
         "query, storage, holding only ungated rows": "used",
      },
   },
   "no gate, a where: ordering a string": {
      "gated sources off": {
         "served, database": "used",
         "served, storage": "used",
         "served, storage, kept past its own gate": "used",
         "served, storage, holding only ungated rows": "used",
         "rollup, database": "used",
         "rollup, storage": "used",
         "rollup, storage, kept past its own gate": "used",
         "rollup, storage, holding only ungated rows": "used",
         "view, database": "used",
         "view, storage": "used",
         "view, storage, kept past its own gate": "used",
         "view, storage, holding only ungated rows": "used",
         "query, database": "used",
         "query, storage": "used",
         "query, storage, kept past its own gate": "used",
         "query, storage, holding only ungated rows": "used",
      },
      "gated sources on": {
         "served, database": "used",
         "served, storage": "used",
         "served, storage, kept past its own gate": "used",
         "served, storage, holding only ungated rows": "used",
         "rollup, database": "used",
         "rollup, storage": "used",
         "rollup, storage, kept past its own gate": "used",
         "rollup, storage, holding only ungated rows": "used",
         "view, database": "used",
         "view, storage": "used",
         "view, storage, kept past its own gate": "used",
         "view, storage, holding only ungated rows": "used",
         "query, database": "used",
         "query, storage": "used",
         "query, storage, kept past its own gate": "used",
         "query, storage, holding only ungated rows": "used",
      },
   },
   "row filter, number": {
      "gated sources off": {
         "served, database": "used, past the gate",
         "served, storage": "skipped row_level_gate",
         "served, storage, kept past its own gate": "used, past the gate",
         "served, storage, holding only ungated rows": "used, past the gate",
         "rollup, database": "used, past the gate",
         "rollup, storage": "skipped row_level_gate",
         "rollup, storage, kept past its own gate": "used, past the gate",
         "rollup, storage, holding only ungated rows": "used, past the gate",
         "view, database": "skipped row_level_gate",
         "view, storage": "skipped row_level_gate",
         "view, storage, kept past its own gate": "skipped row_level_gate",
         "view, storage, holding only ungated rows": "skipped row_level_gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
      "gated sources on": {
         "served, database": "used, past the gate",
         "served, storage": "used, past the gate",
         "served, storage, kept past its own gate": "used, past the gate",
         "served, storage, holding only ungated rows": "used, past the gate",
         "rollup, database": "used, past the gate",
         "rollup, storage": "used, past the gate",
         "rollup, storage, kept past its own gate": "used, past the gate",
         "rollup, storage, holding only ungated rows": "used, past the gate",
         "view, database": "used, past the gate",
         "view, storage": "used, past the gate",
         "view, storage, kept past its own gate": "used, past the gate",
         "view, storage, holding only ungated rows": "used, past the gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
   },
   "row filter, string equality": {
      "gated sources off": {
         "served, database": "used, past the gate",
         "served, storage": "skipped row_level_gate",
         "served, storage, kept past its own gate": "used, past the gate",
         "served, storage, holding only ungated rows": "used, past the gate",
         "rollup, database": "used, past the gate",
         "rollup, storage": "skipped row_level_gate",
         "rollup, storage, kept past its own gate": "used, past the gate",
         "rollup, storage, holding only ungated rows": "used, past the gate",
         "view, database": "skipped row_level_gate",
         "view, storage": "skipped row_level_gate",
         "view, storage, kept past its own gate": "skipped row_level_gate",
         "view, storage, holding only ungated rows": "skipped row_level_gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
      "gated sources on": {
         "served, database": "used, past the gate",
         "served, storage": "used, past the gate",
         "served, storage, kept past its own gate": "used, past the gate",
         "served, storage, holding only ungated rows": "used, past the gate",
         "rollup, database": "used, past the gate",
         "rollup, storage": "used, past the gate",
         "rollup, storage, kept past its own gate": "used, past the gate",
         "rollup, storage, holding only ungated rows": "used, past the gate",
         "view, database": "used, past the gate",
         "view, storage": "used, past the gate",
         "view, storage, kept past its own gate": "used, past the gate",
         "view, storage, holding only ungated rows": "used, past the gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
   },
   "row filter, string ordering": {
      "gated sources off": {
         "served, database": "used, past the gate",
         "served, storage": "skipped row_level_gate",
         "served, storage, kept past its own gate": "used, past the gate",
         "served, storage, holding only ungated rows": "used, past the gate",
         "rollup, database": "used, past the gate",
         "rollup, storage": "skipped row_level_gate",
         "rollup, storage, kept past its own gate": "used, past the gate",
         "rollup, storage, holding only ungated rows": "used, past the gate",
         "view, database": "skipped row_level_gate",
         "view, storage": "skipped row_level_gate",
         "view, storage, kept past its own gate": "skipped row_level_gate",
         "view, storage, holding only ungated rows": "skipped row_level_gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
      "gated sources on": {
         "served, database": "used, past the gate",
         "served, storage": "used, past the gate",
         "served, storage, kept past its own gate": "used, past the gate",
         "served, storage, holding only ungated rows": "used, past the gate",
         "rollup, database": "used, past the gate",
         "rollup, storage": "used, past the gate",
         "rollup, storage, kept past its own gate": "used, past the gate",
         "rollup, storage, holding only ungated rows": "used, past the gate",
         "view, database": "used, past the gate",
         "view, storage": "used, past the gate",
         "view, storage, kept past its own gate": "used, past the gate",
         "view, storage, holding only ungated rows": "used, past the gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
   },
   "row filter, boolean over a string": {
      "gated sources off": {
         "served, database": "used, past the gate",
         "served, storage": "skipped row_level_gate",
         "served, storage, kept past its own gate": "used, past the gate",
         "served, storage, holding only ungated rows": "used, past the gate",
         "rollup, database": "used, past the gate",
         "rollup, storage": "skipped row_level_gate",
         "rollup, storage, kept past its own gate": "used, past the gate",
         "rollup, storage, holding only ungated rows": "used, past the gate",
         "view, database": "skipped row_level_gate",
         "view, storage": "skipped row_level_gate",
         "view, storage, kept past its own gate": "skipped row_level_gate",
         "view, storage, holding only ungated rows": "skipped row_level_gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
      "gated sources on": {
         "served, database": "used, past the gate",
         "served, storage": "used, past the gate",
         "served, storage, kept past its own gate": "used, past the gate",
         "served, storage, holding only ungated rows": "used, past the gate",
         "rollup, database": "used, past the gate",
         "rollup, storage": "used, past the gate",
         "rollup, storage, kept past its own gate": "used, past the gate",
         "rollup, storage, holding only ungated rows": "used, past the gate",
         "view, database": "used, past the gate",
         "view, storage": "used, past the gate",
         "view, storage, kept past its own gate": "used, past the gate",
         "view, storage, holding only ungated rows": "used, past the gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
   },
   "lock only": {
      "gated sources off": {
         "served, database": "used, past the gate",
         "served, storage": "skipped row_level_gate",
         "served, storage, kept past its own gate": "used, past the gate",
         "served, storage, holding only ungated rows": "used, past the gate",
         "rollup, database": "used, past the gate",
         "rollup, storage": "used, past the gate",
         "rollup, storage, kept past its own gate": "used, past the gate",
         "rollup, storage, holding only ungated rows": "used, past the gate",
         "view, database": "skipped row_level_gate",
         "view, storage": "skipped row_level_gate",
         "view, storage, kept past its own gate": "skipped row_level_gate",
         "view, storage, holding only ungated rows": "skipped row_level_gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
      "gated sources on": {
         "served, database": "used, past the gate",
         "served, storage": "used, past the gate",
         "served, storage, kept past its own gate": "used, past the gate",
         "served, storage, holding only ungated rows": "used, past the gate",
         "rollup, database": "used, past the gate",
         "rollup, storage": "used, past the gate",
         "rollup, storage, kept past its own gate": "used, past the gate",
         "rollup, storage, holding only ungated rows": "used, past the gate",
         "view, database": "used, past the gate",
         "view, storage": "used, past the gate",
         "view, storage, kept past its own gate": "used, past the gate",
         "view, storage, holding only ungated rows": "used, past the gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
   },
   "row filter, float column": {
      "gated sources off": {
         "served, database": "used, past the gate",
         "served, storage": "skipped row_level_gate",
         "served, storage, kept past its own gate": "skipped row_level_gate",
         "served, storage, holding only ungated rows": "skipped row_level_gate",
         "rollup, database": "used, past the gate",
         "rollup, storage": "skipped row_level_gate",
         "rollup, storage, kept past its own gate": "skipped row_level_gate",
         "rollup, storage, holding only ungated rows": "skipped row_level_gate",
         "view, database": "skipped row_level_gate",
         "view, storage": "skipped row_level_gate",
         "view, storage, kept past its own gate": "skipped row_level_gate",
         "view, storage, holding only ungated rows": "skipped row_level_gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
      "gated sources on": {
         "served, database": "used, past the gate",
         "served, storage": "skipped row_level_gate",
         "served, storage, kept past its own gate": "skipped row_level_gate",
         "served, storage, holding only ungated rows": "skipped row_level_gate",
         "rollup, database": "used, past the gate",
         "rollup, storage": "skipped row_level_gate",
         "rollup, storage, kept past its own gate": "skipped row_level_gate",
         "rollup, storage, holding only ungated rows": "skipped row_level_gate",
         "view, database": "used, past the gate",
         "view, storage": "skipped row_level_gate",
         "view, storage, kept past its own gate": "skipped row_level_gate",
         "view, storage, holding only ungated rows": "skipped row_level_gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
   },
   "row filter, zoned timestamp column": {
      "gated sources off": {
         "served, database": "used, past the gate",
         "served, storage": "skipped row_level_gate",
         "served, storage, kept past its own gate": "skipped row_level_gate",
         "served, storage, holding only ungated rows": "skipped row_level_gate",
         "rollup, database": "used, past the gate",
         "rollup, storage": "skipped row_level_gate",
         "rollup, storage, kept past its own gate": "skipped row_level_gate",
         "rollup, storage, holding only ungated rows": "skipped row_level_gate",
         "view, database": "skipped row_level_gate",
         "view, storage": "skipped row_level_gate",
         "view, storage, kept past its own gate": "skipped row_level_gate",
         "view, storage, holding only ungated rows": "skipped row_level_gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
      "gated sources on": {
         "served, database": "used, past the gate",
         "served, storage": "skipped row_level_gate",
         "served, storage, kept past its own gate": "skipped row_level_gate",
         "served, storage, holding only ungated rows": "skipped row_level_gate",
         "rollup, database": "used, past the gate",
         "rollup, storage": "skipped row_level_gate",
         "rollup, storage, kept past its own gate": "skipped row_level_gate",
         "rollup, storage, holding only ungated rows": "skipped row_level_gate",
         "view, database": "used, past the gate",
         "view, storage": "skipped row_level_gate",
         "view, storage, kept past its own gate": "skipped row_level_gate",
         "view, storage, holding only ungated rows": "skipped row_level_gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
   },
   "row filter on a composite": {
      "gated sources off": {
         "served, database": "skipped row_level_gate",
         "served, storage": "skipped row_level_gate",
         "served, storage, kept past its own gate": "skipped row_level_gate",
         "served, storage, holding only ungated rows": "skipped row_level_gate",
         "rollup, database": "skipped row_level_gate",
         "rollup, storage": "skipped row_level_gate",
         "rollup, storage, kept past its own gate": "skipped row_level_gate",
         "rollup, storage, holding only ungated rows": "skipped row_level_gate",
         "view, database": "skipped row_level_gate",
         "view, storage": "skipped row_level_gate",
         "view, storage, kept past its own gate": "skipped row_level_gate",
         "view, storage, holding only ungated rows": "skipped row_level_gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
      "gated sources on": {
         "served, database": "skipped row_level_gate",
         "served, storage": "skipped row_level_gate",
         "served, storage, kept past its own gate": "skipped row_level_gate",
         "served, storage, holding only ungated rows": "skipped row_level_gate",
         "rollup, database": "skipped row_level_gate",
         "rollup, storage": "skipped row_level_gate",
         "rollup, storage, kept past its own gate": "skipped row_level_gate",
         "rollup, storage, holding only ungated rows": "skipped row_level_gate",
         "view, database": "skipped row_level_gate",
         "view, storage": "skipped row_level_gate",
         "view, storage, kept past its own gate": "skipped row_level_gate",
         "view, storage, holding only ungated rows": "skipped row_level_gate",
         "query, database": "skipped row_level_gate",
         "query, storage": "skipped row_level_gate",
         "query, storage, kept past its own gate": "skipped row_level_gate",
         "query, storage, holding only ungated rows": "skipped row_level_gate",
      },
   },
};

// The router reads the deployment's switch, which keeps gated sources off.
describe("read admission at the router, per leg, table read and gate shape", () => {
   for (const shape of Object.keys(SHAPES) as Shape[]) {
      for (const [switchLabel] of SWITCHES.filter(([, on]) => !on)) {
         it(`${shape}, ${switchLabel}`, async () => {
            const rows: Record<string, string> = {};
            await withDefaults(async () => {
               for (const leg of LEGS) {
                  for (const [read, tables] of Object.entries(READS)) {
                     rows[`${leg}, ${read}`] = await routed({
                        leg,
                        shape,
                        tables,
                     });
                  }
               }
            });
            if (DUMP) {
               ((dumped.admission ??= {}) as Record<string, unknown>)[
                  `${shape} | ${switchLabel}`
               ] = rows;
            } else {
               expect(rows).toEqual(ADMISSION[shape]?.[switchLabel] ?? {});
            }
         });
      }
   }
});

/** shape -> "where the collation is not binary, table read" -> outcome, served leg, gated sources off. */
const COLLATION: Record<string, Record<string, string>> = {
   "row filter, number": {
      "author instance nocase, database": "used, past the gate",
      "author instance nocase, storage, kept past its own gate":
         "used, past the gate",
      "stored table nocase, database": "used, past the gate",
      "stored table nocase, storage, kept past its own gate":
         "used, past the gate",
   },
   "row filter, string equality": {
      "author instance nocase, database": "skipped row_level_gate",
      "author instance nocase, storage, kept past its own gate":
         "skipped row_level_gate",
      "stored table nocase, database": "skipped row_level_gate",
      "stored table nocase, storage, kept past its own gate":
         "skipped row_level_gate",
   },
   "row filter, string ordering": {
      "author instance nocase, database": "skipped row_level_gate",
      "author instance nocase, storage, kept past its own gate":
         "skipped row_level_gate",
      "stored table nocase, database": "skipped row_level_gate",
      "stored table nocase, storage, kept past its own gate":
         "skipped row_level_gate",
   },
   // A gate on a boolean computed by ordering a string is judged as the
   // string gates above are: both collation probes run.
   "row filter, boolean over a string": {
      "author instance nocase, database": "skipped row_level_gate",
      "author instance nocase, storage, kept past its own gate":
         "skipped row_level_gate",
      "stored table nocase, database": "skipped row_level_gate",
      "stored table nocase, storage, kept past its own gate":
         "skipped row_level_gate",
   },
   "no gate, a where: on a float column": {
      "author instance nocase, database": "used",
      "author instance nocase, storage, kept past its own gate":
         "skipped does_not_answer (served_copy_row_scope_inexact)",
      "stored table nocase, database": "used",
      "stored table nocase, storage, kept past its own gate":
         "skipped does_not_answer (served_copy_row_scope_inexact)",
   },
   // An ungated scope on a database table is judged by the stored side's
   // collation too, whatever its columns' types.
   "no gate, a where: ordering a string": {
      "author instance nocase, database":
         "skipped does_not_answer (served_copy_row_scope_comparison)",
      "author instance nocase, storage, kept past its own gate":
         "skipped does_not_answer (served_copy_row_scope_comparison)",
      "stored table nocase, database":
         "skipped does_not_answer (served_copy_row_scope_comparison)",
      "stored table nocase, storage, kept past its own gate":
         "skipped does_not_answer (served_copy_row_scope_comparison)",
   },
};

describe("read admission under a collation that is not binary (served leg, gated sources off)", () => {
   const shapes: Shape[] = [
      "row filter, number",
      "row filter, string equality",
      "row filter, string ordering",
      "row filter, boolean over a string",
      "no gate, a where: on a float column",
      "no gate, a where: ordering a string",
   ];
   for (const shape of shapes) {
      it(shape, async () => {
         const rows: Record<string, string> = {};
         await withDefaults(async () => {
            for (const [where, collations] of [
               ["author instance nocase", { authorCollation: "nocase" }],
               ["stored table nocase", { storedCollation: "nocase" }],
            ] as const) {
               for (const read of [
                  "database",
                  "storage, kept past its own gate",
               ]) {
                  rows[`${where}, ${read}`] = await routed({
                     leg: "served",
                     shape,
                     tables: READS[read],
                     ...collations,
                  });
               }
            }
         });
         if (DUMP) {
            ((dumped.collation ??= {}) as Record<string, unknown>)[shape] =
               rows;
         } else {
            expect(rows).toEqual(COLLATION[shape] ?? {});
         }
      });
   }
});

/**
 * The row scope's and the gate's two fail-closed inputs, on no gate, a
 * `where:` on `amount`, and a row filter on `id` (past the gate): a database
 * table whose columns moved since its build (`retypedColumns`, so their
 * stored types are listed and judged, admitRead's `columnsListed`), and a
 * compile whose gate and scope reads cannot be listed (admitRead's
 * `reads === undefined`).
 */
const MOVED_READS: Record<string, Binding[]> = {
   database: [table("database")],
   "database, amount moved to a float": [
      table("database", {
         retypedColumns: [{ name: "amount", type: "DOUBLE" }],
      }),
   ],
   "database, id moved to a float": [
      table("database", { retypedColumns: [{ name: "id", type: "DOUBLE" }] }),
   ],
   storage: [table("storage")],
};

/** The columns each shape's gates and row scope read, by name. */
const READ_COLUMNS: Partial<Record<Shape, string[]>> = {
   "no gate": [],
   "no gate, a where: on a float column": ["amount"],
   "row filter, number": ["id"],
};

/** shape -> "reads, leg, table read" -> outcome, gated sources off. */
const ROW_SCOPE: Record<string, Record<string, string>> = {
   "no gate": {
      "readable, served, database": "used",
      "readable, served, database, amount moved to a float": "used",
      "readable, served, database, id moved to a float": "used",
      "readable, served, storage": "used",
      "readable, rollup, database": "used",
      "readable, rollup, database, amount moved to a float": "used",
      "readable, rollup, database, id moved to a float": "used",
      "readable, rollup, storage": "used",
      "unreadable, served, database": "used",
      "unreadable, served, database, amount moved to a float":
         "skipped does_not_answer (served_copy_row_scope_inexact)",
      "unreadable, served, database, id moved to a float":
         "skipped does_not_answer (served_copy_row_scope_inexact)",
      "unreadable, served, storage":
         "skipped does_not_answer (served_copy_row_scope_inexact)",
      "unreadable, rollup, database": "used",
      "unreadable, rollup, database, amount moved to a float": "used",
      "unreadable, rollup, database, id moved to a float": "used",
      "unreadable, rollup, storage":
         "skipped does_not_answer (rollup_row_scope_comparison)",
   },
   "no gate, a where: on a float column": {
      "readable, served, database": "used",
      "readable, served, database, amount moved to a float":
         "skipped does_not_answer (served_copy_row_scope_inexact)",
      "readable, served, database, id moved to a float": "used",
      "readable, served, storage":
         "skipped does_not_answer (served_copy_row_scope_inexact)",
      "readable, rollup, database": "used",
      "readable, rollup, database, amount moved to a float": "used",
      "readable, rollup, database, id moved to a float": "used",
      "readable, rollup, storage": "used",
      "unreadable, served, database": "used",
      "unreadable, served, database, amount moved to a float":
         "skipped does_not_answer (served_copy_row_scope_inexact)",
      "unreadable, served, database, id moved to a float":
         "skipped does_not_answer (served_copy_row_scope_inexact)",
      "unreadable, served, storage":
         "skipped does_not_answer (served_copy_row_scope_inexact)",
      "unreadable, rollup, database": "used",
      "unreadable, rollup, database, amount moved to a float": "used",
      "unreadable, rollup, database, id moved to a float": "used",
      "unreadable, rollup, storage":
         "skipped does_not_answer (rollup_row_scope_comparison)",
   },
   "row filter, number": {
      "readable, served, database": "used, past the gate",
      "readable, served, database, amount moved to a float":
         "used, past the gate",
      "readable, served, database, id moved to a float":
         "skipped row_level_gate",
      "readable, served, storage": "skipped row_level_gate",
      "readable, rollup, database": "used, past the gate",
      "readable, rollup, database, amount moved to a float":
         "used, past the gate",
      "readable, rollup, database, id moved to a float":
         "skipped row_level_gate",
      "readable, rollup, storage": "skipped row_level_gate",
      "unreadable, served, database": "used, past the gate",
      "unreadable, served, database, amount moved to a float":
         "skipped does_not_answer (served_copy_row_scope_inexact)",
      "unreadable, served, database, id moved to a float":
         "skipped does_not_answer (served_copy_row_scope_inexact)",
      "unreadable, served, storage":
         "skipped does_not_answer (served_copy_row_scope_inexact)",
      "unreadable, rollup, database": "used, past the gate",
      "unreadable, rollup, database, amount moved to a float":
         "skipped row_level_gate",
      "unreadable, rollup, database, id moved to a float":
         "skipped row_level_gate",
      "unreadable, rollup, storage":
         "skipped does_not_answer (rollup_row_scope_comparison)",
   },
};

describe("read admission over moved columns and unreadable reads, gated sources off", () => {
   for (const shape of Object.keys(READ_COLUMNS) as Shape[]) {
      it(shape, async () => {
         const rows: Record<string, string> = {};
         await withDefaults(async () => {
            for (const unreadable of [false, true]) {
               for (const leg of ["served", "rollup"] as const) {
                  for (const [read, tables] of Object.entries(MOVED_READS)) {
                     rows[
                        `${unreadable ? "unreadable" : "readable"}, ${leg}, ${read}`
                     ] = await routed({ leg, shape, tables, unreadable });
                  }
               }
            }
         });
         if (DUMP) {
            ((dumped.rowScope ??= {}) as Record<string, unknown>)[shape] = rows;
         } else {
            expect(rows).toEqual(ROW_SCOPE[shape] ?? {});
         }
      });
   }
});

/**
 * The caller's own query filters (`where:` in the query, not the source),
 * judged against each table an answer read: what the router decides per leg,
 * table read and collation, with the internal detail the decline carries.
 * Source `open` (no gate, no scope), gated sources off.
 */
const QUERY_FILTERS: Record<string, Record<string, string>> = {
   "a number filter": {
      "binary, served, database": "used",
      "binary, served, storage": "used",
      "binary, rollup, database": "used",
      "binary, rollup, storage": "used",
      "binary, view, database": "used",
      "binary, view, storage": "used",
      "binary, query, database": "used",
      "binary, query, storage": "used",
      "author instance nocase, served, database": "used",
      "author instance nocase, served, storage": "used",
      "author instance nocase, rollup, database": "used",
      "author instance nocase, rollup, storage": "used",
      "author instance nocase, view, database": "used",
      "author instance nocase, view, storage": "used",
      "author instance nocase, query, database": "used",
      "author instance nocase, query, storage": "used",
      "stored table nocase, served, database": "used",
      "stored table nocase, served, storage": "used",
      "stored table nocase, rollup, database": "used",
      "stored table nocase, rollup, storage": "used",
      "stored table nocase, view, database": "used",
      "stored table nocase, view, storage": "used",
      "stored table nocase, query, database": "used",
      "stored table nocase, query, storage": "used",
   },
   "a string equality filter": {
      "binary, served, database": "used",
      "binary, served, storage": "used",
      "binary, rollup, database": "used",
      "binary, rollup, storage": "used",
      "binary, view, database": "used",
      "binary, view, storage": "used",
      "binary, query, database": "used",
      "binary, query, storage": "used",
      "author instance nocase, served, database":
         "skipped does_not_answer (served_copy_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "author instance nocase, served, storage":
         "skipped does_not_answer (served_copy_filter_comparison): the query filters on a column a stored table does not compare as its source does: an instance that compares strings under a collation",
      "author instance nocase, rollup, database":
         "skipped does_not_answer (rollup_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "author instance nocase, rollup, storage":
         "skipped does_not_answer (rollup_filter_comparison): the query filters on a column a stored table does not compare as its source does: an instance that compares strings under a collation",
      "author instance nocase, view, database":
         "skipped does_not_answer (view_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "author instance nocase, view, storage":
         "skipped does_not_answer (view_filter_comparison): the query filters on a column a stored table does not compare as its source does: an instance that compares strings under a collation",
      "author instance nocase, query, database":
         "skipped does_not_answer (query_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "author instance nocase, query, storage":
         "skipped does_not_answer (query_filter_comparison): the query filters on a column a stored table does not compare as its source does: an instance that compares strings under a collation",
      "stored table nocase, served, database":
         "skipped does_not_answer (served_copy_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "stored table nocase, served, storage":
         "skipped does_not_answer (served_copy_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "stored table nocase, rollup, database":
         "skipped does_not_answer (rollup_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "stored table nocase, rollup, storage":
         "skipped does_not_answer (rollup_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "stored table nocase, view, database":
         "skipped does_not_answer (view_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "stored table nocase, view, storage":
         "skipped does_not_answer (view_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "stored table nocase, query, database":
         "skipped does_not_answer (query_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "stored table nocase, query, storage":
         "skipped does_not_answer (query_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
   },
   "a string ordering filter": {
      "binary, served, database": "used",
      "binary, served, storage": "used",
      "binary, rollup, database": "used",
      "binary, rollup, storage": "used",
      "binary, view, database": "used",
      "binary, view, storage": "used",
      "binary, query, database": "used",
      "binary, query, storage": "used",
      "author instance nocase, served, database":
         "skipped does_not_answer (served_copy_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "author instance nocase, served, storage":
         "skipped does_not_answer (served_copy_filter_comparison): the query filters on a column a stored table does not compare as its source does: an instance that compares strings under a collation",
      "author instance nocase, rollup, database":
         "skipped does_not_answer (rollup_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "author instance nocase, rollup, storage":
         "skipped does_not_answer (rollup_filter_comparison): the query filters on a column a stored table does not compare as its source does: an instance that compares strings under a collation",
      "author instance nocase, view, database":
         "skipped does_not_answer (view_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "author instance nocase, view, storage":
         "skipped does_not_answer (view_filter_comparison): the query filters on a column a stored table does not compare as its source does: an instance that compares strings under a collation",
      "author instance nocase, query, database":
         "skipped does_not_answer (query_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "author instance nocase, query, storage":
         "skipped does_not_answer (query_filter_comparison): the query filters on a column a stored table does not compare as its source does: an instance that compares strings under a collation",
      "stored table nocase, served, database":
         "skipped does_not_answer (served_copy_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "stored table nocase, served, storage":
         "skipped does_not_answer (served_copy_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "stored table nocase, rollup, database":
         "skipped does_not_answer (rollup_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "stored table nocase, rollup, storage":
         "skipped does_not_answer (rollup_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "stored table nocase, view, database":
         "skipped does_not_answer (view_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "stored table nocase, view, storage":
         "skipped does_not_answer (view_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "stored table nocase, query, database":
         "skipped does_not_answer (query_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
      "stored table nocase, query, storage":
         "skipped does_not_answer (query_filter_comparison): the query filters on a column a stored table does not compare as its source does: a stored table compares strings under a unknown collation",
   },
};

const FILTERS = {
   "a number filter": "{ where: id = 1; select: id }",
   "a string equality filter": "{ where: region = 'east'; select: id }",
   "a string ordering filter": "{ where: region > 'M'; select: id }",
} as const;

describe("the caller's query filters, per leg, table read and collation", () => {
   for (const [filter, query] of Object.entries(FILTERS)) {
      it(filter, async () => {
         const rows: Record<string, string> = {};
         await withDefaults(async () => {
            for (const [where, collations] of [
               ["binary", {}],
               ["author instance nocase", { authorCollation: "nocase" }],
               ["stored table nocase", { storedCollation: "nocase" }],
            ] as const) {
               for (const leg of LEGS) {
                  for (const read of ["database", "storage"]) {
                     rows[`${where}, ${leg}, ${read}`] = await routed({
                        leg,
                        shape: "no gate",
                        tables: READS[read],
                        query,
                        withDetail: true,
                        ...collations,
                     });
                  }
               }
            }
         });
         if (DUMP) {
            ((dumped.queryFilters ??= {}) as Record<string, unknown>)[filter] =
               rows;
         } else {
            expect(rows).toEqual(QUERY_FILTERS[filter] ?? {});
         }
      });
   }
});

/**
 * What the caller is told of an admission decline (the path report's
 * `detail`): fixed text per reason, in the caller's terms, never a column,
 * connection, table or field name, whatever the probes' own detail quotes.
 */
describe("an admission decline's caller detail names nothing of the fixture", () => {
   const FIXED = new Set([
      "the query carries a gate or reads a given, and reads a table stored as of its build",
      "the query's source scopes its rows by a column a stored table does not hold exactly",
      "the query's source scopes its rows by a column a stored table does not compare as its source does",
      "the query filters on a column a stored table does not compare as its source does",
      "the result orders or groups by a string a stored table does not compare as its source does",
   ]);
   // Columns, sources, connections, destinations, table paths, addresses.
   const NAMES =
      /\b(id|region|amount|at|base|open|duckdb|lake|t_database|t_storage|addr-database|addr-storage|nocase)\b/;
   const ADMISSION_CODE =
      /_(as_of_build_access|row_scope_inexact|row_scope_comparison|filter_comparison|result_order_comparison)$/;

   it("for every leg, table read, collation, filter, ordering and row scope", async () => {
      const skipped: ConsideredVariant[] = [];
      const onSkipped = (c: ConsideredVariant) => skipped.push(c);
      await withDefaults(async () => {
         for (const collations of [
            { authorCollation: "nocase" },
            { storedCollation: "nocase" },
         ] as const) {
            for (const leg of LEGS) {
               for (const read of Object.keys(READS)) {
                  for (const query of [
                     FILTERS["a string equality filter"],
                     FILTERS["a string ordering filter"],
                     "{ group_by: region; order_by: region }",
                  ]) {
                     await routed({
                        leg,
                        shape: "no gate",
                        tables: READS[read],
                        query,
                        onSkipped,
                        ...collations,
                     });
                  }
                  for (const shape of [
                     "no gate, a where: on a float column",
                     "no gate, a where: ordering a string",
                  ] as Shape[]) {
                     await routed({
                        leg,
                        shape,
                        tables: READS[read],
                        onSkipped,
                        ...collations,
                     });
                  }
               }
            }
         }
      });
      const declined = skipped.filter((c) => ADMISSION_CODE.test(c.code ?? ""));
      // Every admission reason but the as-of-build one is reached here.
      expect(
         new Set(declined.map((c) => c.code!.replace(/^[a-z]+_(copy_)?/, ""))),
      ).toEqual(
         new Set([
            "row_scope_inexact",
            "row_scope_comparison",
            "filter_comparison",
            "result_order_comparison",
         ]),
      );
      for (const c of declined) {
         expect(FIXED.has(c.callerDetail ?? "")).toBe(true);
         expect(c.callerDetail).not.toMatch(NAMES);
      }
   });
});

/**
 * What the router reads of each gate shape's author compile today: the
 * gates' and row scope's reads (`gateReadsOfQuery`), as admission uses them.
 */
const SHAPE_READS: Record<string, unknown> = {
   "no gate": {
      scoped: false,
      gated: false,
      unresolved: false,
      comparesNoString: true,
      equalityOnly: true,
      columns: [],
   },
   "no gate, a where: on a float column": {
      scoped: true,
      gated: false,
      unresolved: false,
      comparesNoString: true,
      equalityOnly: true,
      columns: [["amount"]],
   },
   "no gate, a where: ordering a string": {
      scoped: true,
      gated: false,
      unresolved: false,
      comparesNoString: false,
      equalityOnly: false,
      columns: [["region"]],
   },
   "row filter, number": {
      scoped: false,
      gated: true,
      unresolved: false,
      comparesNoString: true,
      equalityOnly: true,
      columns: [["id"]],
   },
   "row filter, string equality": {
      scoped: false,
      gated: true,
      unresolved: false,
      comparesNoString: false,
      equalityOnly: true,
      columns: [["region"]],
   },
   "row filter, string ordering": {
      scoped: false,
      gated: true,
      unresolved: false,
      comparesNoString: false,
      equalityOnly: true,
      columns: [["region"]],
   },
   "row filter, boolean over a string": {
      scoped: false,
      gated: true,
      unresolved: false,
      comparesNoString: false,
      equalityOnly: false,
      columns: [["late", "region"]],
   },
   "lock only": {
      scoped: false,
      gated: true,
      unresolved: false,
      comparesNoString: true,
      equalityOnly: true,
      columns: [],
   },
   "row filter, float column": {
      scoped: false,
      gated: true,
      unresolved: false,
      comparesNoString: true,
      equalityOnly: true,
      columns: [["amount"]],
   },
   "row filter, zoned timestamp column": {
      scoped: false,
      gated: true,
      unresolved: false,
      comparesNoString: true,
      equalityOnly: true,
      columns: [["at"]],
   },
   "row filter on a composite": {
      scoped: false,
      gated: true,
      unresolved: false,
      comparesNoString: false,
      equalityOnly: false,
      columns: [],
   },
};

describe("what the router reads of each gate shape", () => {
   it("per shape", async () => {
      const rows: Record<string, unknown> = {};
      for (const shape of Object.keys(SHAPES) as Shape[]) {
         const reads = await gateReads.gateReadsOfQuery(
            authorOf(SHAPES[shape]),
         );
         rows[shape] =
            reads === undefined
               ? "unread"
               : {
                    scoped: reads.scoped,
                    gated: reads.gated,
                    unresolved: reads.unresolved,
                    comparesNoString: reads.comparesNoString,
                    equalityOnly: reads.equalityOnly,
                    columns: reads.columns.map((c) => [...c]),
                 };
      }
      if (DUMP) dumped.shapeReads = rows;
      else expect(rows).toEqual(SHAPE_READS);
   });
});

describe("the bind's admission marks", () => {
   it("marks a table kept past its own gate when ANY source stored at its address is (OR over sharers)", () => {
      const address = { a: "x", b: "x", c: "y" } as Record<string, string>;
      expect([...keptTableAddresses(["a"], (id) => address[id])]).toEqual([
         "x",
      ]);
      expect(
         [...keptTableAddresses(["a", "c"], (id) => address[id])].sort(),
      ).toEqual(["x", "y"]);
      expect([...keptTableAddresses(undefined, (id) => address[id])]).toEqual(
         [],
      );
      // A source with no address marks nothing.
      expect([...keptTableAddresses(["z"], (id) => address[id])]).toEqual([]);
   });

   it("marks a table as holding only ungated rows when EVERY source the plan stores at its address is (AND over sources)", () => {
      const sources = {
         a: { sourceEntityId: "x" },
         b: { sourceEntityId: "x" },
         c: { sourceEntityId: "y" },
         d: {},
      };
      expect(
         [...ungatedTableAddresses(["a", "b", "c"], sources)].sort(),
      ).toEqual(["x", "y"]);
      // One gated (or unread) sharer keeps the address out.
      expect([...ungatedTableAddresses(["a", "c"], sources)]).toEqual(["y"]);
      expect([...ungatedTableAddresses(undefined, sources)]).toEqual([]);
   });
});

/**
 * The serve verdict's question (`serve_verdicts.ts` `keepsGate`, through
 * admission's `keepsGatesWhenReadExact`), asked of one source's own table
 * as it asks it: the gate policy and the zone rule over the table's tier,
 * marks and gate column types, with none of the router's per-query
 * collation, composite or row-scope checks. A `storage=` table whose gate
 * column is stored zoned is reported as not keeping the gate, as the router
 * declines the same read (`row filter, zoned timestamp column`).
 */
const VERDICT: Record<string, Record<string, boolean>> = {
   "gated sources off": {
      "database, number gate column": true,
      "database, float gate column": true,
      "database, zoned gate column": true,
      "database, string gate column": true,
      "storage, number gate column": false,
      "storage, float gate column": false,
      "storage, zoned gate column": false,
      "storage, string gate column": false,
      "storage, kept past its own gate, number gate column": true,
      "storage, kept past its own gate, float gate column": false,
      "storage, kept past its own gate, zoned gate column": false,
      "storage, kept past its own gate, string gate column": true,
      "storage, holding only ungated rows, number gate column": true,
      "storage, holding only ungated rows, float gate column": false,
      "storage, holding only ungated rows, zoned gate column": false,
      "storage, holding only ungated rows, string gate column": true,
   },
   "gated sources on": {
      "database, number gate column": true,
      "database, float gate column": true,
      "database, zoned gate column": true,
      "database, string gate column": true,
      "storage, number gate column": true,
      "storage, float gate column": false,
      "storage, zoned gate column": false,
      "storage, string gate column": true,
      "storage, kept past its own gate, number gate column": true,
      "storage, kept past its own gate, float gate column": false,
      "storage, kept past its own gate, zoned gate column": false,
      "storage, kept past its own gate, string gate column": true,
      "storage, holding only ungated rows, number gate column": true,
      "storage, holding only ungated rows, float gate column": false,
      "storage, holding only ungated rows, zoned gate column": false,
      "storage, holding only ungated rows, string gate column": true,
   },
};

describe("the serve verdict's narrower question, for the same tables", () => {
   for (const [switchLabel, gatedSources] of SWITCHES) {
      it(switchLabel, () => {
         const rows: Record<string, boolean> = {};
         for (const [read, [t]] of Object.entries(READS)) {
            for (const [columns, types] of [
               ["number gate column", ["BIGINT"]],
               ["float gate column", ["DOUBLE"]],
               ["zoned gate column", ["TIMESTAMP WITH TIME ZONE"]],
               ["string gate column", ["VARCHAR"]],
            ] as const) {
               rows[`${read}, ${columns}`] = keepsGatesWhenReadExact(
                  "served",
                  [
                     {
                        tier: t.tier,
                        ownGateKept:
                           t.tier === "storage" && t.ownGateKept === true,
                        holdsOnlyUngatedRows:
                           t.tier === "storage" &&
                           t.holdsOnlyUngatedRows === true,
                        ...(t.tier === "storage"
                           ? { gateColumnTypes: [...types] }
                           : {}),
                     },
                  ],
                  { materialize: true, gatedSources },
               );
            }
         }
         if (DUMP) {
            ((dumped.verdict ??= {}) as Record<string, unknown>)[switchLabel] =
               rows;
         } else {
            expect(rows).toEqual(VERDICT[switchLabel] ?? {});
         }
      });
   }
});

// ---------------------------------------------------------------------------
// The pure core: admitRead reproduces both tables above from the facts.
// ---------------------------------------------------------------------------

/**
 * What the router gathers for each gate shape, the probes' answers aside:
 * whether the entry point is gated, a composite row filter, a row scope,
 * the stored types of the columns its gates and scope read (from SCHEMA),
 * whether they read no column at all (a lock), and whether they compare a
 * string (which a collation that is not binary refuses).
 */
const SHAPE_FACTS: Record<
   Shape,
   {
      composite?: true;
      scoped?: true;
      types: string[];
      readsNoColumn?: true;
      comparesString?: true;
   }
> = {
   "no gate": { types: [], readsNoColumn: true },
   "no gate, a where: on a float column": { scoped: true, types: ["DOUBLE"] },
   "no gate, a where: ordering a string": {
      scoped: true,
      types: ["VARCHAR"],
      comparesString: true,
   },
   "row filter, number": { types: ["BIGINT"] },
   "row filter, string equality": { types: ["VARCHAR"], comparesString: true },
   "row filter, string ordering": { types: ["VARCHAR"], comparesString: true },
   "row filter, boolean over a string": {
      types: ["VARCHAR"],
      comparesString: true,
   },
   "lock only": { types: [], readsNoColumn: true },
   "row filter, float column": { types: ["DOUBLE"] },
   "row filter, zoned timestamp column": {
      types: ["TIMESTAMP WITH TIME ZONE"],
   },
   "row filter on a composite": { composite: true, types: ["BIGINT"] },
};

/**
 * The facts {@link SHAPE_FACTS} writes by hand for one row: the tables
 * as the router judges them, and what it knows of the query.
 */
function handFacts(args: {
   shape: Shape;
   tables: Binding[];
   authorCollation?: "binary" | "nocase";
   storedCollation?: "binary" | "nocase";
}): { tables: TableRead[]; facts: ReadFacts } {
   const f = SHAPE_FACTS[args.shape];
   const gated = GATED(args.shape);
   const tables: TableRead[] = args.tables.map((t) => ({
      tier: t.tier,
      ...(t.ownGateKept ? { ownGateKept: true } : {}),
      ...(t.holdsOnlyUngatedRows ? { holdsOnlyUngatedRows: true } : {}),
      ...(t.tier === "storage"
         ? {
              gateColumnTypes: f.types,
              ...(f.readsNoColumn ? { gatesReadNoColumn: true } : {}),
           }
         : {}),
   }));
   const refusal = (collation: "binary" | "nocase" | undefined) =>
      collation === "nocase" && f.comparesString
         ? "compares under a collation that is not binary"
         : undefined;
   const facts: ReadFacts = {
      pastEntryPointGate: gated,
      compositeRowFilter: f.composite === true,
      reads: { scoped: f.scoped === true, gated },
      columnsListed: tables.some((t) => t.tier === "storage"),
      probes: {
         scope: {
            source: { refusal: refusal(args.authorCollation) },
            // A database table is on the author's instance (see routed).
            stored: {
               refusal: refusal(
                  args.storedCollation ??
                     (args.tables.some((t) => t.tier === "database")
                        ? args.authorCollation
                        : undefined),
               ),
            },
         },
      },
   };
   return { tables, facts };
}

/** The router's outcome for an answer admission declined on `leg` for `reason`. */
function declinedAs(leg: Leg, reason: string): string {
   const prefix = leg === "served" ? "served_copy" : leg;
   const suffix =
      reason === "query_filter_comparison" ? "filter_comparison" : reason;
   return `skipped does_not_answer (${prefix}_${suffix})`;
}

/** admitRead's verdict for one row, written as the router's outcome reads. */
function admitted(args: {
   leg: Leg;
   shape: Shape;
   tables: Binding[];
   gatedSources: boolean;
   authorCollation?: "binary" | "nocase";
   storedCollation?: "binary" | "nocase";
}): string {
   const { tables, facts } = handFacts(args);
   const verdict = admitRead(args.leg, tables, facts, {
      materialize: true,
      gatedSources: args.gatedSources,
   });
   if (verdict.admit === "needs_probe") return "needs a probe";
   if (verdict.admit) {
      return verdict.pastEntryPointGate ? "used, past the gate" : "used";
   }
   if (verdict.reason === "row_level_gate") return "skipped row_level_gate";
   return declinedAs(args.leg, verdict.reason);
}

/**
 * admitRead's verdict for one row of {@link ROW_SCOPE}, from what the router
 * gathers there: a moved database column is judged by the type it holds now
 * (only a scoped one while the reads can be listed, every one when they
 * cannot), and so is listed (`columnsListed`); unreadable reads leave a
 * `storage=` table's scope columns unproven, and the source side's collation
 * probe, which cannot tell what is compared, refuses.
 */
function admittedOverMoves(args: {
   leg: "served" | "rollup";
   shape: Shape;
   tables: Binding[];
   unreadable: boolean;
}): string {
   const read = READ_COLUMNS[args.shape] ?? [];
   const gated = GATED(args.shape);
   const typeOf = (name: string) =>
      SCHEMA.find((c) => c.name === name)?.type ?? "";
   const tables: TableRead[] = args.tables.map((t) => {
      if (t.tier === "storage") {
         return args.unreadable
            ? { tier: "storage" }
            : {
                 tier: "storage",
                 gateColumnTypes: read.map(typeOf),
                 ...(read.length === 0 ? { gatesReadNoColumn: true } : {}),
              };
      }
      const moved = t.retypedColumns ?? [];
      if (moved.length === 0) return { tier: "database" };
      return {
         tier: "database",
         gateColumnTypes: moved
            .filter((c) => args.unreadable || read.includes(c.name))
            .map((c) => c.type),
      };
   });
   const facts: ReadFacts = {
      pastEntryPointGate: gated,
      compositeRowFilter: false,
      reads: args.unreadable
         ? undefined
         : { scoped: !gated && read.length > 0, gated },
      columnsListed: tables.some(
         (t) => t.tier === "storage" || t.gateColumnTypes !== undefined,
      ),
      probes: {
         scope: {
            source: {
               refusal: args.unreadable
                  ? "what the scope compares cannot be read"
                  : undefined,
            },
            stored: { refusal: undefined },
         },
      },
   };
   const verdict = admitRead(args.leg, tables, facts, {
      materialize: true,
      gatedSources: false,
   });
   if (verdict.admit === "needs_probe") return "needs a probe";
   if (verdict.admit) {
      return verdict.pastEntryPointGate ? "used, past the gate" : "used";
   }
   if (verdict.reason === "row_level_gate") return "skipped row_level_gate";
   return declinedAs(args.leg, verdict.reason);
}

describe("admitRead reproduces the router's admission", () => {
   it("for every leg, table read, gate shape and switch", () => {
      for (const shape of Object.keys(SHAPES) as Shape[]) {
         for (const [switchLabel, gatedSources] of SWITCHES) {
            const rows: Record<string, string> = {};
            for (const leg of LEGS) {
               for (const [read, tables] of Object.entries(READS)) {
                  rows[`${leg}, ${read}`] = admitted({
                     leg,
                     shape,
                     tables,
                     gatedSources,
                  });
               }
            }
            expect({ shape, switchLabel, rows }).toEqual({
               shape,
               switchLabel,
               rows: ADMISSION[shape][switchLabel],
            });
         }
      }
   });

   it("under a collation that is not binary", () => {
      for (const [shape, expected] of Object.entries(COLLATION)) {
         const rows: Record<string, string> = {};
         for (const [where, collations] of [
            ["author instance nocase", { authorCollation: "nocase" }],
            ["stored table nocase", { storedCollation: "nocase" }],
         ] as const) {
            for (const read of [
               "database",
               "storage, kept past its own gate",
            ]) {
               rows[`${where}, ${read}`] = admitted({
                  leg: "served",
                  shape: shape as Shape,
                  tables: READS[read],
                  gatedSources: false,
                  ...collations,
               });
            }
         }
         expect({ shape, rows }).toEqual({ shape, rows: expected });
      }
   });

   it("over moved columns and unreadable reads", () => {
      for (const [shape, expected] of Object.entries(ROW_SCOPE)) {
         const rows: Record<string, string> = {};
         for (const unreadable of [false, true]) {
            for (const leg of ["served", "rollup"] as const) {
               for (const [read, tables] of Object.entries(MOVED_READS)) {
                  rows[
                     `${unreadable ? "unreadable" : "readable"}, ${leg}, ${read}`
                  ] = admittedOverMoves({
                     leg,
                     shape: shape as Shape,
                     tables,
                     unreadable,
                  });
               }
            }
         }
         expect({ shape, rows }).toEqual({ shape, rows: expected });
      }
   });
});

/**
 * The facts above are written by hand; the router gathers its own, through
 * the admission shell, from the author's compile and each answer. They must
 * be the same facts, or the table above proves nothing about the router.
 * Every probe answers binary here (a fake port), so only the probes asked
 * differ between rows, and the verdicts must agree.
 */
describe("the admission shell gathers the facts admitRead is held to", () => {
   const probeAll: CollationLookup = {
      sourceRefusal: async () => undefined,
      storedRefusal: async () => undefined,
   };
   for (const [switchLabel, gatedSources] of SWITCHES) {
      it(switchLabel, async () => {
         await withDefaults(async () => {
            for (const shape of Object.keys(SHAPES) as Shape[]) {
               for (const leg of LEGS) {
                  for (const [read, bindings] of Object.entries(READS)) {
                     // Each table's contract, as its build records it.
                     const pinned = pin(
                        makeSnapshot(
                           [],
                           {},
                           undefined,
                           undefined,
                           contractsOf({ tables: bindings }),
                        ),
                        new Date(0),
                     );
                     const authorRunnable = authorOf(SHAPES[shape]);
                     const query = {
                        queryString: `run: ${SHAPES[shape]} -> v`,
                        givens: undefined,
                        authorRunnable,
                     };
                     const [made] = makeLegs(
                        pinned,
                        legHost(leg, bindings, authorRunnable),
                     ).filter((l) => l.kind === leg);
                     const answer = await made.attempt(query, pinned);
                     const gathered = await new ReadAdmission(
                        query,
                        { materialize: true, gatedSources },
                        pinned.snapshot,
                        probeAll,
                     ).decide(leg, answer, GATED(shape));
                     const hand = handFacts({ shape, tables: bindings });
                     const row = `${shape} | ${leg}, ${read}`;
                     // The row scope's facts are read for the legs that
                     // re-apply one.
                     if (leg === "served" || leg === "rollup") {
                        expect({ row, reads: gathered.facts.reads }).toEqual({
                           row,
                           reads: hand.facts.reads,
                        });
                     }
                     expect({
                        row,
                        composite: gathered.facts.compositeRowFilter,
                        columnsListed: gathered.facts.columnsListed,
                        tables: judgedOf(
                           gathered.tables,
                           shape === "row filter on a composite",
                        ),
                     }).toEqual({
                        row,
                        composite: hand.facts.compositeRowFilter,
                        columnsListed: hand.facts.columnsListed,
                        tables: judgedOf(
                           hand.tables,
                           shape === "row filter on a composite",
                        ),
                     });
                     const verdict = admitRead(leg, hand.tables, hand.facts, {
                        materialize: true,
                        gatedSources,
                     });
                     expect({
                        row,
                        verdict: gathered.verdict as unknown,
                     }).toEqual({ row, verdict });
                  }
               }
            }
         });
      });
   }
});

/**
 * A judged table as admission reads it. A composite's gate reads no column
 * the walk lists (its row filter is declined before any column is judged),
 * so its hand-written column types are not compared.
 */
function judgedOf(tables: readonly TableRead[], composite = false): unknown[] {
   return tables.map((t) => ({
      tier: t.tier,
      ownGateKept: t.ownGateKept === true,
      holdsOnlyUngatedRows: t.holdsOnlyUngatedRows === true,
      ...(composite
         ? {}
         : {
              gateColumnTypes: t.gateColumnTypes,
              gatesReadNoColumn: t.gatesReadNoColumn === true,
           }),
   }));
}

/**
 * Each probe runs at most once per answer: asking about one answer before
 * the gate and again past it reuses the probes' answers, so a routed query
 * never runs one probe twice (the router before the admission shell ran each
 * at most once per rule).
 */
describe("the collation probes run at most once per answer", () => {
   it("for every leg, table read, gate shape, filter and collation", async () => {
      const repeated: string[] = [];
      await withDefaults(async () => {
         for (const shape of Object.keys(SHAPES) as Shape[]) {
            for (const query of [
               undefined,
               ...Object.values(FILTERS),
               "{ group_by: region; order_by: region }",
            ]) {
               for (const collations of [
                  {},
                  { authorCollation: "nocase" as const },
                  { storedCollation: "nocase" as const },
               ]) {
                  for (const leg of LEGS) {
                     for (const [read, tables] of Object.entries(READS)) {
                        const seen = new Set<string>();
                        const ids = new Map<unknown, number>();
                        const idOf = (o: unknown) => {
                           if (!ids.has(o)) ids.set(o, ids.size + 1);
                           return ids.get(o)!;
                        };
                        const count = (side: string, a: object) => {
                           const args = a as {
                              reads?: unknown;
                              tables?: unknown;
                           };
                           const k = `${side}:${idOf(args.reads)}:${idOf(args.tables)}`;
                           if (seen.has(k)) {
                              repeated.push(
                                 `${shape} | ${query ?? "-"} | ${JSON.stringify(collations)} | ${leg}, ${read} | ${side}`,
                              );
                           }
                           seen.add(k);
                        };
                        const probe: CollationLookup = {
                           sourceRefusal: (a) => {
                              count("source", a);
                              return collationLookup.sourceRefusal(a);
                           },
                           storedRefusal: (a) => {
                              count("stored", a);
                              return collationLookup.storedRefusal(a);
                           },
                        };
                        await routed({
                           leg,
                           shape,
                           tables,
                           collation: probe,
                           ...(query ? { query } : {}),
                           ...collations,
                        });
                     }
                  }
               }
            }
         }
      });
      expect(repeated).toEqual([]);
   }, 300_000);
});
