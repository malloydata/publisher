// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How a read-admission decline is reported today, characterized end to end
 * through the router's candidates (`variantsOf`, `routeQuery`): for each leg
 * and each reason `admitRead` declines an answer for, the leg decline code
 * the router records, the tables it names, and the public reason the path
 * report and `publisher_query_route_total{reason}` carry. Only admission's
 * own decision is stubbed (`ReadAdmission.decide`); everything after it is
 * the code that ships.
 *
 * Each admission decline has its own code on each leg, before the gate and
 * past it alike: an access or row-scope decline reads `ROW_LEVEL_GATE`, a
 * filter or result-order decline `COMPARISON_SEMANTICS`, and every one on
 * the served copy `NOT_SERVED` with candidate code `served_copy`. Past an
 * entry-point gate, only a gate the answer does not keep is the router's
 * `row_level_gate`.
 */

import type { QueryMaterializer } from "@malloydata/malloy";
import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   type Mock,
   spyOn,
} from "bun:test";
import { resetMaterializationTelemetryForTesting } from "../../materialization_metrics";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../test_helpers/metrics_harness";
import { variantsOf } from "../query/query_serving";
import { type ConsideredVariant, routeQuery } from "../query/query_router";
import type { ComparisonDecline } from "./domain/admission";
import type { Pinned } from "./domain/binding";
import { declineOfCode } from "./domain/leg_decline";
import type { Leg, LegAnswer, LegKind, QueryFacts } from "./serve/leg";
import { ReadAdmission } from "./serve/read_admission";

/** Every reason `admitRead` declines an answer for, but the gate's own. */
const DECLINES = [
   "as_of_build_access",
   "row_scope_inexact",
   "row_scope_comparison",
   "query_filter_comparison",
   "result_order_comparison",
] as const;
type Decline = (typeof DECLINES)[number];

const LEGS: readonly LegKind[] = ["served", "rollup", "view", "query"];

/** The tables a decision names: the answer's, its filters', its result's. */
const TABLES = [{ tier: "storage", virtualHandle: "all_tables" }];
const FILTER_TABLES = [{ tier: "storage", virtualHandle: "filter_tables" }];
const RESULT_TABLES = [{ tier: "storage", virtualHandle: "result_tables" }];

let harness: MetricsHarness;
let decide: Mock<ReadAdmission["decide"]>;

beforeEach(async () => {
   harness = await startMetricsHarness();
   resetMaterializationTelemetryForTesting();
});

afterEach(async () => {
   decide?.mockRestore();
   resetMaterializationTelemetryForTesting();
   await harness.shutdown();
});

/**
 * Admission decides `before` for the answer's own read, and `past` for the
 * read past an entry-point gate.
 */
function stubDecision(
   before: Decline | "admit" | "row_level_gate",
   past: Decline | "admit" | "row_level_gate" = "admit",
   comparison?: ComparisonDecline,
): void {
   decide = spyOn(ReadAdmission.prototype, "decide").mockImplementation(
      async (_leg, _answer, pastEntryPointGate) => {
         const pick = pastEntryPointGate ? past : before;
         return {
            verdict:
               pick === "admit"
                  ? { admit: true, pastEntryPointGate }
                  : {
                       admit: false,
                       reason: pick,
                       detail: `detail: ${pick}`,
                       ...(comparison ? { comparison } : {}),
                    },
            facts: {} as never,
            tables: TABLES as never,
            filterTables: FILTER_TABLES as never,
            resultTables: RESULT_TABLES as never,
         };
      },
   ) as unknown as Mock<ReadAdmission["decide"]>;
}

function legOf(kind: LegKind): Leg {
   return {
      kind,
      applies: () => true,
      attempt: async () =>
         ({
            runnable: {} as QueryMaterializer,
            tablesRead: [],
         }) as unknown as LegAnswer,
   };
}

const FACTS: QueryFacts = {
   queryString: "run: s -> v",
   givens: undefined,
   authorRunnable: {} as QueryMaterializer,
};
const PINNED = { snapshot: {} } as unknown as Pinned;

/** The one candidate the router considered for `kind`, under `veto`. */
async function route(
   kind: LegKind,
   veto: boolean | "entry_point",
): Promise<{ considered: ConsideredVariant; served: string }> {
   const decision = await routeQuery(
      variantsOf([legOf(kind)], FACTS, PINNED, { modelPath: "m.malloy" }),
      async () => veto,
   );
   expect(decision.considered).toHaveLength(1);
   return { considered: decision.considered[0], served: decision.served };
}

/** The route metric's reason label for `kind`'s one skipped candidate. */
async function metricReason(kind: LegKind): Promise<string | undefined> {
   const points = await harness.collectAttributes(
      "publisher_query_route_total",
   );
   const skipped = points.filter(
      (p) => p.leg === kind && p.outcome === "skipped",
   );
   expect(skipped).toHaveLength(1);
   return skipped[0].reason as string | undefined;
}

/** The public reason the path report gives a skipped candidate. */
function pathReason(c: ConsideredVariant): string | undefined {
   return c.reason === "row_level_gate"
      ? "ROW_LEVEL_GATE"
      : declineOfCode(c.code)?.reason;
}

/** What a decline on `leg` names: the tables admission declined, by reason. */
function declinedTables(leg: LegKind, reason: Decline): string[] | undefined {
   if (leg === "view" || leg === "query") return undefined;
   return [
      reason === "query_filter_comparison"
         ? "filter_tables"
         : reason === "result_order_comparison"
           ? "result_tables"
           : "all_tables",
   ];
}

/** Each leg's code for each admission decline. */
const CODE: Record<LegKind, Record<Decline, string>> = {
   served: {
      as_of_build_access: "served_copy_as_of_build_access",
      row_scope_inexact: "served_copy_row_scope_inexact",
      row_scope_comparison: "served_copy_row_scope_comparison",
      query_filter_comparison: "served_copy_filter_comparison",
      result_order_comparison: "served_copy_result_order_comparison",
   },
   rollup: {
      as_of_build_access: "rollup_as_of_build_access",
      row_scope_inexact: "rollup_row_scope_inexact",
      row_scope_comparison: "rollup_row_scope_comparison",
      query_filter_comparison: "rollup_filter_comparison",
      result_order_comparison: "rollup_result_order_comparison",
   },
   view: {
      as_of_build_access: "view_as_of_build_access",
      row_scope_inexact: "view_row_scope_inexact",
      row_scope_comparison: "view_row_scope_comparison",
      query_filter_comparison: "view_filter_comparison",
      result_order_comparison: "view_result_order_comparison",
   },
   query: {
      as_of_build_access: "query_as_of_build_access",
      row_scope_inexact: "query_row_scope_inexact",
      row_scope_comparison: "query_row_scope_comparison",
      query_filter_comparison: "query_filter_comparison",
      result_order_comparison: "query_result_order_comparison",
   },
};
/**
 * The caller detail per decline: fixed text, never admission's own detail
 * (`detail: <reason>` here), which stays internal.
 */
const CALLER_DETAIL: Record<Decline, string> = {
   as_of_build_access:
      "the query carries a gate or reads a given, and reads a table stored as of its build",
   row_scope_inexact:
      "the query's source scopes its rows by a column a stored table does not hold exactly",
   row_scope_comparison:
      "the query's source scopes its rows by a column a stored table does not compare as its source does",
   query_filter_comparison:
      "the query filters on a column a stored table does not compare as its source does",
   result_order_comparison:
      "the result orders or groups by a string a stored table does not compare as its source does",
};
/** Each leg's gate decline, for a gate verdict on the answer's own read. */
const GATE_CODE: Record<LegKind, string> = {
   served: "served_copy_row_level_gate",
   rollup: "rollup_row_level_gate",
   view: "view_row_level_gate",
   query: "query_row_level_gate",
};
/**
 * The public reason: the served copy's documented `NOT_SERVED`; elsewhere
 * `ROW_LEVEL_GATE` for an access or row-scope decline, and
 * `COMPARISON_SEMANTICS` for a filter or result-order decline.
 */
function reasonOf(leg: LegKind, decline: Decline): string {
   if (leg === "served") return "NOT_SERVED";
   return decline === "query_filter_comparison" ||
      decline === "result_order_comparison"
      ? "COMPARISON_SEMANTICS"
      : "ROW_LEVEL_GATE";
}

describe("an admission decline before the gate", () => {
   const rows = LEGS.flatMap((leg) =>
      DECLINES.map((reason) => [leg, reason] as const),
   );

   it.each(rows)("%s leg, %s: its own code", async (leg, reason) => {
      stubDecision(reason);
      const { considered, served } = await route(leg, false);
      expect(served).toBe("live");
      expect({
         outcome: considered.outcome,
         reason: considered.reason,
         code: considered.code,
         callerDetail: considered.callerDetail,
         detail: considered.detail,
         tableIds: considered.tableIds,
         public: pathReason(considered),
      }).toEqual({
         outcome: "skipped",
         reason: "does_not_answer",
         code: CODE[leg][reason],
         callerDetail: CALLER_DETAIL[reason],
         detail: `detail: ${reason}`,
         tableIds: declinedTables(leg, reason),
         public: reasonOf(leg, reason),
      });
      expect(await metricReason(leg)).toBe(reasonOf(leg, reason));
   });

   it.each(DECLINES)(
      "names the served leg's %s decline by the serve verdict's candidate code",
      (reason) => {
         expect(declineOfCode(CODE.served[reason])).toEqual({
            reason: "NOT_SERVED",
            code: "served_copy",
         });
      },
   );

   // Fail closed: `admitRead` returns no gate verdict before the gate today,
   // but if it did, the answer is declined as the leg's gate, not used.
   it.each(LEGS)(
      "%s leg: a gate verdict before the gate declines the leg, which answers live",
      async (leg) => {
         stubDecision("row_level_gate");
         const { considered, served } = await route(leg, false);
         expect(served).toBe("live");
         expect({
            outcome: considered.outcome,
            reason: considered.reason,
            code: considered.code,
            public: pathReason(considered),
         }).toEqual({
            outcome: "skipped",
            reason: "does_not_answer",
            code: GATE_CODE[leg],
            public: "ROW_LEVEL_GATE",
         });
         expect(await metricReason(leg)).toBe("ROW_LEVEL_GATE");
      },
   );
});

describe("a comparison decline's account, through the router", () => {
   const COMPARISON: ComparisonDecline = {
      field: "customer.region",
      compare: "none",
      why: "collation_mismatch",
   };
   const NAMED: Partial<Record<Decline, string>> = {
      row_scope_comparison:
         "the query's source scopes its rows by `customer.region`, which a stored table does not compare as its source does: its source compares the string under a collation the stored table does not keep",
      query_filter_comparison:
         "the query filters on `customer.region`, which a stored table does not compare as its source does: its source compares the string under a collation the stored table does not keep",
      result_order_comparison:
         "the result orders or groups by `customer.region`, which a stored table does not compare as its source does: its source compares the string under a collation the stored table does not keep",
   };
   const rows = LEGS.flatMap((leg) =>
      (Object.keys(NAMED) as Decline[]).map((reason) => [leg, reason] as const),
   );

   it.each(rows)(
      "%s leg, %s: carries the comparison, and names its field in the caller's detail",
      async (leg, reason) => {
         stubDecision(reason, "admit", COMPARISON);
         const { considered } = await route(leg, false);
         expect({
            code: considered.code,
            comparison: considered.comparison,
            callerDetail: considered.callerDetail,
         }).toEqual({
            code: CODE[leg][reason],
            comparison: COMPARISON,
            callerDetail: NAMED[reason],
         });
      },
   );

   it("says why with no field when the decline is not about one", async () => {
      stubDecision("query_filter_comparison", "admit", {
         compare: "none",
         why: "caller_collate",
      });
      const { considered } = await route("served", false);
      expect(considered.callerDetail).toBe(
         "the query filters on a column a stored table does not compare as its source does: the query's own SQL sets a collation",
      );
   });
});

describe("an admission decline past an entry-point gate", () => {
   const rows = (["served", "rollup"] as const).flatMap((leg) =>
      DECLINES.map((reason) => [leg, reason] as const),
   );

   it.each(rows)(
      "%s leg, %s past the gate: its own code and reason",
      async (leg, reason) => {
         stubDecision("admit", reason);
         const { considered, served } = await route(leg, "entry_point");
         expect(served).toBe("live");
         expect({
            outcome: considered.outcome,
            reason: considered.reason,
            code: considered.code,
            callerDetail: considered.callerDetail,
            detail: considered.detail,
            tableIds: considered.tableIds,
            public: pathReason(considered),
         }).toEqual({
            outcome: "skipped",
            reason: "does_not_answer",
            code: CODE[leg][reason],
            callerDetail: CALLER_DETAIL[reason],
            detail: `detail: ${reason}`,
            tableIds: declinedTables(leg, reason),
            public: reasonOf(leg, reason),
         });
         expect(await metricReason(leg)).toBe(reasonOf(leg, reason));
      },
   );

   it.each(["served", "rollup"] as const)(
      "%s leg, a gate the answer does not keep past the gate: ROW_LEVEL_GATE",
      async (leg) => {
         stubDecision("admit", "row_level_gate");
         const { considered, served } = await route(leg, "entry_point");
         expect(served).toBe("live");
         expect(considered).toEqual({
            kind: leg,
            outcome: "skipped",
            reason: "row_level_gate",
         });
         expect(pathReason(considered)).toBe("ROW_LEVEL_GATE");
         expect(await metricReason(leg)).toBe("ROW_LEVEL_GATE");
      },
   );

   it.each(["served", "rollup"] as const)(
      "%s leg, admitted past the gate: used, past the entry point's gate",
      async (leg) => {
         stubDecision("admit", "admit");
         const decision = await routeQuery(
            variantsOf([legOf(leg)], FACTS, PINNED, { modelPath: "m.malloy" }),
            async () => "entry_point",
         );
         expect(decision.served).toBe("variant");
         expect(
            decision.served === "variant" && decision.pastEntryPointGate,
         ).toBe(true);
      },
   );

   it.each(["view", "query"] as const)(
      "%s leg: never tried past the gate, reported ROW_LEVEL_GATE before admission is asked",
      async (leg) => {
         stubDecision("admit", "admit");
         const { considered } = await route(leg, "entry_point");
         expect(considered).toEqual({
            kind: leg,
            outcome: "skipped",
            reason: "row_level_gate",
         });
         expect(decide).not.toHaveBeenCalled();
         expect(await metricReason(leg)).toBe("ROW_LEVEL_GATE");
      },
   );

   it.each(LEGS)(
      "%s leg under a whole-query veto: skipped ROW_LEVEL_GATE, admission never asked",
      async (leg) => {
         stubDecision("admit", "admit");
         const { considered } = await route(leg, true);
         expect(considered.reason).toBe("row_level_gate");
         expect(decide).not.toHaveBeenCalled();
      },
   );

   it.each(["served", "rollup"] as const)(
      "%s leg: a decline on the answer's own read, under the gate, keeps its own code",
      async (leg) => {
         stubDecision("row_scope_comparison", "admit");
         const { considered } = await route(leg, "entry_point");
         expect(considered.code).toBe(CODE[leg].row_scope_comparison);
         expect(pathReason(considered)).toBe(
            reasonOf(leg, "row_scope_comparison"),
         );
      },
   );
});
