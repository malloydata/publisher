// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Golden access records, one per decision path: the whole record one query
 * emits through `withAccessRecord` around `Model.runQuery`, minus the
 * timing. Each golden pins what an auditor reads off the line (decision,
 * gates, outcome, status, the fields read with their classes), so a refactor
 * of the governance path that changes any of it fails here by name.
 *
 * The caller-declared golden pins the record built from what enforcement
 * evaluated (Phase 3, V4), not from a load-time lookup by source name.
 */
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import type { GivenValue } from "@malloydata/malloy";
import { logger } from "../../logger";
import { withAuthorizeModel } from "../../test_helpers/authorize_fixture";
import type { Model } from "../package/model";
import { withAccessRecord, type AccessRecord } from "./access_record";
import { QueryPrivileges } from "../query/model_query_request";

const MODEL = `##! experimental.givens
#(secure)
given: ORGS :: string[]
#(secure)
given: ROLES :: string[]
given: NOTE :: string is 'x'

source: open_src is duckdb.table('child') extend {
   #(classification) "none"
   dimension: label is name
   measure: n is count()
}

#(authorize) 'clinician' in $ROLES
source: chart is duckdb.table('child') extend {
   #(classification) "phi.direct_identifier"
   dimension: patient is name
   measure: n is count()
}

#(access_filter) org_id in $ORGS
source: accounts_src is duckdb.table('accounts') extend {
   #(classification) "phi.quasi_identifier"
   dimension: area is region
   measure: n is count()
}

source: accounts_narrow is accounts_src extend { except: org_id }
`;

/** What the route knows before it runs; the same on every golden. */
const BASE = {
   environment: "env",
   package: "test-pkg",
   modelPath: "m.malloy",
   adHoc: true,
   caller: "alice@example.com",
} as const;

/** Every emitted record carries the event name and the route's base. */
const RECORD = { event: "access", ...BASE } as const;

/**
 * The workload shape an answered query carries (materialization v2, T1). The
 * key is pinned: a workload analysis of the log groups records by it, so a
 * change to how it is derived splits every shape already logged.
 */
const shape = (
   key: string,
   source: string,
   dimensions: string[],
   measures: string[],
) => ({
   shape: {
      key,
      source,
      kind: "reduce",
      stages: 1,
      dimensions,
      measures,
      filteredDimensions: [],
      filters: [],
      complete: true,
   },
});

/** An answered query's outcome; a live (not storage-served) answer. */
// Nothing here is materialized, so a query answers live with nothing
// considered and its record carries no `path` (see accessPathOf).
const OK = { outcome: "ok", status: 200, servedFrom: null } as const;

let info: ReturnType<typeof spyOn>;
beforeEach(() => {
   info = spyOn(logger, "info").mockImplementation(() => logger);
});
afterEach(() => {
   info.mockRestore();
});

/**
 * Run `query` through the one record-emitting wrapper and return the single
 * record it wrote, with `durationMs` and `executionTimeMs` checked and
 * dropped (timing is not part of a golden).
 */
async function recordOf(
   model: Model,
   query: string,
   givens: Record<string, GivenValue>,
   opts: { bypassAuthorize?: boolean } = {},
): Promise<Record<string, unknown>> {
   await withAccessRecord(BASE, undefined, (audit) =>
      model.runQuery(
         audit,
         { query, filterParams: {}, givens, responseShape: "compact" },
         QueryPrivileges.of({
            bypassFilters: true,
            bypassAuthorize: opts.bypassAuthorize ?? false,
         }),
      ),
   ).catch(() => undefined);
   const records = (info.mock.calls as unknown[][])
      .filter(([message]) => message === "Access record")
      .map(([, record]) => record as AccessRecord);
   expect(records).toHaveLength(1);
   const { durationMs, executionTimeMs, ...rest } = records[0];
   expect(typeof durationMs).toBe("number");
   if (rest.outcome === "ok") expect(typeof executionTimeMs).toBe("number");
   return rest;
}

const golden = (
   query: string,
   givens: Record<string, GivenValue>,
   opts: { bypassAuthorize?: boolean } = {},
) =>
   withAuthorizeModel(MODEL, async ({ model, error }) => {
      expect(error).toBeUndefined();
      return recordOf(model, query, givens, opts);
   });

describe("access record goldens, one per decision path", () => {
   it("open: an ungated source", async () => {
      expect(
         await golden("run: open_src -> { group_by: label; aggregate: n }", {}),
      ).toEqual({
         ...RECORD,
         source: "open_src",
         gates: { authorize: [], accessFilter: [] },
         decision: "open",
         givenNames: [],
         gateGivenNames: [],
         fieldsRead: [
            { path: "label", classifications: ["none"] },
            { path: "n", classifications: [] },
         ],
         fieldsReadComplete: true,
         rowCount: 2,
         ...shape("aa10f2754254fe61", "open_src", ["label"], ["n"]),
         ...OK,
      });
   });

   it("admitted: a lock admits the caller and no row filter applies", async () => {
      expect(
         await golden("run: chart -> { group_by: patient; aggregate: n }", {
            ROLES: ["clinician"],
         } as never),
      ).toEqual({
         ...RECORD,
         source: "chart",
         gates: { authorize: ["'clinician' in $ROLES"], accessFilter: [] },
         decision: "admitted",
         givenNames: ["ROLES"],
         secureGivens: { ROLES: ["clinician"] },
         gateGivenNames: [],
         fieldsRead: [
            { path: "n", classifications: [] },
            { path: "patient", classifications: ["phi.direct_identifier"] },
         ],
         fieldsReadComplete: true,
         rowCount: 2,
         ...shape("c75690b5ae0a16dd", "chart", ["patient"], ["n"]),
         ...OK,
      });
   });

   it("filtered: a row filter is grafted from a supplied given", async () => {
      expect(
         await golden("run: accounts_src -> { group_by: area; aggregate: n }", {
            ORGS: ["org1"],
            NOTE: "mine",
         } as never),
      ).toEqual({
         ...RECORD,
         source: "accounts_src",
         gates: { authorize: [], accessFilter: ["org_id in $ORGS"] },
         decision: "filtered",
         // A plain given's name is recorded, never its value.
         givenNames: ["NOTE", "ORGS"],
         secureGivens: { ORGS: ["org1"] },
         gateGivenNames: ["ORGS"],
         fieldsRead: [
            { path: "area", classifications: ["phi.quasi_identifier"] },
            { path: "n", classifications: [] },
         ],
         fieldsReadComplete: true,
         // org1: east and west.
         rowCount: 2,
         // The row filter is the gate's, not the caller's: it is not in the shape.
         ...shape("75ff355706fe8e05", "accounts_src", ["area"], ["n"]),
         ...OK,
      });
   });

   it("bypassed: the data-management path skips the lock", async () => {
      expect(
         await golden(
            "run: chart -> { aggregate: n }",
            {},
            {
               bypassAuthorize: true,
            },
         ),
      ).toEqual({
         ...RECORD,
         source: "chart",
         // The gates in force are still reported; the decision says they were skipped.
         gates: { authorize: ["'clinician' in $ROLES"], accessFilter: [] },
         decision: "bypassed",
         givenNames: [],
         gateGivenNames: [],
         fieldsRead: [{ path: "n", classifications: [] }],
         fieldsReadComplete: true,
         rowCount: 1,
         ...shape("8fe51b9da644acdb", "chart", [], ["n"]),
         ...OK,
      });
   });

   it("denied by lock: a caller the lock does not admit", async () => {
      const record = await golden("run: chart -> { aggregate: n }", {
         ROLES: ["viewer"],
      } as never);
      const { error, ...rest } = record;
      // A refused query compiled nothing for the caller: no source, gates,
      // decision or fieldsRead, only what the request named and the outcome.
      expect(rest).toEqual({
         ...RECORD,
         outcome: "denied_lock",
         status: 403,
         errorCode: "access_denied",
      });
      expect(typeof error).toBe("string");
   });

   it("denied by row level: the row filter's given is unbound", async () => {
      const record = await golden("run: accounts_src -> { aggregate: n }", {});
      const { error, ...rest } = record;
      expect(rest).toEqual({
         ...RECORD,
         outcome: "denied_filter",
         status: 403,
         errorCode: "access_denied",
      });
      expect(typeof error).toBe("string");
   });

   it("denied, failing closed: a row filter the entry point cannot express", async () => {
      const record = await golden("run: accounts_narrow -> { aggregate: n }", {
         ORGS: ["o1"],
      } as never);
      const { error, ...rest } = record;
      // The row filter's refusal, as the row-level metric books it.
      expect(rest).toMatchObject({ outcome: "denied_filter", status: 403 });
      expect(typeof error).toBe("string");
   });

   it("caller-declared source admitted through an inherited lock records the lock that admitted it", async () => {
      // The caller declares `mine is chart extend {}` in the query text;
      // enforcement walks `mine`'s ancestry, finds `chart`'s lock and admits
      // the clinician. The record reports what enforcement evaluated, not a
      // load-time lookup by name (where `mine` does not exist): `admitted`,
      // with the lock's expression. (Before, it recorded `open` with no gates.)
      expect(
         await golden(
            "source: mine is chart extend { }\nrun: mine -> { group_by: patient; aggregate: n }",
            { ROLES: ["clinician"] } as never,
         ),
      ).toEqual({
         ...RECORD,
         source: "mine",
         gates: { authorize: ["'clinician' in $ROLES"], accessFilter: [] },
         decision: "admitted",
         givenNames: ["ROLES"],
         secureGivens: { ROLES: ["clinician"] },
         gateGivenNames: [],
         fieldsRead: [
            { path: "n", classifications: [] },
            { path: "patient", classifications: ["phi.direct_identifier"] },
         ],
         fieldsReadComplete: true,
         rowCount: 2,
         ...shape("d62206df7bdf53fb", "mine", ["patient"], ["n"]),
         ...OK,
      });
   });

   it("control: the same caller-declared source is refused when the inherited lock does not admit", async () => {
      // Proves the golden above went through the lock.
      const record = await golden(
         "source: mine is chart extend { }\nrun: mine -> { aggregate: n }",
         { ROLES: ["viewer"] } as never,
      );
      expect(record).toMatchObject({ outcome: "denied_lock", status: 403 });
   });
});

describe("access record: a classification spelled near", () => {
   it("records the class of a field classified with a spaced or cased route", async () => {
      const model = `source: near is duckdb.table('child') extend {
   #( classification ) "phi.direct_identifier"
   dimension: spaced is name
   #(Classification) "phi.quasi_identifier"
   dimension: cased is name
}
`;
      const record = await withAuthorizeModel(
         model,
         async ({ model, error }) => {
            expect(error).toBeUndefined();
            return recordOf(
               model,
               "run: near -> { group_by: spaced, cased }",
               {},
            );
         },
      );
      expect(record.fieldsRead).toEqual([
         { path: "cased", classifications: ["phi.quasi_identifier"] },
         { path: "spaced", classifications: ["phi.direct_identifier"] },
      ]);
   });
});
