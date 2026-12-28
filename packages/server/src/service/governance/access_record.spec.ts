// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The access record: the summary the query service attaches to an answered
 * query (source entered, gates, decision, given names, fields read with
 * classes, row count), the outcome a refusal maps to, the caller header, and
 * what one emitted record carries.
 */
import { describe, expect, it, jest, spyOn } from "bun:test";
import { trace, type Span } from "@opentelemetry/api";
import type { GivenValue } from "@malloydata/malloy";
import { DEFAULT_CALLER_HEADER } from "../../constants";
import {
   AccessDeniedError,
   BadRequestError,
   ConnectionError,
   ConnectionPoolExhaustedError,
   FrozenConfigError,
   ModelNotFoundError,
   NotQueryableError,
   OffSurfaceError,
   STATEMENT_DATA_RECORDED_TEXT,
   statementRejection,
} from "../../errors";
import { logger } from "../../logger";
import { withAuthorizeModel } from "../../test_helpers/authorize_fixture";
import { withSettings } from "../../test_helpers/settings_env";
import {
   accessPathOf,
   callerHeaderName,
   emitAccessRecord,
   flushPendingAccessRecords,
   outcomeOf,
   STORAGE_READ_RECORD_WAIT_MS,
   summarizeQueryAccess,
   unrecordedAudit,
   withAccessRecord,
   enforcedGatesOf,
} from "./access_record";
import { QueryPrivileges } from "../query/model_query_request";

const MODEL = `##! experimental.givens
#(secure)
given: ORGS :: string[]
given: NOTE :: string is 'x'

source: kids is duckdb.table('child') extend {
   #(classification) "none"
   dimension: label is name
}

#(access_filter) org_id in $ORGS
source: accounts_src is duckdb.table('accounts') extend {
   #(classification) "phi.quasi_identifier"
   dimension: area is region
   #(classification) "phi.direct_identifier"
   dimension: holder is owner
   #(classification) "phi.financial"
   measure: total is amount.sum()
   measure: n is count()
   join_one: kid is kids on kid.id = child_id
}

source: open_src is duckdb.table('child') extend {
   measure: n is count()
}
`;

describe("summarizeQueryAccess on an answered query", () => {
   it("records the source, the filter decision, the given names and the fields read with classes", async () => {
      await withAuthorizeModel(MODEL, async ({ model }) => {
         const audit = unrecordedAudit();
         await model.runQuery(
            audit,
            {
               query: "run: accounts_src -> { group_by: area, kid.label; aggregate: total, n }",
               filterParams: {},
               givens: { ORGS: ["org1"], NOTE: "mine" } as unknown as Record<
                  string,
                  GivenValue
               >,
            },
            QueryPrivileges.of({ bypassFilters: true }),
         );
         const access = audit.summary;
         expect(access).toBeDefined();
         expect(access?.source).toBe("accounts_src");
         expect(access?.decision).toBe("filtered");
         expect(access?.gates).toEqual({
            authorize: [],
            accessFilter: ["org_id in $ORGS"],
         });
         expect(access?.givenNames).toEqual(["NOTE", "ORGS"]);
         expect(access?.gateGivenNames).toEqual(["ORGS"]);
         // A secure given's value is the caller's resolved attribute; a plain
         // given's value is the caller's own and is not recorded.
         expect(access?.secureGivens).toEqual({ ORGS: ["org1"] });
         // org1 has three rows, all with child_id 1: two groups by area.
         expect(access?.rowCount).toBe(2);
         const read = Object.fromEntries(
            (access?.fieldsRead ?? []).map((f) => [f.path, f.classifications]),
         );
         expect(read["area"]).toEqual(["phi.quasi_identifier"]);
         expect(read["total"]).toEqual(["phi.financial"]);
         expect(read["kid.label"]).toEqual(["none"]);
         expect(read["n"]).toEqual([]);
         expect(access?.fieldsReadComplete).toBe(true);
         // Not read by this query, so not in the record.
         expect(read["holder"]).toBeUndefined();
         // The gate's own column is read by the graft, not by the caller.
         expect(read["org_id"]).toBeUndefined();
      });
   });

   it("records an open source as open, with no gates", async () => {
      await withAuthorizeModel(MODEL, async ({ model }) => {
         const audit = unrecordedAudit();
         await model.runQuery(
            audit,
            {
               query: "run: open_src -> { aggregate: n }",
               filterParams: {},
               givens: {},
            },
            QueryPrivileges.of({ bypassFilters: true }),
         );
         expect(audit.summary).toMatchObject({
            source: "open_src",
            decision: "open",
            gates: { authorize: [], accessFilter: [] },
            givenNames: [],
            gateGivenNames: [],
            rowCount: 1,
         });
      });
   });
});

const PATIENTS = `
source: patients is duckdb.table('child') extend {
   #(classification) "phi.direct_identifier"
   dimension: ssn is name
   dimension: plain is name
   view: by_ssn is { group_by: ssn }
}
`;

/** The `fieldsRead` of one ad-hoc query, by path, plus whether it is complete. */
async function readsOf(modelText: string, query: string) {
   return withAuthorizeModel(modelText, async ({ model }) => {
      const audit = unrecordedAudit();
      await model.runQuery(
         audit,
         { query, filterParams: {} },
         QueryPrivileges.of({ bypassFilters: true }),
      );
      return {
         read: Object.fromEntries(
            (audit.summary?.fieldsRead ?? []).map((f) => [f.path, f]),
         ),
         complete: audit.summary?.fieldsReadComplete,
      };
   });
}

describe("fieldsRead resolves against the struct the query ran on", () => {
   it("lists the field behind a dimension an inline source defines", async () => {
      const { read, complete } = await readsOf(
         PATIENTS,
         "run: patients extend { dimension: s is ssn } -> { group_by: s }",
      );
      expect(read["ssn"]?.classifications).toEqual(["phi.direct_identifier"]);
      expect(read["s"]?.classifications).toEqual(["phi.direct_identifier"]);
      expect(complete).toBe(true);
   });

   it("lists the field behind a dimension a segment's own extend adds", async () => {
      const { read } = await readsOf(
         PATIENTS,
         "run: patients -> { extend: { dimension: s is ssn } group_by: s }",
      );
      expect(read["ssn"]?.classifications).toEqual(["phi.direct_identifier"]);
   });

   it("twin: a query that never reads the classified field lists none of it", async () => {
      const { read } = await readsOf(
         PATIENTS,
         "run: patients extend { dimension: p is plain } -> { group_by: p }",
      );
      expect(read["ssn"]).toBeUndefined();
      expect(read["p"]?.classifications).toEqual([]);
   });

   it("names the classes a relabel declared below its input", async () => {
      const { read } = await readsOf(
         `${PATIENTS.replace(
            "dimension: plain is name",
            `#(classification) "none"\n   dimension: plain is ssn`,
         )}`,
         "run: patients -> { group_by: plain }",
      );
      expect(read["plain"]).toMatchObject({
         classifications: ["none"],
         dropped: ["phi.direct_identifier"],
      });
   });

   it("reads a field five joins deep, past the old shallow walk, and says it is complete", async () => {
      const chain = `
source: e is duckdb.table('child') extend {
   #(classification) "none"
   dimension: ssn is name
}
source: d is duckdb.table('child') extend { join_one: e on e.id = id }
source: c is duckdb.table('child') extend { join_one: d on d.id = id }
source: b is duckdb.table('child') extend { join_one: c on c.id = id }
source: a is duckdb.table('child') extend { join_one: b on b.id = id }
`;
      const { read, complete } = await readsOf(
         chain,
         "run: a -> { group_by: b.c.d.e.ssn }",
      );
      expect(read["b.c.d.e.ssn"]?.classifications).toEqual(["none"]);
      expect(complete).toBe(true);
   });

   it("says the record is incomplete when a read cannot be placed", async () => {
      await withAuthorizeModel(PATIENTS, async ({ model }) => {
         const modelDef = (model as unknown as { modelDef: never }).modelDef;
         const summary = await summarizeQueryAccess({
            runnable: {
               getPreparedQuery: async () => ({
                  _query: {
                     structRef: "patients",
                     pipeline: [
                        {
                           refSummary: {
                              fieldUsage: [
                                 { path: ["ssn"] },
                                 { path: ["ghost"] },
                              ],
                           },
                        },
                     ],
                  },
               }),
            },
            modelDef,
            enforced: undefined,
            apiSources: [],
            modelGivens: [],
            source: "patients",
            givens: {},
            bypassAuthorize: false,
            grafts: [],
            rowCount: 0,
         });
         expect(summary.fieldsReadComplete).toBe(false);
         expect(summary.fieldsRead.map((f) => f.path)).toEqual(["ssn"]);
      });
   });

   it("says the record is incomplete when the query names no struct it can read", async () => {
      const summary = await summarizeQueryAccess({
         runnable: { getPreparedQuery: async () => ({ _query: {} }) },
         modelDef: undefined,
         enforced: undefined,
         apiSources: [],
         modelGivens: [],
         source: undefined,
         givens: {},
         bypassAuthorize: false,
         grafts: [],
         rowCount: 0,
      });
      expect(summary).toMatchObject({
         fieldsRead: [],
         fieldsReadComplete: false,
      });
   });
});

describe("enforcedGatesOf", () => {
   it("lists a gate once when two checks built separate entries for it", () => {
      const lock = () => ({
         route: "authorize",
         exprs: ["'clinician' in $ROLES"],
      });
      expect(enforcedGatesOf([lock(), lock()])).toEqual({
         authorize: ["'clinician' in $ROLES"],
         accessFilter: [],
      });
   });

   it("keeps distinct gates, by route, in evaluation order", () => {
      expect(
         enforcedGatesOf([
            { route: "authorize", exprs: ["a"] },
            { route: "access_filter", exprs: ["org_id = $ORG"] },
            { route: "authorize", exprs: ["b"] },
         ]),
      ).toEqual({ authorize: ["a", "b"], accessFilter: ["org_id = $ORG"] });
   });
});

describe("outcomeOf", () => {
   it("maps a refusal to the gate's view of it", () => {
      expect(outcomeOf(new AccessDeniedError("x"), 403)).toBe("denied_lock");
      expect(outcomeOf(new NotQueryableError("x"), 404)).toBe(
         "refused_surface",
      );
      expect(outcomeOf(new OffSurfaceError("x"), 404)).toBe("refused_surface");
      expect(outcomeOf(new BadRequestError("x"), 400)).toBe("bad_request");
      expect(outcomeOf(new Error("boom"), 500)).toBe("error");
   });

   it("tells a lock's denial from a row filter's", () => {
      expect(outcomeOf(AccessDeniedError.forSource("s", "lock"), 403)).toBe(
         "denied_lock",
      );
      expect(
         outcomeOf(AccessDeniedError.forSource("s", "row_filter"), 403),
      ).toBe("denied_filter");
   });

   it("tells a curation refusal from a missing resource", () => {
      expect(outcomeOf(new ModelNotFoundError("x"), 404)).toBe("not_found");
      expect(outcomeOf(new Error("gone"), 404)).toBe("not_found");
   });

   it("reads a 403 that is not a gate's as an error", () => {
      expect(outcomeOf(new FrozenConfigError(), 403)).toBe("error");
      expect(outcomeOf(new Error("forbidden"), 403)).toBe("error");
   });
});

describe("callerHeaderName", () => {
   const headerFrom = (env: Record<string, string>) =>
      withSettings({ env }, () => callerHeaderName());

   it("defaults, and takes the deployment's header lowercased", () => {
      expect(headerFrom({})).toBe(DEFAULT_CALLER_HEADER);
      expect(headerFrom({ PUBLISHER_CALLER_HEADER: " X-Gateway-User " })).toBe(
         "x-gateway-user",
      );
      expect(headerFrom({ PUBLISHER_CALLER_HEADER: "" })).toBe(
         DEFAULT_CALLER_HEADER,
      );
   });
});

describe("emitAccessRecord", () => {
   it("writes one info line carrying the record", () => {
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      try {
         emitAccessRecord({
            event: "access",
            environment: "env",
            package: "pkg",
            modelPath: "m.malloy",
            adHoc: true,
            caller: "alice@example.com",
            source: "accounts_src",
            decision: "filtered",
            fieldsRead: [
               { path: "area", classifications: ["phi.quasi_identifier"] },
            ],
            rowCount: 2,
            outcome: "ok",
            status: 200,
            durationMs: 12,
         });
         expect(info).toHaveBeenCalledTimes(1);
         const [message, record] = info.mock.calls[0] as unknown as [
            string,
            unknown,
         ];
         expect(message).toBe("Access record");
         expect(record).toMatchObject({
            event: "access",
            caller: "alice@example.com",
            source: "accounts_src",
            decision: "filtered",
            outcome: "ok",
            status: 200,
         });
      } finally {
         info.mockRestore();
      }
   });
});

describe("withAccessRecord", () => {
   const base = {
      environment: "env",
      package: "pkg",
      modelPath: "m.malloy",
      adHoc: true,
   };
   const emitted = () => {
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      return {
         info,
         records: () =>
            (info.mock.calls as unknown[][])
               .filter(([message]) => message === "Access record")
               .map(([, record]) => record as { error?: string }),
      };
   };

   it("records a driver's statement text only as the HTTP path would answer it", async () => {
      const { info, records } = emitted();
      try {
         const driver = new ConnectionError(
            `syntax error near "WHERE region = 'PLAIN-GIVEN-LITERAL'"`,
         );
         await expect(
            withAccessRecord(base, undefined, async () => {
               throw driver;
            }),
         ).rejects.toBe(driver);
         expect(records()).toHaveLength(1);
         expect(records()[0].error).not.toContain("PLAIN-GIVEN-LITERAL");
         expect(records()[0].error).toBe("Upstream connection error.");
      } finally {
         info.mockRestore();
      }
   });

   it("#1405: records a statement the rows it read refused by generic text, never the value its message quotes", async () => {
      const { info, records } = emitted();
      try {
         const refused = statementRejection(
            Object.assign(
               new Error(
                  'invalid input syntax for type integer: "PLAIN-GIVEN-LITERAL"',
               ),
               { code: "22P02", severity: "ERROR" },
            ),
         );
         await expect(
            withAccessRecord(base, undefined, async () => {
               throw refused;
            }),
         ).rejects.toBe(refused);
         // The caller is answered the database's message; the record is not.
         expect(refused?.message).toContain("PLAIN-GIVEN-LITERAL");
         expect(records()).toHaveLength(1);
         expect(records()[0].error).toBe(STATEMENT_DATA_RECORDED_TEXT);
      } finally {
         info.mockRestore();
      }
   });

   it("records a run that resolved after its client left as cancelled, not ok", async () => {
      const { info, records } = emitted();
      try {
         const client = new AbortController();
         const answer = await withAccessRecord(
            base,
            client.signal,
            async () => {
               client.abort(new Error("client disconnected"));
               return "unread";
            },
         );
         expect(answer).toBe("unread");
         expect(records()).toMatchObject([
            {
               outcome: "cancelled",
               status: 499,
               errorCode: "query_cancelled",
               error: "Query cancelled: client disconnected",
            },
         ]);
      } finally {
         info.mockRestore();
      }
   });

   it("marks a record whose path report could not be assembled, and only that one", async () => {
      const { info, records } = emitted();
      try {
         await withAccessRecord(base, undefined, async (audit) => {
            audit.pathUnavailable = true;
         });
         await withAccessRecord(base, undefined, async () => undefined);
         const [unavailable, live] = records() as {
            pathUnavailable?: boolean;
            path?: unknown;
         }[];
         expect(unavailable.pathUnavailable).toBe(true);
         expect(unavailable.path).toBeUndefined();
         expect(live.pathUnavailable).toBeUndefined();
         expect(live.path).toBeUndefined();
      } finally {
         info.mockRestore();
      }
   });

   it("records a server-authored connection message as written", async () => {
      const { info, records } = emitted();
      try {
         const refusal = new ConnectionPoolExhaustedError(
            "Every session was busy.",
         );
         await expect(
            withAccessRecord(base, undefined, async () => {
               throw refusal;
            }),
         ).rejects.toBe(refusal);
         expect(records()[0].error).toBe("Every session was busy.");
      } finally {
         info.mockRestore();
      }
   });

   it("answers an ok query when the logger throws while recording it", async () => {
      const info = spyOn(logger, "info").mockImplementation(() => {
         throw new Error("log sink down");
      });
      try {
         await expect(
            withAccessRecord(base, undefined, async () => "rows"),
         ).resolves.toBe("rows");
      } finally {
         info.mockRestore();
      }
   });

   it("sets the span at the response, and logs one timed_out record when the storage read never settles", async () => {
      const { info, records } = emitted();
      const spanCalls: Record<string, unknown>[] = [];
      const span = {
         setAttributes: (attributes: Record<string, unknown>) => {
            spanCalls.push(attributes);
            return span;
         },
      } as unknown as Span;
      const active = spyOn(trace, "getActiveSpan").mockReturnValue(span);
      jest.useFakeTimers();
      try {
         const answer = await withAccessRecord(
            base,
            undefined,
            async (audit) => {
               audit.servedFrom = "extract";
               audit.storageRead = new Promise(() => undefined);
               return "rows";
            },
         );
         expect(answer).toBe("rows");
         // The span is set before the response; the log line waits.
         expect(spanCalls).toHaveLength(1);
         expect(spanCalls[0]).toMatchObject({
            "publisher.access.outcome": "ok",
            "publisher.access.status": 200,
         });
         expect(records()).toHaveLength(0);

         jest.advanceTimersByTime(STORAGE_READ_RECORD_WAIT_MS - 1);
         await Promise.resolve();
         expect(records()).toHaveLength(0);

         jest.advanceTimersByTime(1);
         await flushPendingAccessRecords();
         jest.advanceTimersByTime(STORAGE_READ_RECORD_WAIT_MS);
         await flushPendingAccessRecords();
         expect(records()).toHaveLength(1);
         expect(records()[0]).toMatchObject({
            outcome: "ok",
            servedFrom: "extract",
            storageReadUnavailable: "timed_out",
         });
         expect(records()[0]).not.toHaveProperty("storageRead");
         // The late line does not set the span a second time.
         expect(spanCalls).toHaveLength(1);
      } finally {
         jest.useRealTimers();
         active.mockRestore();
         info.mockRestore();
      }
   });

   it("surfaces the original error when the logger throws while recording a refusal", async () => {
      const info = spyOn(logger, "info").mockImplementation(() => {
         throw new Error("log sink down");
      });
      try {
         const original = new BadRequestError("bad input");
         await expect(
            withAccessRecord(base, undefined, async () => {
               throw original;
            }),
         ).rejects.toBe(original);
      } finally {
         info.mockRestore();
      }
   });
});

describe("accessPathOf", () => {
   it("keeps how the table came to be and what the answer was measured on, never its SQL", () => {
      expect(
         accessPathOf({
            servedBy: {
               kind: "materialized",
               tableId: "abc",
               mode: "simulated",
               measuredOn: "live",
               ...({ tableSql: "SELECT secret FROM t" } as object),
            },
            considered: [],
         }),
      ).toEqual({
         servedBy: {
            kind: "materialized",
            tableId: "abc",
            mode: "simulated",
            measuredOn: "live",
         },
         considered: [],
      });
      // An unknown value is dropped, as every coded field's is.
      expect(
         accessPathOf({
            servedBy: { kind: "materialized", mode: "x", measuredOn: "y" },
            considered: [],
         })?.servedBy,
      ).toEqual({ kind: "materialized" });
   });

   it("keeps which table answered and each table considered, and nothing else", () => {
      const path = accessPathOf({
         servedBy: { kind: "materialized", tableId: "abc123" },
         considered: [
            { tableId: "abc123", kind: "materialized", outcome: "used" },
            {
               tableId: "def456",
               kind: "rollup",
               outcome: "skipped",
               reason: "GRAIN_TOO_COARSE",
            },
         ],
         // A full report carries more; the record keeps only the two above.
         ...({ notConsidered: [{ sourceName: "x" }], query: {} } as object),
      } as Parameters<typeof accessPathOf>[0]);
      expect(path).toEqual({
         servedBy: { kind: "materialized", tableId: "abc123" },
         considered: [
            { tableId: "abc123", kind: "materialized", outcome: "used" },
            {
               tableId: "def456",
               kind: "rollup",
               outcome: "skipped",
               reason: "GRAIN_TOO_COARSE",
            },
         ],
      });
   });

   it("leaves out a tableId, reason or code the report does not have, and keeps a code it does", () => {
      expect(
         accessPathOf({
            servedBy: { kind: "live" },
            considered: [
               { tableId: "abc", kind: "materialized", outcome: "skipped" },
               {
                  tableId: "def",
                  kind: "materialized",
                  outcome: "skipped",
                  reason: "NOT_SERVED",
                  code: "unreachable",
               },
            ],
         }),
      ).toEqual({
         servedBy: { kind: "live" },
         considered: [
            { tableId: "abc", kind: "materialized", outcome: "skipped" },
            {
               tableId: "def",
               kind: "materialized",
               outcome: "skipped",
               reason: "NOT_SERVED",
               code: "unreachable",
            },
         ],
      });
   });

   it("keeps the answering table's origin and tier, and only known values", () => {
      const of = (origin: string, tier: string) =>
         accessPathOf({
            servedBy: { kind: "materialized", origin, tier, tableId: "abc" },
            considered: [
               { tableId: "abc", kind: "materialized", outcome: "used" },
            ],
         })?.servedBy;
      expect(of("materialize", "database")).toEqual({
         kind: "materialized",
         origin: "materialize",
         tier: "database",
         tableId: "abc",
      });
      expect(of("rollup", "storage")).toMatchObject({
         origin: "rollup",
         tier: "storage",
      });
      expect(of("free text", "elsewhere")).toEqual({
         kind: "materialized",
         tableId: "abc",
      });
   });

   it("keeps that the served copy answered, and no other via", () => {
      const of = (via: string) =>
         accessPathOf({
            servedBy: { kind: "materialized", tableId: "abc", via },
            considered: [
               { tableId: "abc", kind: "materialized", outcome: "used" },
            ],
         })?.servedBy;
      expect(of("served_copy")).toEqual({
         kind: "materialized",
         tableId: "abc",
         via: "served_copy",
      });
      expect(of("anything else")).toEqual({
         kind: "materialized",
         tableId: "abc",
      });
   });

   it("drops a code that is not a plain lower-case code, so free text never reaches the record", () => {
      const path = accessPathOf({
         servedBy: { kind: "live" },
         considered: [
            {
               tableId: "abc",
               kind: "materialized",
               outcome: "skipped",
               reason: "NOT_SERVED",
               code: 'relation "secret_schema.t" does not exist',
            },
            {
               tableId: "def",
               kind: "materialized",
               outcome: "skipped",
               reason: "NOT_SERVED",
               code: "Storage_Mode",
            },
         ],
      });
      expect(path?.considered).toEqual([
         {
            tableId: "abc",
            kind: "materialized",
            outcome: "skipped",
            reason: "NOT_SERVED",
         },
         {
            tableId: "def",
            kind: "materialized",
            outcome: "skipped",
            reason: "NOT_SERVED",
         },
      ]);
   });

   it("keeps the kind of query that met a rollup, from its closed list only", () => {
      const rollup = { tableId: "abc", kind: "rollup", outcome: "used" };
      const path = accessPathOf({
         servedBy: { kind: "rollup" },
         considered: [
            { ...rollup, queryKind: "extension", viewCount: 2 },
            { ...rollup, queryKind: "by_customer", viewCount: 0.5 },
         ],
      });
      expect(path?.considered).toEqual([
         { ...rollup, queryKind: "extension", viewCount: 2 },
         rollup,
      ]);
   });

   it("keeps a skip's decline code and comparison, coded values and a field path only", () => {
      const skipped = {
         tableId: "abc",
         kind: "materialized",
         outcome: "skipped",
         reason: "NOT_SERVED",
         code: "served_copy",
      };
      const path = accessPathOf({
         servedBy: { kind: "live" },
         considered: [
            {
               ...skipped,
               declineCode: "served_copy_filter_comparison",
               comparison: {
                  field: "customer.region",
                  compare: "unread",
                  why: "strings_unread",
               },
            },
            {
               ...skipped,
               tableId: "def",
               declineCode: "served_copy_result_order_comparison",
               comparison: { compare: "none", why: "caller_collate" },
            },
            // Free text, or a value outside its closed list, is dropped whole.
            {
               ...skipped,
               tableId: "ghi",
               declineCode: 'relation "secret_schema.t" does not exist',
               comparison: {
                  field: "region",
                  compare: "unread",
                  why: "the project p-secret could not be read",
               },
            },
            {
               ...skipped,
               tableId: "jkl",
               comparison: {
                  field: "a field with `quotes` and spaces",
                  compare: "none",
                  why: "collation_mismatch",
               },
            },
            {
               ...skipped,
               tableId: "mno",
               comparison: { field: "region", compare: "maybe", why: "x" },
            },
         ],
      });
      expect(path?.considered).toEqual([
         {
            ...skipped,
            declineCode: "served_copy_filter_comparison",
            comparison: {
               field: "customer.region",
               compare: "unread",
               why: "strings_unread",
            },
         },
         {
            ...skipped,
            tableId: "def",
            declineCode: "served_copy_result_order_comparison",
            comparison: { compare: "none", why: "caller_collate" },
         },
         { ...skipped, tableId: "ghi" },
         { ...skipped, tableId: "jkl" },
         { ...skipped, tableId: "mno" },
      ]);
   });

   it("records nothing for a live answer with nothing considered", () => {
      expect(
         accessPathOf({ servedBy: { kind: "live" }, considered: [] }),
      ).toBeUndefined();
   });
});
