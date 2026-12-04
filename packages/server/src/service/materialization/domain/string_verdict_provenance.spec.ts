// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How a contract's string verdict was obtained (`compareFrom`), and the one
 * rule that tells a `none` a rebuild may change from one it never will:
 *
 *  - a build records `read` for a verdict its catalog read answered (or no
 *    read can change), and `unread` for the fail-closed `none` of a read
 *    that failed, was refused or saw too little;
 *  - a table stacked on stored tables inherits `unread` only when every
 *    `none` it takes is unread, naming those tables;
 *  - a contract recorded before `compareFrom` was is unread when it holds a
 *    `none` and a release older than 0.18.5 recorded it; with no recorded
 *    release, it is judged as it reads;
 *  - a downstream whose only fault is such a verdict is `unread`, naming the
 *    upstream to rebuild; one that also has a real fault is refused.
 */

import { describe, expect, it } from "bun:test";
import {
   bigqueryUnreadMayRead,
   type BigQueryBuildUnreadReason,
} from "./collation";
import {
   type ColumnContract,
   deriveContract,
   dialectReadsCollations,
   parseContract,
   stringVerdictUnread,
   weakestStringVerdict,
} from "./column_contract";
import {
   type StringCollationKind,
   stringReadsRefusal,
   stringReadsVerdict,
} from "./string_reads";
import { liveCollationsOf } from "../run/column_contract_capture";
import { classifyBuildError } from "../run/build_failure_class";

const NAME = { name: "permission", nativeType: "VARCHAR", isString: true };
const N = { name: "n", nativeType: "BIGINT", isString: false };
const STORED = {
   dialect: "duckdb",
   columns: [NAME, N],
   collations: { byColumn: new Map(), otherwise: "binary" },
};

/** A stored table's contract whose `permission` column records `compare`. */
function contractOf(
   compare: "exact" | "equality" | "none",
   extra: {
      producer?: string;
      compareFrom?: string;
      unreadUpstreams?: string[];
   } = {},
): ColumnContract {
   const { producer, ...column } = extra;
   return parseContract({
      v: 1,
      dialect: "duckdb",
      ...(producer !== undefined ? { producer } : {}),
      columns: [
         {
            name: "permission",
            nativeType: "VARCHAR",
            collation: "binary",
            compare,
            gateExact: true,
            ...column,
         },
      ],
   })!;
}

describe("a storage= build records how each string verdict was obtained", () => {
   it("records a read verdict read, and a column its live read left out unread", () => {
      const read = deriveContract({
         tier: "storage",
         stored: STORED,
         live: new Map([["permission", "binary" as const]]),
      });
      expect(read.columns[0]).toMatchObject({
         compare: "exact",
         compareFrom: "read",
      });
      // A non-string column records no provenance.
      expect(read.columns[1].compareFrom).toBeUndefined();
      const unknown = deriveContract({
         tier: "storage",
         stored: STORED,
         live: new Map([["permission", "unknown" as const]]),
      });
      expect(unknown.columns[0]).toMatchObject({
         compare: "none",
         compareFrom: "read",
      });
      const failed = deriveContract({
         tier: "storage",
         stored: STORED,
         live: new Map(),
      });
      expect(failed.columns[0]).toMatchObject({
         compare: "none",
         compareFrom: "unread",
      });
   });

   it("records a none no read can change read: a stored collation that is not binary, or nothing asked", () => {
      expect(
         deriveContract({
            tier: "storage",
            stored: {
               ...STORED,
               collations: { byColumn: new Map(), otherwise: "duckdb:nocase" },
            },
            live: new Map(),
         }).columns[0],
      ).toMatchObject({ compare: "none", compareFrom: "read" });
      expect(
         deriveContract({ tier: "storage", stored: STORED }).columns[0],
      ).toMatchObject({ compare: "none", compareFrom: "read" });
   });

   it("round-trips the provenance through the reader, and drops a value it does not know", () => {
      const c = deriveContract({
         tier: "storage",
         stored: STORED,
         stackedOn: {
            compare: "none",
            from: "unread",
            unreadUpstreams: ["root"],
         },
         producer: "0.18.7",
      });
      expect(c.columns[0]).toMatchObject({
         compareFrom: "unread",
         unreadUpstreams: ["root"],
      });
      expect(parseContract(JSON.parse(JSON.stringify(c)))).toEqual(c);
      expect(
         contractOf("none", { compareFrom: "maybe" }).columns[0].compareFrom,
      ).toBeUndefined();
      // unreadUpstreams is read only beside an unread verdict.
      expect(
         contractOf("none", { compareFrom: "read", unreadUpstreams: ["x"] })
            .columns[0].unreadUpstreams,
      ).toBeUndefined();
   });

   it("inherits unread through a stacked table only when every none it takes is unread", () => {
      const unread = contractOf("none", { compareFrom: "unread" });
      const read = contractOf("none", { compareFrom: "read" });
      const exact = contractOf("exact", { compareFrom: "read" });
      expect(
         weakestStringVerdict([
            { contract: exact, sourceEntityId: "a" },
            { contract: unread, sourceEntityId: "b" },
         ]),
      ).toEqual({ compare: "none", from: "unread", unreadUpstreams: ["b"] });
      expect(
         weakestStringVerdict([
            { contract: unread, sourceEntityId: "b" },
            { contract: read, sourceEntityId: "c" },
         ]),
      ).toEqual({ compare: "none", from: "read" });
      // A stacked unread verdict carries the tables it came from forward.
      expect(
         weakestStringVerdict([
            {
               contract: contractOf("none", {
                  compareFrom: "unread",
                  unreadUpstreams: ["root"],
               }),
               sourceEntityId: "mid",
            },
         ]),
      ).toEqual({
         compare: "none",
         from: "unread",
         unreadUpstreams: ["mid", "root"],
      });
      // A table with no contract is rebuilt by its next build: unread.
      expect(
         weakestStringVerdict([{ contract: undefined, sourceEntityId: "d" }]),
      ).toEqual({ compare: "none", from: "unread", unreadUpstreams: ["d"] });
      expect(
         weakestStringVerdict([{ contract: exact, sourceEntityId: "a" }]),
      ).toEqual({ compare: "exact", from: "read" });
   });

   it("settles a none from a table it cannot name, so it never names only part of what to rebuild", () => {
      const unread = contractOf("none", { compareFrom: "unread" });
      expect(
         weakestStringVerdict([
            { contract: unread, sourceEntityId: "b" },
            { contract: undefined, sourceEntityId: "" },
         ]),
      ).toEqual({ compare: "none", from: "read" });
      expect(
         weakestStringVerdict([
            { contract: unread, sourceEntityId: "b" },
            { contract: unread, sourceEntityId: "" },
         ]),
      ).toEqual({ compare: "none", from: "read" });
   });
});

describe("an old contract's none, recorded before compareFrom was", () => {
   it("is unread when a release before 0.18.5 recorded it, and read from 0.18.5 on", () => {
      for (const producer of [
         "0.17.3",
         "0.18.0",
         "0.18.4",
         "v0.18.4",
         "V0.18.4",
         "0.18.5-rc.1",
         "0.18.4+build.7",
      ]) {
         expect(
            stringVerdictUnread(contractOf("none", { producer }), "permission"),
         ).toBe(true);
      }
      for (const producer of [
         "0.18.5",
         "0.18.5+build.7",
         "0.18.6-rc.1",
         "0.18.6",
         "0.19.0",
         "1.0.0",
      ]) {
         expect(
            stringVerdictUnread(contractOf("none", { producer }), "permission"),
         ).toBe(false);
      }
   });

   it("is judged as it reads when it records no release, or one that is not a version", () => {
      expect(stringVerdictUnread(contractOf("none"), "permission")).toBe(false);
      expect(
         stringVerdictUnread(
            contractOf("none", { producer: "dev" }),
            "permission",
         ),
      ).toBe(false);
      // Not a whole version: no Publisher release writes it.
      for (const producer of [
         "0.18.4-",
         "0.18.4junk",
         "publisher 0.18.4",
         "0.018.4",
         "00.18.4",
         "0.18.04",
      ]) {
         expect(
            stringVerdictUnread(contractOf("none", { producer }), "permission"),
         ).toBe(false);
      }
   });

   it("is settled when no read of its source could have made it: a stored collation or session default that is not binary, or a source dialect whose collations are not read", () => {
      const old = (
         over: Record<string, unknown>,
         top: Record<string, unknown> = {},
      ) =>
         parseContract({
            v: 1,
            dialect: "duckdb",
            producer: "0.18.4",
            ...top,
            columns: [
               {
                  name: "permission",
                  nativeType: "VARCHAR",
                  collation: "binary",
                  compare: "none",
                  gateExact: true,
                  ...over,
               },
            ],
         })!;
      expect(stringVerdictUnread(old({}), "permission")).toBe(true);
      expect(stringVerdictUnread(old({}), "permission", true)).toBe(true);
      expect(
         stringVerdictUnread(old({ collation: "duckdb:nocase" }), "permission"),
      ).toBe(false);
      expect(
         stringVerdictUnread(
            old({}, { defaultCollation: "duckdb:nocase" }),
            "permission",
         ),
      ).toBe(false);
      expect(stringVerdictUnread(old({}), "permission", false)).toBe(false);
      // The dialects whose collations Publisher reads, and two it does not.
      expect(
         ["duckdb", "postgres", "standardsql", "snowflake", "trino"].map(
            dialectReadsCollations,
         ),
      ).toEqual([true, true, true, false, false]);
      expect(dialectReadsCollations(undefined)).toBeUndefined();
      // Through a stacked table, and a downstream's judgement.
      expect(
         weakestStringVerdict([
            {
               contract: old({}),
               sourceEntityId: "a",
               sourceReadsCollations: false,
            },
         ]).from,
      ).toBe("read");
      const reads = {
         reads: [
            {
               upstream: "up",
               names: ["permission"],
               need: "equality" as const,
            },
         ],
      };
      const contracts = new Map([["up", old({})]]);
      expect(stringReadsVerdict(reads, contracts, () => true)).toEqual({
         unread: [{ upstream: "up", name: "permission", alsoStale: [] }],
      });
      expect(stringReadsVerdict(reads, contracts, () => false)).toHaveProperty(
         "refused",
      );
   });

   it("is never unread for a compare other than none, a column not listed, or a recorded compareFrom of read", () => {
      const old = { producer: "0.18.4" };
      expect(
         stringVerdictUnread(contractOf("equality", old), "permission"),
      ).toBe(false);
      expect(stringVerdictUnread(contractOf("none", old), "other")).toBe(false);
      expect(
         stringVerdictUnread(
            contractOf("none", { ...old, compareFrom: "read" }),
            "permission",
         ),
      ).toBe(false);
      // A recorded unread holds whatever release recorded it.
      expect(
         stringVerdictUnread(
            contractOf("none", { producer: "0.19.0", compareFrom: "unread" }),
            "permission",
         ),
      ).toBe(true);
   });
});

describe("stringReadsVerdict", () => {
   const reads = (need: "exact" | "equality", upstream = "up") => ({
      reads: [{ upstream, names: ["permission"], need }],
   });
   const over = (...cs: [string, ColumnContract][]) => new Map(cs);

   it("names the upstream whose unread verdict is the only fault", () => {
      const unread = contractOf("none", {
         compareFrom: "unread",
         unreadUpstreams: ["root"],
      });
      expect(
         stringReadsVerdict(reads("equality"), over(["up", unread])),
      ).toEqual({
         unread: [{ upstream: "up", name: "permission", alsoStale: ["root"] }],
      });
      expect(
         stringReadsVerdict(
            reads("equality"),
            over(["up", contractOf("none", { producer: "0.18.4" })]),
         ),
      ).toEqual({
         unread: [{ upstream: "up", name: "permission", alsoStale: [] }],
      });
      // Callers that cannot have it rebuilt still refuse, saying why.
      expect(stringReadsRefusal(reads("equality"), over(["up", unread]))).toBe(
         "it compares 'permission', which the table of 'up' records as " +
            "compared unlike live only because the catalog read of its build " +
            "did not complete; rebuild 'up' (with forceRefresh) so its " +
            "contract records a real verdict, then build this source",
      );
   });

   it("refuses a none a read recorded, and an old contract from 0.18.5 on, as it always has", () => {
      for (const c of [
         contractOf("none", { compareFrom: "read" }),
         contractOf("none", { producer: "0.18.5" }),
         contractOf("none"),
      ]) {
         expect(stringReadsVerdict(reads("equality"), over(["up", c]))).toEqual(
            {
               refused:
                  "it groups or compares 'permission', which the table of its upstream 'up' records as compared unlike byte order (a case-insensitive or unknown collation), so the destination would hold other groups or rows than live computes; drop storage= here and on the upstreams it reads so the chain builds in the warehouse",
            },
         );
      }
   });

   it("refuses when any string has a real fault, whatever else is unread", () => {
      const both = {
         reads: [
            { upstream: "a", names: ["permission"], need: "equality" as const },
            { upstream: "b", names: ["permission"], need: "exact" as const },
         ],
      };
      const verdict = stringReadsVerdict(
         both,
         over(
            ["a", contractOf("none", { compareFrom: "unread" })],
            ["b", contractOf("equality", { compareFrom: "read" })],
         ),
      );
      expect(verdict).toEqual({
         refused:
            "it orders 'permission', which the table of its upstream 'b' records as compared by equality only, so the destination would order its rows otherwise than live does; drop storage= here and on the upstreams it reads so the chain builds in the warehouse",
      });
   });

   it("offers each dialect the collation fix its own read can confirm", () => {
      const refusal = (kind: StringCollationKind) =>
         stringReadsRefusal(
            reads("exact"),
            over(["up", contractOf("equality", { compareFrom: "read" })]),
            () => kind,
         );
      const head =
         "it orders 'permission', which the table of its upstream 'up' " +
         "records as compared by equality only, so the destination would " +
         "order its rows otherwise than live does; ";
      const drop =
         "drop storage= here and on the upstreams it reads so the chain " +
         "builds in the warehouse";
      expect(refusal("column")).toBe(
         head +
            "give that column the C collation in Postgres (on the table's " +
            "column, or a COLLATE \"C\" in 'up''s SQL) and rebuild 'up', or " +
            drop,
      );
      expect(refusal("instance")).toBe(
         head +
            "compare it as bytes in DuckDB (no default_collation on the " +
            "instance and no COLLATE in any table, view or macro it holds, " +
            "'up''s build included) and rebuild 'up', or " +
            drop,
      );
      expect(refusal("dataset")).toBe(
         head +
            "remove the collation from the BigQuery tables 'up''s build " +
            "reads, and any COLLATE from 'up''s SQL, and rebuild 'up', or " +
            drop,
      );
      // A dialect whose collations are never read: only the warehouse build.
      expect(refusal(undefined)).toBe(head + drop);
      expect(refusal("binary")).toBe(head + drop);
   });

   it("passes a read binary verdict", () => {
      expect(
         stringReadsVerdict(
            reads("exact"),
            over(["up", contractOf("exact", { compareFrom: "read" })]),
         ),
      ).toBeUndefined();
   });
});

describe("a build's live read, as its contract records it", () => {
   const columns = ["permission"];
   const connection = (dialectName: string) => ({
      dialectName,
      runSQL: async () => ({ rows: [] }),
   });

   it("leaves every column out when BigQuery's catalog read did not complete, and keeps a read answer", async () => {
      const bq = connection("standardsql");
      expect(
         await liveCollationsOf(bq as never, "", async () => "unread")(columns),
      ).toEqual(new Map());
      expect(
         await liveCollationsOf(bq as never, "", async () => {
            throw new Error("boom");
         })(columns),
      ).toEqual(new Map());
      expect(
         await liveCollationsOf(bq as never, "", async () => false)(columns),
      ).toEqual(new Map([["permission", "unknown"]]));
      expect(
         await liveCollationsOf(bq as never, "", async () => true)(columns),
      ).toEqual(new Map([["permission", "binary"]]));
   });

   it("leaves every column out when a Postgres read fails in a way a retry may not, settles one every retry fails, and answers unknown, as read, for a dialect it does not read", async () => {
      const failing = (message: string) => ({
         dialectName: "postgres",
         runSQL: async () => {
            throw new Error(message);
         },
      });
      // As a build asks it: settled when the run's classifier says every
      // retry fails the same way.
      const asBuilt = (message: string) =>
         liveCollationsOf(
            failing(message) as never,
            "SELECT 1",
            undefined,
            (err) => classifyBuildError(err) === false,
         )(columns);
      for (const message of [
         "connect ECONNREFUSED 10.0.0.1:5432",
         "something nobody classified",
      ]) {
         expect(await asBuilt(message)).toEqual(new Map());
      }
      for (const message of [
         'syntax error at or near "FROM"',
         "permission denied for table orders",
      ]) {
         expect(await asBuilt(message)).toEqual(
            new Map([["permission", "unknown"]]),
         );
      }
      // Asked with no classifier, every failure is unread.
      expect(
         await liveCollationsOf(
            failing('syntax error at or near "FROM"') as never,
            "SELECT 1",
         )(columns),
      ).toEqual(new Map());
      expect(
         await liveCollationsOf(
            connection("snowflake") as never,
            "SELECT 1",
         )(columns),
      ).toEqual(new Map([["permission", "unknown"]]));
   });

   it("takes a BigQuery read that failed as unread, and one no rebuild changes, or a refused project-wide read caused, as read", () => {
      const mayRead: BigQueryBuildUnreadReason[] = [
         "table_types_unread",
         "table_not_listed",
         "project_unread",
         "dataset_unread",
         "dataset_table_not_listed",
         "host_unreachable",
         "host_read_failed",
         "read_failed",
      ];
      const settled: BigQueryBuildUnreadReason[] = [
         "host_table_unread",
         "collate_in_sql",
         "no_job_project",
         "table_on_other_connection",
         "table_unplaceable",
         "project_collated",
      ];
      for (const reason of mayRead) {
         expect(bigqueryUnreadMayRead({ reason })).toBe(true);
      }
      for (const reason of settled) {
         expect(bigqueryUnreadMayRead({ reason })).toBe(false);
      }
      // A dataset-scoped account: the project-wide read is refused on every
      // build, so what it causes is settled; a dataset's own read is not.
      for (const reason of ["project_unread", "table_types_unread"] as const) {
         expect(
            bigqueryUnreadMayRead({ reason, projectReadDenied: true }),
         ).toBe(false);
      }
      for (const reason of ["dataset_unread", "read_failed"] as const) {
         expect(
            bigqueryUnreadMayRead({ reason, projectReadDenied: true }),
         ).toBe(true);
      }
   });
});
