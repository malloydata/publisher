// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Each build that stacks on stored tables judges the strings it compares by
 * its upstreams' contracts the same way: a rollup over its stored base
 * (`stackRollupOnStoredBase`) and a view or query over upstreams stored in
 * its destination (`buildInDestination`), as a chained source over its
 * parents does (chained_storage_build.spec.ts). An upstream whose verdict
 * was never read fails it retryable, naming that upstream; one a read
 * recorded refuses it. Both are decided before anything is compiled or run.
 */

import { describe, expect, it } from "bun:test";
import {
   ChainedShapeNotCarriedError,
   UpstreamContractUnreadError,
} from "../../../errors";
import type { StringReads } from "../domain/string_reads";
import type { ManifestEntry } from "../domain/types";
import { StorageBuildStrategy } from "./storage_build_strategy";

const UP = "up@m.malloy";
const ADDRESS = "up-address";

/** The upstream's entry, its `cat` recorded `none` as `column` says. */
function upstream(column: Record<string, unknown>): ManifestEntry {
   return {
      sourceEntityId: ADDRESS,
      sourceName: "up",
      physicalTableName: "up_t",
      connectionName: "warehouse",
      storageDestinationName: "lake",
      contract: {
         v: 1,
         dialect: "duckdb",
         columns: [
            {
               name: "cat",
               nativeType: "VARCHAR",
               collation: "binary",
               compare: "none",
               gateExact: true,
               ...column,
            },
         ],
      },
   } as ManifestEntry;
}

const GROUPS_CAT: StringReads = {
   reads: [{ upstream: UP, names: ["cat"], need: "equality" }],
};

function context(entry: ManifestEntry, upstreamDialect?: string) {
   return {
      params: {
         persistSource: {
            name: "down",
            sourceID: "down@m.malloy",
            // The model it compiles in, holding its upstream's def.
            ...(upstreamDialect
               ? {
                    _model: {
                       _modelDef: {
                          contents: {
                             up: {
                                type: "table",
                                name: "up",
                                sourceID: UP,
                                dialect: upstreamDialect,
                                fields: [],
                             },
                          },
                       },
                    },
                 }
               : {}),
         },
         environment: {
            chainBuildText: () => ({ declined: "not reached" }),
         },
         stringReads: GROUPS_CAT,
         builtEntries: { [ADDRESS]: entry },
         planFacts: { addressBySourceId: { [UP]: ADDRESS } },
      },
      destinationName: "lake",
      destinationConnection: { name: "lake" },
      physicalTableName: "down_t",
   } as never;
}

const strategy = () =>
   new StorageBuildStrategy({
      buildDownstreamViaParents: () => {
         throw new Error("not used");
      },
   });

/** The error each stacking site throws over `entry`. */
async function failures(
   entry: ManifestEntry,
   upstreamDialect?: string,
): Promise<unknown[]> {
   const s = strategy();
   const out: unknown[] = [];
   for (const run of [
      () =>
         s.stackRollupOnStoredBase(context(entry, upstreamDialect), {
            baseSourceID: UP,
            baseName: "up",
            entry,
         } as never),
      () =>
         s.buildInDestination(context(entry, upstreamDialect), {
            upstreams: [
               {
                  sourceID: UP,
                  handle: "h",
                  columns: [{ name: "cat", type: "VARCHAR" }],
               },
            ],
         } as never),
   ]) {
      try {
         await run();
         out.push(undefined);
      } catch (err) {
         out.push(err);
      }
   }
   return out;
}

describe("a rollup over its stored base, and a view over upstreams in its destination", () => {
   it("fail retryable, naming the upstream, when its string verdict was never read", async () => {
      for (const column of [
         { compareFrom: "unread", unreadUpstreams: ["root"] },
         {},
      ]) {
         const entry = upstream(column);
         if (!("compareFrom" in column)) {
            (entry.contract as { producer?: string }).producer = "0.18.4";
         }
         for (const err of await failures(entry)) {
            expect(err).toBeInstanceOf(UpstreamContractUnreadError);
            const unread = err as UpstreamContractUnreadError;
            expect(unread.code).toBe("upstream_contract_unread");
            expect(unread.staleUpstreams).toEqual(
               "compareFrom" in column ? [ADDRESS, "root"] : [ADDRESS],
            );
            expect(unread.message).toContain(
               "'down' compares 'cat' over its stored upstreams, which the " +
                  "table of 'up' records as compared unlike live only because " +
                  "the catalog read of its build did not complete",
            );
         }
      }
   });

   it("are refused when a read recorded the verdict", async () => {
      for (const err of await failures(upstream({ compareFrom: "read" }))) {
         expect(err).toBeInstanceOf(ChainedShapeNotCarriedError);
         expect((err as Error).message).toContain(
            "is never built by recomputing its upstreams from " +
               "raw, and the destination compares strings byte-exact: it " +
               "groups or compares 'cat', which the table of its upstream " +
               "'up' records as compared unlike byte order (a " +
               "case-insensitive or unknown collation), so the destination " +
               "would hold other groups or rows than live computes; give " +
               "that column a binary collation in 'up''s source and rebuild " +
               "'up', or drop storage= here and on 'up' so the chain builds " +
               "in the warehouse",
         );
      }
   });

   it("judge an old contract's none by its upstream source's dialect: unread where collations are read, refused where none are", async () => {
      const old = () => {
         const entry = upstream({});
         (entry.contract as { producer?: string }).producer = "0.18.4";
         return entry;
      };
      for (const err of await failures(old(), "postgres")) {
         expect(err).toBeInstanceOf(UpstreamContractUnreadError);
      }
      for (const err of await failures(old(), "snowflake")) {
         expect(err).toBeInstanceOf(ChainedShapeNotCarriedError);
         expect((err as Error).message).toContain("compared unlike live");
      }
   });
});
