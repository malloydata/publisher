// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How a contract's string verdict was obtained (`compareFrom`): a contract
 * records `read` for a verdict its catalog read answered (or no read can
 * change), and `unread` for the fail-closed `none` of a read that failed,
 * was refused or saw too little.
 */

import { describe, expect, it } from "bun:test";
import { type ColumnContract, parseContract } from "./column_contract";
import { liveCollationsOf } from "../run/column_contract_capture";
import { classifyBuildError } from "../run/build_failure_class";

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

describe("how a contract records each string verdict was obtained", () => {
   it("reads the provenance a contract records, and drops a value it does not know", () => {
      expect(
         contractOf("none", { compareFrom: "maybe" }).columns[0].compareFrom,
      ).toBeUndefined();
      // unreadUpstreams is read only beside an unread verdict.
      expect(
         contractOf("none", { compareFrom: "read", unreadUpstreams: ["x"] })
            .columns[0].unreadUpstreams,
      ).toBeUndefined();
   });
});

describe("a build's live read, as its contract records it", () => {
   const columns = ["permission"];
   const connection = (dialectName: string) => ({
      dialectName,
      runSQL: async () => ({ rows: [] }),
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
});
