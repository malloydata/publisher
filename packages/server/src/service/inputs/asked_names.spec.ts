// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { inputKey } from "../model/ir/column_reads";
import {
   AskedNames,
   type CompiledFor,
   type ConnectionNow,
} from "./asked_names";

const onBigQuery = (
   project?: string,
   dialect: string | undefined = "standardsql",
): ConnectionNow => ({
   name: "bq",
   connectionType: "bigquery",
   dialect,
   ...(project !== undefined && { bigQueryProject: project }),
});
const LAKE: ConnectionNow = {
   name: "lake",
   connectionType: "ducklake",
   dialect: "duckdb",
};
const COMPILED: CompiledFor = {
   readAt: [{ connection: "bq", asked: "d.t", held: "p.d.t" }],
   dialects: [{ name: "bq", dialect: "standardsql" }],
};
const over = (compiled: CompiledFor, ...now: ConnectionNow[]) =>
   new AskedNames(compiled, (name) => now.find((one) => one.name === name));
const never = () => false;

describe("a version's names against the connections as they are now", () => {
   it("finds each table where it was read", () => {
      const names = over(COMPILED, onBigQuery("p"));
      expect(names.table("bq", "p.d.t", never)).toBe("there");
      expect(names.refused.size).toBe(0);
      expect(names.otherDialect.size).toBe(0);
      expect(names.dialectUnknown.size).toBe(0);
   });

   it("refuses a table that its name no longer leads to, by whatever way it is reached", () => {
      const names = over(COMPILED, onBigQuery("q"));
      const led = {
         kind: "resolves_elsewhere" as const,
         asked: "d.t",
         held: "p.d.t",
         now: "q.d.t",
      };
      expect(names.refused).toEqual(new Map([[inputKey("bq", "p.d.t"), led]]));
      // A stored table that is built there since does not change it.
      expect(names.table("bq", "p.d.t", () => true)).toMatchObject(led);
   });

   it("refuses a table when one of its two names leads elsewhere", () => {
      const both = {
         ...COMPILED,
         readAt: [
            { connection: "bq", asked: "p.d.t", held: "p.d.t" },
            ...COMPILED.readAt,
         ],
      };
      expect(
         over(both, onBigQuery("q")).table("bq", "p.d.t", never),
      ).toMatchObject({ asked: "d.t" });
   });

   it("refuses a table that a name was recorded at, where the settings move no name", () => {
      const names = over(
         {
            readAt: [{ connection: "pg", asked: "d.t", held: "other.t" }],
            dialects: [],
         },
         { name: "pg", connectionType: "postgres", dialect: "postgres" },
      );
      expect(names.table("pg", "other.t", never)).toMatchObject({ now: "d.t" });
   });

   it("refuses no table where the settings cannot say", () => {
      expect(over(COMPILED, onBigQuery()).table("bq", "p.d.t", never)).toBe(
         "undetermined",
      );
      const elsewhere = {
         readAt: [{ connection: "up", asked: "d.t", held: "p.d.t" }],
         dialects: [{ name: "up", dialect: "standardsql" }],
      };
      const names = over(elsewhere, {
         name: "up",
         connectionType: "publisher",
      });
      expect(names.table("up", "p.d.t", never)).toBe("undetermined");
      expect(names.refused.size).toBe(0);
   });

   it("refuses a table that nothing recorded, unless the version's bind named it there or its own name leads to it", () => {
      const none = { readAt: [], dialects: [] };
      const names = over(none, onBigQuery("p"), LAKE);
      expect(names.table("bq", "d.t", never)).toEqual({
         kind: "resolves_elsewhere",
         asked: "d.t",
         held: "d.t",
         now: "p.d.t",
      });
      expect(names.table("lake", "d.t", never)).toMatchObject({
         now: "lake.d.t",
      });
      expect(names.table("bq", "p.d.t", never)).toBe("there");
      expect(names.table("bq", "d.t", () => true)).toBe("there");
   });

   it("compares the dialect of each connection that was compiled for, one with no table too", () => {
      const compiled = {
         readAt: [],
         dialects: [
            { name: "bq", dialect: "snowflake" },
            { name: "lake", dialect: "duckdb" },
         ],
      };
      expect(over(compiled, onBigQuery("p"), LAKE).otherDialect).toEqual(
         new Map([["bq", { expected: "snowflake", found: "standardsql" }]]),
      );
      // Not known is not the same.
      const { otherDialect, dialectUnknown } = over(compiled, {
         name: "bq",
         connectionType: "publisher",
      });
      expect(otherDialect.size).toBe(0);
      expect([...dialectUnknown]).toEqual(["bq"]);
   });

   it("says nothing of a connection that is gone", () => {
      const names = over(COMPILED);
      expect(names.table("bq", "p.d.t", never)).toBe("there");
      expect(names.refused.size + names.otherDialect.size).toBe(0);
      expect(names.dialectUnknown.size).toBe(0);
   });
});
