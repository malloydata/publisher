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

   describe("of a version whose contract has a name elsewhere by now", () => {
      const at = (place: string, project: string, canCompile?: boolean) =>
         new AskedNames(COMPILED, () => onBigQuery(project), {
            placeOf: () => place,
            canCompile,
         });
      const KEY = inputKey("bq", "p.d.t");

      it("has it compiled again, and refuses nothing meanwhile", () => {
         const names = at("q.d.t", "q");
         expect([...names.outdated]).toEqual([KEY]);
         expect(names.refused.size).toBe(0);
      });

      it("refuses it where the settings lead the name elsewhere than the contract", () => {
         const names = at("q.d.t", "r");
         // It is compiled again too, for the contract's.
         expect([...names.outdated]).toEqual([KEY]);
         expect(names.refused.get(KEY)).toMatchObject({
            held: "q.d.t",
            now: "r.d.t",
         });
      });

      it("refuses it once it could not be compiled again", () => {
         const names = at("q.d.t", "q", false);
         expect(names.outdated.size).toBe(0);
         expect(names.refused.get(KEY)).toMatchObject({
            held: "p.d.t",
            now: "q.d.t",
         });
      });

      it("says of one table what it says of the version's names", () => {
         const asked = (names: AskedNames, name: string) =>
            names.asked({ connection: "bq", path: name });
         expect(asked(at("q.d.t", "q"), "d.t")).toBe("outdated");
         expect(asked(at("q.d.t", "r"), "d.t")).toMatchObject({
            now: "r.d.t",
         });
         expect(asked(at("p.d.t", "p"), "d.t")).toBeUndefined();
         expect(asked(at("p.d.t", "p"), "d.other")).toBeUndefined();
         // Nothing says where a name is read that is not recorded.
         expect(asked(at("q.d.t", "r"), "d.other")).toMatchObject({
            now: "r.d.t",
         });
         expect(at("q.d.t", "r").asked()).toMatchObject({ now: "r.d.t" });
         expect(
            at("q.d.t", "r").asked({ connection: "pg", path: "d.t" }),
         ).toBeUndefined();
      });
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
