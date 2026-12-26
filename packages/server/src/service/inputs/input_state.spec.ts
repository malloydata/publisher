// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { InputContract } from "./contract";
import { inputStateOf } from "./input_state";

const AT = (hour: number) => new Date(Date.UTC(2026, 0, 1, hour));
const OVERDUE_BEFORE = AT(11);
const NOW = { identity: "one", dialect: "postgres", readerVersion: 1 };

const TABLE: InputContract = {
   connectionName: "wh",
   handle: "public.orders",
   kind: "table",
   origin: "inferred",
   columns: [{ name: "id", type: "number", nativeType: "integer" }],
   schema: { dialect: "postgres" },
};
const SQL: InputContract = {
   ...TABLE,
   kind: "sql",
   handle: "sql:s",
   selectStr: "SELECT 1 AS id",
   columns: [{ name: "id", type: "number" }],
};

const seen = {
   connectionIdentity: "one",
   readerVersion: 1,
   checkedAt: AT(12),
   lastAttempt: AT(12),
   catalog: [{ name: "id", nativeType: "integer" }],
};
const RELEASE = { publisher: "0.31.0" };
type Seen = Parameters<typeof inputStateOf>[2];
const stateOf = (
   observed: Seen,
   input = TABLE,
   now: Parameters<typeof inputStateOf>[3] = NOW,
   notRechecked = false,
   capturedBy: Parameters<typeof inputStateOf>[6] = RELEASE,
) =>
   inputStateOf(
      input,
      ["s"],
      observed,
      now,
      notRechecked,
      OVERDUE_BEFORE,
      capturedBy,
   );

const BOUND: ReturnType<typeof inputStateOf> = {
   state: "bound",
   overdue: false,
   notRechecked: false,
   findings: [],
};

describe("the state of an input", () => {
   it("is bound, with the time of its last finished check", () => {
      expect(stateOf(seen)).toEqual({
         ...BOUND,
         checkedAt: "2026-01-01T12:00:00.000Z",
      });
   });

   it("is overdue once that check is too old, and never while it waits", () => {
      const old = { ...seen, checkedAt: AT(10) };
      expect(stateOf(old).overdue).toBe(true);
      const moved = stateOf(old, TABLE, { ...NOW, identity: "two" });
      expect(moved).toEqual({ ...BOUND, state: "waiting" });
      expect(stateOf(undefined)).toEqual({ ...BOUND, state: "waiting" });
   });

   it("names the columns of a broken one for the operator, and each source that reads it", () => {
      const broken = inputStateOf(
         TABLE,
         ["s", "t"],
         {
            ...seen,
            changedAt: AT(12),
            catalog: [{ name: "id", nativeType: "text" }],
         },
         NOW,
         false,
         OVERDUE_BEFORE,
         RELEASE,
      );
      expect(broken).toMatchObject({
         state: "broken",
         changedAt: "2026-01-01T12:00:00.000Z",
         columns: [{ name: "id", expected: "integer", found: "text" }],
      });
      expect(broken.findings.map((f) => [f.code, f.location])).toEqual([
         ["load-type-field-mismatch", { sourceName: "s" }],
         ["load-type-field-mismatch", { sourceName: "t" }],
      ]);
   });

   it("judges a contract by the release that captured it", () => {
      const input = {
         ...TABLE,
         columns: [{ name: "id", type: "sql native", nativeType: "hstore" }],
         schema: {
            dialect: "postgres",
            fields: [{ name: "id", type: "sql native", rawType: "hstore" }],
         },
      } as InputContract;
      const hidden = {
         ...seen,
         catalog: [],
         malloy: [{ name: "id", type: "sql native" }],
      };
      expect(stateOf(hidden, input).state).toBe("broken");
      const before = { publisher: "0.30.0" };
      expect(stateOf(hidden, input, NOW, false, before).state).toBe("bound");
   });

   it("is broken by a removed connection, whatever a check saw", () => {
      const { state, checkedAt, findings } = stateOf(seen, TABLE, {
         removed: true,
      });
      expect([state, checkedAt]).toEqual(["broken", undefined]);
      expect(findings).toMatchObject([{ cause: "connection" }]);
   });

   it("is bound and not rechecked for a .sql() text that no check reads", () => {
      const NONE = { ...BOUND, notRechecked: true };
      expect(stateOf(undefined, SQL, NOW, true)).toEqual(NONE);
      // The types its capture had from the database say nothing of a check.
      const typed = { ...SQL, columns: TABLE.columns };
      expect(stateOf(undefined, typed, NOW, true)).toEqual(NONE);
   });

   it("waits for the check of a .sql() text that has no native type, as 0.30.x wrote it", () => {
      const WAITING = { ...BOUND, state: "waiting" as const };
      expect(stateOf(undefined, SQL)).toEqual(WAITING);
      expect(stateOf(seen, SQL, { ...NOW, identity: "two" })).toEqual(WAITING);
      expect(stateOf(seen, SQL)).toEqual({
         ...BOUND,
         checkedAt: "2026-01-01T12:00:00.000Z",
      });
   });

   it("is bound for a file of the package, which never changes", () => {
      const own = { ...TABLE, connectionName: "duckdb" };
      expect(stateOf(undefined, own)).toEqual(BOUND);
   });
});

describe("what an operator is told of where an input is", () => {
   it("masks a signed link in its path", () => {
      const link = "https://h.example/a.csv?X-Amz-Signature=0123abcd";
      const { findings } = stateOf(
         undefined,
         { ...TABLE, handle: link },
         {
            removed: true,
         },
      );
      expect(findings).toHaveLength(1);
      expect(JSON.stringify(findings)).toContain("h.example");
      expect(JSON.stringify(findings)).not.toContain("0123abcd");
   });
});

describe("a check that did not finish", () => {
   const tried = (unfinished: string) =>
      stateOf({ ...seen, lastAttempt: AT(13), unfinished });

   it.each([
      ['password authentication failed for user "x"', "refused the connection"],
      ["Login failed for user 'x'.", "refused the connection"],
      ["The OAuth access token has expired", "refused the connection"],
      ["permission denied for table orders", "did not let"],
      ["Access denied for user 'x'@'h' to database 'd'", "did not let"],
      ["connect ECONNREFUSED 10.1.2.3:5432", "could not be reached"],
      ["something odd about orders", "gave an error"],
   ])("leaves the state and says when and why, of %p", (why, said) => {
      const { state, checkedAt, findings } = tried(why);
      expect([state, checkedAt]).toEqual(["bound", "2026-01-01T12:00:00.000Z"]);
      expect(findings).toMatchObject([
         { code: "load-check-incomplete", severity: "warn" },
      ]);
      expect(findings[0].message).toContain("at 2026-01-01T13:00:00.000Z");
      expect(findings[0].message).toContain(said);
   });

   it.each([
      'password authentication failed for user "hidden_place"',
      "permission denied for schema hidden_place",
      "connect ECONNREFUSED hidden_place:5432",
      "something odd about hidden_place",
   ])("never quotes the database, of %p", (why) => {
      expect(JSON.stringify(tried(why))).not.toContain("hidden_place");
   });

   it("is not told once the connection's settings changed", () => {
      const moved = stateOf({ ...seen, unfinished: "timeout" }, TABLE, {
         ...NOW,
         identity: "two",
      });
      expect(moved.findings).toEqual([]);
   });
});
