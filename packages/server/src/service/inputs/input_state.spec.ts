// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { InputState } from "./checker";
import type { InputContract } from "./contract";
import { findingsOf, isToldByChecks, standingOf } from "./input_state";

const AT = (hour: number) => new Date(Date.UTC(2026, 0, 1, hour));

const TABLE: InputContract = {
   connectionName: "wh",
   handle: "public.orders",
   kind: "table",
   origin: "inferred",
   columns: [{ name: "id", type: "number", nativeType: "integer" }],
   schema: { dialect: "postgres" },
};
const NAME = { connectionName: "wh", handle: "public.orders" };

const BOUND: InputState = {
   verdict: { state: "bound", widened: [] },
   checkedAt: AT(12),
   lastAttempt: AT(12),
};
const broken = (
   finding: Extract<InputState["verdict"], { state: "broken" }>["finding"],
): InputState => ({ ...BOUND, verdict: { state: "broken", finding } });
const columns = [{ name: "id", expected: "integer", found: "text" }];

describe("how an input stands", () => {
   it("has the time of the last check that finished, and whether that is too old", () => {
      expect(standingOf(TABLE, BOUND)).toEqual({
         ...NAME,
         state: "bound",
         overdue: false,
         checkedAt: "2026-01-01T12:00:00.000Z",
      });
      expect(standingOf(TABLE, { ...BOUND, overdue: true }).overdue).toBe(true);
   });

   it("has no time while no check has read it", () => {
      const waiting: InputState = {
         verdict: { state: "waiting" },
         changedAt: AT(11),
      };
      expect(standingOf(TABLE, waiting)).toEqual({
         ...NAME,
         state: "waiting",
         overdue: false,
      });
   });

   it("names the columns of a broken one, and when they changed", () => {
      const state = {
         ...broken({ kind: "columns", columns }),
         changedAt: AT(9),
      };
      expect(standingOf(TABLE, state)).toMatchObject({
         state: "broken",
         changedAt: "2026-01-01T09:00:00.000Z",
         columns,
      });
   });
});

describe("what an operator is told of an input", () => {
   it("is told once for each source that reads it", () => {
      const state = broken({ kind: "columns", columns });
      const found = findingsOf(TABLE, ["s", "t"], state);
      expect(found.map((f) => [f.code, f.location])).toEqual([
         ["load-type-field-mismatch", { sourceName: "s" }],
         ["load-type-field-mismatch", { sourceName: "t" }],
      ]);
   });

   it("warns of a column that holds more now, and apart of one that holds less", () => {
      const found = findingsOf(TABLE, ["s"], {
         ...BOUND,
         verdict: { state: "bound", widened: ["id"], narrowed: ["amount"] },
      });
      expect(
         found.map((f) => [f.code, f.severity, f.detail?.tableColumns]),
      ).toEqual([
         ["load-type-field-widened", "warn", ["id"]],
         ["load-type-field-narrowed", "warn", ["amount"]],
      ]);
      expect(findingsOf(TABLE, ["s"], BOUND)).toEqual([]);
   });

   it("warns of a type that is spelled otherwise, with both releases, and of one read less exactly", () => {
      const capturedBy = { publisher: "0.30.0", malloy: "0.0.400" };
      const found = findingsOf(
         TABLE,
         ["s"],
         {
            ...BOUND,
            verdict: {
               state: "bound",
               widened: [],
               remapped: ["id"],
               imprecise: ["amount"],
            },
         },
         capturedBy,
      );
      expect(found).toMatchObject([
         {
            code: "load-type-field-remapped",
            severity: "warn",
            cause: "contract",
            detail: { tableColumns: ["id"], capturedBy },
         },
         {
            code: "load-type-field-precision",
            severity: "warn",
            cause: "origin",
            detail: { tableColumns: ["amount"] },
         },
      ]);
      expect(found[0].why).toContain("Captured by Publisher 0.30.0");
   });

   it("masks a signed link in its path", () => {
      const link = "https://h.example/a.csv?X-Amz-Signature=0123abcd";
      const found = findingsOf(
         { ...TABLE, handle: link },
         ["s"],
         broken({ kind: "connection_removed" }),
      );
      expect(found).toHaveLength(1);
      expect(JSON.stringify(found)).toContain("h.example");
      expect(JSON.stringify(found)).not.toContain("0123abcd");
   });

   it("has from the checks what a load said of an input", () => {
      expect(isToldByChecks({ detail: { virtualName: "orders" } })).toBe(true);
      expect(isToldByChecks({})).toBe(false);
   });
});

describe("a check that did not finish", () => {
   const tried = (unfinished: string) =>
      findingsOf(TABLE, ["s"], { ...BOUND, lastAttempt: AT(13), unfinished });

   it.each([
      ['password authentication failed for user "x"', "refused the connection"],
      ["Login failed for user 'x'.", "refused the connection"],
      ["The OAuth access token has expired", "refused the connection"],
      [
         "MySQL connection \"my\" could not open a session: Access denied for user 'root'@'172.17.0.1' (using password: ***",
         "refused the connection",
      ],
      ["permission denied for table orders", "did not let"],
      ["Access denied for user 'x'@'h' to database 'd'", "did not let"],
      ["connect ECONNREFUSED 10.1.2.3:5432", "could not be reached"],
      ["something odd about orders", "gave an error"],
      [
         "Connection 'md' refuses `~` in SQL: its database does not accept the setting that makes it match the whole text. Write `regexp_full_match(text, pattern)` for that, or `regexp_matches(text, pattern)` to match any part",
         "Write `regexp_full_match(text, pattern)` for that, or `regexp_matches(text, pattern)` to match any part, and publish the package again as a new version.",
      ],
   ])("says when and why, of %p", (why, said) => {
      const findings = tried(why);
      expect(findings).toMatchObject([
         { code: "load-check-incomplete", severity: "warn" },
      ]);
      expect(findings[0].message).toContain("at 2026-01-01T13:00:00.000Z");
      expect(findings[0].message).toContain(said);
   });

   it("says that no check finishes, and not that the next may, where the connection refuses a match", () => {
      const [finding] = tried(
         "Connection 'md' refuses `~` in SQL: its database does not accept the setting that makes it match the whole text. Write `regexp_full_match(text, pattern)` for that, or `regexp_matches(text, pattern)` to match any part",
      );
      expect(finding.message).toContain("no later check finishes");
      expect(finding.why).toBe(
         "The input keeps the state it had. No check of it finishes until a new version without that match is published.",
      );
      expect(tried("something odd")[0].why).toContain(
         "The next check may finish.",
      );
   });

   it("does not call an error of the SQL a refused login for the words its SQL holds", () => {
      const [finding] = tried(
         'Invalid SQL, Binder Error: Referenced column "expired" not found in FROM clause!\nLINE 1: SELECT token, expired FROM t',
      );
      expect(finding.message).not.toContain("refused the connection");
      expect(finding.message).toContain("gave an error");
   });

   it.each([
      'password authentication failed for user "hidden_place"',
      "permission denied for schema hidden_place",
      "connect ECONNREFUSED hidden_place:5432",
      "something odd about hidden_place",
   ])("never quotes the database, of %p", (why) => {
      expect(JSON.stringify(tried(why))).not.toContain("hidden_place");
   });
});
