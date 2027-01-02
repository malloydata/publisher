// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, it } from "bun:test";
import type { MissingInput } from "./capture";
import { missingInputsAnswer, refusedFindings } from "./missing_inputs";

const missing = (over: Partial<MissingInput>): MissingInput => ({
   connectionName: "wh",
   kind: "table",
   asked: "s.orders",
   reason: "table_unreadable",
   lacks: "schema",
   detail: "relation s.orders does not exist",
   ...over,
});

it("names each input in the way once, in a fixed order, without what the database said", () => {
   const some = [
      missing({}),
      missing({ asked: "s.items", reason: "not_finished" }),
      missing({}),
   ];
   const answer = [
      { connectionName: "wh", handle: "s.items", reason: "not_finished" },
      { connectionName: "wh", handle: "s.orders", reason: "table_unreadable" },
   ] as const;
   expect(missingInputsAnswer({ missing: some })).toEqual([...answer]);
   expect(missingInputsAnswer({ missing: [...some].reverse() })).toEqual([
      ...answer,
   ]);
   expect(missingInputsAnswer({ missing: [] })).toEqual([]);
});

it("shows no credential of a path, and nothing of an SQL text", () => {
   const answer = missingInputsAnswer({
      missing: [
         missing({
            asked: "https://files.example.com/t.parquet?X-Amz-Signature=madeupsignature",
         }),
         missing({ kind: "sql", asked: "SELECT secret_column FROM t" }),
      ],
   });
   expect(answer.map((a) => a.handle)).toContain("sql:");
   expect(JSON.stringify(answer)).not.toMatch(/madeupsignature|secret_column/);
});

const LOGIN = 'password authentication failed for user "reader"';

it("says a login that the database rejected once for its connection, whatever was read through it", () => {
   const tables = Array.from({ length: 20 }, (_, i) =>
      missing({
         asked: `s.t${i}`,
         detail: `Error fetching schema for s.t${i}: ${LOGIN}`,
      }),
   );
   const findings = refusedFindings([
      ...tables,
      missing({
         kind: "sql",
         asked: "SELECT 1",
         reason: "sql_refused",
         detail: `Invalid SQL, ${LOGIN}`,
      }),
   ]);
   expect(findings).toEqual([
      {
         scope: "package",
         cause: "connection",
         code: "load-table-missing",
         severity: "error",
         message:
            "Connection wh could not sign in to its database, which rejected its login.",
         why: `21 inputs read through it were not read. Check the credentials of the connection, and publish again. The database said: Error fetching schema for s.t0: ${LOGIN}`,
         detail: { connection: "wh" },
      },
   ]);
});

it("keeps each other refusal as it was, and each connection's login apart", () => {
   const gone = missing({});
   const findings = refusedFindings([
      missing({ asked: "s.a", detail: LOGIN }),
      gone,
      missing({ connectionName: "other", asked: "s.b", detail: LOGIN }),
   ]);
   expect(findings.map(({ message }) => message)).toEqual([
      "Connection wh could not sign in to its database, which rejected its login.",
      'Table "s.orders" on connection wh is gone or could not be read.',
      "Connection other could not sign in to its database, which rejected its login.",
   ]);
   expect(findings[0].why).toContain("One input read through it was not read.");
   expect(findings[1].why).toContain("Restore the table");
});

it.each([
   'Invalid SQL, Binder Error: Referenced column "expired" not found in FROM clause!\nCandidate bindings: "token"\n\nLINE 1: SELECT token, expired FROM (SELECT 1 AS token)',
   "Invalid SQL, Catalog Error: Table with name ordres does not exist!\n\nLINE 1: SELECT * FROM ordres WHERE msg = 'login failed'",
])("never takes an error of the SQL for a login, of %p", (detail) => {
   const [finding, ...rest] = refusedFindings([
      missing({
         kind: "sql",
         asked: "SELECT …",
         reason: "sql_refused",
         detail,
      }),
   ]);
   expect(rest).toEqual([]);
   expect(finding.code).toBe("load-sql-refused");
   expect(finding.message).toBe(
      "An SQL text on connection wh was refused by its database.",
   );
   expect(finding.why).toContain("Change the text");
   expect(finding.why).toContain(detail);
});

it("leaves what Publisher itself refuses, and a written credential, to their own findings", () => {
   const findings = refusedFindings([
      missing({ detail: LOGIN, isForbidden: true }),
      missing({ detail: LOGIN, holdsCredential: true }),
   ]);
   expect(findings.map(({ message }) => message)).toEqual([
      'Table "s.orders" on connection wh is not allowed by Publisher.',
      'Table "s.orders" on connection wh has a credential written into it.',
   ]);
});

it("does not take a missing table for a login for the words of its own name", () => {
   const asked = 'public."x: login failed y"';
   const [finding] = refusedFindings([
      missing({
         asked,
         detail: `Error fetching schema for ${asked}: Unable to read schema.`,
      }),
   ]);
   expect(finding.message).toContain("is gone or could not be read");
});

it("says what to do next by what was refused: a publish, a reload or a run", () => {
   const login = [missing({ detail: LOGIN })];
   const cure = (finding: { why: string }) =>
      /Check the credentials of the connection, and ([^.]+)\./.exec(
         finding.why,
      )?.[1];
   expect(cure(refusedFindings(login)[0])).toBe("publish again");
   expect(cure(refusedFindings(login, "reload")[0])).toBe("reload the package");
   expect(cure(refusedFindings(login, "run")[0])).toBe("run again");
});
