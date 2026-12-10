// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * G-P4: a `filter<T>` given's value is not parsed when it is bound. An
 * unparseable filter is accepted, and the query then fails at compile with
 * `compiler-filter-parse-error` and the message "Filter expression parse
 * error: [object Object]." (no `*-given-*` code, no readable reason).
 *
 * Malloy issue: none filed yet.
 * When this fails (the binder parses a filter value and refuses it with a
 * given code), delete Publisher's `assertFilterGivensParse` and
 * `FILTER_PARSERS`, and their call sites.
 */

import { SingleConnectionRuntime } from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, describe, expect, it } from "bun:test";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

describe("G-P4: an unparseable filter given", () => {
   it("binds, then fails the compile with an unreadable message", async () => {
      const materializer = new SingleConnectionRuntime({
         connection: conn,
      }).loadModel(`##! experimental.givens
given: F :: filter<string> is f'US'
source: s is duckdb.sql("select 'US' as c") extend { where: c ~ $F }
`);
      const problems = await materializer
         .loadQuery("run: s -> { group_by: c }")
         .run({ givens: { F: "%((" } })
         .then(() => [])
         .catch(
            (e: { problems?: { code: string; message: string }[] }) =>
               e.problems?.map((p) => `${p.code}: ${p.message}`) ?? [],
         );
      expect(problems).toEqual([
         "compiler-filter-parse-error: Filter expression parse error: [object Object].",
      ]);
   });
});
