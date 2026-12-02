// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored source over an extract's reader fails the load
 * (`extract-reader-stored`), in the contract's wording, named as its author
 * wrote it. A stored source is read whole (its own table, its joins, the
 * source it is built over, a rollup's join basis); a persisted view or
 * named query only by its own build SQL, so one that never uses a join to a
 * reader is not refused, and one that does is.
 */

import { describe, expect, it } from "bun:test";
import {
   EXTRACT_READER_STORED,
   extractReaderStoredFindings,
   type StoredSubject,
} from "./extract_reader_stored";

const PHYSICAL = "orders__x0123456789abcdef";
const BOUND = new Map([[PHYSICAL, "credible.orders"]]);

const reader = {
   type: "table",
   connection: "credible",
   tablePath: `credible.extracts.${PHYSICAL}`,
};
const CONTENTS: Record<string, unknown> = {
   orders: reader,
   daily: { type: "query_source", query: { structRef: reader } },
   cust: {
      type: "table",
      tablePath: "credible.main.customers",
      fields: [{ name: "o", join: "many", ...reader }],
   },
   customers: { type: "table", tablePath: "credible.main.customers" },
};

const subject = (over: Partial<StoredSubject>): StoredSubject => ({
   name: "x",
   modelPath: "m.malloy",
   definitions: [],
   record: {},
   ...over,
});

const findingsOf = (subjects: StoredSubject[]) =>
   extractReaderStoredFindings(subjects, () => CONTENTS, BOUND);

describe("extract-reader-stored", () => {
   it("names a stored source over a reader in the contract's words, at its line", () => {
      const [finding] = findingsOf([
         subject({
            name: "daily",
            origin: "materialize",
            line: 7,
            definitions: ["daily"],
         }),
      ]);
      expect(finding).toEqual({
         code: EXTRACT_READER_STORED,
         modelPath: "m.malloy",
         line: 7,
         message:
            "daily stores a table over orders, which reads the extract into credible.orders: an extract's refresh would not rebuild it. Read orders live, or store over the extract query's own source",
      });
   });

   it("reads a stored source whole: through a join, a derivation, a rollup's join basis", () => {
      const findings = findingsOf([
         subject({
            name: "daily",
            origin: "materialize",
            definitions: ["daily"],
         }),
         subject({ name: "cust", origin: "persist", definitions: ["cust"] }),
         subject({ name: "cust", origin: "rollup", definitions: ["cust"] }),
         subject({
            name: "q",
            origin: "materialize",
            record: { message: `reads "credible.extracts.${PHYSICAL}"` },
         }),
      ]);
      expect(findings.map((f) => f.message.split(" ")[0])).toEqual([
         "daily",
         "cust",
         "q",
      ]);
   });

   it("reads a persisted view or query only by its own SQL: a view that never uses a join to a reader is not refused", () => {
      // `cust` joins `o is orders`; `by_cust` groups by its own column.
      expect(
         findingsOf([
            subject({
               name: "by_cust",
               origin: "view",
               definitions: ["cust"],
               ownSql:
                  'SELECT customer_name, COUNT(1) AS k FROM credible.main.customers AS "base" GROUP BY 1',
            }),
            subject({
               name: "q_three",
               origin: "query",
               definitions: ["cust"],
               ownSql: "SELECT 3 AS three FROM credible.main.customers",
            }),
         ]),
      ).toEqual([]);
      // The same view using the join is.
      const [used] = findingsOf([
         subject({
            name: "by_cust",
            origin: "view",
            definitions: ["cust"],
            ownSql: `SELECT customer_name, COUNT(o.id) FROM credible.main.customers LEFT JOIN credible.extracts.${PHYSICAL} AS o ON 1=1 GROUP BY 1`,
         }),
      ]);
      expect(used?.message).toStartWith("by_cust stores a table over orders");
   });

   it("reads a view or query whole when its own SQL is not had, failing closed", () => {
      expect(
         findingsOf([
            subject({ name: "by_cust", origin: "view", definitions: ["cust"] }),
         ]),
      ).toHaveLength(1);
   });

   it("leaves a stored source that reads no extract, and a package that binds none", () => {
      expect(
         findingsOf([
            subject({
               name: "customers",
               origin: "materialize",
               definitions: ["customers"],
            }),
         ]),
      ).toEqual([]);
      expect(
         extractReaderStoredFindings(
            [subject({ name: "daily", definitions: ["daily"] })],
            () => CONTENTS,
            new Map(),
         ),
      ).toEqual([]);
   });

   it("names a reader that is no model's source by its target's .table(), once per subject", () => {
      const findings = extractReaderStoredFindings(
         [
            subject({
               name: "upper",
               record: { sql: `SELECT * FROM ${PHYSICAL.toUpperCase()}` },
            }),
            subject({
               name: "upper",
               record: { sql: `SELECT * FROM ${PHYSICAL}` },
            }),
         ],
         () => ({}),
         BOUND,
      );
      expect(findings).toHaveLength(1);
      expect(findings[0].message).toContain(
         "over credible.table('orders'), which reads",
      );
   });
});
