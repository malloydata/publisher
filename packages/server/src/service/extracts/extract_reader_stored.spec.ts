// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored source over an extract's reader fails the load
 * (`extract-reader-stored`), whatever stores it and however it reaches the
 * reader: its own table, a join, the source a query-derived source, a
 * rollup or a persisted view is built over, or the plan's record of it. A
 * stored source that reads no extract is untouched.
 */

import { describe, expect, it } from "bun:test";
import {
   EXTRACT_READER_STORED,
   extractReaderStoredLines,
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
   viaj: {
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

const linesOf = (subjects: StoredSubject[]) =>
   extractReaderStoredLines(subjects, () => CONTENTS, BOUND);

describe("extract-reader-stored", () => {
   it("names every stored source over a reader, by every route", () => {
      const lines = linesOf([
         subject({
            name: "daily",
            origin: "materialize",
            definitions: ["daily"],
         }),
         subject({
            name: "daily2",
            origin: "materialize",
            storage: true,
            definitions: ["daily"],
         }),
         subject({ name: "viaj", origin: "persist", definitions: ["viaj"] }),
         subject({
            name: "orders__rollup__name__1",
            origin: "rollup",
            definitions: ["orders__rollup__name__1", "orders"],
         }),
         subject({
            name: "orders__by_name__view",
            origin: "view",
            definitions: ["orders__by_name__view", "orders"],
         }),
         // Known only from the plan's record of it.
         subject({
            name: "q",
            origin: "query",
            record: { message: `reads "credible.extracts.${PHYSICAL}"` },
         }),
      ]);
      expect(lines).toHaveLength(6);
      for (const line of lines) {
         expect(line).toContain("credible.orders");
         expect(line.endsWith(`[${EXTRACT_READER_STORED}]`)).toBe(true);
      }
      expect(lines[0]).toStartWith('m.malloy: #(materialize) on "daily"');
      expect(lines[1]).toContain('#(materialize) storage= on "daily2"');
      expect(lines[3]).toContain("#(rollup)");
   });

   it("leaves a stored source that reads no extract, and a package that binds none", () => {
      expect(
         linesOf([
            subject({
               name: "customers",
               origin: "materialize",
               definitions: ["customers"],
            }),
         ]),
      ).toEqual([]);
      expect(
         extractReaderStoredLines(
            [subject({ name: "daily", definitions: ["daily"] })],
            () => CONTENTS,
            new Map(),
         ),
      ).toEqual([]);
   });

   it("names a subject once, matching the physical name case-blind", () => {
      const lines = extractReaderStoredLines(
         [
            subject({ name: "daily", definitions: ["daily"] }),
            subject({ name: "daily", definitions: ["daily"] }),
            subject({
               name: "upper",
               record: { sql: `SELECT * FROM ${PHYSICAL.toUpperCase()}` },
            }),
         ],
         () => CONTENTS,
         BOUND,
      );
      expect(lines).toHaveLength(2);
   });
});
