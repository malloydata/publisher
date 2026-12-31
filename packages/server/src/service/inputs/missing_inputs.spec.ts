// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, it } from "bun:test";
import type { MissingInput } from "./capture";
import { missingInputsAnswer } from "./missing_inputs";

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
