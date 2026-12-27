// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, it } from "bun:test";
import type { CheckRead, LoadFinding } from "./binding_check";
import { refusedToModels, type InputVerdict } from "./refusal";
import { inputKey } from "../model/ir/column_reads";

// A refusal is left out for a model's source only when it is certain to be
// about columns no model reads. Any doubt keeps it.

const KEY = inputKey("wh", "orders");
const read = (extra: Partial<CheckRead> = {}): CheckRead => ({
   connectionName: "wh",
   handle: "orders",
   kind: "table",
   sources: ["live", "orders_x"],
   extractOnlyColumns: ["status"],
   ...extra,
});
const finding = (code: string, tableColumns?: unknown): LoadFinding =>
   ({
      id: code,
      code,
      severity: "error",
      detail: { tableColumns },
   }) as unknown as LoadFinding;
const verdicts = (...findings: LoadFinding[]) =>
   new Map<string, InputVerdict>([
      [
         KEY,
         {
            connectionName: "wh",
            handle: "orders",
            verdict: "refused",
            reason: "refused",
            findings,
            at: "2026-12-25T00:00:00.000Z",
         },
      ],
   ]);
const retyped = finding("load-type-field-mismatch", ["status"]);

it.each([
   ["another type", retyped],
   ["gone", finding("load-type-field-missing", ["status"])],
])("leaves out a column only an extract reads: %s", (_why, about) => {
   expect(refusedToModels(verdicts(about), [read()]).has(KEY)).toBe(false);
});

it.each<[string, LoadFinding[], CheckRead[]]>([
   ["the table is gone", [finding("load-table-missing")], [read()]],
   [
      "a finding names no column",
      [finding("load-type-field-mismatch")],
      [read()],
   ],
   [
      "a finding names an empty list",
      [finding("load-type-field-mismatch", [])],
      [read()],
   ],
   [
      "a finding of another code names the column",
      [finding("load-table-unreadable", ["status"])],
      [read()],
   ],
   [
      "a model reads one of the columns named",
      [finding("load-type-field-mismatch", ["status", "id"])],
      [read()],
   ],
   [
      "another finding is about a model's column",
      [retyped, finding("load-type-field-missing", ["id"])],
      [read()],
   ],
   ["the refusal has no finding", [], [read()]],
   [
      "which columns only an extract reads is not known",
      [retyped],
      [read({ extractOnlyColumns: undefined })],
   ],
   ["no read of the table is known", [retyped], []],
   [
      "two inputs share the table",
      [retyped],
      [read(), read({ kind: "virtual", extractOnlyColumns: undefined })],
   ],
   [
      "two inputs share the table, in the other order",
      [retyped],
      [read({ kind: "virtual", extractOnlyColumns: undefined }), read()],
   ],
])("keeps the refusal when %s", (_why, findings, reads) => {
   expect(refusedToModels(verdicts(...findings), reads).get(KEY)?.verdict).toBe(
      "refused",
   );
});
