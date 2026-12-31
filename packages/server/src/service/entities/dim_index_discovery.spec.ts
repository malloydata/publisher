// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, test } from "bun:test";
import assert from "node:assert";

import {
   assertAtMostOneRequiredFilterPerIndexedDimension,
   assertNoRequiredParametersOnIndexedDimension,
   type DimIndexCandidate,
} from "./dim_index_discovery";

/** Build a candidate with sensible empties so each test states only what it exercises. */
function candidate(
   overrides: Partial<DimIndexCandidate> = {},
): DimIndexCandidate {
   return {
      sourceName: "orders",
      fieldName: "carrier",
      requiredFilterDimensions: [],
      gateDimensions: [],
      requiredParameterNames: [],
      ...overrides,
   };
}

describe("assertAtMostOneRequiredFilterPerIndexedDimension", () => {
   test("throws when an indexed dimension has more than one required filter", () => {
      const candidates = [
         candidate({ requiredFilterDimensions: ["tier", "region"] }),
      ];

      assert.throws(
         () =>
            assertAtMostOneRequiredFilterPerIndexedDimension(
               candidates,
               "orders.malloy",
            ),
         /at most one required filter/i,
      );
   });

   test("does not count access_filter gate columns as required filters", () => {
      const candidates = [
         candidate({
            requiredFilterDimensions: ["tier", "report_id", "account.region"],
            gateDimensions: ["report_id", "account.region"],
         }),
      ];

      assert.doesNotThrow(() =>
         assertAtMostOneRequiredFilterPerIndexedDimension(
            candidates,
            "orders.malloy",
         ),
      );
   });

   test("still rejects two declared filters when a gate column is also present", () => {
      const candidates = [
         candidate({
            requiredFilterDimensions: ["tier", "region", "report_id"],
            gateDimensions: ["report_id"],
         }),
      ];

      assert.throws(
         () =>
            assertAtMostOneRequiredFilterPerIndexedDimension(
               candidates,
               "orders.malloy",
            ),
         /2 required filters \(tier, region\)/,
      );
   });

   test("allows exactly one required filter", () => {
      const candidates = [candidate({ requiredFilterDimensions: ["tier"] })];

      assert.doesNotThrow(() =>
         assertAtMostOneRequiredFilterPerIndexedDimension(
            candidates,
            "orders.malloy",
         ),
      );
   });

   test("allows zero required filters", () => {
      const candidates = [candidate({ requiredFilterDimensions: [] })];

      assert.doesNotThrow(() =>
         assertAtMostOneRequiredFilterPerIndexedDimension(
            candidates,
            "orders.malloy",
         ),
      );
   });
});

describe("assertNoRequiredParametersOnIndexedDimension", () => {
   test("throws when an indexed dimension's source has a required parameter", () => {
      // A source like `source: report(report_id::number)`.
      const candidates = [
         candidate({
            sourceName: "report",
            fieldName: "platform",
            requiredParameterNames: ["report_id"],
         }),
      ];

      assert.throws(
         () =>
            assertNoRequiredParametersOnIndexedDimension(
               candidates,
               "report.malloy",
            ),
         /required parameter.*report_id|#\(index\) dimension may not be declared on a parameterized source/i,
      );
   });

   test("names every required parameter when the source declares several", () => {
      // A source with several required parameters: `period_report(p_region, p_period, p_end)`.
      const candidates = [
         candidate({
            sourceName: "period_report",
            fieldName: "period_mode",
            requiredParameterNames: ["p_region", "p_period", "p_end"],
         }),
      ];

      assert.throws(
         () =>
            assertNoRequiredParametersOnIndexedDimension(
               candidates,
               "is_report.malloy",
            ),
         /p_region, p_period, p_end/,
      );
   });

   test("allows an indexed dimension on a non-parameterized source", () => {
      const candidates = [candidate({ requiredParameterNames: [] })];

      assert.doesNotThrow(() =>
         assertNoRequiredParametersOnIndexedDimension(
            candidates,
            "orders.malloy",
         ),
      );
   });
});
