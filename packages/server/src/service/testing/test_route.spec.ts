// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { testFileURL } from "../../test_helpers/test_file_url";
import type { Placement } from "../core/annotations/annotation_reader";
import { annotationNearMisses } from "../model/annotation_near_miss";
import { PUBLISHER_ROUTES } from "../core/annotations/annotation_reader";
import {
   isTestFileUrl,
   isTestPath,
   isUnderTestsDirectory,
   loadsModelPath,
} from "./test_files";

function at(url: string) {
   return {
      url,
      range: {
         start: { line: 4, character: 2 },
         end: { line: 4, character: 30 },
      },
   };
}

function scan(
   text: string,
   placement: Placement,
   subject: string,
   url = testFileURL("pkg", "models", "orders.malloy"),
) {
   return annotationNearMisses([{ text, placement, subject, at: at(url) }]);
}

describe("the #(test) route in the load scan", () => {
   it("is registered on source, query, dimension and measure", () => {
      expect([...PUBLISHER_ROUTES.test.attachesTo].sort()).toEqual([
         "dimension",
         "measure",
         "query",
         "source",
      ]);
   });

   it("a well-formed #(test) gives no finding", () => {
      expect(
         scan('#(test) unique=["order_id"] rows.min=1', "source", "orders"),
      ).toEqual([]);
      expect(
         scan("#(test) unique not_null", "dimension", "orders.order_id"),
      ).toEqual([]);
      expect(scan("#(test) expect.empty", "query", "q")).toEqual([]);
      expect(scan("#(test) range.min=0", "measure", "orders.revenue")).toEqual(
         [],
      );
   });

   it("an unknown key fails the load as test-unknown-key", () => {
      const findings = scan('#(test) uniq=["order_id"]', "source", "orders");
      expect(findings).toHaveLength(1);
      expect(findings[0]).toMatchObject({
         route: "test",
         code: "test-unknown-key",
         outcome: "malformed",
         subject: "orders",
      });
      expect(findings[0].message).toContain("did you mean `unique=`?");
      expect(findings[0].at?.range.start.line).toBe(4);
   });

   it("a misspelled #(tests) is a malformed near miss", () => {
      const findings = scan("#(tests) unique", "dimension", "orders.order_id");
      expect(findings).toHaveLength(1);
      expect(findings[0]).toMatchObject({
         route: "test",
         code: "annotation-near-miss",
         outcome: "malformed",
      });
      expect(findings[0].message).toContain("did you mean `#(test)`?");
   });

   it("#(test) on a view is test-invalid", () => {
      const findings = scan("#(test) unique", "view", "orders.by_region");
      expect(findings).toHaveLength(1);
      expect(findings[0]).toMatchObject({
         code: "test-invalid",
         outcome: "malformed",
      });
      expect(findings[0].message).toContain("misplaced");
   });

   it("a key at the wrong placement is test-invalid", () => {
      const findings = scan(
         "#(test) expect.empty",
         "dimension",
         "orders.order_id",
      );
      expect(findings.map((f) => f.code)).toEqual(["test-invalid"]);
   });

   it("two tests with one name fail the load", () => {
      const note = {
         text: "#(test) unique",
         placement: "dimension" as const,
         subject: "orders.order_id",
         at: at(testFileURL("pkg", "models", "orders.malloy")),
      };
      const findings = annotationNearMisses([note, note]);
      expect(findings.map((f) => f.code)).toEqual(["test-invalid"]);
      expect(findings[0].message).toContain(
         "two tests are named `orders.order_id.unique`",
      );
   });

   it("a note in a *.test.malloy file is skipped by the load scan", () => {
      expect(
         scan(
            "#(test) uniq",
            "dimension",
            "orders.order_id",
            testFileURL("pkg", "orders.test.malloy"),
         ),
      ).toEqual([]);
      expect(
         scan(
            "#(test) expect.rowz=[]",
            "query",
            "q",
            testFileURL("pkg", "tests", "unit", "q.test.malloy"),
         ),
      ).toEqual([]);
   });

   // BUG: isTestFileUrl matches `/tests/` anywhere in the absolute URL, so a
   // package that lives under any directory named `tests` has every model
   // file's #(test) notes skipped by the load scan.
   it("a model file in a package under a directory named tests is still checked", () => {
      expect(
         scan(
            "#(test) uniq",
            "dimension",
            "orders.order_id",
            testFileURL(
               "home",
               "ci",
               "tests",
               "shop",
               "models",
               "orders.malloy",
            ),
         ),
      ).toHaveLength(1);
   });
});

describe("the skip rule", () => {
   it("isTestPath: a *.test.malloy file, or anything under tests/", () => {
      expect(isTestPath("orders.test.malloy")).toBe(true);
      expect(isTestPath("models/orders.test.malloy")).toBe(true);
      expect(isTestPath("tests/unit/q.malloy")).toBe(true);
      expect(isTestPath("tests")).toBe(true);
      expect(isTestPath("models/orders.malloy")).toBe(false);
      expect(isTestPath("testsuite/q.malloy")).toBe(false);
      expect(isTestPath("models/tests/q.malloy")).toBe(false);
   });

   it("isUnderTestsDirectory is the package root's tests/ only", () => {
      expect(isUnderTestsDirectory("tests/fixtures/a.csv")).toBe(true);
      expect(isUnderTestsDirectory("models/tests/a.csv")).toBe(false);
      expect(isUnderTestsDirectory("tests2/a.csv")).toBe(false);
   });

   it("isTestFileUrl", () => {
      expect(isTestFileUrl(undefined)).toBe(false);
      expect(isTestFileUrl(testFileURL("pkg", "orders.test.malloy"))).toBe(
         true,
      );
      // Judged by the suffix: a `tests/` folder in an absolute URL may be any
      // folder above the package.
      expect(isTestFileUrl(testFileURL("pkg", "tests", "q.malloy"))).toBe(
         false,
      );
      expect(isTestFileUrl(testFileURL("pkg", "models", "orders.malloy"))).toBe(
         false,
      );
   });

   it("outside a test run, a load compiles every model but the test models", () => {
      expect(loadsModelPath("models/orders.malloy")).toBe(true);
      expect(loadsModelPath("orders.test.malloy")).toBe(false);
      expect(loadsModelPath("tests/q.malloy")).toBe(false);
   });
});
