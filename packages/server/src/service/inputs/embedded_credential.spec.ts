// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { textsWithCredential } from "../../test_helpers/embedded_credentials";
import { hasCredential } from "./embedded_credential";

describe("hasCredential", () => {
   it.each(textsWithCredential("0123"))("finds the one in %s", (text) => {
      expect(hasCredential(text)).toBe(true);
   });

   it.each([
      "SELECT * FROM u WHERE password = 'x'",
      "SELECT * FROM u WHERE password='x' AND host='a'",
      "SELECT * FROM a JOIN b ON a.password=b.password",
      "SELECT * FROM t WHERE token='abc' OR secret='abc' OR sig='abc'",
      "SELECT * FROM 'https://h.example/a.csv?token=abc&page=2'",
      "SELECT 'https://h.example:443/@scope/pkg' AS a, 'a@b.example' AS b",
      "project.dataset.events_*",
      "SELECT * FROM postgres_scan('host=h user=u password=' || getenv('PW'), 's', 't')",
      "SELECT regexp_replace(url, '://[^:]*:[^@]*@', '://***:***@') FROM t",
      "SELECT 'postgres://user:<password>@host/db' AS a, 'host=h password=${PW}' AS b",
      "SELECT 'https://h:443,ops@x.com' AS a, 'sqlserver://h:1433;user=a@b' AS b",
      "SELECT * FROM t WHERE dsn LIKE 'postgres://%:%@%'",
      "SELECT $$ don't $$ AS a FROM t WHERE password = pw AND host = 'a'",
      "-- it's the login table\nSELECT * FROM t WHERE password = pw AND host = 'a'",
      "/* don't */ SELECT * FROM t WHERE password = pw AND host = 'a'",
   ])("finds none in %s", (text) => {
      expect(hasCredential(text)).toBe(false);
   });

   it("takes linear time over text made to be slow", () => {
      for (const text of [
         "://",
         "://?&",
         "'x",
         "a:",
         "/*",
         "--",
         '"x',
         "$$ x",
      ]) {
         // The best of three, since a busy machine only makes one slower. Time
         // that grows with the square of the size is 16 times as long here.
         const fastest = (times: number) => {
            const slow = text.repeat(times);
            return Math.min(
               ...Array.from({ length: 3 }, () => {
                  const started = performance.now();
                  hasCredential(slow);
                  return performance.now() - started;
               }),
            );
         };
         // The 5 ms are for sizes too quick to compare.
         expect(fastest(20_000)).toBeLessThan(10 * fastest(5_000) + 5);
      }
   });
});
