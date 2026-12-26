// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { hasCredential } from "./embedded_credential";

describe("hasCredential", () => {
   it.each([
      "https://b.s3.amazonaws.com/a?X-Amz-Credential=c&X-Amz-Signature=0123",
      "SELECT * FROM 'https://storage.googleapis.com/b/a?X-Goog-Signature=01'",
      "SELECT * FROM 'https://storage.googleapis.com/b/a?GoogleAccessId=x&Expires=1&Signature=a'",
      "SELECT * FROM 'https://a.blob.core.windows.net/c/f?sig=abc&sv=2022'",
      "SELECT * FROM postgres_scan('postgres://u:pw@h/db', 's', 't')",
      "SELECT * FROM postgres_scan('host=h user=u password=pw', 's', 't')",
      "SELECT * FROM postgres_scan('host=h password=''pw''', 's', 't')",
      "SELECT 'Server=h;Pwd=x' AS a",
      "SELECT 'host=h password=Pa$$w0rd' AS a",
      "-- don't\nSELECT 'host=h password=pw' AS a",
      "SELECT * FROM postgres_scan($$host=h password=pw$$, 's', 't')",
   ])("finds the one in %s", (text) => {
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
         const started = performance.now();
         hasCredential(text.repeat(50_000));
         expect(performance.now() - started).toBeLessThan(1_000);
      }
   });
});
