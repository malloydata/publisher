// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { httpSpanAttributes, undiciSpanAttributes } from "./otel_url_redaction";

const SECRET = "s3cr3t-signature-value";

describe("the outgoing span hooks", () => {
   it("undici's carries the URL without its query, fragment and userinfo", () => {
      const attributes = undiciSpanAttributes({
         origin: "https://signed.example.test",
         path: `/pkg/sales.zip?sig=${SECRET}&exp=9`,
      });
      expect(attributes).toEqual({
         "url.full": "https://signed.example.test/pkg/sales.zip",
         "url.query": "",
      });
      expect(JSON.stringify(attributes)).not.toContain(SECRET);
   });

   it("http's does the same for an https.request's options, an IPv6 host included", () => {
      expect(
         httpSpanAttributes({
            protocol: "https:",
            hostname: "signed.example.test",
            port: 8443,
            path: `/pkg/sales.zip?sig=${SECRET}`,
         }),
      ).toEqual({
         "url.full": "https://signed.example.test:8443/pkg/sales.zip",
         "url.query": "",
      });
      expect(
         httpSpanAttributes({
            protocol: "https:",
            hostname: "::1",
            path: `/a?sig=${SECRET}`,
         })["url.full"],
      ).toBe("https://[::1]/a");
   });

   it("leaves a request with no query as it was", () => {
      expect(
         undiciSpanAttributes({
            origin: "http://h.test:4000",
            path: "/api/v0/status",
         }),
      ).toEqual({
         "url.full": "http://h.test:4000/api/v0/status",
         "url.query": "",
      });
   });
});
