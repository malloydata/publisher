// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   pageContextScript,
   parsePageContextHeader,
   type PageContext,
} from "./page_context";

const context = (over: Partial<PageContext> = {}): PageContext => ({
   v: 1,
   environment: "env",
   package: "pkg",
   versionId: "1.0.0",
   apiBase: "/api/v0",
   hostOrigins: ["'self'"],
   ...over,
});

/** The JSON text inside the element. */
function jsonOf(script: string): string {
   const match =
      /^<script type="application\/json" id="publisher-context">([\s\S]*)<\/script>$/.exec(
         script,
      );
   if (!match) throw new Error(`not the context element: ${script}`);
   return match[1];
}

describe("pageContextScript", () => {
   it("is one JSON data block that parses back to the context", () => {
      const ctx = context({ versionId: null, hostOrigins: [] });
      expect(JSON.parse(jsonOf(pageContextScript(ctx)))).toEqual(ctx);
   });

   it("is ASCII only, whatever the values hold", () => {
      const ctx = context({
         environment: 'é"日本\u{1f600}\u2028\u2029</script><!--&',
      });
      const script = pageContextScript(ctx);
      // eslint-disable-next-line no-control-regex -- asserting nothing outside printable ASCII
      expect(/^[\x20-\x7e]*$/.test(script)).toBe(true);
      expect(JSON.parse(jsonOf(script))).toEqual(ctx);
   });

   it("escapes the characters that could end the element or open a comment", () => {
      const json = jsonOf(
         pageContextScript(context({ package: "</script><!-- & -->" })),
      );
      expect(json).not.toMatch(/[<>&]/);
      expect(json).toContain("\\u003c/script\\u003e");
   });

   it("writes U+2028 and U+2029 as escapes", () => {
      const json = jsonOf(
         pageContextScript(context({ package: "a\u2028\u2029b" })),
      );
      expect(json).toContain("a\\u2028\\u2029b");
   });
});

describe("parsePageContextHeader", () => {
   const override = (value: unknown) => {
      const parsed = parsePageContextHeader(JSON.stringify(value));
      if (!parsed || !("override" in parsed)) {
         throw new Error(`expected an override: ${JSON.stringify(parsed)}`);
      }
      return parsed.override;
   };
   const invalid = (value: unknown) =>
      expect(
         parsePageContextHeader(
            typeof value === "string" ? value : JSON.stringify(value),
         ),
      ).toHaveProperty("invalid");

   it("is nothing for an absent header", () => {
      expect(parsePageContextHeader(undefined)).toBeUndefined();
   });

   it("reads each overridable field", () => {
      expect(
         override({
            environment: "acme_prod",
            package: "orders",
            apiBase: "/publisher/api/v0",
         }),
      ).toEqual({
         environment: "acme_prod",
         package: "orders",
         apiBase: "/publisher/api/v0",
      });
   });

   it("reads an empty object as no override, and ignores unknown keys", () => {
      expect(override({})).toEqual({});
      expect(override({ pathPrefix: "/x", other: 1 })).toEqual({});
   });

   it("never reads hostOrigins, so frameAncestors alone decides who may embed", () => {
      for (const hostOrigins of [[], ["https://a.example"], ["*"], "x", 1]) {
         expect(override({ hostOrigins })).toEqual({});
      }
      expect(
         override({ package: "orders", hostOrigins: ["https://a.example"] }),
      ).toEqual({ package: "orders" });
   });

   it("refuses the whole header when one field is bad", () => {
      invalid({ environment: "ok", apiBase: "//evil.example" });
   });

   it("refuses names that are not short plain strings, and the two that become a climbing path segment", () => {
      invalid({ environment: 5 });
      invalid({ package: "" });
      invalid({ package: "x".repeat(257) });
      invalid({ environment: "a\nb" });
      invalid({ environment: "a\u007fb" });
      for (const name of [".", ".."]) {
         invalid({ environment: name });
         invalid({ package: name });
      }
      expect(override({ package: "x".repeat(256) })).toEqual({
         package: "x".repeat(256),
      });
   });

   it("refuses a name of only whitespace and one that is not well formed text, a lone surrogate escaped in the header's JSON included", () => {
      invalid({ environment: " " });
      invalid({ package: "\t\u00a0" });
      invalid({ environment: "a\ud800" });
      invalid('{"package":"x\\udc00y"}');
      expect(override({ package: "a b " })).toEqual({ package: "a b " });
      expect(override({ environment: "\ud83d\ude00" })).toEqual({
         environment: "\ud83d\ude00",
      });
   });

   it("serves the names a gateway's own registry allows, which the routes' name rule does not: spaces, accents, a leading dot", () => {
      for (const name of ["a b", "caf\u00e9", ".hidden", "a/b", "<b>"]) {
         expect(override({ environment: name, package: name })).toEqual({
            environment: name,
            package: name,
         });
      }
   });

   it("refuses an apiBase that is not a plain absolute path", () => {
      for (const bad of [
         "api/v0",
         "https://evil.example/api",
         "//evil.example/api",
         "/a\\b",
         "/a\nb",
         "",
         5,
         "/" + "x".repeat(1024),
         "/api?x=1",
         "/api#frag",
         "/..",
         "/a/../b",
         "/a/..",
         "/a/%2e%2e/b",
         "/a/.%2E/b",
         "/a/%2E%2e",
      ]) {
         invalid({ apiBase: bad });
      }
      expect(override({ apiBase: "/" })).toEqual({ apiBase: "/" });
      expect(override({ apiBase: "/a/..b/c./.d" })).toEqual({
         apiBase: "/a/..b/c./.d",
      });
   });

   it("refuses what is not a JSON object", () => {
      invalid("not json");
      invalid("[]");
      invalid("null");
      invalid("5");
      invalid('"x"');
   });
});
