// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { parseSourceID } from "./source_id";
import { testFileURL, testSourceID } from "../test_helpers/test_file_url";

describe("parseSourceID", () => {
   it("splits at the URL's own @, whatever the name holds", () => {
      expect(parseSourceID(testSourceID("a@b", "p", "m.malloy"))).toEqual({
         name: "a@b",
         url: testFileURL("p", "m.malloy"),
      });
      expect(
         parseSourceID(testSourceID("line\nbreak", "p", "m.malloy"))?.name,
      ).toBe("line\nbreak");
   });

   it("keeps an @ in the URL's path inside the URL", () => {
      expect(
         parseSourceID(testSourceID("orders", "x", "@scope", "m.malloy")),
      ).toEqual({
         name: "orders",
         url: testFileURL("x", "@scope", "m.malloy"),
      });
   });

   it("keeps a path segment that reads as `@scheme:` inside the URL", () => {
      expect(
         parseSourceID(testSourceID("orders", "x", "@scope:pkg", "m.malloy")),
      ).toEqual({
         name: "orders",
         url: testFileURL("x", "@scope:pkg", "m.malloy"),
      });
   });

   it("reads any URL scheme, with or without //", () => {
      expect(parseSourceID("x@urn:y")).toEqual({ name: "x", url: "urn:y" });
   });

   it("is undefined for anything else", () => {
      expect(parseSourceID("orders")).toBeUndefined();
      expect(parseSourceID(undefined)).toBeUndefined();
      expect(parseSourceID(7)).toBeUndefined();
   });
});
