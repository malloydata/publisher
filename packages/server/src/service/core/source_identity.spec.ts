// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   mkSourceID,
   parseRelativeSourceID,
   parseSourceID,
   relativeSourceIDSplits,
   sourceIDNamed,
   sourceNameIn,
} from "./source_identity";
import { testFileURL, testSourceID } from "../../test_helpers/test_file_url";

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

describe("mkSourceID", () => {
   it("writes what Malloy writes, and parseSourceID reads it back", () => {
      const url = testFileURL("p", "m.malloy");
      expect(mkSourceID("orders", url)).toBe(
         testSourceID("orders", "p", "m.malloy"),
      );
      for (const name of ["orders", "a@b", "line\nbreak", "`x y`"]) {
         expect(parseSourceID(mkSourceID(name, url))).toEqual({ name, url });
      }
   });

   it("keeps a package-relative file as it is", () => {
      expect(mkSourceID("orders", "models/m.malloy")).toBe(
         "orders@models/m.malloy",
      );
   });
});

/**
 * Each routed site against the code it replaced, over the cases it handles:
 * the old expression, then the owner call.
 */
describe("routed sites keep their answers", () => {
   const url = testFileURL("p", "m.malloy");
   const other = testFileURL("p", "n.malloy");
   const ids = [
      `orders@${url}`,
      `a@b@${url}`,
      `@${url}`,
      `orders@${other}`,
      "orders@m.malloy",
      "orders@unknown",
      "orders",
      "a@b@m.malloy",
      "",
   ];

   it("sourceNameIn is the old suffix test and slice", () => {
      for (const id of ids) {
         const old = id.endsWith(`@${url}`)
            ? id.slice(0, id.length - url.length - 1)
            : undefined;
         expect(sourceNameIn(id, url)).toBe(old);
      }
   });

   it("parseRelativeSourceID is the old first-@ split", () => {
      for (const id of ids) {
         const at = id.indexOf("@");
         const oldName = at < 0 ? id : id.slice(0, at);
         const oldFile = at < 0 ? undefined : id.slice(at + 1) || undefined;
         expect(parseRelativeSourceID(id)?.name ?? id).toBe(oldName);
         expect(parseRelativeSourceID(id)?.file || undefined).toBe(oldFile);
      }
   });

   it("naming a source by its name: same answer except a name holding @", () => {
      const names = sourceIDNamed;
      const old = (id: string, name: string) => id.startsWith(`${name}@`);
      for (const id of ids) {
         for (const name of ["orders", "a", "a@b", ""]) {
            if (id === `a@b@${url}` && name === "a") continue;
            expect([id, name, names(id, name)]).toEqual([
               id,
               name,
               old(id, name),
            ]);
         }
      }
      // The correction: `a@b` is not the source `a`.
      expect(old(`a@b@${url}`, "a")).toBe(true);
      expect(names(`a@b@${url}`, "a")).toBe(false);
      // A name holding `@` and a scheme-like tail is still matched whole.
      expect(names(`x@http://y@${url}`, "x@http://y")).toBe(true);
   });
});

describe("relativeSourceIDSplits", () => {
   it("keeps a name that starts with @", () => {
      expect(relativeSourceIDSplits("@orders@models/a.malloy")).toEqual([
         { name: "@orders", url: "models/a.malloy" },
      ]);
   });
});
