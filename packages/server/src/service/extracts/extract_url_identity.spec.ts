// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { redactLocation } from "../../redaction";
import { urlRefusal } from "./extract_url_identity";

const shown = (url: string) =>
   urlRefusal("unparsed", "view v", url, "lake").message;

describe("urlRefusal", () => {
   it("names a URL that does not parse by its host and path, less its userinfo, query and fragment", () => {
      const message = shown(
         "https://tok:s3cr3t@[bad/data/file.parquet?sig=abc#frag",
      );
      expect(message).toContain("https://[bad/data/file.parquet ");
      expect(message).not.toMatch(/s3cr3t|tok|sig=|frag/);
   });

   it.each([
      ["several @", "https://user:p@ss@w0rd@[bad/data/f.parquet"],
      ["a / in the password", "https://user:pa/ss@w0rd@[bad/f.parquet"],
      ["a \\ in the password", "https://user:pa\\ss@w0rd@[bad/f.parquet"],
      ["extra slashes", "https:///user:pa/ss@w0rd@[bad/f.parquet"],
   ])("shows no part of the password: %s", (_label, url) => {
      const message = shown(url);
      expect(message).toContain("[bad/");
      expect(message).not.toMatch(/user|pa[/\\?#]?ss|p@ss|w0rd/);
   });

   it.each([
      ["a ? in the password", "https://user:pa?ss@w0rd@[bad/f.parquet"],
      ["a # in the password", "https://user:pa#ss@w0rd@[bad/f.parquet"],
      ["an @ in the query", "https://ho st/p?cred=sa@proj.iam&sig=S3CRET"],
      [
         "an @ in an s3 credential",
         "https://[bad/p?X-Amz-Credential=a@b&X-Amz-Signature=S3CRET",
      ],
      ["an @ in the fragment", "https://[bad/p#frag@x&sig=S3CRET"],
   ])(
      "shows its opener alone when an @ may be a query's or fragment's, or a password's: %s",
      (_label, url) => {
         const message = shown(url);
         expect(message).toContain("https://<unparsed> ");
         expect(message).not.toMatch(
            /S3CRET|proj\.iam|sig=|user|pa\?ss|pa#ss|w0rd/,
         );
      },
   );

   it.each([
      [
         "a scheme with a character no scheme holds",
         "ht!tp://u:p4ss@h/x?s=S3CRET",
      ],
      ["a scheme-relative URL", "//u:p4ss@h/x?s=S3CRET"],
   ])("cuts text with no scheme but an authority: %s", (_label, text) => {
      const cut = redactLocation(text);
      expect(cut).toMatch(/^(ht!tp:)?\/\/h\/x$/);
      expect(cut).not.toMatch(/p4ss|S3CRET/);
   });

   it.each([
      [
         "a path whose query holds a URL",
         "/data/f?next=ht!tp://u:p4ss@h/x&sig=S3CRET",
      ],
      ["a query that opens with a URL", "?next=ht!tp://u:p4ss@h/x&sig=S3CRET"],
      ["userinfo that holds one", "a@x://p4ss@h/x?sig=S3CRET"],
   ])(
      "shows no part of a URL that sits after a /, ?, # or @: %s",
      (_label, text) => {
         const cut = redactLocation(text);
         expect(cut).not.toMatch(/p4ss|S3CRET|sig=/);
      },
   );

   it("keeps nothing after a query or fragment that holds a line break or a space", () => {
      for (const url of [
         "https://[bad/f.parquet?a=1\nsig=S3CRET b=S3CRET",
         "https://[bad/f.parquet?a=1\u2028sig=S3CRET",
         "https://[bad/f.parquet?a=1\u2029sig=S3CRET",
         "https://[bad/f.parquet?a=1 sig=S3CRET",
         "https://[bad/f.parquet#x\fsig=S3CRET",
         "https://[bad/f.parquet#x\rsig=S3CRET",
      ]) {
         const message = shown(url);
         expect(message).toContain("https://[bad/f.parquet ");
         expect(message).not.toMatch(/S3CRET|sig=/);
      }
   });

   it("shows the scheme alone for a spelling with no `//`, where the userinfo cannot be told from the host", () => {
      for (const url of [
         "https:user:pw0rd@[bad/f.parquet",
         "https:\\\\user:pw0rd@[bad/f.parquet",
      ]) {
         const message = shown(url);
         expect(message).not.toMatch(/user|pw0rd/);
      }
      expect(shown("https:user:pw0rd@[bad/f.parquet")).toContain(
         "https://<unparsed>",
      );
   });

   it("names a URL that parses without its userinfo, query and fragment", () => {
      const { message } = urlRefusal(
         "query",
         "view v",
         "https://h.test/a.parquet?sig=abc",
         "lake",
      );
      expect(message).toContain("https://h.test/a.parquet ");
      expect(message).not.toContain("sig=");
   });
});
