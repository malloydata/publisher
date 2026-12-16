// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { urlRefusal } from "./extract_url_identity";

describe("urlRefusal", () => {
   it("names a URL that does not parse by its host and path, less its userinfo, query and fragment", () => {
      const { message } = urlRefusal(
         "unparsed",
         "view v",
         "https://tok:s3cr3t@[bad/data/file.parquet?sig=abc#frag",
         "lake",
      );
      expect(message).toContain("https://[bad/data/file.parquet ");
      expect(message).not.toMatch(/s3cr3t|tok|sig=|frag/);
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
