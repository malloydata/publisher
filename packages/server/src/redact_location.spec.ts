// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { redactSensitive } from "./logger";
import { redactLocation } from "./redaction";
import { undiciSpanAttributes } from "./otel_url_redaction";
import { urlRefusal } from "./service/extracts/extract_url_identity";

/**
 * A location is shown without what the URL parser reads as its userinfo,
 * query and fragment. The parser skips any run of `/` and `\` after a special
 * scheme, and drops tabs and newlines anywhere, so a textual cut misses the
 * userinfo in `https:///user:pw@host/`.
 */

const SECRET = "SEKRET";

describe("redactLocation reads a location as the URL parser does", () => {
   it.each([
      ["https:///u:S@h.test/x?q#f", "https://h.test/x"],
      ["https:////u:S@h.test/x", "https://h.test/x"],
      ["https:\\\\u:S@h.test/x?q", "https://h.test/x"],
      ["https://\\/u:S@h.test/x?q", "https://h.test/x"],
      ["https:u:S@h.test/x", "https://h.test/x"],
      ["  https://u:S@h.test/x?q", "https://h.test/x"],
      ["\x01https://u:S@h.test/x?q", "https://h.test/x"],
      ["https://u:S@h\t.test/x?q", "https://h.test/x"],
      ["ht\ttps://u:S@h.test/x?q", "https://h.test/x"],
      ["https://u:S@h.test/p?sig=1", "https://h.test/p"],
      [
         "https://github.com/o/r/tree/feat#1",
         "https://github.com/o/r/tree/feat",
      ],
      [
         "https:///u:S@github.com/o/r/tree/feat?x=1#1",
         "https://github.com/o/r/tree/feat",
      ],
   ])("%j -> %s", (location, shown) => {
      expect(redactLocation(location)).toBe(shown);
   });

   it("names an unparsed http(s) location by its scheme alone, never by its text", () => {
      expect(redactLocation(`https://${SECRET}@[bad/x?q`)).toBe(
         "https://<unparsed>",
      );
      expect(redactLocation(`https:${SECRET}`)).not.toContain(SECRET);
   });

   it("leaves a path, a drive path and a scp-style git address as written", () => {
      for (const location of [
         "git@github.com:o/r.git",
         "/abs/path/pkg.zip",
         "D:\\pkgs\\sales",
         "examples/storefront",
         // A POSIX path may hold `://`; with no `@`, `?` or `#` it has no userinfo, query or fragment to cut.
         "/tmp/team://sales",
      ]) {
         expect(redactLocation(location)).toBe(location);
      }
   });

   it.each([
      [`gs://bucket/pkg?X-Goog-Credential=${SECRET}`, "gs://bucket/pkg"],
      [`gs://u:${SECRET}@bucket/pkg.zip#${SECRET}`, "gs://bucket/pkg.zip"],
      [`s3://bucket/pkg?x=${SECRET}`, "s3://bucket/pkg"],
      [`S3://${SECRET}@bucket/a b/pkg.zip`, "s3://bucket/a b/pkg.zip"],
      [`ssh://git:${SECRET}@h.test/o/r.git`, "ssh://h.test/o/r.git"],
      [`gs:///u:${SECRET}@bucket/pkg`, "gs:///bucket/pkg"],
      [`md:db?motherduck_token=${SECRET}`, "md:db"],
      [`wss://u:${SECRET}@h.test/x?${SECRET}#${SECRET}`, "wss://h.test/x"],
      [`D:\\pkgs?${SECRET}`, "D:\\pkgs"],
   ])(
      "cuts any scheme's userinfo, query and fragment: %j -> %s",
      (location, shown) => {
         expect(redactLocation(location)).toBe(shown);
      },
   );

   it("keeps a gs:// or s3:// key whole in the recorded form, dropping only its userinfo", () => {
      const recorded = { recorded: true };
      expect(redactLocation(`gs://u:${SECRET}@b/dir?x/p.zip`, recorded)).toBe(
         "gs://b/dir?x/p.zip",
      );
      expect(redactLocation("S3://b/k#1", recorded)).toBe("s3://b/k#1");
      // Any other scheme's query is still cut.
      expect(redactLocation(`ssh://h.test/r?${SECRET}`, recorded)).toBe(
         "ssh://h.test/r",
      );
   });

   it("keeps an object key as written, percent-encoding nothing", () => {
      expect(redactLocation("gs://b/données/my pkg/a@b.zip")).toBe(
         "gs://b/données/my pkg/a@b.zip",
      );
   });

   it("still cuts a path-shaped location that could hold a credential", () => {
      for (const location of [
         `/tmp/team://u:${SECRET}@h.test/x`,
         `/tmp/team://h.test/x?sig=${SECRET}`,
      ]) {
         expect(redactLocation(location)).not.toContain(SECRET);
      }
   });

   it("names any scheme's URL the same way", () => {
      expect(redactLocation(`ftp:///u:${SECRET}@h.test/f.csv?x#y`)).toBe(
         "ftp://h.test/f.csv",
      );
      expect(
         redactLocation("abfss://container@acct.test/o.parquet?sig=x#v"),
      ).toBe("abfss://acct.test/o.parquet");
      expect(redactLocation("/abs/o.parquet?x")).toBe("/abs/o.parquet?x");
   });

   it("cuts only the userinfo when asked, keeping a query and a fragment", () => {
      expect(
         redactLocation("https:///u:S@github.com/o/r/tree/feat#1", {
            userinfoOnly: true,
         }),
      ).toBe("https://github.com/o/r/tree/feat#1");
   });

   it("keeps the ref of a GitHub location only for the recorded form, and only for https and the exact host", () => {
      const keep = { recorded: true };
      expect(
         redactLocation("https:///u:S@github.com/o/r/tree/feat?x=1#1", keep),
      ).toBe("https://github.com/o/r/tree/feat#1");
      expect(redactLocation("HTTPS://GitHub.com/o/r/tree/feat#1", keep)).toBe(
         "https://github.com/o/r/tree/feat#1",
      );
      // A fragment elsewhere is never kept, with the option on.
      for (const location of [
         "http://github.com/o/r#x",
         "https://github.com.evil.test/o/r#x",
         "https://evilgithub.com/o/r#x",
         "https://h.test/pkg.zip?sig=1#x",
      ]) {
         expect(redactLocation(location, keep)).not.toContain("#");
      }
   });

   it("drops the fragment of a GitHub URL from a logged location and a span's url.full", () => {
      const location = "https://github.com/o/r/tree/feat#frag";
      expect(JSON.stringify(redactSensitive({ location }))).not.toContain(
         "frag",
      );
      expect(
         undiciSpanAttributes({
            origin: "https://github.com",
            path: "/o/r/tree/feat#frag",
         })["url.full"],
      ).toBe("https://github.com/o/r/tree/feat");
   });

   it("cuts only the userinfo from the text as written, so a ref or directory the parser would percent-encode survives", () => {
      for (const [location, kept] of [
         [
            "https://github.com/o/r/tree/rélease/données",
            "https://github.com/o/r/tree/rélease/données",
         ],
         [
            "https://tok:pw@github.com/o/r/tree/feat{1}/my pkg",
            "https://github.com/o/r/tree/feat{1}/my pkg",
         ],
         [
            "https:///tok:pw@github.com/o/r/tree/rélease/données#1",
            "https://github.com/o/r/tree/rélease/données#1",
         ],
         [
            'https:\\tok:pw@GitHub.com/o/r/tree/a<b>/c"d',
            'https://github.com/o/r/tree/a<b>/c"d',
         ],
      ] as const) {
         expect(redactLocation(location, { userinfoOnly: true })).toBe(kept);
         expect(redactLocation(location, { recorded: true })).toBe(kept);
      }
      // userinfoOnly keeps a query and a fragment, the recorded form drops the query and keeps the ref.
      expect(
         redactLocation("https://t:p@github.com/o/r/tree/é?x=1#é", {
            userinfoOnly: true,
         }),
      ).toBe("https://github.com/o/r/tree/é?x=1#é");
      expect(
         redactLocation("https://t:p@github.com/o/r/tree/é?x=1#é", {
            recorded: true,
         }),
      ).toBe("https://github.com/o/r/tree/é#é");
      // A `?` after a `#` is part of the fragment, as the parser reads it.
      expect(
         redactLocation("https://github.com/o/r/tree/f#1/p?x", {
            recorded: true,
         }),
      ).toBe("https://github.com/o/r/tree/f#1/p?x");
   });

   it("is idempotent", () => {
      const once = redactLocation(`https:///u:${SECRET}@h.test/a.zip?sig=1#f`);
      expect(redactLocation(once)).toBe(once);
   });

   it("is what a logged location, and the extract refusal that names one, show", () => {
      const location = `https:///u:${SECRET}@h.test/pkg.zip?X-Goog-Signature=abc`;
      expect(JSON.stringify(redactSensitive({ location }))).not.toContain(
         SECRET,
      );
      const query = urlRefusal("query", "q", location, "src");
      expect(query.message).toContain(
         "reads the URL https://h.test/pkg.zip on",
      );
      expect(query.message).not.toContain(SECRET);
      // The userinfo refusal must not quote the password it refuses.
      const userinfo = urlRefusal(
         "userinfo",
         "q",
         `ftp:///u:${SECRET}@h.test/f.csv`,
         "src",
      );
      expect(userinfo.message).toContain("reads ftp://h.test/f.csv on");
      expect(userinfo.message).not.toContain(SECRET);
   });
});

/** A small deterministic generator, so a failure replays. */
function generator(seed: number) {
   let state = seed >>> 0;
   return (n: number) => {
      state = (state + 0x6d2b79f5) >>> 0;
      let t = state;
      t = Math.imul(t ^ (t >>> 15), t | 1);
      t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
      return (((t ^ (t >>> 14)) >>> 0) % n) + 0;
   };
}

describe("redactLocation against the URL parser, over generated locations", () => {
   const SCHEMES = [
      "https",
      "http",
      "ftp",
      "ws",
      "wss",
      "HTTPS",
      "abfss",
      "s3",
      "gs",
      "x-y.z",
      "ht\ttps",
   ];
   const SEPARATORS = [
      "//",
      "///",
      "////",
      "/\\",
      "\\\\",
      "\\/",
      ":",
      "/\t/",
      "/\n/",
      "",
      "//\t",
   ];
   const USERINFO = [
      "USRTOK:PWDTOK@",
      "USRTOK@",
      ":PWDTOK@",
      "USRTOK:P%40WDTOK@",
      "USRTOK%3A@",
      "USR?TOK:PWD#TOK@",
      "USRTOK:PWDTOK@@",
      "",
   ];
   const HOSTS = [
      "h.test",
      "H.TEST:8443",
      "[::1]",
      "[bad",
      "h .test",
      "h\t.test",
      "",
      "1.2.3.4",
   ];
   const PATHS = [
      "",
      "/",
      "/a/b.csv",
      "/a/../b",
      "/%2e%2e/x",
      "/a\\b",
      "/p\tq",
   ];
   const QUERIES = ["", "?QRYTOK=1", "?", "?a=b?QRYTOK", "?%51RYTOK"];
   const FRAGMENTS = ["", "#FRGTOK", "#", "#a#FRGTOK"];
   const TOKENS = ["USRTOK", "PWDTOK", "QRYTOK", "FRGTOK"];

   const generate = (rand: (n: number) => number) => {
      const pick = <T>(list: readonly T[]) => list[rand(list.length)];
      const lead = ["", " ", "\t", "\n "][rand(4)];
      return `${lead}${pick(SCHEMES)}:${pick(SEPARATORS)}${pick(USERINFO)}${pick(HOSTS)}${pick(PATHS)}${pick(QUERIES)}${pick(FRAGMENTS)}`;
   };

   it("never shows a userinfo, query or fragment the parser reads, nor a planted token", () => {
      const rand = generator(20260101);
      let parsed = 0;
      let unparsed = 0;
      for (let i = 0; i < 20_000; i++) {
         const location = generate(rand);
         // What the parser reads: no leading C0 or space, no tab or newline.
         const text = location
            .replace(/[\t\n\r]/g, "")
            .replace(/^[ \x01-\x1f]+/, ""); // eslint-disable-line no-control-regex
         {
            const shown = redactLocation(location);
            if (!/^[a-z][a-z0-9+.-]+:/i.test(text)) {
               expect(shown).toBe(location);
               continue;
            }
            let url: URL | undefined;
            try {
               url = new URL(location);
            } catch {
               url = undefined;
            }
            const secrets: string[] = [];
            if (url) {
               const visible = `${url.protocol}//${url.host}${url.pathname}`;
               for (const secret of [
                  url.username,
                  url.password,
                  url.search.slice(1),
                  url.hash.slice(1),
               ]) {
                  if (secret !== "" && !visible.includes(secret)) {
                     secrets.push(secret);
                  }
               }
               for (const token of TOKENS) {
                  const planted = [
                     url.username,
                     url.password,
                     url.search,
                     url.hash,
                  ].some((part) => part.includes(token));
                  if (planted) secrets.push(token);
               }
            } else {
               // Text the parser rejects is never echoed: every planted token stays out.
               secrets.push(...TOKENS.filter((t) => location.includes(t)));
            }
            for (const secret of secrets) {
               expect(
                  shown.includes(secret),
                  `${JSON.stringify(location)} -> ${JSON.stringify(shown)} shows ${secret}`,
               ).toBe(false);
            }
            if (url !== undefined) parsed++;
            else unparsed++;
         }
      }
      expect(parsed).toBeGreaterThan(2_000);
      expect(unparsed).toBeGreaterThan(2_000);
   });

   it("never shows a userinfo the parser reads when it cuts the written text, for the clone and the recorded form", () => {
      const rand = generator(20260102);
      const pick = <T>(list: readonly T[]) => list[rand(list.length)];
      const hosts = [
         "github.com",
         "GitHub.com:443",
         "h.test",
         "[bad",
         "h .test",
      ];
      const paths = [
         "",
         "/o/r/tree/é/données",
         "/o/r/tree/f#1/p?x",
         "/a\\b",
         "/o/r?QRYTOK#FRGTOK",
      ];
      let cut = 0;
      for (let i = 0; i < 10_000; i++) {
         const location = `${["", " ", "\t"][rand(3)]}${pick(["https", "HTTPS", "http"])}:${pick(SEPARATORS)}${pick(USERINFO)}${pick(hosts)}${pick(paths)}`;
         let parsed: URL | undefined;
         try {
            parsed = new URL(location);
         } catch {
            parsed = undefined;
         }
         for (const options of [{ userinfoOnly: true }, { recorded: true }]) {
            const shown = redactLocation(location, options);
            const secrets = parsed
               ? [parsed.username, parsed.password].filter((x) => x !== "")
               : [];
            for (const token of ["USRTOK", "PWDTOK"]) {
               if (
                  location.includes(token) &&
                  (parsed === undefined || secrets.length > 0)
               ) {
                  secrets.push(token);
               }
            }
            for (const secret of secrets) {
               expect(
                  shown.includes(secret),
                  `${JSON.stringify(location)} -> ${JSON.stringify(shown)} shows ${secret}`,
               ).toBe(false);
            }
            if (secrets.length > 0) cut++;
         }
      }
      expect(cut).toBeGreaterThan(2_000);
   });
});
