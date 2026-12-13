// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { redactSecrets } from "./redaction";

/**
 * The URL parser reads the authority of a special scheme (http, https, ws, wss,
 * ftp) after `<scheme>:` and any run of `/` and `\`, an empty run included, so
 * those forms carry a password the free-text pass must hide. Any other scheme
 * needs `//`, and a special scheme's name does not start inside a longer word.
 * `new URL` is the oracle.
 */

const AUDIENCES = ["caller", "operator", "digest"] as const;

describe("the userinfo pass hides a password after any run of slashes", () => {
   it.each([
      ["https:u:pw@h.test/x", "https:u:***@h.test/x"],
      ["\u0001https:u:pw@h.test", "\u0001https:u:***@h.test"],
      ["https:/u:pw@h.test/x", "https:/u:***@h.test/x"],
      ["https:///u:pw@h.test/x", "https:///u:***@h.test/x"],
      ["https:\\\\u:pw@h.test/x", "https:\\\\u:***@h.test/x"],
      ["https:/\\/u:pw@h.test/x", "https:/\\/u:***@h.test/x"],
      ["HTTPS:///u:pw@h.test", "HTTPS:///u:***@h.test"],
      ["ftp:u:pw@h.test/f", "ftp:u:***@h.test/f"],
      ["wss:\\u:pw@h.test", "wss:\\u:***@h.test"],
      ["postgres://u:pw@h.test/d", "postgres://u:***@h.test/d"],
      ["redis://u:pw@h.test/k", "redis://u:***@h.test/k"],
      ["https://u:pw@h.test/x", "https://u:***@h.test/x"],
   ])("%j -> %j", (input, redacted) => {
      for (const audience of AUDIENCES) {
         expect(redactSecrets(input, audience)).toBe(redacted);
      }
   });

   it("leaves alone what the parser reads no password from, for every audience", () => {
      for (const input of [
         "redis:u:pw@h.test/k",
         "postgres:u:pw@h.test/d",
         "https://h.test:443/x",
         "https:h.test:443/x",
         "file:///C:/x/y",
         "file:u:pw@h",
         "sftp:u:pw@h",
         "xws:u:pw@h",
         "x-https:u:pw@h",
         "/data/rows:2024:q1@v2.duckdb",
         "rows:2024:q1@v2",
         "views::jsonb@>",
      ]) {
         for (const audience of AUDIENCES) {
            expect(redactSecrets(input, audience)).toBe(input);
         }
      }
   });

   it("masks a special scheme after a path in a caller's text and a log, never in a digest", () => {
      for (const [input, redacted] of [
         ["/data/ws:2024:q1@v2.duckdb", "/data/ws:2024:***@v2.duckdb"],
         ["C:\\data\\ws:2024:q1@v2.duckdb", "C:\\data\\ws:2024:***@v2.duckdb"],
         ["/proxy/https:/u:pw@h", "/proxy/https:/u:***@h"],
      ]) {
         expect(redactSecrets(input, "caller")).toBe(redacted);
         expect(redactSecrets(input, "operator")).toBe(redacted);
         expect(redactSecrets(input, "digest")).toBe(input);
      }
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
      return ((t ^ (t >>> 14)) >>> 0) % n;
   };
}

describe("the userinfo pass against the URL parser, over generated URLs", () => {
   const SCHEMES = [
      "https",
      "HTTPS",
      "http",
      "ftp",
      "ws",
      "wss",
      "FtP",
      "postgres",
      "redis",
      "x-y.z",
   ];
   const SEPARATORS = [
      "//",
      "///",
      "////",
      "/\\",
      "\\\\",
      "\\/",
      "/\\/",
      "/",
      "\\",
      "",
   ];
   const USERINFO = [
      "USRTOK:PWDTOK@",
      "USRTOK:PWD%40TOK@",
      "USRTOK:PWDTOK@@",
      "USRTOK:PWD-1@",
      ":PWDTOK@",
      "USRTOK@",
   ];
   const HOSTS = ["h.test", "h.test:8443", "[::1]", "1.2.3.4"];
   const PATHS = ["", "/", "/a/b.csv", "/p?QRY=1"];
   const AROUND: [string, string][] = [
      ["", ""],
      ["request to ", " failed after 3 tries"],
      ["error: ", "\nnext line"],
      ["(", ")"],
      ['"', '" and "other"'],
      ["server=", ";next=1"],
      ['{"server":"', '","x":1}'],
   ];

   it("hides the password of a generated URL the parser reads, alone or in log text", () => {
      const rand = generator(7_340_117);
      let withPassword = 0;
      for (let i = 0; i < 20_000; i++) {
         const pick = <T>(list: readonly T[]) => list[rand(list.length)];
         const url = `${pick(SCHEMES)}:${pick(SEPARATORS)}${pick(USERINFO)}${pick(HOSTS)}${pick(PATHS)}`;
         let parsed: URL;
         try {
            parsed = new URL(url);
         } catch {
            continue;
         }
         if (parsed.password === "") continue;
         withPassword++;
         const [before, after] = pick(AROUND);
         for (const audience of AUDIENCES) {
            const redacted = redactSecrets(`${before}${url}${after}`, audience);
            expect(
               redacted.includes(parsed.password),
               `${JSON.stringify(url)} in ${JSON.stringify(before + after)} shows its password: ${JSON.stringify(redacted)}`,
            ).toBe(false);
            expect(redacted.includes("PWDTOK")).toBe(false);
         }
      }
      expect(withPassword).toBeGreaterThan(3_000);
   });
});
