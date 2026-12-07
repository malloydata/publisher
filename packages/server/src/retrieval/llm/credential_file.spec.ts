// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { logger } from "../../logger";
import {
   _clearCredentialFileCacheForTests,
   credentialStatus,
   NoCredentialError,
   parseCredentialFile,
} from "./credential_file";

const KEY = "sk-credential-file-spec-0123456789";

let dir: string;
let file: string;

/** Write the file as the spec's writer does: a temporary file, then a rename. */
function writeAtomically(content: string, mtime?: Date): void {
   const temp = `${file}.tmp`;
   fs.writeFileSync(temp, content, { mode: 0o600 });
   if (mtime) fs.utimesSync(temp, mtime, mtime);
   fs.renameSync(temp, file);
}

beforeEach(() => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "credential-file-"));
   file = path.join(dir, "retrieval.json");
   _clearCredentialFileCacheForTests();
});

afterEach(() => {
   _clearCredentialFileCacheForTests();
   fs.rmSync(dir, { recursive: true, force: true });
});

describe("parseCredentialFile", () => {
   it("reads a live credential", () => {
      expect(
         parseCredentialFile(
            JSON.stringify({
               baseUrl: "http://gateway.example:4000/v1/",
               apiKey: KEY,
               headers: { "x-example-header": "example-value" },
               unknown: 1,
            }),
         ),
      ).toEqual({
         ok: true,
         content: {
            apiKey: KEY,
            baseUrl: "http://gateway.example:4000/v1",
            headers: { "x-example-header": "example-value" },
         },
      });
   });

   it("reads no key with a reason, passing an unknown reason through", () => {
      expect(
         parseCredentialFile('{ "apiKey": null, "reason": "something-new" }'),
      ).toEqual({
         ok: true,
         content: { apiKey: null, reason: "something-new", headers: {} },
      });
   });

   it("refuses a file that is not JSON without quoting it", () => {
      const read = parseCredentialFile(`{ "apiKey": "${KEY}"`);
      expect(read).toEqual({
         ok: false,
         problem: "not-json",
         detail: "it is not valid JSON",
      });
      expect(JSON.stringify(read)).not.toContain(KEY);
   });

   it("refuses a wrong shape: a key that is not a string, headers that are not strings, a bad URL", () => {
      for (const text of [
         "[]",
         '{ "apiKey": 1 }',
         '{ "apiKey": "k", "headers": { "x-a": 1 } }',
         '{ "apiKey": "k", "headers": { "x-a": "a\\nb" } }',
         // fetch refuses a value outside Latin-1, such as a pasted curly quote.
         '{ "apiKey": "k", "headers": { "x-a": "\u201cquoted\u201d" } }',
         '{ "apiKey": "k", "headers": { "bad name": "v" } }',
         '{ "apiKey": "k", "baseUrl": "not a url" }',
         '{ "apiKey": null, "reason": 3 }',
      ]) {
         const read = parseCredentialFile(text);
         expect(read.ok).toBe(false);
         if (!read.ok) expect(read.problem).toBe("invalid");
      }
   });
});

describe("credentialStatus", () => {
   it("a missing file is no credential", () => {
      expect(credentialStatus(file, "embedding")).toEqual({
         state: "none",
         problem: "missing",
      });
   });

   it("a file that is not JSON is no credential", () => {
      writeAtomically("{");
      expect(credentialStatus(file, "embedding")).toEqual({
         state: "none",
         problem: "not-json",
      });
   });

   it('"apiKey": null with a reason is withheld; without one it is no credential', () => {
      writeAtomically('{ "apiKey": null, "reason": "rotating" }');
      expect(credentialStatus(file, "embedding")).toEqual({
         state: "withheld",
         reason: "rotating",
      });
      writeAtomically('{ "apiKey": null }');
      expect(credentialStatus(file, "embedding")).toEqual({
         state: "none",
         problem: "no-key",
      });
   });

   it("a file that names no key uses the configured one, and a keyless provider needs none", () => {
      writeAtomically('{ "headers": { "x-a": "1" } }');
      expect(
         credentialStatus(file, "embedding", { fallbackKey: "env-key" }),
      ).toEqual({
         state: "live",
         apiKey: "env-key",
         baseUrl: undefined,
         headers: { "x-a": "1" },
      });
      expect(credentialStatus(file, "embedding")).toEqual({
         state: "none",
         problem: "no-key",
      });
      expect(credentialStatus(file, "embedding", { keyless: true })).toEqual({
         state: "live",
         apiKey: undefined,
         baseUrl: undefined,
         headers: { "x-a": "1" },
      });
   });

   it("the file's key wins over the configured one", () => {
      writeAtomically(JSON.stringify({ apiKey: KEY }));
      const status = credentialStatus(file, "llm", { fallbackKey: "env-key" });
      expect(status.state === "live" && status.apiKey).toBe(KEY);
   });
});

describe("when the file is read again", () => {
   it("parses again only when the modification time, size or inode changed", () => {
      const read = spyOn(fs, "readFileSync");
      try {
         const reads = () => read.mock.calls.filter(([p]) => p === file).length;
         const at = new Date("2026-01-01T00:00:00Z");
         writeAtomically(JSON.stringify({ apiKey: "key-aaaa" }), at);
         const first = credentialStatus(file, "embedding");
         expect(first.state === "live" && first.apiKey).toBe("key-aaaa");
         expect(credentialStatus(file, "embedding")).toEqual(first);
         expect(reads()).toBe(1);

         // Same bytes written again with the same time: a new inode, so a
         // rename is noticed even when the time and size match.
         writeAtomically(JSON.stringify({ apiKey: "key-bbbb" }), at);
         const second = credentialStatus(file, "embedding");
         expect(second.state === "live" && second.apiKey).toBe("key-bbbb");
         expect(reads()).toBe(2);

         // Rewritten in place, same size, same time, same inode: not read.
         fs.writeFileSync(file, JSON.stringify({ apiKey: "key-cccc" }));
         fs.utimesSync(file, at, at);
         const third = credentialStatus(file, "embedding");
         expect(third.state === "live" && third.apiKey).toBe("key-bbbb");
         expect(reads()).toBe(2);

         // A new modification time is.
         fs.utimesSync(file, new Date(), new Date());
         const fourth = credentialStatus(file, "embedding");
         expect(fourth.state === "live" && fourth.apiKey).toBe("key-cccc");
         expect(reads()).toBe(3);
      } finally {
         read.mockRestore();
      }
   });

   it("logs each change once, naming the file and never its key or header values", () => {
      const warn = spyOn(logger, "warn");
      const info = spyOn(logger, "info");
      try {
         const mine = (spy: typeof warn) =>
            spy.mock.calls.filter((args) =>
               JSON.stringify(args).includes(JSON.stringify(file).slice(1, -1)),
            );
         credentialStatus(file, "embedding");
         credentialStatus(file, "embedding");
         expect(mine(warn)).toHaveLength(1);

         writeAtomically(`{ "apiKey": "${KEY}", `);
         credentialStatus(file, "embedding");
         credentialStatus(file, "embedding");
         expect(mine(warn)).toHaveLength(2);

         writeAtomically(
            JSON.stringify({ apiKey: KEY, headers: { "x-secret": "hv-9876" } }),
         );
         credentialStatus(file, "embedding");
         credentialStatus(file, "embedding");
         expect(mine(info)).toHaveLength(1);

         const all = JSON.stringify([...mine(warn), ...mine(info)]);
         expect(all).not.toContain(KEY);
         expect(all).not.toContain("hv-9876");
      } finally {
         warn.mockRestore();
         info.mockRestore();
      }
   });
});

describe("NoCredentialError", () => {
   it("names the setting and the reason, never the file's content", () => {
      expect(
         new NoCredentialError("embedding", {
            state: "withheld",
            reason: "rotating",
         }).message,
      ).toBe("The embedding credential file holds no key for now (rotating).");
      expect(
         new NoCredentialError("llm", { state: "none", problem: "not-json" })
            .message,
      ).toContain("retrieval.llm.credentialFile");
   });
});
