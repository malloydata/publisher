// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Where a version's contractLocation may be (docs/inputs.md, §2): under the
// environment's package storage or a configured contractLocationRoots root,
// matched by whole path segments of the same scheme and bucket.
import { RestError } from "@azure/storage-blob";
import { afterAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import { BadRequestError, internalErrorToHttpError } from "../../errors";
import { logger } from "../../logger";
import * as materialization from "../materialization";
import { classifyFetchFailure } from "../package_sources/https_fetch";
import {
   assertContractLocationAllowed,
   isTransientRead,
   readContractLocation,
   setContractReadRetryDelaysForTests,
   hasDotSegment,
   localPathRefusal,
   localRootsOf,
   requestContractLocation,
   within,
} from "./contract_location";

const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "roots-")));
const storage = path.join(dir, "storage");
const hostRoot = path.join(dir, "host");
const elsewhere = path.join(dir, "elsewhere");
for (const d of [storage, hostRoot, elsewhere]) fs.mkdirSync(d);

afterAll(() => fs.rmSync(dir, { recursive: true, force: true }));

const ROOTS = [
   "gs://bucket/prefix",
   "gs://b/a/b",
   "s3://whole/",
   "https://acct.blob.core.windows.net/contracts/v1",
   hostRoot,
];
const check = (location: string, roots: readonly string[] = ROOTS) =>
   assertContractLocationAllowed(location, { storageRoot: storage, roots });

describe("a contractLocation under a configured root", () => {
   it("is allowed under an object-store prefix, a whole bucket, a local root and package storage", async () => {
      expect(await check("gs://bucket/prefix/v1/contract.json")).toBe(
         "gs://bucket/prefix/v1/contract.json",
      );
      expect(await check("s3://whole/any/contract.json")).toBe(
         "s3://whole/any/contract.json",
      );
      const azure =
         "https://acct.blob.core.windows.net/contracts/v1/pkg/contract.json";
      expect(await check(azure)).toBe(azure);
      const local = path.join(hostRoot, "c.json");
      fs.writeFileSync(local, "{}");
      expect(await check(local)).toBe(local);
      const stored = path.join(storage, "c.json");
      fs.writeFileSync(stored, "{}");
      expect(await check(stored, [])).toBe(stored);
      // A name that only begins with two dots is no parent segment.
      const dotted = path.join(hostRoot, "..report.json");
      fs.writeFileSync(dotted, "{}");
      expect(await check(dotted)).toBe(dotted);
      // As a file:// URL, whose encoding (a space as %20) is the URL's own.
      const spaced = path.join(hostRoot, "a contract.json");
      fs.writeFileSync(spaced, "{}");
      expect(await check(pathToFileURL(spaced).href)).toBe(spaced);
   });

   const refused: [string, string][] = [
      ["another bucket that starts the same", "gs://bucket-evil/prefix/c.json"],
      ["a prefix that only starts the same", "gs://bucket/prefix2/c.json"],
      ["the prefix itself, not under it", "gs://bucket/prefix"],
      ["another scheme", "s3://bucket/prefix/c.json"],
      ["an empty segment inside the root's key", "gs://b/a//b/x.json"],
      ["an empty first segment", "gs://b//a/b/x.json"],
      ["a trailing /", "gs://b/a/b/x/"],
      ["an empty segment under a whole bucket", "s3://whole//c.json"],
      ["a .. segment", "gs://bucket/prefix/../secret/c.json"],
      ["an encoded .. segment", "gs://bucket/prefix/%2e%2e/secret/c.json"],
      ["a backslash", "gs://bucket/prefix/..\\secret.json"],
      [
         "another Azure account",
         "https://other.blob.core.windows.net/contracts/v1/c.json",
      ],
      [
         "another Azure container",
         "https://acct.blob.core.windows.net/contracts2/v1/c.json",
      ],
      [
         "an Azure prefix that only starts the same",
         "https://acct.blob.core.windows.net/contracts/v10/c.json",
      ],
      [
         "an empty segment in an Azure key",
         "https://acct.blob.core.windows.net/contracts/v1//c.json",
      ],
      [
         "a .. segment in an Azure key",
         "https://acct.blob.core.windows.net/contracts/v1/../c.json",
      ],
      [
         "the ADLS Gen2 form, which is DuckLake storage's",
         "abfss://contracts@acct.dfs.core.windows.net/v1/pkg/contract.json",
      ],
      ["a local path through ..", `${hostRoot}/../elsewhere/c.json`],
      ["a local path under no root", path.join(elsewhere, "c.json")],
      // A file:// URL's parse would resolve these away, inside the root.
      [
         "a file:// URL through ..",
         `${pathToFileURL(hostRoot).href}/x/../c.json`,
      ],
      [
         "a file:// URL through an encoded ..",
         `${pathToFileURL(hostRoot).href}/x/%2E%2e/c.json`,
      ],
      ["a file:// URL through .", `${pathToFileURL(hostRoot).href}/./c.json`],
      [
         "a file:// URL with an encoded control character",
         `${pathToFileURL(hostRoot).href}/a%00.json`,
      ],
   ];
   for (const [label, location] of refused) {
      it(`is refused: ${label}`, async () => {
         await expect(check(location)).rejects.toBeInstanceOf(BadRequestError);
      });
   }

   it("is refused for a control or line-terminator character, with that reason", async () => {
      for (const c of ["\n", "\r", "\u2028", "\u0001"]) {
         await expect(
            check(`gs://bucket/prefix/a${c}b/contract.json`),
         ).rejects.toThrow(/contains a control or line-terminator character/);
      }
   });

   it("is refused when no root is configured for it", async () => {
      await expect(
         check("gs://bucket/prefix/v1/contract.json", []),
      ).rejects.toThrow(/no configured object-store root/);
   });

   it("is refused through a symlink that leads out of a local root, and read at its resolved path inside one", async () => {
      const out = path.join(elsewhere, "secret.json");
      fs.writeFileSync(out, "{}");
      const escape = path.join(hostRoot, "escape.json");
      fs.symlinkSync(out, escape);
      await expect(check(escape)).rejects.toBeInstanceOf(BadRequestError);
      const target = path.join(hostRoot, "target.json");
      fs.writeFileSync(target, "{}");
      const inside = path.join(hostRoot, "inside.json");
      fs.symlinkSync(target, inside);
      expect(await check(inside)).toBe(target);
   });
});

describe("an empty contractLocation on a request", () => {
   it("is a 400 on every carrier, as the manifest bind answers it; only an absent field names none", () => {
      for (const empty of ["", null]) {
         expect(() => requestContractLocation(empty)).toThrow(BadRequestError);
         expect(() => requestContractLocation(empty)).toThrow(
            "omit it to name none",
         );
      }
      expect(requestContractLocation(undefined)).toBeUndefined();
      expect(requestContractLocation("/abs/contract.json")).toBe(
         "/abs/contract.json",
      );
   });
});

// The local rules as each platform reads a path, checked on every platform.
describe("a local contractLocation, as POSIX and Windows read it", () => {
   it("is an absolute path with no . or .. segment", () => {
      for (const local of ["/data/c.json", "/data/..report.json"]) {
         expect(localPathRefusal(local, path.posix)).toBeUndefined();
      }
      for (const local of [
         "C:\\data\\c.json",
         "C:/data/c.json",
         "D:\\Temp\\store\\..report.json",
         "\\\\host\\share\\c.json",
      ]) {
         expect(localPathRefusal(local, path.win32)).toBeUndefined();
      }
   });

   it("is refused when relative or through a . or .. segment", () => {
      for (const local of [
         "data/c.json",
         "/data/../etc/c.json",
         "/data/./c.json",
      ]) {
         expect(localPathRefusal(local, path.posix)).toBeDefined();
      }
      for (const local of [
         "data\\c.json",
         "C:data\\c.json",
         "C:\\data\\..\\etc\\c.json",
         "C:\\data/../etc/c.json",
         "C:\\data\\.\\c.json",
      ]) {
         expect(localPathRefusal(local, path.win32)).toBeDefined();
      }
   });

   it("finds a file:// URL's dot segments, plain or encoded, before its parse", () => {
      // Only the text is read, so a drive-less URL is as good as any.
      const url = (p: string) => `file://${p}`;
      for (const p of [
         "/data/../c.json",
         "/data/%2e%2E/c.json",
         "/data/./c.json",
         "/C:/data/%2e/c.json",
         "/C:/data\\..\\c.json",
      ]) {
         expect(hasDotSegment(url(p))).toBe(true);
      }
      for (const p of [
         "/data/..report.json",
         "/data/a%20contract.json",
         "/C:/data/c.json",
      ]) {
         expect(hasDotSegment(url(p))).toBe(false);
      }
   });

   it("on Windows, refuses a segment that ends in a dot or a space, which Windows trims", () => {
      for (const local of [
         "C:\\data\\.. \\c.json",
         "C:\\data\\...\\c.json",
         "C:\\data\\x.\\c.json",
         "C:\\data\\c.json ",
         "C:\\data/x /c.json",
      ]) {
         expect(localPathRefusal(local, path.win32)).toMatch(/dot or a space/);
      }
      expect(
         localPathRefusal("C:\\data\\..report.json", path.win32),
      ).toBeUndefined();
      // POSIX keeps such names as written.
      expect(localPathRefusal("/data/x./c.json ", path.posix)).toBeUndefined();
   });

   it("on Windows, is inside a root by whole segments and matching case", () => {
      const inside: [string, string][] = [
         ["C:\\contracts", "C:\\contracts\\v1\\c.json"],
         ["C:\\contracts\\", "C:\\contracts\\c.json"],
         ["C:\\contracts", "c:\\contracts\\c.json"],
         ["C:\\contracts", "C:/contracts/c.json"],
         ["C:\\contracts", "C:\\contracts"],
         ["C:\\", "C:\\contracts\\c.json"],
         ["\\\\host\\share", "\\\\host\\share\\c.json"],
      ];
      for (const [root, child] of inside) {
         expect([root, child, within(root, child, path.win32)]).toEqual([
            root,
            child,
            true,
         ]);
      }
      const outside: [string, string][] = [
         // A case-sensitive directory tells these apart; path.win32.relative does not.
         ["C:\\contracts", "C:\\Contracts\\c.json"],
         ["C:\\contracts", "C:\\contracts2\\c.json"],
         ["C:\\contracts", "D:\\contracts\\c.json"],
         ["C:\\contracts\\v1", "C:\\contracts"],
         ["\\\\host\\share", "\\\\host\\share2\\c.json"],
      ];
      for (const [root, child] of outside) {
         expect([root, child, within(root, child, path.win32)]).toEqual([
            root,
            child,
            false,
         ]);
      }
   });

   it("refuses a control character a file:// URL decoded to", () => {
      expect(localPathRefusal("/data/a\u0000.json", path.posix)).toMatch(
         /control/,
      );
      expect(localPathRefusal("C:\\data\\a\u0001.json", path.win32)).toMatch(
         /control/,
      );
   });

   it("takes a configured root as local only when the platform reads it as absolute", () => {
      const roots = [
         "gs://bucket/prefix",
         "s3://whole/",
         "/srv/contracts",
         "C:\\contracts",
      ];
      expect(localRootsOf(roots, path.posix)).toEqual(["/srv/contracts"]);
      expect(localRootsOf(roots, path.win32)).toEqual([
         "/srv/contracts",
         "C:\\contracts",
      ]);
   });
});

describe("requestContractLocation", () => {
   const LINKS = [
      "https://h.test/contract.json",
      "https://h.test/contract.json?sig=s3cr3t",
      "https://acct.blob.core.windows.net/c/contract.json?sig=s3cr3t",
   ];

   it("does not read an https link, signed or not: 424, naming none of it", () => {
      for (const value of LINKS) {
         for (const none of [undefined, null, ""]) {
            let thrown: unknown;
            try {
               requestContractLocation(value, none);
            } catch (error) {
               thrown = error;
            }
            const answer = internalErrorToHttpError(thrown as Error, {
               log: false,
            });
            expect([answer.status, answer.json.reason], value).toEqual([
               424,
               "CONTRACT_LOCATION_NOT_ALLOWED",
            ]);
            expect(JSON.stringify(answer.json)).not.toMatch(/s3cr3t|h\.test/);
         }
      }
      expect(() =>
         requestContractLocation("http://h.test/contract.json", "abc"),
      ).toThrow(BadRequestError);
   });

   it("reads an https link sent with a contractHash as no contract named, and logs a warning without it", () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         for (const value of LINKS) {
            for (const hash of ["abc", 7, {}]) {
               expect(requestContractLocation(value, hash)).toBeUndefined();
            }
         }
         expect(warn).toHaveBeenCalledTimes(LINKS.length * 3);
         expect(JSON.stringify(warn.mock.calls)).not.toMatch(/s3cr3t|h\.test/);
      } finally {
         warn.mockRestore();
      }
   });

   it("reads any other location as without the hash, which is not checked", () => {
      expect(requestContractLocation("/mnt/c.json", "wrong")).toBe(
         "/mnt/c.json",
      );
      expect(requestContractLocation(undefined, "abc")).toBeUndefined();
      expect(() => requestContractLocation("", "abc")).toThrow(BadRequestError);
   });

   it("takes an object-store URI, a file URL or an absolute path, and reads absent as none", () => {
      expect(requestContractLocation("gs://b/c.json")).toBe("gs://b/c.json");
      expect(requestContractLocation("/mnt/c.json")).toBe("/mnt/c.json");
      expect(requestContractLocation(undefined)).toBeUndefined();
   });
});

// A transient read is tried again before it answers 500 (docs/inputs.md,
// §2): an object store's 5xx, a timeout or a dropped connection.
describe("a contract read that fails for now", () => {
   const contractFile = path.join(storage, "retried-contract.json");
   fs.writeFileSync(contractFile, JSON.stringify({ schema: {} }));
   const flaky = (failures: unknown[]) => {
      const original = materialization.readLocationBounded;
      let calls = 0;
      const spy = spyOn(
         materialization,
         "readLocationBounded",
      ).mockImplementation(async (...args: Parameters<typeof original>) => {
         const failure = failures[calls++];
         if (failure !== undefined) throw failure;
         return original(...args);
      });
      return { spy, calls: () => calls };
   };

   it("is read again after an object store's 503 or a timeout, and answers what it then reads", async () => {
      setContractReadRetryDelaysForTests([1, 1]);
      const { spy, calls } = flaky([
         Object.assign(new Error("Service Unavailable"), { code: 503 }),
         Object.assign(
            new Error(`Timed out after 30000ms reading ${contractFile}`),
            { code: "ETIMEDOUT" },
         ),
      ]);
      try {
         // Read whole on the third try: what is there is decoded (and
         // is no contract), never a read failure.
         await expect(readContractLocation(contractFile)).rejects.toThrow(
            /is unusable/,
         );
         expect(calls()).toBe(3);
      } finally {
         spy.mockRestore();
         setContractReadRetryDelaysForTests(undefined);
      }
   });

   it("answers 500 once its retries are spent, and never retries what is not transient", async () => {
      setContractReadRetryDelaysForTests([1, 1]);
      const reset = Object.assign(new Error("socket hang up"), {
         code: "ECONNRESET",
      });
      const spent = flaky([reset, reset, reset, reset]);
      try {
         await expect(readContractLocation(contractFile)).rejects.toThrow(
            /Could not read the contract/,
         );
         expect(spent.calls()).toBe(3);
      } finally {
         spent.spy.mockRestore();
      }
      const denied = flaky([
         Object.assign(new Error("Forbidden"), { code: 403 }),
      ]);
      try {
         await expect(readContractLocation(contractFile)).rejects.toThrow(
            /Could not read the contract/,
         );
         expect(denied.calls()).toBe(1);
      } finally {
         denied.spy.mockRestore();
         setContractReadRetryDelaysForTests(undefined);
      }
   });

   it("names an object-store location without its userinfo, query or fragment when the read fails", async () => {
      const SECRET = "s3cr3t-key";
      const location = `gs://u:${SECRET}@b/c.json?key=${SECRET}#${SECRET}`;
      for (const [failure, words] of [
         [
            Object.assign(new Error("No such object"), { code: 404 }),
            "No contract at",
         ],
         [Object.assign(new Error("denied"), { code: 403 }), "Could not read"],
      ] as const) {
         const { spy } = flaky([failure]);
         try {
            const error = await readContractLocation(location).then(
               () => undefined,
               (e: Error) => e,
            );
            expect(error?.message).toContain(words);
            expect(error?.message).toContain("gs://b/c.json");
            expect(error?.message).not.toContain(SECRET);
         } finally {
            spy.mockRestore();
         }
      }
   });

   it("tells a transient failure from one that is not", () => {
      for (const transient of [
         { code: 500 },
         { code: 429 },
         { $metadata: { httpStatusCode: 503 } },
         { $retryable: {} },
         { code: "ETIMEDOUT" },
         { name: "TimeoutError" },
         // @azure/storage-blob's RestError
         { code: "ServerBusy", statusCode: 503 },
         { code: "REQUEST_SEND_ERROR" },
         // As the fetch path reads them: S3 answers a RequestTimeout 400, and a TLS error is the network's.
         { name: "RequestTimeout", $metadata: { httpStatusCode: 400 } },
         { code: "CERT_HAS_EXPIRED" },
         { code: "ERR_TLS_CERT_ALTNAME_INVALID" },
      ]) {
         expect(isTransientRead(transient)).toBe(true);
         expect(classifyFetchFailure(transient)).toBe("unreachable");
      }
      for (const permanent of [
         { code: 403 },
         { code: 404 },
         { code: "ENOENT" },
         { code: "EISDIR" },
         { $metadata: { httpStatusCode: 400 } },
         { code: "AuthorizationPermissionMismatch", statusCode: 403 },
         new RestError("The specified blob does not exist.", {
            statusCode: 404,
         }),
         new Error("x is not a regular file"),
      ]) {
         expect(isTransientRead(permanent)).toBe(false);
      }
   });
});
