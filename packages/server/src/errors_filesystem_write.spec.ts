// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   internalErrorToHttpError,
   PackageNotFoundError,
   WriteRollbackFailedError,
} from "./errors";
import {
   deserializeError,
   serializeError,
} from "./service/package/load/error_wire";

// The image runs as uid 1000 (#1273), so a mount the server cannot write is a
// deployment fault an operator fixes with a chown, not a server bug. Every write
// site in the server -- an environment's .temp_ download dir, publisher.db, a
// package swap, a README or publisher.json -- surfaces the failure as a Node
// errno error. These pin the contract at the one place every REST and MCP
// failure passes through, so a write site nobody thought of is covered too.
//
// The assertions are deliberately loose about wording: the response must say
// WHICH errno it was, and must not be the generic body.

const GENERIC_INTERNAL_MESSAGE = "Internal server error.";

function errnoError(
   code: string,
   syscall: string,
   path: string,
): NodeJS.ErrnoException {
   const description: Record<string, string> = {
      EACCES: "permission denied",
      EPERM: "operation not permitted",
      EROFS: "read-only file system",
   };
   const error = new Error(
      `${code}: ${description[code]}, ${syscall} '${path}'`,
   ) as NodeJS.ErrnoException;
   error.code = code;
   error.syscall = syscall;
   error.path = path;
   error.errno = code === "EACCES" ? -13 : code === "EPERM" ? -1 : -30;
   return error;
}

describe("internalErrorToHttpError: a filesystem write the server cannot make", () => {
   const cases: Array<[string, string, string]> = [
      // S2: a publisher_data volume written by a root-run 0.8.x.
      [
         "EACCES",
         "mkdir",
         "/publisher/publisher_data/local/.temp_0123456789abcdef",
      ],
      // A runtime install staging into a root-owned environment directory.
      [
         "EACCES",
         "mkdir",
         "/publisher/publisher_data/local/.staging/tiny-5f1c2d3e-4b5a-4c6d-8e7f-9a0b1c2d3e4f",
      ],
      // A read-only publisher_data, hit by a package swap.
      ["EROFS", "rm", "/publisher/publisher_data/local/tiny"],
      // A chown/chmod/rename the kernel refuses outright.
      ["EPERM", "rename", "/publisher/publisher_data/local/tiny"],
   ];

   for (const [code, syscall, path] of cases) {
      it(`${code} on ${syscall} is not answered with the generic body`, () => {
         const { status, json } = internalErrorToHttpError(
            errnoError(code, syscall, path),
         );
         expect(status).toBeGreaterThanOrEqual(500);
         expect(json.message).not.toBe(GENERIC_INTERNAL_MESSAGE);
         expect(json.message).toContain(code);
      });
   }

   it("recognizes the errno when a write site wraps it in a cause", () => {
      const wrapped = new Error("Failed to install package tiny", {
         cause: errnoError("EACCES", "mkdir", "/tmp/packages/tiny"),
      });
      const { json } = internalErrorToHttpError(wrapped);
      expect(json.message).not.toBe(GENERIC_INTERNAL_MESSAGE);
      expect(json.message).toContain("EACCES");
   });

   it("recognizes the errno after it crosses the package-load worker boundary", () => {
      // Package loads run in a worker thread and their errors cross as the
      // serialized shape both sides of the boundary share, through structured
      // clone, like postMessage does.
      const original = errnoError(
         "EACCES",
         "open",
         "/publisher/publisher_data/local/tiny/model.malloy",
      );
      const crossed = deserializeError(
         structuredClone(serializeError(original)),
      );
      const { json } = internalErrorToHttpError(crossed);
      expect(json.message).not.toBe(GENERIC_INTERNAL_MESSAGE);
      expect(json.message).toContain("EACCES");
   });

   it("answers a not-found wrap around a refused access with the errno, not 404", () => {
      // A 404 "does not exist" sends the operator looking for a missing file
      // when the file is there and only its permissions are wrong.
      const wrapped = new PackageNotFoundError(
         "Failed to mount local directory: /tmp/packages/tiny",
         { cause: errnoError("EACCES", "mkdir", "/tmp/packages/tiny") },
      );
      const { status, json } = internalErrorToHttpError(wrapped);
      expect(status).toBe(500);
      expect(json.message).toContain("EACCES");
   });

   it("still withholds an unrelated internal failure", () => {
      // The guard rail: the fix must not turn the fallback branch into a
      // pass-through. ENOENT is not a permissions problem and keeps the generic
      // body, as does a plain Error.
      const enoent = errnoError("EACCES", "open", "/x");
      enoent.code = "ENOENT";
      enoent.message = "ENOENT: no such file or directory, open '/x'";
      expect(internalErrorToHttpError(enoent).json.message).toBe(
         GENERIC_INTERNAL_MESSAGE,
      );
      expect(
         internalErrorToHttpError(new Error("boom at /srv/secret")).json
            .message,
      ).toBe(GENERIC_INTERNAL_MESSAGE);
   });

   it("does not take an errno from message text or from a code alone", () => {
      // Matching on text would pass through any failure whose message happens
      // to mention a permission problem, such as a driver error echoing the
      // caller's SQL. A `code` with no `syscall` is not a Node errno error.
      expect(
         internalErrorToHttpError(
            new Error("EACCES: permission denied, open '/srv/secret'"),
         ).json.message,
      ).toBe(GENERIC_INTERNAL_MESSAGE);
      const driverError = new Error("driver said no") as NodeJS.ErrnoException;
      driverError.code = "EACCES";
      expect(internalErrorToHttpError(driverError).json.message).toBe(
         GENERIC_INTERNAL_MESSAGE,
      );
   });
});

// Behaviour matrix row op-disk-full (#2275): a full disk under the server
// root, or a quota, answers a publish or an environment create naming ENOSPC
// or EDQUOT and the path, as a refused write is answered, not with the
// generic 500 body. Measured on a real server over a filled disk image: the
// server keeps serving and recovers once space returns.

describe("internalErrorToHttpError: a write that runs out of space", () => {
   function outOfSpace(code: "ENOSPC" | "EDQUOT"): NodeJS.ErrnoException {
      const description =
         code === "ENOSPC" ? "no space left on device" : "disk quota exceeded";
      const error = new Error(
         `${code}: ${description}, write '/publisher/publisher_data/local/.staging/tiny/model.malloy'`,
      ) as NodeJS.ErrnoException;
      error.code = code;
      error.syscall = "write";
      error.path = "/publisher/publisher_data/local/.staging/tiny/model.malloy";
      error.errno = code === "ENOSPC" ? -28 : -69;
      return error;
   }

   for (const code of ["ENOSPC", "EDQUOT"] as const) {
      it(`${code} is answered naming it and the path, not with the generic body`, () => {
         const { status, json } = internalErrorToHttpError(outOfSpace(code));
         expect(status).toBe(500);
         expect(json.message).not.toBe(GENERIC_INTERNAL_MESSAGE);
         expect(json.message).toContain(code);
         expect(json.message).toContain(
            "/publisher/publisher_data/local/.staging/tiny/model.malloy",
         );
         // Space, not a permission: the advice is to free it.
         expect(json.message).toContain("Free space");
         expect(json.message).not.toContain("Give the user");
      });
   }

   it("keeps a failed rollback's instructions when the restore ran out of space, since freeing space does not undo the write", () => {
      const rollback = new WriteRollbackFailedError(
         "The package did not reload with the new `orders.malloy`, and putting the previous text back failed too, so the package may be serving the new text or none. Reload the package, and check `orders.malloy`.",
         { cause: outOfSpace("ENOSPC") },
      );
      const { status, json } = internalErrorToHttpError(rollback);
      expect(status).toBe(500);
      expect(json.message).toContain("may be serving the new text or none");
      expect(json.message).toContain("Reload the package");
      expect(json.message).toContain("ENOSPC");
      expect(json.message).toContain(
         "/publisher/publisher_data/local/.staging/tiny/model.malloy",
      );
      expect(json.message).toContain("Free space");
   });
});
