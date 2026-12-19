// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   ConnectionError,
   ConnectionPoolExhaustedError,
   DatabaseBusyError,
   IndexSourceUnbuiltError,
   MaterializationConflictError,
   PackageLoadTimeoutError,
   WriteRollbackFailedError,
   ERROR_TABLE,
   errorRetry,
   errorScope,
   internalErrorToHttpError,
   PackageVersionError,
   type ErrorRetry,
   type ErrorScope,
} from "./errors";
import { classifyToolError } from "./mcp/handler_utils";

const RETRY: readonly ErrorRetry[] = ["none", "same_target", "other_replica"];
const SCOPE: readonly ErrorScope[] = ["copy", "all"];

/**
 * Every error says whether to retry, and where (`retry`), and whether the
 * failure is this copy's alone or every copy's (`scope`). A router and a host
 * decide on those two and never on `reason`, so a new error cannot ship
 * without them.
 */
describe("retry and scope", () => {
   it("every ERROR_TABLE row has both", () => {
      const missing: string[] = [];
      for (const [kind, row] of Object.entries(ERROR_TABLE)) {
         const { retry, scope } = row as { retry?: unknown; scope?: unknown };
         if (retry === undefined) missing.push(`${kind}: retry`);
         if (scope === undefined) missing.push(`${kind}: scope`);
         if (typeof retry === "string" && !RETRY.includes(retry as never)) {
            missing.push(`${kind}: retry ${retry}`);
         }
         if (typeof scope === "string" && !SCOPE.includes(scope as never)) {
            missing.push(`${kind}: scope ${scope}`);
         }
      }
      expect(missing).toEqual([]);
   });

   it("every answer in the errors_mapping golden carries both, on both transports", () => {
      const golden = JSON.parse(
         fs.readFileSync(
            path.join(__dirname, "testdata", "errors_mapping.golden.json"),
            "utf8",
         ),
      ) as Record<
         string,
         {
            http?: { json?: Record<string, unknown> };
            mcp?: Record<string, unknown>;
         }
      >;
      const bad: string[] = [];
      for (const [name, entry] of Object.entries(golden)) {
         for (const [where, body] of [
            ["http", entry.http?.json],
            ["mcp", entry.mcp],
         ] as const) {
            if (!body) continue;
            if (!RETRY.includes(body.retry as ErrorRetry)) {
               bad.push(`${name} ${where}: retry ${String(body.retry)}`);
            }
            if (!SCOPE.includes(body.scope as ErrorScope)) {
               bad.push(`${name} ${where}: scope ${String(body.scope)}`);
            }
         }
      }
      expect(bad).toEqual([]);
   });

   it("REST and MCP answer the same retry and scope", () => {
      const error = new DatabaseBusyError("pg", "busy");
      const { json } = internalErrorToHttpError(error, { log: false });
      const mcp = classifyToolError("executeQuery", "env/pkg", error);
      expect([json.retry, json.scope]).toEqual(["same_target", "all"]);
      expect([mcp.retry, mcp.scope]).toEqual([json.retry, json.scope]);
   });

   it("a row decides by the error where one kind covers both", () => {
      expect(
         errorRetry(new PackageVersionError("VERSION_BUILDING", "building")),
      ).toBe("same_target");
      expect(
         errorRetry(new PackageVersionError("VERSION_NOT_LATEST", "not")),
      ).toBe("none");
      // A delete that stopped part-way finishes when it is sent again.
      expect(
         errorRetry(new PackageVersionError("DELETE_INCOMPLETE", "partial")),
      ).toBe("same_target");
      const partial = classifyToolError(
         "deletePackage",
         "env/pkg",
         new PackageVersionError("DELETE_INCOMPLETE", "partial"),
      );
      expect(partial.retry).toBe("same_target");
      expect(JSON.stringify(partial)).toContain("Repeating the same delete");
      expect(JSON.stringify(partial)).not.toContain("retrying fails");
      // A tree that changed under its publish settles: publish again.
      expect(
         errorRetry(new PackageVersionError("PACKAGE_TREE_CHANGED", "changed")),
      ).toBe("same_target");
      const pool = (cause: "breaker" | "cap") =>
         new ConnectionPoolExhaustedError("pool", {
            connection: "pg",
            lane: "query",
            class: "query",
            cap: 1,
            inUse: 1,
            waiting: 0,
            waitedMs: 0,
            cause,
         });
      // A breaker is the database's refusal: every copy meets it.
      expect(errorScope(pool("breaker"))).toBe("all");
      expect(errorScope(pool("cap"))).toBe("copy");
   });

   it("a conflict that lasts until something changes is not retried", () => {
      expect(errorRetry(new MaterializationConflictError("active"))).toBe(
         "same_target",
      );
      expect(
         errorRetry(
            new MaterializationConflictError("host-bound", undefined, false),
         ),
      ).toBe("none");
   });

   it("a load past its deadline may be retried later here; a compile past its bound fails everywhere", () => {
      const deadline = new PackageLoadTimeoutError(
         "p",
         "compiling",
         "packageLoad.timeoutMs",
         1000,
      );
      const compile = new PackageLoadTimeoutError(
         "p",
         "compiling",
         "packageLoad.jobTimeoutMs",
         1000,
      );
      expect([errorRetry(deadline), errorScope(deadline)]).toEqual([
         "same_target",
         "copy",
      ]);
      expect([errorRetry(compile), errorScope(compile)]).toEqual([
         "none",
         "all",
      ]);
      // No Retry-After on either: the row has never sent one.
      expect(internalErrorToHttpError(deadline, { log: false }).headers).toBe(
         undefined,
      );
   });

   it("an index query waits only for a table that is being, or will be, built", () => {
      const retry = (
         reason: "awaiting_build" | "building" | "failed" | "refused",
      ) => errorRetry(new IndexSourceUnbuiltError("s", reason));
      expect(retry("building")).toBe("same_target");
      expect(retry("awaiting_build")).toBe("same_target");
      expect(retry("failed")).toBe("none");
      expect(retry("refused")).toBe("none");
   });

   it("a plain connection error is retried only when the driver calls it transient", () => {
      expect(
         errorRetry(new ConnectionError("Connection terminated unexpectedly")),
      ).toBe("same_target");
      expect(
         errorRetry(new ConnectionError("syntax error at or near SELEC")),
      ).toBe("none");
      expect(errorScope(new ConnectionError("anything"))).toBe("all");
   });

   it("a failed rollback refused by the filesystem is still the operator's to settle", () => {
      const cause = Object.assign(new Error("EACCES: permission denied"), {
         code: "EACCES",
         syscall: "open",
         path: "/data/pkg/m.malloy",
      });
      const rollback = new WriteRollbackFailedError("restore failed", {
         cause,
      });
      const { json } = internalErrorToHttpError(rollback, { log: false });
      expect([json.retry, json.scope]).toEqual(["none", "copy"]);
   });
});
