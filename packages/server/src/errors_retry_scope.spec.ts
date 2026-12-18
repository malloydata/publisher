// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   ConnectionPoolExhaustedError,
   DatabaseBusyError,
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
      const pool = (cause: "breaker" | "cap") =>
         new ConnectionPoolExhaustedError("pool", {
            connection: "pg",
            lane: "query",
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
});
