// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * classifyDriverError against the predicates it replaces at each routed
 * site, over every code and message in the driver tables: driver_errors.ts,
 * transient_database_errors.ts and build_failure_class.ts. Each old decision
 * must equal its new expression over the kind.
 */

import { describe, expect, it } from "bun:test";
import {
   classifyDriverError,
   isConnectionFailure,
   isCredentialRejection,
   isDuckDBCatalogMissing,
   isDeterministicWarehouseError,
   isPostgresPrivilegeRefusal,
} from "./driver_errors";
import { isTransientDatabaseError } from "./transient_database_errors";

type Fields = {
   code?: unknown;
   fatal?: unknown;
   errno?: unknown;
   number?: unknown;
   sqlState?: unknown;
   reason?: unknown;
   errors?: unknown;
   name?: string;
};

function err(message: string, fields: Fields = {}, cause?: Error): Error {
   const e = new Error(message, cause ? { cause } : undefined);
   const { name, ...rest } = fields;
   if (name) e.name = name;
   Object.assign(e, rest);
   return e;
}

const CODES = [
   // driver_errors: Node socket codes, and ENOTFOUND (left out on purpose).
   "ECONNREFUSED",
   "ECONNRESET",
   "ECONNABORTED",
   "EPIPE",
   "ETIMEDOUT",
   "EAI_AGAIN",
   "EHOSTUNREACH",
   "ENETUNREACH",
   "ENOTFOUND",
   // Postgres connection, auth, data, syntax, privilege, missing-object.
   "08000",
   "08001",
   "08003",
   "08006",
   "08P01",
   "57P01",
   "57P02",
   "57P03",
   "28000",
   "28P01",
   "22012",
   "22P02",
   "42601",
   "42P01",
   "42703",
   "42501",
   "42S02",
   "42S22",
   // transient_database_errors: permanent and transient codes.
   "3D000",
   "53100",
   "57014",
   "53300",
   "ER_CON_COUNT_ERROR",
   // mysql2 config and auth codes.
   "ER_ACCESS_DENIED_ERROR",
   "ER_BAD_DB_ERROR",
   "ER_NOT_SUPPORTED_AUTH_MODE",
   "AUTH_SWITCH_PLUGIN_ERROR",
   "MYSQL_CLEAR_PASSWORD_NOT_ENABLED",
   "HANDSHAKE_NO_SSL_SUPPORT",
   // tedious.
   "ESOCKET",
   "EINSTLOOKUP",
   "ETIMEOUT",
   "ELOGIN",
   "EFEDAUTH",
   // Snowflake login codes.
   "390100",
   "390144",
   "390195",
   "390318",
   // Unrelated.
   "XX000",
   "SOMETHING_ELSE",
];

const MESSAGES = [
   "Connection terminated unexpectedly",
   "Error: Can't add new command when connection is in closed state",
   "Connection lost: The server closed the connection.",
   "connect ECONNREFUSED 10.0.0.1:5432",
   "read EHOSTUNREACH",
   "getaddrinfo EAI_AGAIN db.example",
   "Failed to connect to db:1433 in 15000ms",
   "Failed to connect to db:1433 - self signed certificate",
   "sorry, too many clients already",
   "the database system is starting up",
   "timeout exceeded when trying to connect",
   "Too many connections",
   "password authentication failed for user x",
   "canceling statement due to statement timeout",
   "syntax error at or near SELECT",
   "permission denied for table t",
   "100038 (22018): Numeric value 'TZM' is not recognized",
   "002003 (42S02): Object does not exist",
   "Unrecognized name: x",
   "something else",
];

function corpus(): Array<[string, unknown]> {
   const out: Array<[string, unknown]> = [];
   for (const code of CODES) {
      out.push([`code ${code}`, err("boom", { code })]);
      out.push([
         `code ${code} under a wrapper`,
         err("wrapped", {}, err("boom", { code })),
      ]);
      out.push([`sqlState ${code}`, err("boom", { sqlState: code })]);
      out.push([`fatal ${code}`, err("boom", { code, fatal: true })]);
   }
   for (const message of MESSAGES) out.push([message, err(message)]);
   for (const n of [1040, 10928, 10929, 18456]) {
      out.push([`errno ${n}`, err("boom", { errno: n })]);
      out.push([`number ${n}`, err("boom", { number: n })]);
   }
   out.push(["fatal, no code", err("boom", { fatal: true })]);
   out.push([
      "ESOCKET over a TLS failure",
      err(
         "boom",
         { code: "ESOCKET" },
         err("cert", { code: "DEPTH_ZERO_SELF_SIGNED_CERT" }),
      ),
   ]);
   out.push([
      "ETIMEOUT as a ConnectionError",
      err("boom", { code: "ETIMEOUT", name: "ConnectionError" }),
   ]);
   out.push([
      "ETIMEOUT as a RequestError",
      err("boom", { code: "ETIMEOUT", name: "RequestError" }),
   ]);
   out.push([
      "BigQueryAuthenticationError",
      err("boom", { name: "BigQueryAuthenticationError" }),
   ]);
   out.push([
      "AggregateError with ELOGIN",
      new AggregateError([err("x", { code: "ELOGIN" })], "login"),
   ]);
   for (const reason of ["invalidQuery", "invalid", "backendError"]) {
      out.push([`BigQuery ${reason}`, err("bad", { reason })]);
      out.push([
         `BigQuery ${reason} naming a missing column`,
         err("Unrecognized name: x", { errors: [{ reason }] }),
      ]);
   }
   // Two kinds on one chain: the order decides.
   out.push([
      "auth over unreachable",
      err("a", { code: "28P01" }, err("b", { code: "ECONNRESET" })),
   ]);
   out.push([
      "unreachable over deterministic",
      err("a", { code: "ECONNRESET" }, err("b", { code: "42601" })),
   ]);
   out.push([
      "deterministic over busy",
      err("a", { code: "53300" }, err("b", { code: "42601" })),
   ]);
   out.push([
      "AbortError over deterministic",
      err("a", { name: "AbortError" }, err("b", { code: "42601" })),
   ]);
   out.push(["a string", "connect ECONNREFUSED"]);
   out.push(["undefined", undefined]);
   return out;
}

describe("classifyDriverError", () => {
   const cases = corpus();

   it("answers the query path's access failure as before", () => {
      for (const [label, e] of cases) {
         const old = isCredentialRejection(e)
            ? "auth"
            : isConnectionFailure(e)
              ? "unreachable"
              : undefined;
         const kind = classifyDriverError(e);
         const now =
            kind === "auth" || kind === "unreachable" ? kind : undefined;
         expect([label, now]).toEqual([label, old]);
      }
   });

   it("answers a build's driver reading as before", () => {
      const isAbort = (e: unknown) =>
         e instanceof Error &&
         (e.name === "AbortError" ||
            (e.cause instanceof Error && e.cause.name === "AbortError"));
      for (const [label, e] of cases) {
         const old = isCredentialRejection(e)
            ? false
            : isConnectionFailure(e)
              ? true
              : isAbort(e)
                ? true
                : isDeterministicWarehouseError(e) ||
                    isPostgresPrivilegeRefusal(e)
                  ? false
                  : "next";
         const kind = classifyDriverError(e);
         const now =
            kind === "auth"
               ? false
               : kind === "unreachable"
                 ? true
                 : isAbort(e)
                   ? true
                   : kind === "deterministic"
                     ? false
                     : "next";
         expect([label, now]).toEqual([label, old]);
      }
   });

   it("is unreachable exactly when isConnectionFailure is, credentials aside", () => {
      for (const [label, e] of cases) {
         if (isCredentialRejection(e)) continue;
         expect([label, classifyDriverError(e) === "unreachable"]).toEqual([
            label,
            isConnectionFailure(e),
         ]);
      }
   });

   it("reads busy and timeout from the transient tables' codes", () => {
      expect(classifyDriverError(err("x", { code: "53300" }))).toBe("busy");
      expect(
         classifyDriverError(err("x", { code: "ER_CON_COUNT_ERROR" })),
      ).toBe("busy");
      expect(classifyDriverError(err("x", { errno: 1040 }))).toBe("busy");
      expect(classifyDriverError(err("x", { number: 10928 }))).toBe("busy");
      expect(classifyDriverError(err("x", { code: "57014" }))).toBe("timeout");
      // Timeout wins over busy whichever wraps the other.
      expect(
         classifyDriverError(
            err("a", { code: "53300" }, err("b", { code: "57014" })),
         ),
      ).toBe("timeout");
      expect(
         classifyDriverError(
            err("a", { code: "57014" }, err("b", { code: "53300" })),
         ),
      ).toBe("timeout");
      expect(classifyDriverError(err("x", { code: "XX000" }))).toBe("unknown");
   });

   // A package load keeps its own transient policy. Pinned so the divergence
   // stays visible: unreachable to a query or a build, not retried on load.
   it("pins where a load's transient policy differs from unreachable", () => {
      const differ = cases
         .filter(
            ([, e]) =>
               classifyDriverError(e) === "unreachable" &&
               !isTransientDatabaseError(e) &&
               e instanceof Error &&
               !(e.cause instanceof Error),
         )
         .map(([label]) => label);
      expect(differ).toContain("code EHOSTUNREACH");
      expect(differ).toContain("code ENETUNREACH");
      expect(differ).not.toContain("code ECONNRESET");
   });
});

describe("isDuckDBCatalogMissing", () => {
   it("reads DuckDB 2.0's dotted schema as a missing catalog, and a bare one as a missing schema", () => {
      expect(
         isDuckDBCatalogMissing(
            'Catalog Error: Table with name "lost.main.t" does not exist because schema "lost.main" does not exist.',
         ),
      ).toBe(true);
      for (const message of [
         'Catalog Error: Table with name "nos.t" does not exist because schema "nos" does not exist.',
         "Catalog Error: Table with name t does not exist!",
         'Binder Error: Referenced column "x" not found in FROM clause!',
      ]) {
         expect(isDuckDBCatalogMissing(message)).toBe(false);
      }
   });
});
