// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An error reduced to a code a log may carry ({@link errorCodeOf}): never the
 * error's message, which can quote SQL or a value. Every materialization log
 * call that reports an error carries this (never_log_rule.spec.ts), from
 * plan/, run/, serve/ and the facade alike, so it lives beside the errors it
 * reads rather than in one layer.
 */

import { causeChain } from "./driver_errors";
import {
   ChainedShapeNotCarriedError,
   MaterializationEligibilityError,
} from "./errors";

// A code is a short identifier; anything else (a message, a path) is dropped.
const CODE_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$/;

/**
 * An error reduced to a code a log may carry: an eligibility refusal's
 * reason (or a stale package's, `package_stale`), else Publisher's error kind, else a driver's own code (a SQLSTATE,
 * `ECONNREFUSED`), else the error's class name. Never its message, which can
 * quote SQL or a value. The cause chain is read outermost first: a strategy
 * rewraps a driver's error in a plain `Error` to redact its message.
 */
export function errorCodeOf(err: unknown): string {
   const chain = [...causeChain(err)];
   for (const e of chain) {
      if (e instanceof MaterializationEligibilityError && e.reason) {
         return e.reason;
      }
      // A shape not carried that names its own reason (a stale package).
      const reason = (e as { reason?: unknown }).reason;
      if (
         e instanceof ChainedShapeNotCarriedError &&
         typeof reason === "string" &&
         CODE_PATTERN.test(reason)
      ) {
         return reason;
      }
      const { kind, code } = e as Error & { kind?: unknown; code?: unknown };
      for (const candidate of [kind, code]) {
         if (typeof candidate === "string" && CODE_PATTERN.test(candidate)) {
            return candidate;
         }
      }
      if (typeof code === "number") return String(code);
   }
   // No code anywhere: the most specific class name, outermost first.
   for (const e of chain) {
      if (e.name !== "Error" && CODE_PATTERN.test(e.name)) return e.name;
   }
   return "Error";
}

// One of BigQuery's fixed error reasons: a camel-case word, letters only.
const BIGQUERY_REASON = /^[a-z][A-Za-z]{0,63}$/;

/**
 * BigQuery's reason for `err` (`accessDenied`, `bytesBilledLimitExceeded`),
 * which a log may carry beside {@link errorCodeOf}: that is only the HTTP
 * status, the same for many failures. A word from BigQuery's own list, so it
 * quotes no SQL and no value. Undefined for an error that names none.
 */
export function bigQueryReasonOf(err: unknown): string | undefined {
   for (const e of causeChain(err)) {
      const { errors } = e as Error & { errors?: unknown };
      if (!Array.isArray(errors)) continue;
      for (const item of errors) {
         const reason = (item as { reason?: unknown } | null)?.reason;
         if (typeof reason === "string" && BIGQUERY_REASON.test(reason)) {
            return reason;
         }
      }
   }
   return undefined;
}

/** The runtime's own errors whose text {@link runtimeErrorTextOf} carries. */
const RUNTIME_ERROR_NAMES = new Set(["TimeoutError", "AbortError"]);

// A short plain sentence, as the runtime writes one: no digits, quotes or
// punctuation that could carry an identifier, a value or SQL.
const RUNTIME_TEXT = /^[A-Za-z][A-Za-z ,.'-]{0,119}$/;

/**
 * The runtime's own text for a timeout or an abort in `err`'s cause chain (a
 * `TimeoutError` or `AbortError` DOMException, whose code is a number: "The
 * operation timed out." beside code `23`), which a log may carry beside
 * {@link errorCodeOf}: the runtime writes it, so it quotes no SQL and no
 * value, and the bare number names nothing. Undefined for any other error.
 */
export function runtimeErrorTextOf(err: unknown): string | undefined {
   for (const e of causeChain(err)) {
      const { code } = e as Error & { code?: unknown };
      if (
         typeof code === "number" &&
         RUNTIME_ERROR_NAMES.has(e.name) &&
         typeof e.message === "string" &&
         RUNTIME_TEXT.test(e.message)
      ) {
         return e.message;
      }
   }
   return undefined;
}
