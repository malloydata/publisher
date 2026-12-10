// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Express query-param parsing. Must stay import-free: anything that pulls in
 * `server.ts` starts a storage init that, in a `bun test` process, races the
 * runner's exit and leaves a half-populated `publisher_data/` behind.
 */

/** Normalize an Express query param into a string[] or undefined. */
export function normalizeQueryArray(value: unknown): string[] | undefined {
   if (value === undefined || value === null) return undefined;
   if (Array.isArray(value)) return value.map(String);
   return [String(value)];
}

/** Outcome of {@link parseIntegerParam} and {@link parseLimitParam}: a number (or none asked), or a refusal. */
export type IntegerParam =
   | { ok: true; value: number | undefined }
   | { ok: false };

/**
 * Parse a whole-number query param: base-10 digits only, so `0` or more.
 * Absent, or an empty string (a client that serializes an absent value that
 * way), is `{ ok: true, value: undefined }`. Anything else (`abc`, `-1`,
 * `1.5`, `0x10`, `1e2`, ` 5`, a repeated param) is `{ ok: false }` for the
 * caller to answer 400. Refused rather than read as unset: `?offset=abc`
 * read as unset answers the first page, as if it were what was asked for.
 */
export function parseIntegerParam(value: unknown): IntegerParam {
   if (value === undefined || value === null || value === "") {
      return { ok: true, value: undefined };
   }
   if (typeof value !== "string" || !/^\d+$/.test(value)) return { ok: false };
   const parsed = Number(value);
   return Number.isSafeInteger(parsed)
      ? { ok: true, value: parsed }
      : { ok: false };
}

/**
 * Parse a list's `limit` query param: a {@link parseIntegerParam} of at
 * least 1, as the API spec declares it. `0` is refused too: `?limit=0` read
 * as unset answers every row, the unbounded read a limit exists to prevent.
 */
export function parseLimitParam(value: unknown): IntegerParam {
   const parsed = parseIntegerParam(value);
   return parsed.ok && parsed.value !== undefined && parsed.value < 1
      ? { ok: false }
      : parsed;
}

/** Outcome of {@link parseBooleanParam}: a usable boolean, or a refusal. */
export type BooleanParam = { ok: true; value: boolean } | { ok: false };

/**
 * Parse a boolean query param. Only lowercase `true`/`false` (how OpenAPI
 * serializes a boolean) or absent are accepted; anything else, a repeated
 * param included, is `{ ok: false }` for the caller to answer 400.
 *
 * Refused rather than read as `false`: `?reload=1` read as false answers 200
 * without recompiling, and `?dryRun=1` read as false publishes for real, both
 * silently. Coercing `1`/`yes` would bring the
 * guessing back.
 */
export function parseBooleanParam(value: unknown): BooleanParam {
   if (value === undefined || value === null) return { ok: true, value: false };
   if (value === "true") return { ok: true, value: true };
   if (value === "false") return { ok: true, value: false };
   return { ok: false };
}

/** The 400 for an integer param {@link parseIntegerParam} refused, naming the route. */
export function invalidIntegerMessage(
   name: string,
   value: unknown,
   method: string,
   routePath: string,
): string {
   return (
      `Invalid ${name} value ${JSON.stringify(value)}: expected a whole ` +
      `number of 0 or more, in base-10 digits. Fix: ${method} ${routePath}?${name}=0.`
   );
}

/** The 400 for a `limit` the API spec does not allow, naming the route. */
export function invalidLimitMessage(
   value: unknown,
   method: string,
   routePath: string,
): string {
   return (
      `Invalid limit value ${JSON.stringify(value)}: expected an integer of ` +
      `at least 1. Fix: ${method} ${routePath}?limit=100.`
   );
}

/**
 * The 400 message for a value {@link parseBooleanParam} refused, shared by the
 * modern and legacy routes. Names the caller's own method and path so the
 * suggested fix can be pasted.
 */
export function invalidBooleanMessage(
   name: string,
   value: unknown,
   method: string,
   routePath: string,
): string {
   return (
      `Invalid ${name} value ${JSON.stringify(value)}: expected "true" or ` +
      `"false". Fix: ${method} ${routePath}?${name}=true.`
   );
}
