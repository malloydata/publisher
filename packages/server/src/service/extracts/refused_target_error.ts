// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The schema error a refused extract's target answers its readers with when
 * its query cannot be described, so it has no columns to stand in for its
 * copy (an origin table that is missing, say), and how a load tells a file
 * that failed on it from one that failed on its own text. Pure; read on the
 * main thread, where the binding answers the schema, and in the load worker,
 * where the compile fails.
 */

/**
 * `<into>: <code>: <message> (<why>)`: every file that reads the target
 * fails to compile with it, and only those. A load keeps each such file as a
 * model that answers its compile error, and serves the rest of the package
 * (docs/extracts.md, "Findings").
 */
export function refusedTargetSchemaError(
   declared: string,
   refusal: { code: string; message: string; why?: string },
): string {
   return `${declared}: ${refusal.code}: ${refusal.message}${refusal.why ? ` (${refusal.why})` : ""}`;
}

/** {@link refusedTargetSchemaError}'s form, as a compile problem carries it. */
const REFUSED_TARGET_SCHEMA_ERROR =
   /^[^:\s]+: extract-[a-z0-9]+(?:-[a-z0-9]+)*: /;

/**
 * Whether a compile problem's message is a refused extract target's schema
 * error: the file failed because it reads a target whose query cannot
 * compile against its origin, which the extract's own status reports
 * refused.
 */
export function readsRefusedExtractTarget(message: string): boolean {
   return REFUSED_TARGET_SCHEMA_ERROR.test(message);
}
