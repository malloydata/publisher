// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The proof of a permit (permit.ts). A module of its own, which imports
 * nothing, so that the query path can name it.
 */

/**
 * What the last check that was tried of a waiting input could not read: a file
 * of the package, or anything on a connection. Absent while the first runs.
 */
export type Unread = "file" | "input";

/** What a package that has no permits answers, as one with no version (package_fit.ts). */
export type FitAnswer<Finding> =
   | { permit: true }
   | { refused: Finding }
   /** The dialect of a connection is not known, since it did not open. `failed`: why, if that is over. */
   | { waiting: true; unread: Unread; failed?: unknown };

declare const permitted: unique symbol;

/** Proof that what the SQL reads was judged and may be read. Only permit.ts makes one. */
export interface Permit {
   readonly [permitted]: true;
}
