// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { components } from "../../api";

/**
 * The findings an extract's describe reports, in the contract every
 * extract finding follows: a kebab-case `code`, a `location` in model names
 * (never a physical table), a `message`, a `why`, and `fix`, ordered
 * alternatives each an ordered list of edits, first preferred. An
 * alternative that changes answers (a `#(column) compare="exact"`, a
 * rounding cast) carries `requiresConfirmation`: an agent applies only
 * unflagged ones and asks about the rest. Edits are `set_query_column` and
 * `set_column_compare`; every fix makes at least one (`docs/extracts.md`,
 * `ExtractFinding` in the API documents).
 *
 * Every finding refuses its extract: at load that extract alone, and a host
 * rejects a publish carrying one whose `fix` is empty. What refuses nothing
 * is a notice ({@link ExtractNotice}), never a finding: it goes out as a
 * `warn` package warning.
 */

/** The contract's finding codes (`ExtractFindingCode` in the API). */
export type ExtractFindingCode = components["schemas"]["ExtractFindingCode"];

/**
 * Whether an extract's describe reports each code; a code it never reports
 * comes from the load's own checks, the build plan or a build. Keyed by every
 * code, so a code the API adds fails to compile here until it is placed.
 */
export const DESCRIBE_REPORTS: Readonly<Record<ExtractFindingCode, boolean>> = {
   // No DuckDB type holds every value of the column exactly.
   "extract-type-unmapped": true,
   // A numeric with no fixed scale (a bare Postgres numeric, `avg`, arithmetic).
   "extract-numeric-unconstrained": true,
   // Text whose equality changes, or is unknown, on a column not declared
   // `#(column) compare="exact"`.
   "extract-collation-unacknowledged": true,
   // Text compared in a way no `compare=` value declares (Snowflake's `-pi`).
   "extract-collation-unsupported": true,
   // The origin could not be reached to describe the query.
   "extract-origin-unreachable": true,
   // The origin answered without what the query reads (a table it no
   // longer holds).
   "extract-origin-incompatible": true,
   // The origin's dialect has no describe.
   "extract-origin-unsupported": true,
   // A table read that does not name every part of its name.
   "extract-table-unqualified": true,
   // A file read by a path outside the package.
   "extract-file-outside-package": true,
   // A build met a timestamp with a digit past the microsecond: a build's
   // failure, never a load finding.
   "extract-precision-lost": false,
   "extract-caller-dependent": false,
   "extract-invalid": false,
   "extract-connection-identity-incomplete": false,
   "extract-key-not-output": false,
   "extract-watermark-unsupported": false,
   "extract-upstream-refused": false,
   // A build's own failures.
   "extract-merge-key-not-unique": false,
   "extract-merge-key-null": false,
   "extract-generation-unconfirmed": false,
   "extract-build-conflict": false,
   "extract-origin-changed": false,
};

/**
 * An extract's target, in the form the plan names it: a named query, a view
 * of a source, or a query-shaped source.
 */
export type ExtractTarget =
   | { readonly queryName: string }
   | { readonly sourceName: string; readonly viewName: string }
   | { readonly sourceName: string };

/** Every field a target's form may carry. */
interface TargetForm {
   readonly queryName: string;
   readonly sourceName: string;
   readonly viewName: string;
}

/** A target as messages write it: `q`, `s -> v` or `s`. */
export function targetText(target: ExtractTarget): string {
   if ("queryName" in target) return target.queryName;
   return "viewName" in target
      ? `${target.sourceName} -> ${target.viewName}`
      : target.sourceName;
}

/** A target's form, as a location or an edit carries it. */
export function targetFields(
   target: ExtractTarget | undefined,
): ExtractTarget | Record<string, never> {
   if (target === undefined) return {};
   if ("queryName" in target) return { queryName: target.queryName };
   return "viewName" in target
      ? { sourceName: target.sourceName, viewName: target.viewName }
      : { sourceName: target.sourceName };
}

/** One edit a fix makes to the model, to the target it names. */
export type ExtractEdit =
   | ({
        /** Sets the column's output expression in the target, adding it if absent. */
        readonly kind: "set_query_column";
        readonly column: string;
        readonly expression: string;
     } & Partial<TargetForm>)
   | ({
        /** Sets `#(column) compare=` on output `column` of the extract query. */
        readonly kind: "set_column_compare";
        readonly column: string;
        readonly value: "exact";
     } & Partial<TargetForm>);

/** One alternative fix: its edits, applied in order. */
export interface ExtractFix {
   readonly requiresConfirmation: boolean;
   readonly note?: string;
   readonly edits: readonly ExtractEdit[];
}

/** Where a finding is: model names only. */
interface ExtractFindingLocation {
   readonly file?: string;
   /** 0-based line of the extract query's declaration, when known (the describe does not know it). */
   readonly line?: number;
   readonly queryName?: string;
   readonly sourceName?: string;
   readonly viewName?: string;
   /** The output column, or a path into it (`rec.field`, `tags[]`). */
   readonly column?: string;
}

/** One finding of an extract's describe: it refuses the extract. */
export interface ExtractFinding {
   readonly code: ExtractFindingCode;
   readonly severity: "error";
   readonly location: ExtractFindingLocation;
   readonly message: string;
   readonly why: string;
   readonly fix: readonly ExtractFix[];
}

/**
 * Something the describe notes that refuses nothing: text whose equality
 * is unchanged but whose sort order differs once extracted. It is never an
 * {@link ExtractFinding}; the load reports it as a `warn` package warning,
 * `<file>:<line>: [extract-collation-order] <message>: <why>` with a 1-based
 * line (a warning has no field for `why`). A column declared
 * `#(column) compare="exact"` has acknowledged it, and gets none.
 */
export interface ExtractNotice {
   readonly code: "extract-collation-order";
   readonly message: string;
   readonly why: string;
   /** The target's form, when known. */
   readonly queryName?: string;
   readonly sourceName?: string;
   readonly viewName?: string;
   /** The output column, or a path into it (`rec.field`, `tags[]`). */
   readonly path: string;
}

/** The note a `compare="exact"` fix carries unless it says more. */
export const COMPARE_EXACT_NOTE =
   "the stored copy compares the column exactly; a filter, a grouping, a join or an access gate over it may answer differently";

/**
 * The fix that declares output `column` `#(column) compare="exact"`: always
 * the author's call. It covers every text value in the column, a record's
 * and an array's included.
 */
export function compareExactFix(
   target: ExtractTarget | undefined,
   column: string,
   note?: string,
): ExtractFix {
   return {
      requiresConfirmation: true,
      note: note ?? COMPARE_EXACT_NOTE,
      edits: [
         {
            kind: "set_column_compare",
            ...targetFields(target),
            column,
            value: "exact",
         },
      ],
   };
}

/**
 * The fix that casts output `column` and declares it
 * `#(column) compare="exact"`, in one: for text whose type compares
 * differently (`character(n)`), where the cast alone leaves a computed
 * column of unknown collation and `exact` alone stops padded values
 * matching. Always the author's call.
 */
export function castAndCompareFix(
   target: ExtractTarget | undefined,
   column: string,
   expression: string,
   note: string | undefined,
): ExtractFix {
   const cast = castFix(target, column, expression, true, note);
   const exact = compareExactFix(target, column);
   return {
      requiresConfirmation: true,
      ...(note !== undefined ? { note } : {}),
      edits: [...cast.edits, ...exact.edits],
   };
}

/** The fix that casts output `column` of the extract query. */
export function castFix(
   target: ExtractTarget | undefined,
   column: string,
   expression: string,
   requiresConfirmation: boolean,
   note?: string,
): ExtractFix {
   return {
      requiresConfirmation,
      ...(note !== undefined ? { note } : {}),
      edits: [
         {
            kind: "set_query_column",
            ...targetFields(target),
            column,
            expression,
         },
      ],
   };
}
