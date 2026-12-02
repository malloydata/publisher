// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The findings an extract's describe reports, in the contract every
 * extract finding follows: a kebab-case `code`, a `location` in model names
 * (never a physical table), a `message`, a `why`, and `fix`, ordered
 * alternatives each an ordered list of edits, first preferred. An
 * alternative that changes answers (a `bytewise` entry, a rounding cast)
 * carries `requiresConfirmation`: an agent applies only unflagged ones and
 * asks about the rest. Edits are `set_query_column` and `add_bytewise`
 * (`docs/extracts.md`, `ExtractFinding` in the API documents).
 *
 * An `error` finding refuses the extract: a publish carrying one is rejected,
 * and the same finding at load refuses that extract alone. An `info` finding
 * refuses nothing.
 */

/** Every code the describe reports. */
export type ExtractFindingCode =
   /** No DuckDB type holds every value of the column exactly. */
   | "extract-type-unmapped"
   /** A Postgres `numeric` with no fixed scale (a bare column, `avg`, arithmetic). */
   | "extract-numeric-unconstrained"
   /** Text that compares differently for equality, or compares unknown, not listed in `bytewise=`. */
   | "extract-collation-unacknowledged"
   /** Text whose equality is unchanged but whose sort order differs once extracted. */
   | "extract-collation-order"
   /** The origin could not describe the query. */
   | "extract-origin-unreachable"
   /** The origin's dialect has no describe. */
   | "extract-origin-unsupported";

/** One edit a fix makes to the model. */
export type ExtractEdit =
   | {
        /** Sets the column's output expression in the extract query, adding it if absent. */
        readonly kind: "set_query_column";
        readonly query?: string;
        readonly column: string;
        readonly expression: string;
     }
   | {
        /** Adds each path in `value` to the extract annotation's `bytewise=` list, without duplicates. */
        readonly kind: "add_bytewise";
        readonly query?: string;
        readonly value: readonly string[];
     };

/** One alternative fix: its edits, applied in order. */
export interface ExtractFix {
   readonly requiresConfirmation: boolean;
   readonly note?: string;
   readonly edits: readonly ExtractEdit[];
}

/** Where a finding is: model names only. */
export interface ExtractFindingLocation {
   readonly file?: string;
   /** 0-based line of the extract query's declaration, when known (the describe does not know it). */
   readonly line?: number;
   readonly query?: string;
   /** The output column, or a path into it (`rec.field`, `tags[]`). */
   readonly column?: string;
}

/** One finding of an extract's describe. */
export interface ExtractFinding {
   readonly code: ExtractFindingCode;
   readonly severity: "error" | "info";
   readonly location: ExtractFindingLocation;
   readonly message: string;
   readonly why: string;
   readonly fix: readonly ExtractFix[];
}

/** The fix that lists `path` in `bytewise=`: always the author's call. */
export function bytewiseFix(
   query: string | undefined,
   path: string,
): ExtractFix {
   return {
      requiresConfirmation: true,
      note: "extracted, the column compares byte for byte; a filter, a grouping, a join or an access gate over it may answer differently",
      edits: [
         {
            kind: "add_bytewise",
            ...(query !== undefined ? { query } : {}),
            value: [path],
         },
      ],
   };
}

/** The fix that casts output `column` of the extract query. */
export function castFix(
   query: string | undefined,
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
            ...(query !== undefined ? { query } : {}),
            column,
            expression,
         },
      ],
   };
}
