// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   AccessDeniedError,
   ConnectionError,
   InvalidQueryRequestError,
   logInternalFailure,
   type ErrorDetailFields,
} from "../errors";
import { redactStorageUrls } from "../pg_helpers";
import {
   isRestrictedByMessage,
   matchMalloyErrorText,
   type MalloyTextMatch,
} from "./malloy_error_text";

export interface ErrorDetails {
   message: string;
   suggestions: string[];
   /** The `reason` the same error's REST body carries, for a client that branches on it. */
   reason?: string;
   /**
    * The fields the same error's REST body carries beside `reason`, under
    * their v0 names (`refusalReason`, `unbuiltReason`, `extract`,
    * `extractFindings`, `problems`). Absent when it carries none.
    */
   details?: ErrorDetailFields;
}

/**
 * @param resourceUriOrContext The URI that was not found, or a context string
 *   (e.g., "Model 'Y' in package 'X'").
 */
export function getNotFoundError(resourceUriOrContext: string): ErrorDetails {
   const baseMessage = `Resource not found: ${resourceUriOrContext}`;
   const suggestions: string[] = [
      `Verify the identifier (${resourceUriOrContext}) is spelled correctly and exists. Check capitalization and path separators.`,
      "Check if the resource exists and is correctly named in your Malloy environment structure or the specific model file.",
   ];

   return {
      message: baseMessage,
      suggestions: suggestions,
   };
}

/**
 * An unknown environment, named, with the ones that do exist, so an agent that
 * guessed the name can correct it (getNotFoundError cannot say which part of
 * "env/package" was wrong).
 */
export function getEnvironmentNotFoundError(lookup: {
   environmentName: string;
   availableEnvironments: string[];
}): ErrorDetails {
   const available =
      lookup.availableEnvironments.length > 0
         ? `Available environments: ${lookup.availableEnvironments.join(", ")}.`
         : "This server has no environments loaded.";
   return {
      message: `Environment '${lookup.environmentName}' not found. ${available} Use a name from list_packages.`,
      suggestions: [
         "Environment names must match exactly, including case. Retrying with the same name fails the same way.",
      ],
   };
}

/**
 * Error details for an unexpected internal failure.
 *
 * A non-`callerSafe` `ConnectionError` is withheld (and logged), as on the HTTP
 * side: its driver text can name an internal host, echo the caller's SQL, or
 * distinguish refused from auth-failed, and withholding it on one transport only
 * would leave it retrievable over the other.
 *
 * Every other error keeps its message, because it is the only sentence telling
 * an agent what to do next. That is narrower than the HTTP mapper, which also
 * generalizes unrecognized errors (they can carry a filesystem path); it is
 * justified by this endpoint being local, and must generalize too if it ever
 * fronts a remote caller.
 */
export function getInternalError(
   operation: string,
   error?: unknown,
): ErrorDetails {
   const baseMessage = `An unexpected internal error occurred during ${operation}.`;
   const suggestions = [
      "Try the request again later.",
      "If the problem persists, check server logs or contact support.",
   ];
   if (error instanceof ConnectionError && !error.callerSafe) {
      // warn, not error: a caller can drive this in a loop, so it must not
      // fill the error log or move an error-rate dashboard.
      logInternalFailure(
         `Upstream connection error during ${operation}`,
         error,
         "warn",
      );
      return {
         message: `${baseMessage}: Upstream connection error.`,
         suggestions,
      };
   }
   // Driver text can quote a storage URL: never in an answer.
   const errorMessage = redactStorageUrls(
      error instanceof Error ? error.message : String(error),
   );
   return {
      message: error ? `${baseMessage}: ${errorMessage}` : baseMessage,
      suggestions,
   };
}

/**
 * Every construct restricted mode refuses in ad-hoc query text, shared by the
 * suggestion below and `execute_query`'s `query` param doc so they cannot
 * drift (a rule missing from the list reads as permission).
 *
 * Mirrors the compiler's `restricted-construct-forbidden` sites, except
 * `given:`, which is unreachable: its experiment's `##!` flag is refused first.
 * The `sql_*` family is reachable (its restriction precedes its gate).
 */
export const RESTRICTED_CONSTRUCTS =
   "raw SQL (duckdb.sql(...) / connection.sql(...)), direct SQL function calls (name!type(...)), the sql_* function family (sql_number, sql_string, sql_date, sql_timestamp, sql_boolean), import statements, ##! flags, or new sources from connection.table(...)";

/** Error details for a Malloy compilation or query execution error. */
export function getMalloyErrorDetails(
   operation: string,
   modelIdentifier: string,
   error: unknown,
): ErrorDetails {
   let baseMessage = `Error during ${operation} for resource '${modelIdentifier}'.`;
   const initialSuggestions: string[] = [
      `Verify the structure and syntax within the Malloy file: ${modelIdentifier}. Check for typos in source, query, or view names (e.g., 'source: my_source is ...', 'query: my_query is ...', 'view: my_view is { ... }'). See Model Structure: https://docs.malloydata.dev/documentation/language/statement`,
      "Ensure all referenced sources, queries, or views are correctly defined within the model or imported files using expected keywords (e.g., 'source:', 'query:', 'view:'). See Sources: https://docs.malloydata.dev/documentation/language/source",
      "Check the database connection configuration used by the model, if applicable.",
      "Consult the Malloy language documentation for syntax rules: https://docs.malloydata.dev/documentation/",
   ];

   let suggestions: string[] = [...initialSuggestions];
   let refined = false;

   if (error instanceof Error) {
      // Restricted-mode rejection first, returning ONLY the restricted
      // diagnostics: one refused construct cascades into "'X' is not defined"
      // fallout that would send the caller hunting for typos. The structured
      // problem code is primary; the message sniff covers re-wrapped errors.
      const problems = (
         error as { problems?: Array<{ code?: string; message?: string }> }
      ).problems;
      const restrictedProblems = Array.isArray(problems)
         ? problems.filter((p) => (p.code ?? "").includes("restricted"))
         : [];
      const restrictedBySniff =
         restrictedProblems.length === 0 &&
         isRestrictedByMessage(error.message);
      if (restrictedProblems.length > 0 || restrictedBySniff) {
         const causes =
            restrictedProblems.length > 0
               ? restrictedProblems
                    .map((p) => p.message)
                    .filter(Boolean)
                    .join(" ")
               : error.message;
         return {
            message: `Error during ${operation} for resource '${modelIdentifier}': ${causes}`,
            suggestions: [
               `Suggestion: This query ran in restricted mode: ad-hoc query text may not use ${RESTRICTED_CONSTRUCTS}. These constructs ARE allowed in the package's model files (.malloy): add the definition to a model file, validate it with compile_model, save, call reload_package, then query the new source or view by name. Any other diagnostics this compile produced are fallout from the refused construct, not separate problems.`,
            ],
         };
      }

      // Driver text can quote a storage URL (bucket, organization and
      // database paths): never in an answer.
      baseMessage = `Error during ${operation} for resource '${modelIdentifier}': ${redactStorageUrls(error.message)}`;

      // What Publisher's own errors say they are, read as data; then what a
      // Malloy message says, read as text (malloy_error_text.ts).
      if (
         error instanceof AccessDeniedError &&
         error.source !== undefined &&
         error.inheritedFilter !== undefined
      ) {
         // Not a gate: the model's own inherited `where:` could not be
         // verified, so givens do not help and the query text is not at fault.
         refined = true;
         suggestions = [
            `Suggestion: This is not a permission rule, and supplying givens or rewriting the query will not help. A where: that source '${error.source}' inherits could not be verified on it (reason: ${error.inheritedFilter}). Report it to the model's author: the server log names the filter and the source that declares it. Other sources in the package may answer.`,
         ];
      } else if (
         error instanceof AccessDeniedError &&
         error.source !== undefined
      ) {
         // A gate's denial (`reason: ACCESS_DENIED`): the error names only the
         // source (gate logic is never leaked, nor which gate refused), and the
         // advice is about access, not syntax.
         refined = true;
         suggestions = [
            `Suggestion: Access to source '${error.source}' is restricted by a gate (#(authorize) or #(access_filter)). Supply the givens the gate reads (e.g. a role/region given; get_context lists them under the source's authorize and givens) and retry. This is an authorization denial, not a syntax error.`,
         ];
      } else if (error instanceof InvalidQueryRequestError) {
         refined = true;
         suggestions.unshift(
            "Suggestion: This error can occur when specifying a view using 'sourceName' and 'queryName'. Try providing the full query string directly in the 'query' parameter instead (e.g., 'query': 'run: your_source_name->your_view_name').",
            "Suggestion: Also verify you are providing either the 'query' parameter OR the correct combination of 'queryName' (and optionally 'sourceName' for views).",
         );
      } else {
         const matched = matchMalloyErrorText(error.message);
         if (matched) {
            refined = true;
            suggestions = refineForMalloyText(
               matched,
               modelIdentifier,
               suggestions,
            );
         }
      }

      if (!refined) {
         suggestions = initialSuggestions;
      }
   } else {
      baseMessage += `: ${String(error)}`;
      suggestions = initialSuggestions;
   }

   return {
      message: baseMessage,
      suggestions: suggestions,
   };
}

/** The Malloy advice refined by what a Malloy error message said went wrong. */
function refineForMalloyText(
   matched: MalloyTextMatch,
   modelIdentifier: string,
   generic: readonly string[],
): string[] {
   switch (matched.match) {
      case "view_not_found": {
         const { view, source } = matched;
         return [
            `Suggestion: View '${view}' was not found in source '${source}'. Check the view name spelling, or list that source's views with get_context: pass search_targets [{"target_type": "view"}] and a scopes entry whose source is '${source}'. Views are defined within sources like 'source: ${source} is ... extend { view: ${view} is { ... } }'.`,
            ...generic,
         ];
      }
      case "source_not_found": {
         const { source } = matched;
         return [
            `Suggestion: Source '${source}' was not found or could not be accessed. Verify its definition (e.g., \`source: ${source} is table('...')\` or \`duckdb.sql("...")\`) and ensure any associated connections are valid.`,
            `Suggestion: Check the spelling of '${source}'. List the package's sources with get_context: pass search_targets [{"target_type": "source"}] and a scopes entry naming the environment and package.`,
            ...generic,
         ];
      }
      case "query_not_found": {
         const { query } = matched;
         return [
            `Suggestion: Named query '${query}' was not found. Verify its definition (e.g., \`query: ${query} is source_name -> { ... }\`) within the model '${modelIdentifier}'.`,
            `Suggestion: Check the spelling of '${query}'. Ensure it's a named query (defined with \`query:\`), not a view. List them with get_context: pass search_targets [{"target_type": "query"}].`,
            ...generic,
         ];
      }
      case "field_not_found": {
         const { field, contextType, contextName } = matched;
         return [
            `Suggestion: Field '${field}' was not found in ${contextType} '${contextName}'. Check the spelling of the field name within the definition of '${contextName}'.`,
            `Suggestion: Ensure the field is defined directly or inherited correctly in the '${contextName}' ${contextType}. Inspect its fields with get_context: pass search_targets [{"target_type": "dimension"}, {"target_type": "measure"}], scoped to the source that holds it.`,
            ...generic,
         ];
      }
      case "undefined_reference": {
         const objectName = matched.object || "[unknown object]";
         return [
            `Suggestion: Check if the referenced object '${objectName}' (source, query, view, field, dimension, measure) is defined correctly and spelled correctly (e.g., 'source: my_source is ...', 'query: my_query is ...'). Ensure it's defined *before* being used in the model file.`,
            ...generic,
         ];
      }
      case "syntax":
         return [
            "Suggestion: There seems to be a syntax error near the location indicated in the error message. Check for misplaced/missing keywords (like 'is', '->', 'extend', 'where', 'aggregate', 'group_by', 'nest'), commas, brackets '{ }', or parentheses '( )'. See Query Syntax: https://docs.malloydata.dev/documentation/language/query",
            ...generic,
         ];
      case "cannot_connect":
         return [
            "Suggestion: Verify the database connection details (credentials, host, database name, connection name in Malloy) associated with this model.",
            ...generic,
            "Ensure the database server is running and accessible from the publisher server.",
         ];
   }
}
