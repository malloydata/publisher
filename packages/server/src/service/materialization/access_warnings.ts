// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package's warnings of its access rules: a source whose rule no stored table
 * answers is answered live, a given that nothing marks and that is compared with a
 * computed value may be meant as a rule, and a
 * rule over an extract should compare plain, stored columns.
 */

import type { components } from "../../api";
import { savedTargetPath } from "../core/saved_target";
import type { AccessReads } from "./domain/access_reads";
import {
   extractAddressIn,
   type PlannedExtract,
} from "./domain/extract_generation";
import {
   areReal,
   type ComparedColumn,
   type RealTables,
} from "./domain/real_tables";

type PackageWarning = components["schemas"]["PackageWarning"];

const ACCESS_RULE_ANSWERS_LIVE_CODE = "access-rule-answers-live";
const GIVEN_MAY_BE_ACCESS_RULE_CODE = "given-may-be-access-rule";

const ACCESS_RULE_OVER_EXTRACT_CODE = "access-rule-over-extract";

const COMPARE_A_COLUMN =
   "a column of a database table, selected, renamed, grouped by or joined, compared with `=`, `!=`, `<`, `<=`, `>`, `>=` or `in`";

export function accessWarnings(
   reads: readonly AccessReads[],
   {
      isPlanned,
      isBound,
      realTablesOf,
      built,
   }: {
      /** Whether the table of a sourceID can be built here, and whether it is. */
      isPlanned(sourceID: string): boolean;
      isBound(sourceID: string): boolean;
      /** Undefined: its database does not tell, or was not asked. */
      realTablesOf(connection: string): RealTables | undefined;
      built: Parameters<typeof areReal>[2];
   },
): PackageWarning[] {
   return reads.flatMap(({ modelPath, source, reached, rule, unmarked }) => {
      if (!reached.some(isPlanned)) return [];
      // What a database says of its tables is asked once a table is bound.
      const isRead = reached.some(isBound);
      const at = {
         model: modelPath,
         subject: source,
         severity: "warn" as const,
      };
      const warnings: PackageWarning[] = [];
      const other = isRead && Array.isArray(rule) ? unreal(rule) : undefined;
      if (rule === "computed" || other) {
         const why = other
            ? `a condition compares \`${other.column}\` of \`${other.table}\`, which ${unknownIn(other)}`
            : "a condition compares something else than a stored column: a value that is computed, or that comes from SQL";
         warnings.push({
            ...at,
            code: ACCESS_RULE_ANSWERS_LIVE_CODE,
            message:
               `Queries of source "${source}" under its access rule are answered live, and read no stored table, where ${why}. ` +
               `The rule, each other condition of the source, and the \`on:\` of each join that a query uses may compare ${COMPARE_A_COLUMN}. ` +
               `A query is answered live too where a measure, a view or the caller filters by something else.`,
         });
         return warnings;
      }
      for (const { given, from } of unmarked ?? []) {
         const computed = from ? `computed from \`${from}\`` : "computed";
         warnings.push({
            ...at,
            code: GIVEN_MAY_BE_ACCESS_RULE_CODE,
            message:
               `A \`where:\` of source "${source}" compares $${given} with a value that is ${computed}, not with a stored column. ` +
               `$${given} is not marked \`#(secure)\` and no gate reads it, so it is taken for a filter, and stored tables answer the source. ` +
               `If it decides which rows a caller may see, mark it \`#(secure)\`: the source is then answered live, ` +
               `unless each of its conditions compares ${COMPARE_A_COLUMN}.`,
         });
      }
      return warnings;
   });

   function unknownIn({ connectionName }: ComparedColumn): string {
      return realTablesOf(connectionName)
         ? "its database does not show to be a stored column of a table: a view, a foreign table, a computed column and one of a type that an extension adds are not, " +
              "nor is what could not be read; on BigQuery and Snowflake only whole numbers, booleans and text with no collation are, and on Snowflake no text yet"
         : "is on a database that is not asked which columns are stored: only Postgres, DuckDB, DuckLake, BigQuery and Snowflake are";
   }

   function unreal(
      columns: readonly ComparedColumn[],
   ): ComparedColumn | undefined {
      return columns.find((one) => !areReal([one], realTablesOf, built));
   }
}

/**
 * One for each source whose access rule compares something else, in an extract, than a
 * stored column that the extract's query carries unchanged.
 */
export function extractRuleWarnings(
   reads: readonly AccessReads[],
   extracts: readonly PlannedExtract[],
   realTablesOf: (connection: string) => RealTables | undefined,
): PackageWarning[] {
   // One whose build waits is still read.
   const planned = extracts.filter(
      ({ refusal }) => !refusal || refusal.undecided === "build",
   );
   return reads.flatMap(({ modelPath, source, extracts: tables, rule }) => {
      const read = (tables ?? []).flatMap(
         (one) => extractReadAs(planned, one) ?? [],
      );
      if (read.length === 0 || rule === undefined) return [];
      if (rule !== "computed" && rule.every((one) => mayBeStored(one))) {
         return [];
      }
      const named = read.map(({ target }) => `"${target}"`).join(", ");
      return {
         model: modelPath,
         subject: source,
         severity: "warn" as const,
         code: ACCESS_RULE_OVER_EXTRACT_CODE,
         message:
            `The access rule of source "${source}" is applied to the copy of extract ${named}. The rule, another condition, or a join, of the source or of the extract's query, compares something else than a stored column that is copied unchanged. ` +
            `Compare plain, stored columns of real tables, not of a view and not a computed value, and select them as they are in the extract's query. ` +
            `This matters for access control: change it before you rely on the rule. The extract is built and read as before.`,
      };
   });

   function mayBeStored(
      { column, ...table }: ComparedColumn,
      depth = 0,
   ): boolean {
      const copied = extractReadAs(extracts, table);
      if (!copied) {
         const real = realTablesOf(table.connectionName)?.get(table.table);
         return !real || real === "every" || real.includes(column);
      }
      const { carries } = copied;
      if (!carries || depth > extracts.length) return true;
      return (
         Object.hasOwn(carries, column) &&
         carries[column]!.every((one) => mayBeStored(one, depth + 1))
      );
   }
}

/** The extract of `planned` that a model reads as `table`: by its address, or as a save names it. */
function extractReadAs(
   planned: readonly PlannedExtract[],
   { connectionName, table }: Omit<ComparedColumn, "column">,
): PlannedExtract | undefined {
   const address = extractAddressIn(table);
   return planned.find(
      (one) =>
         one.connection === connectionName &&
         (one.address === address || savedTargetPath(one.table) === table),
   );
}
