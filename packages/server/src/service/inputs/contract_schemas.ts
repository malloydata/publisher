// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The contract-backed connection's answers (docs/inputs.md, §8): a served
 * version compiles every table and `.sql()` read its stored contract holds
 * against the schema captured for it, never a live fetch. Malloy fetches every
 * table schema through `fetchSchemaForTables` and every `.sql()` output
 * through `fetchSchemaForSQLStruct`; the package-load worker's connection
 * answers both from here, so the version compiles as it did when the
 * contract was captured, bigint and native types included.
 *
 * Malloy pastes an answered `tablePath` into the SQL it generates, and checks
 * neither it nor the schema against the table. So an answer is given only for
 * the path that was asked for, canonical in the connection's dialect: a
 * contract whose schema names any other path (a different target, or text
 * that is not a table path) is refused before it can reach SQL. A handle
 * bound to another target is a later change (inputs.md, §3).
 *
 * Pure: reads only the contract it is handed.
 */

import { getDialect } from "@malloydata/malloy";
import type { SQLSourceDef, TableSourceDef } from "@malloydata/malloy";
import { inputKey } from "../governance/ir/column_reads";
import type { VersionContract } from "./contract";

export class ContractSchemas {
   private readonly tables = new Map<string, unknown>();
   private readonly sql = new Map<string, unknown>();

   constructor(contract: VersionContract) {
      for (const input of contract.inputs) {
         if (input.schema === undefined) continue;
         if (input.kind === "table") {
            this.tables.set(
               inputKey(input.connectionName, input.handle),
               input.schema,
            );
         } else if (input.kind === "sql" && input.selectStr !== undefined) {
            this.sql.set(
               inputKey(input.connectionName, input.selectStr),
               input.schema,
            );
         }
      }
   }

   /**
    * The answer for each of `tables` (key -> table path) the contract holds,
    * on `connectionName`: its captured schema, or an error when that schema
    * names another path or one that is not canonical in `dialectName`. A
    * table the contract does not hold is in neither map.
    */
   answerTables(
      connectionName: string,
      dialectName: string,
      tables: Record<string, string>,
   ): {
      schemas: Record<string, TableSourceDef>;
      errors: Record<string, string>;
   } {
      const schemas: Record<string, TableSourceDef> = {};
      const errors: Record<string, string> = {};
      for (const [key, tablePath] of Object.entries(tables)) {
         const schema = this.tables.get(inputKey(connectionName, tablePath)) as
            | TableSourceDef
            | undefined;
         if (schema === undefined) continue;
         const refused = refusedTarget(dialectName, tablePath, schema);
         if (refused) errors[key] = refused;
         else schemas[key] = schema;
      }
      return { schemas, errors };
   }

   /** The captured output of the `.sql()` read `sentence`, when the contract holds it. */
   answerSql(
      connectionName: string,
      sentence: { selectStr: string },
   ): SQLSourceDef | undefined {
      const schema = this.sql.get(inputKey(connectionName, sentence.selectStr));
      if (schema === undefined) return undefined;
      return schema as SQLSourceDef;
   }
}

/** Why a contract's schema may not answer `requested`, or undefined when it may. */
function refusedTarget(
   dialectName: string,
   requested: string,
   schema: { tablePath?: unknown },
): string | undefined {
   const target = schema.tablePath;
   if (typeof target !== "string" || target !== requested) {
      return `The stored contract answers table ${JSON.stringify(requested)} with ${JSON.stringify(target)}, which is not the table asked for; it is refused.`;
   }
   let dialect;
   try {
      dialect = getDialect(dialectName);
   } catch {
      return undefined;
   }
   const checked = dialect.sqlValidateTableName(target);
   if (!checked.ok || checked.canonical !== target) {
      return `The stored contract's table path ${JSON.stringify(target)} is not a canonical ${dialectName} table path; it is refused.`;
   }
   return undefined;
}
