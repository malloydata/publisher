// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The contract-backed connection's answers (docs/inputs.md, §8): a served
 * version compiles a table or `.sql()` read its stored contract holds
 * against the schema captured for it (under enforce; in observe mode only
 * where the read the compile makes live finds the same fields, see the
 * package-load worker). Malloy fetches every
 * table schema through `fetchSchemaForTables` and every `.sql()` output
 * through `fetchSchemaForSQLStruct`; the package-load worker's connection
 * answers both from here, so the version compiles as it did when the
 * contract was captured, bigint and native types included.
 *
 * Malloy pastes an answered `tablePath` and `connection` into what it
 * generates, and checks neither, nor the schema against the table. So an
 * answer is given only for exactly the read the compile asked for (its path
 * or SQL, connection, dialect and kind), with no field expression; anything
 * else is refused before it can reach SQL. A handle bound to another target is
 * a later change (inputs.md, §3).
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

   /** Whether the contract holds table `tablePath` on `connectionName`. */
   holdsTable(connectionName: string, tablePath: string): boolean {
      return this.tables.has(inputKey(connectionName, tablePath));
   }

   /** Whether the contract holds the `.sql()` read of `selectStr` on `connectionName`. */
   holdsSql(connectionName: string, selectStr: string): boolean {
      return this.sql.has(inputKey(connectionName, selectStr));
   }

   /**
    * The contract's answer for table `tablePath` (the path the compile asks
    * for, canonical), on `connectionName` in `dialectName`: its captured
    * schema, or why it may not answer. Undefined when the contract does not
    * hold the table.
    */
   answerTable(
      connectionName: string,
      dialectName: string,
      tablePath: string,
   ): { schema: TableSourceDef } | { refused: string } | undefined {
      const schema = this.tables.get(inputKey(connectionName, tablePath));
      if (schema === undefined) return undefined;
      const refused = refusedAnswer(schema, {
         type: "table",
         connectionName,
         dialectName,
         tablePath,
      });
      // A copy: the compile may annotate the object it is answered.
      return refused
         ? { refused }
         : { schema: structuredClone(schema) as TableSourceDef };
   }

   /**
    * The contract's answer for the `.sql()` read `selectStr` (the SQL the
    * compile asks for), as {@link answerTable}.
    */
   answerSql(
      connectionName: string,
      dialectName: string,
      selectStr: string,
   ): { schema: SQLSourceDef } | { refused: string } | undefined {
      const schema = this.sql.get(inputKey(connectionName, selectStr));
      if (schema === undefined) return undefined;
      const refused = refusedAnswer(schema, {
         type: "sql_select",
         connectionName,
         dialectName,
         selectStr,
      });
      return refused
         ? { refused }
         : { schema: structuredClone(schema) as SQLSourceDef };
   }
}

/** Whether `a` and `b` have the same fields (what a compile reads of a schema). */
export function sameFields(a: unknown, b: unknown): boolean {
   return (
      JSON.stringify((a as { fields?: unknown } | undefined)?.fields) ===
      JSON.stringify((b as { fields?: unknown } | undefined)?.fields)
   );
}

/**
 * Why a contract's `schema` may not answer the read the compile asked for,
 * or undefined when it may: it must be a schema of that kind, on that
 * connection and dialect, for exactly the path or SQL asked for (canonical,
 * for a path), and carry no field expression. A contract is the host's to
 * store, so nothing in it reaches SQL or a connection that the compile did
 * not ask for.
 */
function refusedAnswer(
   schema: unknown,
   asked: {
      type: "table" | "sql_select";
      connectionName: string;
      dialectName: string;
      tablePath?: string;
      selectStr?: string;
   },
): string | undefined {
   const s = schema as {
      type?: unknown;
      connection?: unknown;
      dialect?: unknown;
      tablePath?: unknown;
      selectStr?: unknown;
      fields?: unknown;
   };
   const refuse = (why: string) =>
      `The stored contract cannot answer this read: ${why}; it is refused.`;
   if (s.type !== asked.type) return refuse(`it is not a ${asked.type} schema`);
   if (s.connection !== asked.connectionName) {
      return refuse(`it names another connection`);
   }
   if (s.dialect !== asked.dialectName) {
      return refuse(`it names another dialect`);
   }
   if (asked.tablePath !== undefined) {
      if (s.tablePath !== asked.tablePath) {
         return refuse(
            `it answers table ${JSON.stringify(asked.tablePath)} with ${JSON.stringify(s.tablePath)}, which is not the table asked for`,
         );
      }
      let dialect;
      try {
         dialect = getDialect(asked.dialectName);
      } catch {
         dialect = undefined;
      }
      const checked = dialect?.sqlValidateTableName(asked.tablePath);
      if (checked && (!checked.ok || checked.canonical !== asked.tablePath)) {
         return refuse(`its table path is not canonical`);
      }
   }
   if (asked.selectStr !== undefined && s.selectStr !== asked.selectStr) {
      return refuse(`it answers another SQL than the one asked for`);
   }
   if (!Array.isArray(s.fields) || s.fields.some(hasExpression)) {
      return refuse(`a field is not a column`);
   }
   return undefined;
}

/** Whether a schema field carries an expression where a column has none. */
function hasExpression(field: unknown): boolean {
   const f = field as { e?: unknown; type?: unknown; fields?: unknown };
   if (f === null || typeof f !== "object") return true;
   if (f.e !== undefined) return true;
   // An array's own `each` member is Malloy's expression over its values.
   if (f.type === "array") return false;
   return Array.isArray(f.fields) && f.fields.some(hasExpression);
}
