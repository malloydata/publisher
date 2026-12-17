// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The contract-backed connection's answers (docs/inputs.md, §8): a served
 * version compiles a table or `.sql()` read its stored contract holds
 * against the schema captured for it, under enforce. In observe mode a load
 * compiles live, exactly as before contracts, and the stored schema is only
 * compared against (the package-load worker). Malloy fetches every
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
import { schemaRefusal } from "./schema_shape";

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

   /**
    * Whether the contract holds table `handle` on `connectionName` as the
    * answer to a read of `asked`: a table the connection reads at another
    * path than the one the compile asked for, named, as Malloy names every
    * table read, for the path asked (`<connection>:<asked>`).
    */
   holdsTableReadAs(
      connectionName: string,
      handle: string,
      asked: string,
   ): boolean {
      const schema = this.tables.get(inputKey(connectionName, handle)) as
         | { name?: unknown }
         | undefined;
      return schema?.name === `${connectionName}:${asked}`;
   }

   /** Whether the contract holds the `.sql()` read of `selectStr` on `connectionName`. */
   holdsSql(connectionName: string, selectStr: string): boolean {
      return this.sql.has(inputKey(connectionName, selectStr));
   }

   /**
    * The contract's answer for table `tablePath` (the path the compile asks
    * for, canonical), on `connectionName` in `dialectName`: its captured
    * schema, or why it may not answer. Undefined when the contract does not
    * hold the table. `handle` is the path the connection reads `tablePath`
    * at, when that is another ({@link holdsTableReadAs}), which the
    * caller derives from the connection, never from the contract.
    */
   answerTable(
      connectionName: string,
      dialectName: string,
      tablePath: string,
      handle: string = tablePath,
   ): { schema: TableSourceDef } | { refused: string } | undefined {
      const schema = this.tables.get(inputKey(connectionName, handle));
      if (schema === undefined) return undefined;
      const refused = refusedAnswer(schema, {
         type: "table",
         connectionName,
         dialectName,
         tablePath,
         ...(handle !== tablePath ? { readAt: handle } : {}),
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
      /** The path the connection reads `tablePath` at, when another. */
      readAt?: string;
      selectStr?: string;
   },
): string | undefined {
   const s = schema as {
      type?: unknown;
      connection?: unknown;
      dialect?: unknown;
      name?: unknown;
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
      const readAt = asked.readAt ?? asked.tablePath;
      if (s.tablePath !== readAt) {
         return refuse(
            `it answers table ${JSON.stringify(asked.tablePath)} with ${JSON.stringify(s.tablePath)}, which is not the table asked for`,
         );
      }
      if (
         asked.readAt !== undefined &&
         s.name !== `${asked.connectionName}:${asked.tablePath}`
      ) {
         return refuse(`it is not named for the table asked for`);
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
   const shape = schemaRefusal(schema, asked.type);
   if (shape) return refuse(shape);
   return undefined;
}
