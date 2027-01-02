// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The contract-backed connection's answers (docs/inputs.md, §8): a served
 * version compiles a table or `.sql()` read its stored contract holds
 * against the schema captured for it, whether or not drift refuses
 * (`refuseOnDrift`). Malloy fetches every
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
import { underBigQueryProject } from "../connections/connection_type";
import type { SQLSourceDef, TableSourceDef } from "@malloydata/malloy";
import { extractTargetTableOf } from "../extracts/extract_scan";
import { inputKey } from "../model/ir/column_reads";
import {
   destinationTablePath,
   type DestinationMove,
} from "../materialization/domain/destination_table_path";
import type { ContractRelease, VersionContract } from "./contract";
import { schemaRefusal } from "./schema_shape";

/** What says where a connection reads the table a compile asks it for. */
export interface ConnectionReads {
   name: string;
   connectionType?: string;
   /**
    * On a BigQuery connection, the project its configuration names for a table
    * written without one (`bigQueryDefaultProject`). Absent on any other, and
    * where only the credential says it.
    */
   bigQueryProject?: string;
   /** How it moves an ordinary table to its storage destination, when it does. */
   movesTo?: DestinationMove;
   /**
    * The path it answers each of its package's extract targets at, by target
    * (`extractTargetTableOf`), both lower case.
    */
   extractAddresses: ReadonlyMap<string, string>;
}

/** Where the contract holds the table a compile asked for. */
interface HeldTable {
   handle: string;
   /** It is an extract's target, whose state is the extract binder's. */
   extractTarget?: true;
   /** The settings lead the name to another project now ({@link ContractSchemas.heldTable}). */
   isMoved?: true;
}

/**
 * Whether a contract of `release` says every path that a table was asked for by
 * (`alsoAskedAs`): Publisher before 0.31.0 does not. A build from source is 0.0.0.
 */
function saysEachPath(release: ContractRelease | undefined): boolean {
   const [major, minor] = (release?.publisher ?? "0.1").split(".").map(Number);
   return major !== 0 || minor === 0 || minor >= 31;
}

export class ContractSchemas {
   private readonly tables = new Map<string, unknown>();
   /** The handles held for a path another than the handle, by the path asked. */
   private readonly readElsewhere = new Map<string, string[]>();
   private readonly sql = new Map<string, unknown>();
   /** Whether a table may be found under a project that the settings name no more. */
   private readonly keepsProject: boolean;

   constructor(
      contract: VersionContract,
      /** `isOwn`: this server captured it, so it is not one that its host named. */
      { isOwn = false }: { isOwn?: boolean } = {},
   ) {
      this.keepsProject = isOwn && saysEachPath(contract.capturedBy);
      for (const input of contract.inputs) {
         if (input.schema === undefined) continue;
         if (input.kind === "table") {
            this.tables.set(
               inputKey(input.connectionName, input.handle),
               input.schema,
            );
            const name = (input.schema as { name?: unknown } | null)?.name;
            const prefix = `${input.connectionName}:`;
            const paths = [...(input.alsoAskedAs ?? [])];
            if (typeof name === "string" && name.startsWith(prefix)) {
               paths.push(name.slice(prefix.length));
            }
            for (const path of paths) {
               if (path === input.handle) continue;
               const asked = inputKey(input.connectionName, path);
               this.readElsewhere.set(asked, [
                  ...(this.readElsewhere.get(asked) ?? []),
                  input.handle,
               ]);
            }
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
    * Where the contract holds the compile's read of `path` on connection
    * `on`: at `path` itself, or at the path the connection reads `path` at,
    * derived from the connection, never from the contract alone. An extract's
    * target is held at that extract's own address and nowhere else, so a
    * contract that names another table for it leaves the read to the extract
    * binder. Any other table: on a connection with a storage destination,
    * where it moves the table to (`destinationTablePath`); on any other
    * DuckLake connection, under its own catalog (`<connection>.<path>`); on a
    * BigQuery connection, a path of a dataset and a table under the project its
    * configuration names ({@link underBigQueryProject}). Only when the
    * contract holds the table there as read for `path` (named, as Malloy names
    * every table read, `<connection>:<path>`). Undefined when it does not hold
    * the read.
    *
    * A BigQuery connection may have been given another project since the capture. In
    * a contract that this server captured, `path` is then where it was read, when
    * that is one project: the version goes on as its kept files do. Not where the
    * contract has another such table in the project named now, or the version would
    * read two. In a host's contract it is not, for the file alone would choose the
    * project that is read.
    */
   heldTable(on: ConnectionReads, path: string): HeldTable | undefined {
      const held = this.readElsewhere.get(inputKey(on.name, path)) ?? [];
      const target = extractTargetTableOf(on.name, path);
      const address =
         target === undefined ? undefined : on.extractAddresses.get(target);
      if (address !== undefined) {
         const handle = held.find((h) => h.toLowerCase() === address);
         return handle === undefined
            ? undefined
            : { handle, extractTarget: true };
      }
      if (this.holdsTable(on.name, path)) return { handle: path };
      const readAt = on.movesTo
         ? destinationTablePath(path, on.movesTo)
         : on.connectionType === "ducklake"
           ? `${on.name}.${path}`
           : on.bigQueryProject !== undefined
             ? underBigQueryProject(on.bigQueryProject, path)
             : undefined;
      if (readAt === undefined) return undefined;
      if (held.includes(readAt)) return { handle: readAt };
      if (
         !this.keepsProject ||
         on.movesTo ||
         on.connectionType !== "bigquery" ||
         this.#holdsAnyUnder(readAt.slice(0, -path.length), on.name)
      ) {
         return undefined;
      }
      const [before, ...others] = held.filter((h) => h.endsWith(`.${path}`));
      return before !== undefined && others.length === 0
         ? { handle: before, isMoved: true }
         : undefined;
   }

   /** Whether a table that was asked for without its project is held at `project`. */
   #holdsAnyUnder(project: string, connectionName: string): boolean {
      return [...this.readElsewhere].some(([asked, handles]) =>
         handles.some(
            (handle) =>
               handle.startsWith(project) &&
               asked === inputKey(connectionName, handle.slice(project.length)),
         ),
      );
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
    * at, when that is another ({@link heldTable}).
    */
   answerTable(
      connectionName: string,
      dialectName: string,
      tablePath: string,
      handle: string = tablePath,
   ): { schema: TableSourceDef } | { refused: string } | undefined {
      const held = this.tables.get(inputKey(connectionName, handle));
      if (held === undefined) return undefined;
      // A table has one schema, named as Malloy names the read of each path
      // that the contract holds it for.
      const readAs = this.readElsewhere.get(
         inputKey(connectionName, tablePath),
      );
      const schema =
         tablePath === handle || readAs?.includes(handle)
            ? { ...(held as object), name: `${connectionName}:${tablePath}` }
            : held;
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
