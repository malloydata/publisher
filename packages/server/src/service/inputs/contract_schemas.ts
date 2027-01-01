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
 * else is refused before it can reach SQL. A table is found by the name asked
 * for, at the place where the contract says that it was read: whether the
 * connection's settings still lead the name there is asked before each query and
 * build (`asked_names.ts`), never here.
 *
 * Pure: reads only the contract it is handed.
 */

import { getDialect } from "@malloydata/malloy";
import {
   isInSomeBigQueryProject,
   PACKAGE_SANDBOX_CONNECTION,
} from "../connections/connection_type";
import type { SQLSourceDef, TableSourceDef } from "@malloydata/malloy";
import {
   extractTargetTableOf,
   isPlaceOfExtract,
} from "../extracts/extract_scan";
import { inputKey, inputOfKey } from "../model/ir/column_reads";
import {
   type ContractRelease,
   otherPathsOf,
   type VersionContract,
} from "./contract";
import { schemaRefusal } from "./schema_shape";
import { type ReadsThrough, whereRead } from "./where_read";

/** What says where a connection reads the table a compile asks it for. */
export interface ConnectionReads extends ReadsThrough {
   /**
    * The path it answers each of its package's extract targets at, by target
    * (`extractTargetTableOf`), both lower case.
    */
   extractAddresses: ReadonlyMap<string, string>;
}

/** Table `held`, which the name `asked` was read at. */
export interface ReadAt {
   connection: string;
   asked: string;
   held: string;
}

/** Where the contract holds the table a compile asked for, or why no one can say. */
type HeldTable =
   | {
        handle: string;
        /** It is an extract's target, whose state is the extract binder's. */
        extractTarget?: true;
     }
   | { refused: string };

const UNDER_SEVERAL =
   "The version's contract holds this table under more than one project, and its connection names none. Set the connection's defaultProjectId, or publish a new version.";

/** Publisher before 0.31.0 does not. A build from source is 0.0.0. */
export function saysEachPath(release: ContractRelease | undefined): boolean {
   const [major, minor] = (release?.publisher ?? "0.1").split(".").map(Number);
   return major !== 0 || minor === 0 || minor >= 31;
}

export class ContractSchemas {
   private readonly tables = new Map<string, unknown>();
   /** The handles held for a path another than the handle, by the path asked. */
   private readonly readElsewhere = new Map<string, string[]>();
   private readonly sql = new Map<string, unknown>();
   /** Whether it says every path that a table was asked for by (`InputContract.alsoAskedAs`). */
   private readonly saysEachPath: boolean;

   /** `readAt`: where the version was compiled to read its names, once it was (`VersionFile`). */
   constructor(contract: VersionContract, readAt: readonly ReadAt[] = []) {
      this.saysEachPath = saysEachPath(contract.capturedBy);
      for (const input of contract.inputs) {
         if (input.schema === undefined) continue;
         if (input.kind === "table") {
            this.tables.set(
               inputKey(input.connectionName, input.handle),
               input.schema,
            );
            for (const path of otherPathsOf(input)) {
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
      const compiledAt = new Map<string, string[]>();
      for (const { connection, asked, held } of readAt) {
         const key = inputKey(connection, asked);
         if (!this.readElsewhere.get(key)?.includes(held)) continue;
         compiledAt.set(key, [...(compiledAt.get(key) ?? []), held]);
      }
      for (const [key, places] of compiledAt) {
         // A name that no file was compiled for is there with each of its places.
         if (places.length === 1) this.readElsewhere.set(key, places);
      }
   }

   /** Whether the contract holds table `tablePath` on `connectionName`. */
   holdsTable(connectionName: string, tablePath: string): boolean {
      return this.tables.has(inputKey(connectionName, tablePath));
   }

   /**
    * Where the contract holds the compile's read of `path` on connection `on`: at
    * `path` itself; or as read for `path` (named, as Malloy names every table read,
    * `<connection>:<path>`), where the settings lead `path` ({@link whereRead}), or else
    * at a place that it was read at. So a changed setting compiles nothing anew.
    * Where they lead the name to no table, none is. Where they cannot say a place, no
    * check of the names refuses what is answered here. So a `publisher` connection is
    * answered no other place; and a BigQuery connection that names no project the one
    * table that the contract has for the name, or why it is none of several.
    *
    * A contract from before 0.31.0 names one path of each table. Where it holds a table
    * of that dataset and name under another project, and does not say that `path` was
    * read there, it may have been: that table is the answer, and the check of the
    * names refuses it.
    *
    * An extract's target is held at that extract's own address and nowhere else, so a
    * contract that names another table for it leaves the read to the extract binder; and
    * no other name is answered an extract's copy. A package's own `duckdb` reads a name
    * as it is. Undefined when the contract does not hold the read.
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
      if (on.name === PACKAGE_SANDBOX_CONNECTION) return undefined;
      const place = whereRead(on, path);
      const led = "undetermined" in place ? place.placeholder : place.at;
      if (led === null) return undefined;
      if (led !== undefined && held.includes(led)) return { handle: led };
      const isUnsaid = "undetermined" in place;
      if (isUnsaid && led === undefined) return undefined;
      const [handle, ...others] = (
         held.length > 0 ? held : this.mayBeReadAt(on, path)
      ).filter((at) => at !== led && !isPlaceOfExtract(on.name, path, at));
      if (handle === undefined) return undefined;
      return isUnsaid && others.length > 0
         ? { refused: UNDER_SEVERAL }
         : { handle };
   }

   /** The tables that `path` may have been read at, where the contract does not say that it was. */
   private mayBeReadAt(
      { name, connectionType }: Pick<ReadsThrough, "name" | "connectionType">,
      path: string,
   ): string[] {
      if (this.saysEachPath || connectionType !== "bigquery") return [];
      return [...this.tables.keys()]
         .map(inputOfKey)
         .filter(
            ({ connectionName, handle }) =>
               connectionName === name && isInSomeBigQueryProject(handle, path),
         )
         .map(({ handle }) => handle);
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
         tablePath === handle ||
         readAs?.includes(handle) ||
         (!this.saysEachPath && isInSomeBigQueryProject(handle, tablePath))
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
      for (const path of [asked.tablePath, readAt]) {
         const checked = dialect?.sqlValidateTableName(path);
         if (checked && (!checked.ok || checked.canonical !== path)) {
            return refuse(`its table path is not canonical`);
         }
      }
   }
   if (asked.selectStr !== undefined && s.selectStr !== asked.selectStr) {
      return refuse(`it answers another SQL than the one asked for`);
   }
   const shape = schemaRefusal(schema, asked.type);
   if (shape) return refuse(shape);
   return undefined;
}
