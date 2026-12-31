// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `schema` of a stored table's manifest entry: its columns in DuckDB's
 * spelling, which a host's binder requires on every built database entry.
 * Read back from the warehouse after a build (full or incremental), with
 * one retry; else spelled from the warehouse types the build captured
 * (`nativeSchema`); else derived from the build source's compiled output
 * (`outputColumnsOf`). A carried entry with none is read the same way
 * ({@link carriedEntrySchemas}).
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { logger } from "../../../logger";
import { errorCodeOf } from "../../../error_code";
import { TablePath } from "../../core/quoting";
import {
   nextRefreshTimestamp,
   readTableSchemas,
   type TableSchemaReader,
} from "../../inputs/schema_reader";
import {
   capturedOfNative,
   storedColumnsOfOutput,
} from "../stored_column_types";
import { outputColumnsOf } from "../../model/ir/compiled_model";
import { capabilitiesOf } from "../domain/dialect";
import type { ManifestEntry } from "../domain/types";

type Column = { name: string; type: string };

/**
 * The columns of a database table just built, read back from its warehouse
 * through the connection's own schema reader and spelled in DuckDB's names
 * (`storedColumnsOfOutput`). Undefined when the
 * read fails or yields nothing; {@link builtTableSchema} then reads it
 * again, or spells or derives the columns instead.
 */
export async function capturedDatabaseSchema(args: {
   connection: TableSchemaReader;
   physicalTableName: string;
   dialect: string;
   sourceName: string;
}): Promise<{ name: string; type: string }[] | undefined> {
   const key = args.physicalTableName;
   // Read as the build CREATEd it: quoted for the dialect, so a name a
   // case-folding warehouse (Snowflake) keeps in its case is found.
   const tablePath = TablePath.renderManifest(key, args.dialect);
   try {
      const read = await readTableSchemas(
         args.connection,
         { [key]: tablePath },
         { refreshTimestamp: nextRefreshTimestamp() },
      );
      const fields = read.schemas[key]?.fields;
      if (!fields?.length) {
         logger.warn(
            "Could not read a database table's columns after its build; the served copy derives them",
            {
               sourceName: args.sourceName,
               physicalTableName: key,
               // The driver's message stays off the log.
               code:
                  read.errors[key] !== undefined
                     ? "schema_read_failed"
                     : "no_columns",
            },
         );
         return undefined;
      }
      const columns = storedColumnsOfOutput(fields, {
         nested: capabilitiesOf(args.dialect).nestedColumns,
         bigint: true,
         timestamptz: true,
      });
      return columns.length > 0 ? columns : undefined;
   } catch (err) {
      logger.warn(
         "Could not read a database table's columns after its build; the served copy derives them",
         {
            sourceName: args.sourceName,
            physicalTableName: key,
            code: errorCodeOf(err),
         },
      );
      return undefined;
   }
}

/**
 * The `schema` a built table's entry carries ({@link capturedDatabaseSchema},
 * read a second time when the first read fails or finds nothing, else the
 * build's `nativeSchema` spelled, else `declared`, the build source's
 * compiled definition, when it spells every column), or undefined when
 * none of them yields one.
 */
export async function builtTableSchema(args: {
   /** The table's connection; absent, nothing is read back. */
   connection?: TableSchemaReader;
   physicalTableName: string;
   dialect: string;
   sourceName: string;
   nativeSchema?: readonly Column[];
   /** The build source, whose compiled output is read only when needed. */
   declared?: { _explore: { structDef: unknown } };
}): Promise<Column[] | undefined> {
   const connection = args.connection;
   for (let attempt = 0; connection && attempt < 2; attempt++) {
      const read = await capturedDatabaseSchema({ ...args, connection });
      if (read?.length) return read;
   }
   const spelled = capturedOfNative(args.nativeSchema, args.dialect);
   if (spelled?.length) return spelled;
   try {
      const outputs = args.declared ? outputColumnsOf(args.declared) : [];
      const derived = storedColumnsOfOutput(
         outputs.map(([name, type, numberType]) => ({
            name,
            type,
            ...(numberType ? { numberType } : {}),
         })),
         {
            nested: capabilitiesOf(args.dialect).nestedColumns,
            bigint: true,
            timestamptz: true,
         },
      );
      // Only a derivation of every column: the output read here carries
      // no nested definition (an array's element, a record's fields), so a
      // column it cannot spell is left out, and a schema missing a column
      // the table holds is no schema.
      if (derived.length > 0 && derived.length === outputs.length) {
         return derived;
      }
   } catch {
      // A source whose output cannot be read derives nothing.
   }
   return undefined;
}

/**
 * `entries` with a `schema` on each carried database entry that has none
 * (an orchestrated run's reference, or a bound manifest's, carries none),
 * read from its warehouse as a built table's is ({@link builtTableSchema}),
 * on its own connection. One whose columns cannot be read or spelled is
 * left as it is and logged (`carried_schema_unknown`). An extract's entry,
 * an error entry and one with no table are not database tables.
 */
export async function carriedEntrySchemas(
   entries: Record<string, ManifestEntry>,
   carried: Iterable<string>,
   connectionOf: (
      name: string | undefined,
   ) => (TableSchemaReader & Pick<MalloyConnection, "dialectName">) | undefined,
): Promise<void> {
   for (const address of carried) {
      const entry = entries[address];
      if (
         !entry ||
         entry.schema?.length ||
         entry.extract !== undefined ||
         !entry.physicalTableName
      ) {
         continue;
      }
      const connection = connectionOf(entry.connectionName);
      // A name its dialect cannot quote, or any read that throws, reads as
      // no columns: logged below, never a failed run.
      const schema = connection
         ? await builtTableSchema({
              connection,
              physicalTableName: entry.physicalTableName,
              dialect: connection.dialectName,
              sourceName: entry.sourceName ?? address,
              nativeSchema: (entry.nativeSchema ?? []).flatMap((c) =>
                 c.name && c.type ? [{ name: c.name, type: c.type }] : [],
              ),
           }).catch((err: unknown) => {
              logger.debug("A carried table's columns could not be read", {
                 physicalTableName: entry.physicalTableName,
                 code: errorCodeOf(err),
              });
              return undefined;
           })
         : undefined;
      if (schema?.length) {
         entries[address] = { ...entry, schema };
         continue;
      }
      logger.warn("A carried table's columns could not be read for its entry", {
         sourceName: entry.sourceName,
         physicalTableName: entry.physicalTableName,
         code: "carried_schema_unknown",
      });
   }
}
