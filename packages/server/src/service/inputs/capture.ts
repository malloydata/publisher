// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a version's compiles read, recorded as they read it.
 *
 * Every compile of the version runs over one capture's {@link Capture.source}.
 * The first time one asks for a table or a `.sql()` output, the capture reads
 * its schema from the database and stores it in the form a contract holds. All
 * compiles, the first one too, are answered from the stored form: so what they
 * compiled against is what the contract says, and a table is an input if and
 * only if a compile asked for it.
 *
 * {@link Capture.finish} then reads the database's own type of each column,
 * takes the watched ones from the compiled models (watched_columns.ts), and
 * says what is missing. Nothing missing: the capture is whole, and its inputs
 * may be written as the version's contract. Equal tables give equal inputs, so
 * no time is among them.
 */

import type {
   InfoConnection,
   ModelDef,
   SQLSourceDef,
   TableSourceDef,
} from "@malloydata/malloy";
import { redactSecrets } from "../../redaction";
import { isMaybeHidden } from "../../relation_errors";
import { columnNamed } from "../materialization/domain/column_diff";
import { isFailedRead } from "../materialization/domain/types";
import {
   type UpstreamSchemaReading,
   type UpstreamSchemaReadings,
   type UpstreamTable,
   upstreamTableKey,
} from "../materialization/domain/upstream_schemas";
import { inputKey, readKey } from "../model/ir/column_reads";
import {
   asDuckdb1Named,
   type ContractColumn,
   contractColumnOf,
   type InputContract,
   isPseudoColumn,
} from "./contract";
import {
   defShape,
   rawTypeRefusal,
   schemaRefusal,
   takeUnnamedTypes,
} from "./schema_shape";
import { type CapturedRead, SchemaSource } from "./schema_source";
import { watchedColumns } from "./watched_columns";

/** One column, with its type as the database writes it. */
interface NativeColumn {
   name: string;
   nativeType: string;
}

/**
 * The database's own types of a `.sql()` output: its columns; `unsupported`,
 * where the database has no describe that runs nothing; or why it failed for
 * now.
 */
export type OutputTypes =
   | { columns: NativeColumn[] }
   | { unsupported: true }
   /** `unopened`: the connection itself did not open, so nothing was asked. */
   | { failed: string; unopened?: true };

/** Reads the types that a schema for Malloy does not carry. */
export interface NativeTypeReader {
   /** Each table's reading, by `upstreamTableKey`: read now, never an earlier one. */
   tables(tables: UpstreamTable[]): Promise<UpstreamSchemaReadings>;
   output(connectionName: string, selectStr: string): Promise<OutputTypes>;
}

/** Why an input keeps its capture from being whole. */
type MissingReason = "table_unreadable" | "sql_refused" | "not_finished";

/** An input that could not be read in full. */
interface MissingInput {
   connectionName: string;
   kind: "table" | "sql";
   /** The table's path as asked for, or the SQL text. */
   asked: string;
   reason: MissingReason;
   /** What the database said, with no credential; it may name what a caller may not see. */
   detail?: string;
}

interface CaptureResult {
   /** The inputs that were read in full, in a fixed order. */
   inputs: InputContract[];
   /** What the database's catalog said of each table's types, and the columns it hides. */
   nativeTypes: UpstreamSchemaReadings;
   /** Empty when the capture is whole. */
   missing: MissingInput[];
}

/** One table or SQL text a compile asked for; no answer while it is being read. */
interface Asked {
   connectionName: string;
   kind: "table" | "sql";
   asked: string;
   dialect: string;
   answer?: { schema: TableSourceDef | SQLSourceDef } | { refused: string };
}

const AFTER_FINISH =
   "This version's capture is finished, and no compile of it asked for this before.";

export class Capture {
   /** What every compile of the version reads its schemas from. */
   readonly source: SchemaSource;
   readonly #asked = new Map<string, Asked>();
   #finished = false;

   /** `lookup` finds each connection a compile names, or throws for one it does not know. */
   constructor(lookup: (name?: string) => Promise<InfoConnection>) {
      this.source = new SchemaSource(
         lookup,
         (on) => ({
            table: (path) => this.#answer<TableSourceDef>(on, "table", path),
            sql: (text) => this.#answer<SQLSourceDef>(on, "sql", text),
         }),
         { capture: (read) => this.#store(read) },
      );
   }

   /** The stored answer, or undefined for the caller to read it and store it. */
   #answer<S extends TableSourceDef | SQLSourceDef>(
      { name: connectionName, dialectName: dialect }: InfoConnection,
      kind: "table" | "sql",
      asked: string,
   ): { schema: S } | { refused: string } | undefined {
      const key = readKey(connectionName, kind, asked);
      const held = this.#asked.get(key);
      if (!held?.answer) {
         if (this.#finished) return { refused: AFTER_FINISH };
         if (!held) {
            this.#asked.set(key, { connectionName, kind, asked, dialect });
         }
         return undefined;
      }
      // A copy: a compile adds to the schema it is given.
      return "refused" in held.answer
         ? held.answer
         : { schema: structuredClone(held.answer.schema) as S };
   }

   /** Keeps the first answer: two compiles that asked at once get the same. */
   #store(read: CapturedRead): void {
      const asked = read.kind === "table" ? read.path : read.selectStr;
      const entry = this.#asked.get(
         readKey(read.connectionName, read.kind, asked),
      );
      if (!entry || entry.answer || this.#finished) return;
      entry.answer = read.schema
         ? storedForm(
              read.schema,
              read.kind === "table" ? "table" : "sql_select",
           )
         : { refused: read.error ?? "The database gave no schema." };
   }

   /**
    * What the version's compiles read, once they have all ended. `models` are
    * all the models they made, those of access rule probes too. After this no
    * compile may ask for anything new.
    */
   async finish(
      models: readonly ModelDef[],
      types: NativeTypeReader,
   ): Promise<CaptureResult> {
      this.#finished = true;
      const missing: MissingInput[] = [];
      const read: { from: Asked; schema: TableSourceDef | SQLSourceDef }[] = [];
      for (const from of this.#asked.values()) {
         const { answer } = from;
         if (!answer) missing.push(missingInput(from, "not_finished"));
         else if ("refused" in answer) {
            missing.push(
               from.kind === "table"
                  ? missingInput(
                       from,
                       "table_unreadable",
                       withGrant(answer.refused, from),
                    )
                  : missingInput(from, "sql_refused", answer.refused),
            );
         } else read.push({ from, schema: answer.schema });
      }
      const tables = read.flatMap(({ schema }) =>
         schema.type === "table" ? [schema] : [],
      );
      const nativeTypes =
         tables.length > 0
            ? await types.tables(tables.map(upstreamTableOf))
            : {};
      const watched = watchedColumns(
         tables.map((schema) => ({
            connectionName: schema.connection,
            path: schema.tablePath,
            columns: schema.fields.map((f) => f.name),
         })),
         models,
      );
      const inputs: InputContract[] = [];
      await Promise.all(
         read.map(async ({ from, schema }) => {
            const native =
               schema.type === "table"
                  ? tableTypes(nativeTypes, schema)
                  : await outputTypes(types, schema);
            if ("reason" in native) {
               missing.push(missingInput(from, native.reason, native.detail));
               return;
            }
            const watches =
               schema.type === "table"
                  ? watched.get(inputKey(schema.connection, schema.tablePath))
                  : undefined;
            inputs.push(inputOf(schema, native.columns, watches));
         }),
      );
      return {
         inputs: inputs.sort(byInput),
         nativeTypes: withUnlisted(nativeTypes, tables),
         missing: missing.sort((a, b) => compare(missingKey(a), missingKey(b))),
      };
   }
}

/** `schema` as a contract holds it, or why it cannot. */
function storedForm(
   schema: TableSourceDef | SQLSourceDef,
   kind: "table" | "sql_select",
): { schema: TableSourceDef | SQLSourceDef } | { refused: string } {
   const shaped = structuredClone(defShape(schema, kind)) as typeof schema;
   for (const field of shaped.fields) takeUnnamedTypes(field);
   const why = schemaRefusal(shaped, kind);
   return why === undefined
      ? { schema: shaped }
      : { refused: `Publisher cannot store this schema: ${why}.` };
}

const upstreamTableOf = (schema: TableSourceDef): UpstreamTable => ({
   connectionName: schema.connection,
   table: schema.tablePath,
});

/** A read's native columns; undefined where the database has no way to say. */
type NativeTypes =
   | { columns: NativeColumn[] | undefined }
   | { reason: MissingReason; detail?: string };

function tableTypes(
   readings: UpstreamSchemaReadings,
   schema: TableSourceDef,
): NativeTypes {
   const reading = readings[upstreamTableKey(upstreamTableOf(schema))];
   if (reading && "columns" in reading) {
      // An earlier reading stands in for one that failed: not what is there now.
      return reading.standIn ? { reason: "not_finished" } : reading;
   }
   // No catalog lists it, or none that the login may read, and the compile did
   // read it: Malloy's types stand alone.
   if (reading && (reading.refused || !isFailedRead(reading.unread))) {
      return { columns: undefined };
   }
   return {
      reason: "not_finished",
      ...(reading?.detail !== undefined ? { detail: reading.detail } : {}),
   };
}

/** `readings`, each naming the columns that its table has and the catalog lacks. */
function withUnlisted(
   readings: UpstreamSchemaReadings,
   tables: readonly TableSourceDef[],
): UpstreamSchemaReadings {
   const out: Record<string, UpstreamSchemaReading> = { ...readings };
   for (const table of tables) {
      const key = upstreamTableKey(upstreamTableOf(table));
      const reading = out[key];
      if (!reading || !("columns" in reading)) continue;
      const unlisted = table.fields
         .map((f) => f.name)
         .filter(
            (name) =>
               !isPseudoColumn(table.dialect, name) &&
               !columnNamed(reading.columns, name),
         );
      if (unlisted.length > 0) out[key] = { ...reading, unlisted };
   }
   return out;
}

async function outputTypes(
   types: NativeTypeReader,
   schema: SQLSourceDef,
): Promise<NativeTypes> {
   const output = await types.output(schema.connection, schema.selectStr);
   if ("failed" in output) {
      return { reason: "not_finished", detail: output.failed };
   }
   if ("unsupported" in output) return { columns: undefined };
   // No check could tell such a column from one that is gone.
   const lacks = schema.fields.find(
      (f) => !columnNamed(output.columns, f.name),
   );
   return lacks
      ? {
           reason: "sql_refused",
           detail: `The database's describe of this SQL has no column ${JSON.stringify(lacks.name)}, which the compile read. Give each output column a name of its own.`,
        }
      : output;
}

/** `field` as a contract column of native type `type`, which may be no type name. */
function capturedColumn(
   field: Parameters<typeof contractColumnOf>[0],
   type: string | undefined,
): ContractColumn {
   const column = malloyColumn(field);
   if (type === undefined) return column;
   return rawTypeRefusal(type) !== undefined
      ? { ...column, nativeText: type }
      : { ...column, nativeType: type };
}

/**
 * `field` with Malloy's type alone. Malloy keeps a text for a type it cannot
 * name, but in other words than the database's catalog (Postgres's enum is
 * `USER-DEFINED`), so a later check would take it for a change.
 */
export function malloyColumn(
   field: Parameters<typeof contractColumnOf>[0],
): Pick<ContractColumn, "name" | "type" | "numberKind"> {
   const column = contractColumnOf(field);
   if (!column) throw new Error("A column of the schema has no name or type.");
   const { name, type, numberKind } = column;
   return { name, type, ...(numberKind ? { numberKind } : {}) };
}

/**
 * The input that `schema` is. A column that `native` lacks has only Malloy's
 * type: a catalog may hide it from the login, and the compile did read it.
 */
function inputOf(
   schema: TableSourceDef | SQLSourceDef,
   native: NativeColumn[] | undefined,
   /** Undefined: every column. */
   watched: ReadonlySet<string> | undefined,
): InputContract {
   const handle =
      schema.type === "table" ? schema.tablePath : `sql:${schema.name}`;
   const columns: ContractColumn[] = [];
   for (const field of schema.fields) {
      if (watched && !watched.has(field.name)) continue;
      const said =
         native && columnNamed(native, field.name, (c) => c.name)?.nativeType;
      columns.push(capturedColumn(field, asDuckdb1Named(said, handle)));
   }
   return {
      connectionName: schema.connection,
      handle,
      kind: schema.type === "table" ? "table" : "sql",
      origin: "inferred",
      columns,
      schema,
      ...(schema.type === "sql_select"
         ? { wholeRelation: true as const, selectStr: schema.selectStr }
         : {}),
   };
}

/** `refused`, with the right to give where the database may have hidden the table from its login. */
function withGrant(refused: string, { asked, dialect }: Asked): string {
   // DuckDB reads files, on which no such right is given.
   if (dialect === "duckdb" || !isMaybeHidden(refused)) return refused;
   const right =
      dialect === "standardsql"
         ? "bigquery.tables.get (as roles/bigquery.dataViewer has)"
         : "SELECT";
   return `${refused} If the table is there, grant the connection's login ${right} on ${asked}.`;
}

const missingInput = (
   { connectionName, kind, asked }: Asked,
   reason: MissingReason,
   detail?: string,
): MissingInput => ({
   connectionName,
   kind,
   asked,
   reason,
   ...(detail !== undefined ? { detail: redactSecrets(detail) } : {}),
});
const missingKey = (m: MissingInput) =>
   readKey(m.connectionName, m.kind, m.asked);
const compare = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);
/** By connection and handle, then by the path asked for, which the schema's name holds. */
const byInput = (a: InputContract, b: InputContract) =>
   compare(a.connectionName, b.connectionName) ||
   compare(a.handle, b.handle) ||
   compare(nameOf(a), nameOf(b));
const nameOf = (input: InputContract) =>
   (input.schema as { name: string }).name;
