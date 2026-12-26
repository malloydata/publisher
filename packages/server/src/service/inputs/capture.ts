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
 *
 * A version that already has a contract file of a 0.30.x server is captured
 * over it: a compile is answered from the file where it holds the read, and
 * only what it lacks is read. When it lacks nothing, the file is the whole
 * contract as it is.
 */

import type {
   InfoConnection,
   ModelDef,
   SQLSourceDef,
   TableSourceDef,
} from "@malloydata/malloy";
import { redactSecrets } from "../../redaction";
import { isMaybeHidden } from "../../relation_errors";
import { canonicalJson } from "../address/digest";
import { columnNamed } from "../materialization/domain/column_diff";
import { isFailedRead } from "../materialization/domain/types";
import {
   type UpstreamSchemaReadings,
   type UpstreamTable,
   upstreamTableKey,
} from "../materialization/domain/upstream_schemas";
import { inputKey, readKey } from "../model/ir/column_reads";
import { hasCredential, INSTEAD_OF_CREDENTIAL } from "./embedded_credential";
import {
   asDuckdb1Named,
   CONTRACT_FORMAT_VERSION,
   type ContractColumn,
   contractColumnOf,
   type ContractRelease,
   type InputContract,
   type VersionContract,
} from "./contract";
import { heldByContract } from "./contract_config";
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
export interface MissingInput {
   connectionName: string;
   kind: "table" | "sql";
   /**
    * The table's path as asked for, or the SQL text. Neither goes into an
    * answer or a log line as it is.
    */
   asked: string;
   reason: MissingReason;
   /** What the database said, with no credential; it may name what a caller may not see. */
   detail?: string;
}

interface CaptureResult {
   /** The inputs that were read in full, in a fixed order. */
   inputs: InputContract[];
   /** What the database's catalog said of each table's types. */
   nativeTypes: UpstreamSchemaReadings;
   /** Empty when the capture is whole. */
   missing: MissingInput[];
   /**
    * Those of `inputs` whose path or text has a credential written into it:
    * a new publish is refused for them. A published version is not.
    */
   withCredential: MissingInput[];
   /** Whether the file captured over held all of it: it stays as it is. */
   fileHeldAll: boolean;
}

/**
 * The text of a whole capture's contract, which 0.30.x reads too. Equal
 * inputs, read by one release, give equal bytes: the time is not in it.
 */
export function contractText(
   { inputs, nativeTypes }: Pick<CaptureResult, "inputs" | "nativeTypes">,
   capturedBy: ContractRelease,
): string {
   const contract: VersionContract = {
      formatVersion: CONTRACT_FORMAT_VERSION,
      capturedAt: "",
      capturedBy,
      inputs,
      upstreamSchemas: nativeTypes,
   };
   return canonicalJson(contract);
}

/** One table or SQL text a compile asked for; no answer while it is being read. */
interface Asked {
   connectionName: string;
   kind: "table" | "sql";
   asked: string;
   dialect: string;
   answer?: { schema: TableSourceDef | SQLSourceDef } | { refused: string };
}

const HOLDS_CREDENTIAL = `It has a password or a signed link written into it. ${INSTEAD_OF_CREDENTIAL}`;

const AFTER_FINISH =
   "This version's capture is finished, and no compile of it asked for this before.";

export class Capture {
   /** What every compile of the version reads its schemas from. */
   readonly source: SchemaSource;
   /** What no file held, by `readKey`. */
   readonly #asked = new Map<string, Asked>();
   readonly #file: VersionContract | undefined;
   #finished = false;

   /**
    * `lookup` finds each connection a compile names, or throws for one it does
    * not know. `file` is the contract that a 0.30.x server captured for the
    * same content, with the inputs that decoded.
    */
   constructor(
      lookup: (name?: string) => Promise<InfoConnection>,
      file?: VersionContract,
   ) {
      this.#file = file;
      const inFile = file && heldByContract(file);
      this.source = new SchemaSource(
         lookup,
         (connection) => {
            const held = inFile?.(connection);
            return {
               table: (path) =>
                  held?.table(path) ??
                  this.#answer<TableSourceDef>(connection, "table", path),
               sql: (text) =>
                  held?.sql(text) ??
                  this.#answer<SQLSourceDef>(connection, "sql", text),
            };
         },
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
      const { schema } = read;
      if (!schema) {
         entry.answer = {
            refused: read.error ?? "The database gave no schema.",
         };
      } else if (schema.type === "table") {
         const same = this.#stored(schema);
         entry.answer = same
            ? { schema: { ...same, name: schema.name } }
            : storedForm(schema, "table");
      } else entry.answer = storedForm(schema, "sql_select");
   }

   /**
    * What is stored of the table that `schema` is of, asked for by another
    * path: a table has one schema in a contract, by whichever path it is read.
    */
   #stored({
      connection,
      tablePath,
      dialect,
   }: TableSourceDef): TableSourceDef | undefined {
      const same = (s: TableSourceDef | SQLSourceDef): s is TableSourceDef =>
         s.type === "table" &&
         s.connection === connection &&
         s.tablePath === tablePath &&
         s.dialect === dialect;
      const held = this.#file?.inputs.find(
         ({ kind, schema }) =>
            kind === "table" && same(schema as TableSourceDef),
      );
      if (held) return held.schema as TableSourceDef;
      for (const { answer } of this.#asked.values()) {
         if (answer && "schema" in answer && same(answer.schema)) {
            return answer.schema;
         }
      }
      return undefined;
   }

   /**
    * What the version's compiles read, once they have all ended. `models` are
    * all the models they made, those of access rule probes too. `planTables`
    * are the tables whose column types the addresses of the version's stored
    * tables cover: a file can lack those of a table whose schema it holds.
    * After this no compile may ask for anything new.
    */
   async finish(
      models: readonly ModelDef[],
      types: NativeTypeReader,
      planTables: readonly UpstreamTable[] = [],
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
         } else {
            read.push({ from, schema: answer.schema });
         }
      }
      const paths = new Map<string, string[]>();
      for (const { from, schema } of read) {
         if (schema.type !== "table") continue;
         const key = upstreamTableKey(upstreamTableOf(schema));
         paths.set(key, [...(paths.get(key) ?? []), from.asked]);
      }
      const named = (input: InputContract) =>
         input.kind === "table"
            ? askedAs(
                 input,
                 paths.get(
                    upstreamTableKey({
                       connectionName: input.connectionName,
                       table: input.handle,
                    }),
                 ),
              )
            : input;
      const inFile = new Map(
         this.#file?.inputs.map((input) => [
            inputKey(input.connectionName, input.handle),
            input,
         ]),
      );
      const keyOf = ({ connection, tablePath }: TableSourceDef) =>
         inputKey(connection, tablePath);
      // One input for each table, by whichever paths it was asked for.
      const seen = new Set<string>();
      const once = read.filter(({ schema }) => {
         if (schema.type !== "table") return true;
         const key = keyOf(schema);
         return !seen.has(key) && seen.add(key);
      });
      const tablesOf = (some: typeof read) =>
         some.flatMap(({ schema }) =>
            schema.type === "table" ? [schema] : [],
         );
      const watched = watchedColumns(
         tablesOf(once).map((schema) => ({
            connectionName: schema.connection,
            path: schema.tablePath,
            columns: schema.fields.map((f) => f.name),
         })),
         models,
      );
      // A file's input is captured again only for a column that it does not
      // watch, which a source reads by a path that the file lacks.
      const toStore = once.filter(({ schema }) => {
         if (schema.type !== "table") return true;
         const held = inFile.get(keyOf(schema));
         const names = new Set(held?.columns.map((c) => c.name));
         const wants =
            watched.get(keyOf(schema)) ?? schema.fields.map((f) => f.name);
         return !held || [...wants].some((name) => !names.has(name));
      });
      const typesInFile = this.#file?.upstreamSchemas ?? {};
      const readFor = new Set(
         tablesOf(toStore).map((s) => upstreamTableKey(upstreamTableOf(s))),
      );
      const isTyped = (table: UpstreamTable) =>
         Object.hasOwn(typesInFile, upstreamTableKey(table));
      const planOnly = planTables.filter(
         (table) => !readFor.has(upstreamTableKey(table)) && !isTyped(table),
      );
      const toType = [
         ...tablesOf(toStore)
            .map(upstreamTableOf)
            .filter((table) => !isTyped(table)),
         ...planOnly,
      ];
      const nativeTypes = {
         ...(toType.length > 0 ? await types.tables(toType) : {}),
         ...typesInFile,
      };
      for (const table of planOnly) {
         const native = tableTypes(nativeTypes, table);
         if (!("reason" in native)) continue;
         missing.push({
            connectionName: table.connectionName,
            kind: "table",
            asked: table.table,
            ...native,
         });
      }
      const inputs: InputContract[] = [];
      await Promise.all(
         toStore.map(async ({ from, schema }) => {
            const native =
               schema.type === "table"
                  ? tableTypes(nativeTypes, upstreamTableOf(schema))
                  : await outputTypes(types, schema);
            if ("reason" in native) {
               missing.push(missingInput(from, native.reason, native.detail));
               return;
            }
            const watches =
               schema.type === "table"
                  ? watched.get(inputKey(schema.connection, schema.tablePath))
                  : undefined;
            const input = inputOf(schema, native.columns, watches);
            const key = inputKey(from.connectionName, input.handle);
            const held = inFile.get(key);
            inFile.delete(key);
            inputs.push(held ? withColumnsOf(held, input) : input);
         }),
      );
      const all = [...inFile.values(), ...inputs].map(named).sort(byInput);
      return {
         inputs: all,
         nativeTypes,
         missing: missing.sort((a, b) => compare(missingKey(a), missingKey(b))),
         withCredential: all.flatMap(credentialIn),
         fileHeldAll:
            this.#file !== undefined &&
            this.#asked.size === 0 &&
            planOnly.length === 0,
      };
   }
}

/** `input`, when a path or the SQL text that it is asked for by has a credential in it. */
function credentialIn(input: InputContract): MissingInput[] {
   const { connectionName } = input;
   const asked = askedFor(input).find(hasCredential);
   if (asked === undefined) return [];
   return [
      input.kind === "table"
         ? {
              connectionName,
              kind: "table",
              asked,
              reason: "table_unreadable",
              detail: HOLDS_CREDENTIAL,
           }
         : {
              connectionName,
              kind: "sql",
              asked,
              reason: "sql_refused",
              detail: HOLDS_CREDENTIAL,
           },
   ];
}

/** Every path, or the SQL text, that a compile asks for `input` by. */
function askedFor(input: InputContract): string[] {
   if (input.kind !== "table") return input.selectStr ? [input.selectStr] : [];
   const named = (input.schema as TableSourceDef | undefined)?.name;
   return [
      input.handle,
      ...(named ? [named.slice(input.connectionName.length + 1)] : []),
      ...(input.alsoAskedAs ?? []),
   ];
}

/** `held` as it is, with the columns that only `input` watches. */
function withColumnsOf(
   held: InputContract,
   input: InputContract,
): InputContract {
   const names = new Set(held.columns.map((c) => c.name));
   return {
      ...held,
      columns: [
         ...held.columns,
         ...input.columns.filter((c) => !names.has(c.name)),
      ],
   };
}

/**
 * `input`, a table, as asked for by `paths` too. Its schema is named for one
 * path that is not its handle, which is as much as 0.30.x reads.
 */
function askedAs(
   input: InputContract,
   paths: readonly string[] | undefined,
): InputContract {
   if (!paths) return input;
   const schema = input.schema as TableSourceDef;
   const prefix = `${input.connectionName}:`;
   const [name, ...others] = [
      ...new Set([
         schema.name.slice(prefix.length),
         ...(input.alsoAskedAs ?? []),
         ...paths,
      ]),
   ]
      .filter((path) => path !== input.handle)
      .sort(compare);
   if (name === undefined) return input;
   return {
      ...input,
      schema: { ...schema, name: prefix + name },
      ...(others.length > 0 ? { alsoAskedAs: others } : {}),
   };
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
   table: UpstreamTable,
): NativeTypes {
   const reading = readings[upstreamTableKey(table)];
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
