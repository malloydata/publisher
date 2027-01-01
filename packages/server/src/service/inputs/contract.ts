// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version's input contracts (docs/inputs.md, §2): for every table,
 * `virtual()` handle and `.sql()` source the version reads, the columns it
 * depends on, each with its Malloy type, number kind and native type.
 *
 * One capture, stored twice:
 *
 * - the **machine form** ({@link VersionContract}): each input's columns and,
 *   for a table or `.sql()` read, the serialized schema Malloy compiled
 *   against when it was captured (a `TableSourceDef` or `SQLSourceDef`, with
 *   number kinds), which a served version compiles against and checks
 *   against;
 * - **`contracts.malloy`** ({@link contractsMalloyText}): one `type:` per
 *   handle, with a comment where the type text loses a number kind or a
 *   native type, for authors to read and copy.
 *
 * Publisher never writes either into the package. Pure, and plain data, so it
 * crosses the package-load worker.
 */

import { redactSecrets, redactSecretsDeep } from "../../redaction";
import type { VersionFiles } from "../versions/package_content_hash";
import { escapeControl, identifier, stringLiteral } from "../core/malloy_text";
import {
   columnShape,
   declaredFieldsRefusal,
   defShape,
   rawTypeRefusal,
   schemaRefusal,
} from "./schema_shape";
import {
   readKey,
   type InputKind,
   type InputRead,
} from "../model/ir/column_reads";
import type { InputCheckState, InputVerdict } from "./verdict";
import { columnNamed } from "../materialization/domain/column_diff";
import {
   isFailedRead,
   type UnreadReason,
} from "../materialization/domain/types";
import {
   upstreamTableKey,
   type UpstreamSchemaReading,
   type UpstreamSchemaReadings,
   type UpstreamTable,
} from "../materialization/domain/upstream_schemas";
import { duckdb1Names, renamedTypes } from "../duckdb/duckdb_type_names";

/**
 * The machine form's format; a stored contract in another is not read. A
 * field added beside the format's own (`capturedBy`) leaves it at 1: a
 * contract without it is read as before, and a release that does not know
 * it ignores it.
 */
export const CONTRACT_FORMAT_VERSION = 1;

/**
 * The release that captured a contract: what read its types. Absent from a
 * contract captured before 0.26.0. Informational: a check never refuses on
 * it, and reads a contract with none as it reads one with any.
 */
export interface ContractRelease {
   /** The Publisher release (`0.26.0`). */
   publisher: string;
   /** The `@malloydata/malloy` release, whose connections read the schema. */
   malloy?: string;
}

/** A Malloy number kind, as Malloy's schema carries it. */
export type NumberKind = "integer" | "float" | "bigint";

/** One column of an input's contract. */
export interface ContractColumn {
   /** The name and case the connection reports. */
   name: string;
   /** The Malloy type (`number`, `string`, `record`, `sql native`, …). */
   type: string;
   numberKind?: NumberKind;
   /** The warehouse's own type (`DECIMAL(18,2)`, `BIGINT`), when it was read. */
   nativeType?: string;
   /**
    * The warehouse's own type where its text does not read as a type name:
    * compared as text, and never given to a compiler, since it would reach SQL.
    */
   nativeText?: string;
}

/** One input's contract. */
export interface InputContract {
   connectionName: string;
   /** The handle: the table path, a `virtual()` handle, or `sql:<name>`. */
   handle: string;
   kind: InputKind;
   /** `declared` for a `virtual()::T` handle; `inferred` otherwise. */
   origin: "declared" | "inferred";
   /** The columns the version depends on, in the connection's order. */
   columns: ContractColumn[];
   /** The whole relation is the contract: an `.sql()` output, or an opaque read. */
   wholeRelation?: true;
   /**
    * The serialized schema Malloy compiled the read against at capture: a
    * table's `TableSourceDef`, an `.sql()` source's `SQLSourceDef`; for a
    * `virtual()` handle, its declared type's fields as compiled.
    */
   schema?: unknown;
   /** For an `.sql()` source, the SELECT the schema answers. */
   selectStr?: string;
   /**
    * For a table, the paths a compile asks for it by, besides its handle and
    * the one its schema is named for. Absent before 0.31.0.
    */
   alsoAskedAs?: string[];
}

/** A connection, and which kind of database it is. */
export interface ConnectionDialect {
   name: string;
   dialect: string;
}

/** A version's contracts, in the machine form. */
export interface VersionContract {
   formatVersion: typeof CONTRACT_FORMAT_VERSION;
   /** When the load that captured it ran (ISO 8601). */
   capturedAt: string;
   /** The release that captured it; absent before 0.26.0. */
   capturedBy?: ContractRelease;
   inputs: InputContract[];
   /**
    * Every connection that the version names, one with no input too, each once, with the
    * Malloy dialect that the version is compiled for. In the order of their names. Absent
    * before 0.33.0: then the inputs alone say it ({@link dialectsOf}).
    */
   connections?: ConnectionDialect[];
   /**
    * The native column types of the upstream tables the version's build plan
    * reads, as its publish read them, by `upstreamTableKey`: what the tables'
    * addresses fold, so a plan compiled later, or by a run, names the same
    * addresses with no catalog read. Only what a catalog said, never a read
    * that failed. Absent before 0.30.0, and for a version that stores
    * nothing: a table it does not hold is read live, once
    * ({@link withUpstreamReadings}).
    */
   upstreamSchemas?: UpstreamSchemaReadings;
   /**
    * Captured for a publish on 0.31.0 or later: nothing is stored over a column
    * whose type no database gives, and {@link upstreamSchemas} covers every
    * table that a planned address holds ({@link keepsUntyped}).
    */
   needsTypes?: true;
   /**
    * Captured by a release that adds what each extract's own query reads
    * (from 0.30.1): such a table missing from `inputs` could not be read at
    * the capture, so no build may read it unchecked. Earlier releases
    * ignore it.
    */
   holdsExtractInputs?: true;
   /**
    * With {@link holdsExtractInputs}: the inputs that were read, but whose
    * schema 0.30.x could not store. No later release writes this: it adds
    * such an input once it has read it. Until then an extract over one builds
    * unchecked, with a warning.
    */
   unstorable?: InputName[];
}

/**
 * Whether a load keeps what is stored over a column whose type no database
 * gives, and reads types as 0.30.x did, so no address moves at an upgrade: a
 * version published before 0.31.0 does, also when it is captured only now,
 * until it is published again. A package with no version never does.
 */
export const keepsUntyped = (
   versionId: string | undefined,
   inputs: Pick<PackageLoadInputs, "contract" | "isNewPublish"> | undefined,
): boolean =>
   versionId !== undefined &&
   !(inputs?.contract ? inputs.contract.needsTypes : inputs?.isNewPublish);

/**
 * The dialect of each connection that `contract` says it of, in its list or by an
 * input. Of a contract that was decoded, the two agree.
 */
export function dialectsOf(
   contract: Pick<VersionContract, "connections" | "inputs"> | undefined,
): Map<string, string> {
   const dialects = new Map<string, string>();
   for (const { name, dialect } of dialectsSaid(contract)) {
      if (!dialects.has(name)) dialects.set(name, dialect);
   }
   return dialects;
}

/** `dialects` as a contract and a version file list them: in the order of the names. */
export const listedDialects = (
   dialects: ReadonlyMap<string, string>,
): ConnectionDialect[] =>
   [...dialects]
      .map(([name, dialect]) => ({ name, dialect }))
      .sort((a, b) => (a.name < b.name ? -1 : 1));

function dialectsSaid(
   contract: Pick<VersionContract, "connections" | "inputs"> | undefined,
): ConnectionDialect[] {
   const ofInputs = (contract?.inputs ?? []).flatMap(
      ({ connectionName: name, schema }) => {
         const { dialect } = (schema ?? {}) as { dialect?: unknown };
         return typeof dialect === "string" ? [{ name, dialect }] : [];
      },
   );
   return [...(contract?.connections ?? []), ...ofInputs];
}

/** The paths, other than its handle, that `input`, a table, is held for. */
export function otherPathsOf({
   connectionName,
   handle,
   schema,
   alsoAskedAs = [],
}: InputContract): string[] {
   const name = (schema as { name?: unknown } | null | undefined)?.name;
   // Malloy names each read of a table so. A name in another form is no path.
   const prefix = `${connectionName}:`;
   const named =
      typeof name === "string" && name.startsWith(prefix)
         ? [name.slice(prefix.length)]
         : [];
   return [...alsoAskedAs, ...named].filter((path) => path !== handle);
}

/** An input by its connection and handle. */
export type InputName = Pick<InputContract, "connectionName" | "handle">;

/** One field of a Malloy schema, as far as this module reads it. */
interface SchemaField {
   name?: unknown;
   type?: unknown;
   numberType?: unknown;
   rawType?: unknown;
   fields?: unknown;
   elementTypeDef?: unknown;
   e?: unknown;
}

function fieldsOf(schema: unknown): SchemaField[] {
   const fields = (schema as { fields?: unknown } | undefined)?.fields;
   return Array.isArray(fields)
      ? fields.filter(
           (f): f is SchemaField => f !== null && typeof f === "object",
        )
      : [];
}

function isNumberKind(value: unknown): value is NumberKind {
   return value === "integer" || value === "float" || value === "bigint";
}

/** A schema field as a contract column. */
export function contractColumnOf(
   field: SchemaField,
   nativeType?: string,
): ContractColumn | undefined {
   if (typeof field.name !== "string" || typeof field.type !== "string") {
      return undefined;
   }
   const said =
      nativeType ??
      (field.type === "sql native" && typeof field.rawType === "string"
         ? field.rawType
         : undefined);
   // A native type that does not read as a type name is not kept: a stored
   // one is refused when the contract is read (rawTypeRefusal).
   const native =
      said !== undefined && rawTypeRefusal(said) === undefined
         ? said
         : undefined;
   return {
      name: field.name,
      type: field.type,
      ...(field.type === "number" && isNumberKind(field.numberType)
         ? { numberKind: field.numberType }
         : {}),
      ...(native !== undefined ? { nativeType: native } : {}),
   };
}

/**
 * `nativeType` as DuckDB 1.x named it, which is how the captured schema has
 * it, so an earlier release reads the contract too.
 */
export function asDuckdb1Named(
   nativeType: string | undefined,
   handle: string,
): string | undefined {
   return nativeType && renamedTypes(nativeType, duckdb1Names({ handle }));
}

/**
 * Whether `name` is a column that Malloy adds to a BigQuery table of its own
 * accord, for a wildcard table or one partitioned by ingestion time. A query
 * may name it, and the table's own list of columns may lack it.
 */
export const isPseudoColumn = (
   dialect: string | undefined,
   name: string,
): boolean =>
   dialect === "standardsql" &&
   ["_TABLE_SUFFIX", "_PARTITIONTIME", "_PARTITIONDATE"].includes(name);

/**
 * Whether `path` is a BigQuery wildcard table, by the rule Malloy's driver has:
 * no catalog lists one, and a dry run of a read gives its types.
 */
export const isWildcardTable = (path: string, dialect: string): boolean =>
   dialect === "standardsql" && /\*`?$/.test(path);

/** What a capture read, for {@link buildContract}. */
export interface CapturedSchemas {
   /** The schema a table read was answered with, by connection and path. */
   table(connectionName: string, tablePath: string): unknown;
   /** The schema an `.sql()` source was answered with, by connection and compiled name. */
   sql(connectionName: string, name: string): unknown;
   /** A table column's native type, when the catalog was read. */
   nativeType(
      connectionName: string,
      tablePath: string,
      column: string,
   ): string | undefined;
}

/** {@link columnNamed} over a map keyed by exact column name. */
export function nativeTypeOf(
   nativeTypes: ReadonlyMap<string, string> | undefined,
   name: string,
): string | undefined {
   if (!nativeTypes) return undefined;
   const exact = nativeTypes.get(name);
   if (exact !== undefined) return exact;
   return columnNamed(nativeTypes, name, ([n]) => n)?.[1];
}

/**
 * The machine form of what a load read: one contract per input, its columns
 * the ones `reads` names (all of them for a whole read), in the order the
 * connection reports them. An input whose schema the capture did not see is
 * left out, as it cannot be compiled or checked against.
 */
export function buildContract(
   reads: Iterable<InputRead>,
   captured: CapturedSchemas,
   capturedAt: Date,
   capturedBy?: ContractRelease,
): VersionContract {
   const inputs: InputContract[] = [];
   for (const read of reads) {
      if (read.kind === "virtual") {
         const columns = (read.declaredFields ?? [])
            .map((f) => contractColumnOf(f as SchemaField))
            .filter((c): c is ContractColumn => c !== undefined);
         inputs.push({
            connectionName: read.connectionName,
            handle: read.handle,
            kind: "virtual",
            origin: "declared",
            columns,
            // The declared type's fields, as compiled: what the check file
            // declares again.
            schema: { fields: (read.declaredFields ?? []).map(columnShape) },
         });
         continue;
      }
      const schema =
         read.kind === "table"
            ? captured.table(read.connectionName, read.handle)
            : captured.sql(read.connectionName, read.handle.slice(4));
      if (schema === undefined) continue;
      // A schema a stored contract could not hold (a raw type that does not
      // read as a type name) is left out, and the contract then says nothing of
      // that input, rather than make the contract unreadable.
      const shaped = defShape(
         schema,
         read.kind === "sql" ? "sql_select" : "table",
      );
      if (schemaRefusal(shaped, read.kind === "sql" ? "sql_select" : "table")) {
         continue;
      }
      const whole = read.columns === "all";
      const physical = fieldsOf(schema).filter(
         (f) => f.e === undefined && typeof f.name === "string",
      );
      // Each column read, matched by its exact name, else by a unique
      // case-insensitive one.
      const wanted =
         read.columns === "all"
            ? undefined
            : new Set(
                 [...read.columns]
                    .map((c) =>
                       columnNamed(physical, c, (f) =>
                          typeof f.name === "string" ? f.name : undefined,
                       ),
                    )
                    .filter((f) => f !== undefined),
              );
      const columns = physical
         .filter((f) => wanted === undefined || wanted.has(f))
         .map((f) =>
            contractColumnOf(
               f,
               read.kind === "table" && typeof f.name === "string"
                  ? asDuckdb1Named(
                       captured.nativeType(
                          read.connectionName,
                          read.handle,
                          f.name,
                       ),
                       read.handle,
                    )
                  : undefined,
            ),
         )
         .filter((c): c is ContractColumn => c !== undefined);
      inputs.push({
         connectionName: read.connectionName,
         handle: read.handle,
         kind: read.kind,
         origin: "inferred",
         columns,
         ...(whole ? { wholeRelation: true as const } : {}),
         // Only what a connection answers a schema with: the compile's own
         // annotations of the object (its location) are not kept.
         schema: shaped,
         ...(read.selectStr !== undefined ? { selectStr: read.selectStr } : {}),
      });
   }
   inputs.sort((a, b) =>
      a.connectionName === b.connectionName
         ? a.handle < b.handle
            ? -1
            : a.handle > b.handle
              ? 1
              : 0
         : a.connectionName < b.connectionName
           ? -1
           : 1,
   );
   return {
      formatVersion: CONTRACT_FORMAT_VERSION,
      capturedAt: capturedAt.toISOString(),
      ...(capturedBy ? { capturedBy } : {}),
      inputs,
   };
}

/** A contract column's Malloy type as `type:` text, or undefined when none writes it. */
export function typeText(field: SchemaField): string | undefined {
   switch (field.type) {
      case "number":
      case "string":
      case "boolean":
      case "date":
      case "timestamp":
      case "timestamptz":
         return field.type;
      case "sql native":
         return typeof field.rawType === "string"
            ? stringLiteral(field.rawType)
            : undefined;
      case "record": {
         const inner = fieldsOf(field).map((f) => {
            const t = typeText(f);
            return t !== undefined && typeof f.name === "string"
               ? `${identifier(f.name)} :: ${t}`
               : undefined;
         });
         if (inner.some((t) => t === undefined)) return undefined;
         return `{ ${inner.join(", ")} }`;
      }
      case "array": {
         const element = field.elementTypeDef as SchemaField | undefined;
         if (!element) return undefined;
         const t =
            element.type === "record_element"
               ? typeText({ ...field, type: "record" })
               : typeText(element);
         return t === undefined ? undefined : `${t}[]`;
      }
      default:
         return undefined;
   }
}

/** The comment a column's type text needs, where the text loses information. */
function lossComment(column: ContractColumn): string | undefined {
   if (column.type === "number") {
      const said = column.nativeType ?? column.numberKind;
      return said === undefined ? undefined : escapeControl(said);
   }
   return undefined;
}

/**
 * `type:` names for a contract's handles, each unique among those given.
 * Each base keeps the next suffix to try, so handles that share a base do
 * not search from 2 again each time; a name already taken (by another
 * base's suffix) is still skipped.
 */
export class TypeNames {
   private readonly next = new Map<string, number>();

   constructor(private readonly taken: Set<string> = new Set()) {}

   /** A `type:` name for `handle`. */
   nameFor(handle: string): string {
      const base =
         handle
            .replace(/^sql:/, "sql_")
            .replace(/[^A-Za-z0-9_]+/g, "_")
            .replace(/^_+|_+$/g, "")
            .replace(/^(\d)/, "_$1") || "input";
      let n = this.next.get(base) ?? 1;
      let name = n === 1 ? `${base}_contract` : `${base}_contract_${n}`;
      while (this.taken.has(name)) {
         n++;
         name = `${base}_contract_${n}`;
      }
      this.next.set(base, n + 1);
      this.taken.add(name);
      return name;
   }
}

/** How a contract's input reads, for its header comment. */
function inputLabel(input: InputContract): string {
   const connection = identifier(input.connectionName);
   switch (input.kind) {
      case "table":
         return `${connection}.table(${stringLiteral(input.handle)})`;
      case "virtual":
         return `${connection}.virtual(${stringLiteral(input.handle)})`;
      case "sql":
         return `${connection}.sql(…), its whole output`;
   }
}

/**
 * The generated `contracts.malloy`: one `type:` per handle, each column with
 * its Malloy type, and a comment where the text loses information
 * (`id :: number  // BIGINT`). A column no `type:` text can declare is
 * listed as a comment.
 */
export function contractsMalloyText(contract: VersionContract): string {
   const names = new TypeNames();
   const blocks = contract.inputs.map((input) => {
      const byName = new Map(
         fieldsOf(input.schema).map((f) => [f.name, f] as const),
      );
      // Each column: its declaration and loss comment, or a comment alone
      // for a column no type text declares.
      const entries = input.columns.map((column) => {
         const field = byName.get(column.name) ?? {
            name: column.name,
            type: column.type,
            ...(column.type === "sql native" && column.nativeType
               ? { rawType: column.nativeType }
               : {}),
         };
         const text = typeText(field);
         if (text === undefined) {
            return {
               comment: `${escapeControl(column.name)}: ${escapeControl(column.nativeType ?? column.type)} has no type: text`,
            };
         }
         return {
            declaration: `${identifier(column.name)} :: ${text}`,
            comment: lossComment(column),
         };
      });
      const lastDeclared = entries.reduce(
         (last, e, i) => (e.declaration !== undefined ? i : last),
         -1,
      );
      const body = entries.map((e, i) => {
         if (e.declaration === undefined) return `  // ${e.comment}`;
         const sep = i === lastDeclared ? "" : ",";
         return `  ${e.declaration}${sep}${e.comment ? `  // ${e.comment}` : ""}`;
      });
      return [
         `// ${inputLabel(input)}, ${input.origin}`,
         `type: ${identifier(names.nameFor(input.handle))} is {`,
         ...body,
         `}`,
      ].join("\n");
   });
   return [
      "// Generated by Publisher from what this version reads; not part of the package.",
      "##! experimental.virtual_source",
      "",
      blocks.join("\n\n"),
      "",
   ].join("\n");
}

/** One input's contract as the publish answer lists it (`inferredContracts`). */
export interface InferredContractWire {
   connectionName: string;
   handle: string;
   kind: InputKind;
   columns: ContractColumn[];
   wholeRelation?: true;
}

/** The inferred contracts of `contract`, as the publish answer and dry run list them. */
export function inferredContractsOf(
   contract: VersionContract,
): InferredContractWire[] {
   return contract.inputs
      .filter((i) => i.origin === "inferred")
      .map((i) => ({
         connectionName: i.connectionName,
         handle: i.handle,
         kind: i.kind,
         columns: i.columns,
         ...(i.wholeRelation ? { wholeRelation: true as const } : {}),
      }));
}

/** Thrown for a stored or supplied contract this release cannot read. */
export class ContractUnreadableError extends Error {}

/** One declared input whose type holds columns the binding check cannot declare. */
export interface UncheckedInputType {
   connectionName: string;
   handle: string;
   fields: string[];
}

/**
 * A contract refused because a declared input's type holds a column no
 * `type:` text can declare (a `json` column, say): the check file would leave
 * it out, so the contract is refused whole, and the version does not load
 * (424 `CONTRACT_UNREADABLE`, docs/inputs.md).
 */
export class ContractTypeUncheckedError extends ContractUnreadableError {
   constructor(
      message: string,
      readonly unchecked: UncheckedInputType,
   ) {
      super(message);
   }
}

/**
 * A contract that gives one connection two dialects, as a host can send or a release
 * before 0.33.0 may have left. Which of the two the version was compiled for, nothing
 * says.
 */
class ContractDialectsError extends ContractUnreadableError {
   constructor(readonly why: string) {
      super(`The contract is unreadable: ${why}`);
   }
}

/** Throws a {@link ContractDialectsError} where `contract` gives a connection two dialects. */
function checkDialects(contract: VersionContract): void {
   const dialects = dialectsOf(contract);
   for (const { name, dialect } of dialectsSaid(contract)) {
      const first = dialects.get(name)!;
      if (first === dialect) continue;
      // Only what reads as a name is quoted back from the contract.
      const which = isHandleText(name)
         ? `connection ${JSON.stringify(name.length > MOST_QUOTED ? `${name.slice(0, MOST_QUOTED)}…` : name)}`
         : "a connection";
      const kinds =
         isDialectName(first) && isDialectName(dialect)
            ? `, ${first} and ${dialect}`
            : "";
      throw new ContractDialectsError(
         `it gives ${which} two kinds of database${kinds}`,
      );
   }
}

/** What mends a version whose contract cannot be used ({@link unusableIn}). */
export const MENDS_CONTRACT =
   "Send the right contract file as `contractLocation`, or publish a new version.";

/** The characters of a connection's name that a message quotes. */
const MOST_QUOTED = 200;

const isDialectName = (value: unknown): value is string =>
   typeof value === "string" && /^\w{1,64}$/.test(value);

/**
 * What of a contract this release cannot use, by its input and columns or by its
 * connection; undefined for another error. For callers: a declared input's handle is
 * the author's own.
 */
export function unusableIn(error: unknown): string | undefined {
   if (error instanceof ContractDialectsError) return error.why;
   if (!(error instanceof ContractTypeUncheckedError)) return undefined;
   const { connectionName, handle, fields } = error.unchecked;
   return `the declared input ${handle} on ${connectionName} has a type that this release cannot check in ${
      fields.length === 1 ? "its column" : "its columns"
   } ${fields.join(", ")}`;
}

function isRecord(value: unknown): value is Record<string, unknown> {
   return value !== null && typeof value === "object" && !Array.isArray(value);
}

/** The longest version string a contract's `capturedBy` may hold. */
const MAX_VERSION_LENGTH = 64;

function versionText(value: unknown): value is string {
   return (
      typeof value === "string" &&
      value.length > 0 &&
      value.length <= MAX_VERSION_LENGTH &&
      /^[0-9A-Za-z.+-]+$/.test(value)
   );
}

/** `value` as a {@link ContractRelease}, or undefined when it is not one. */
export function releaseOf(value: unknown): ContractRelease | undefined {
   if (!isRecord(value) || !versionText(value.publisher)) return undefined;
   if (value.malloy !== undefined && !versionText(value.malloy)) {
      return undefined;
   }
   return {
      publisher: value.publisher,
      ...(value.malloy !== undefined ? { malloy: value.malloy as string } : {}),
   };
}

/** The longest handle a contract may name. */
const MAX_HANDLE_LENGTH = 4096;

/** A control character, which no handle holds. */
// eslint-disable-next-line no-control-regex
const CONTROL_CHARACTER = /[\u0000-\u001f\u007f]/;

/**
 * A contract in a format later than this release's: recognisably a contract
 * (an object with a whole-number `formatVersion`), but one whose every part
 * may mean what this release cannot read. A load compiles it live with a
 * warning, never refused (docs/inputs.md, §2).
 */
export class ContractFormatNewerError extends ContractUnreadableError {}

/** A contract of which this release cannot read `skipped`. For the operator: it names tables. */
export class ContractInputsUnreadableError extends ContractUnreadableError {
   constructor(readonly skipped: readonly SkippedContractInput[]) {
      super(skippedInputsText(skipped));
   }
}

/** One input of a contract that {@link decodeContractInputs} left out, and why. */
export interface SkippedContractInput {
   /** Its place in the contract's `inputs`. */
   index: number;
   /** Its handle and connection, when the entry names them. */
   handle?: string;
   connectionName?: string;
   /** Its handle is the author's own (`virtual('h')::T`), not what a table is called. */
   isDeclared?: true;
   /** Names no table. */
   why: string;
}

/**
 * What a release could not read of a version's contract. The version reads that from
 * its database. `why`: for callers.
 */
export interface UnreadContract {
   why: string;
   /** How many of its inputs. Absent: it could read none of the contract. */
   inputs?: number;
}

/** A contract decoded input by input: the inputs that decoded, and those left out. */
export interface DecodedContract {
   contract: VersionContract;
   skipped: SkippedContractInput[];
}

/** Whether `value` is one line of text short enough to be a handle. */
function isHandleText(value: unknown): value is string {
   return (
      typeof value === "string" &&
      value.length > 0 &&
      value.length <= MAX_HANDLE_LENGTH &&
      !CONTROL_CHARACTER.test(value)
   );
}

/**
 * Why input `i` of a contract cannot be read, or undefined when it can. A
 * contract is the host's to keep, so everything it carries is checked before
 * use: the input's handle, and that its schema is the relation its kind,
 * handle, connection and SQL name, with no field expression. Throws
 * {@link ContractTypeUncheckedError} for a declared type the check cannot
 * declare, which refuses the whole contract (docs/inputs.md, decided
 * 2026-12-12). A declared input's columns are rewritten from its type.
 */
function inputProblem(input: unknown, i: number): string | undefined {
   if (!isRecord(input)) return `inputs[${i}] is not an object`;
   const x = input;
   if (typeof x.connectionName !== "string" || typeof x.handle !== "string") {
      return `inputs[${i}] names no connection and handle`;
   }
   if (x.kind !== "table" && x.kind !== "virtual" && x.kind !== "sql") {
      return `inputs[${i}].kind is not a known kind`;
   }
   if (x.origin !== "declared" && x.origin !== "inferred") {
      return `inputs[${i}].origin is not a known origin`;
   }
   // As a capture writes it: a virtual() handle's type is declared, a
   // table's and a .sql() output's inferred. Another origin would send
   // the input to the other check.
   if ((x.kind === "virtual") !== (x.origin === "declared")) {
      return `inputs[${i}].origin is ${String(x.origin)}, which a ${String(x.kind)} input never is`;
   }
   if (
      !Array.isArray(x.columns) ||
      !x.columns.every(
         (c) =>
            isRecord(c) &&
            typeof c.name === "string" &&
            typeof c.type === "string" &&
            (c.nativeType === undefined ||
               rawTypeRefusal(c.nativeType) === undefined) &&
            (c.numberKind === undefined || isNumberKind(c.numberKind)),
      )
   ) {
      return `inputs[${i}].columns is not a list of named, typed columns`;
   }
   if (x.kind !== "virtual" && !isRecord(x.schema)) {
      return `inputs[${i}] has no schema`;
   }
   if (
      x.schema !== undefined &&
      !(
         isRecord(x.schema) &&
         Array.isArray(x.schema.fields) &&
         x.schema.fields.every((f) => isRecord(f) && typeof f.name === "string")
      )
   ) {
      return `inputs[${i}].schema is not a schema with named fields`;
   }
   const handle = x.handle;
   // A handle is one line of text; a table's is its path.
   if (!isHandleText(handle)) return `inputs[${i}].handle is not a handle`;
   const schema = x.schema as Record<string, unknown> | undefined;
   if (x.kind === "table") {
      const why = schemaRefusal(schema, "table");
      if (why) return `inputs[${i}].schema: ${why}`;
      if (
         schema?.tablePath !== handle ||
         schema.connection !== x.connectionName
      ) {
         return `inputs[${i}].schema is not the table its handle and connection name`;
      }
      if (
         x.alsoAskedAs !== undefined &&
         !(Array.isArray(x.alsoAskedAs) && x.alsoAskedAs.every(isHandleText))
      ) {
         return `inputs[${i}].alsoAskedAs is not a list of paths`;
      }
      return undefined;
   }
   if (x.kind === "sql") {
      const why = schemaRefusal(schema, "sql_select");
      if (why) return `inputs[${i}].schema: ${why}`;
      if (
         !handle.startsWith("sql:") ||
         typeof x.selectStr !== "string" ||
         x.selectStr.length === 0 ||
         schema?.selectStr !== x.selectStr ||
         schema.connection !== x.connectionName
      ) {
         return `inputs[${i}].schema is not the .sql() output its SQL and connection name`;
      }
      return undefined;
   }
   if (
      schema !== undefined &&
      (Object.keys(schema).some((k) => k !== "fields") ||
         declaredFieldsRefusal(schema.fields) !== undefined)
   ) {
      return `inputs[${i}].schema is not a declared type's columns`;
   }
   if (x.selectStr !== undefined) {
      return `inputs[${i}] is a virtual() handle with SQL`;
   }
   // The check file declares each column again: one no type text
   // declares would go unchecked.
   const unrenderable = ((schema?.fields ?? []) as SchemaField[])
      .filter(
         (f) =>
            !(f.type === "sql native" && typeof f.rawType === "string") &&
            typeText(f) === undefined,
      )
      .map((f) => String(f.name));
   if (unrenderable.length > 0) {
      throw new ContractTypeUncheckedError(
         `The contract is unreadable: inputs[${i}] declares ${unrenderable.join(", ")} with a type the binding check cannot declare`,
         {
            connectionName: x.connectionName,
            handle,
            fields: unrenderable,
         },
      );
   }
   // A declared input's columns are its type's: read from its fields, so a
   // list that says otherwise cannot drop a column from the checks the
   // check file makes.
   if (schema !== undefined) {
      x.columns = (schema.fields as SchemaField[])
         .map((f) => contractColumnOf(f))
         .filter((c): c is ContractColumn => c !== undefined);
   }
   return undefined;
}

/**
 * `raw` decoded input by input (docs/inputs.md, §2): an input this release
 * cannot read is left out, with why, and the rest are kept. A version with one
 * left out does not load. An input named twice is left out each time: neither entry is
 * the input's one baseline. Throws {@link ContractUnreadableError} only
 * when the contract as a whole cannot be read: not an object, no
 * `formatVersion`, no `capturedAt` or no `inputs` list, or a connection with two
 * dialects;
 * {@link ContractFormatNewerError} for a `formatVersion` later than this
 * release's; and {@link ContractTypeUncheckedError} for a declared type the
 * check cannot declare.
 */
export function decodeContractInputs(raw: unknown): DecodedContract {
   const fail = (why: string): never => {
      throw new ContractUnreadableError(`The contract is unreadable: ${why}`);
   };
   if (!isRecord(raw)) fail("it is not an object");
   const r = raw as Record<string, unknown>;
   // Every format up to this release's. A later one may say what this
   // release cannot read anywhere in it: a contract still, read as none.
   if (
      typeof r.formatVersion !== "number" ||
      !Number.isInteger(r.formatVersion) ||
      r.formatVersion < 1
   ) {
      fail("it has no formatVersion");
   }
   if ((r.formatVersion as number) > CONTRACT_FORMAT_VERSION) {
      throw new ContractFormatNewerError(
         `The contract is unreadable: its formatVersion is later than this release reads (up to ${CONTRACT_FORMAT_VERSION})`,
      );
   }
   if (typeof r.capturedAt !== "string") fail("capturedAt is not a string");
   // Informational, and absent before 0.26.0: one that does not read as a
   // release is dropped, never a reason to refuse the contract.
   if (r.capturedBy !== undefined) {
      const release = releaseOf(r.capturedBy);
      if (release) r.capturedBy = release;
      else delete r.capturedBy;
   }
   if (r.needsTypes !== true) delete r.needsTypes;
   if (r.upstreamSchemas !== undefined) {
      const readings = upstreamReadingsOf(r.upstreamSchemas);
      if (readings) r.upstreamSchemas = readings;
      else delete r.upstreamSchemas;
   }
   // One that names no inputs is dropped, so an extract over what it meant
   // is refused as any other that is not held.
   if (
      r.unstorable !== undefined &&
      !(
         Array.isArray(r.unstorable) &&
         r.unstorable.every(
            (u) =>
               isRecord(u) &&
               isHandleText(u.connectionName) &&
               isHandleText(u.handle),
         )
      )
   ) {
      delete r.unstorable;
   }
   if (
      r.connections !== undefined &&
      !(
         Array.isArray(r.connections) &&
         r.connections.every(
            (c) =>
               isRecord(c) && isHandleText(c.name) && isDialectName(c.dialect),
         )
      )
   ) {
      fail("connections is not a list of names and dialects");
   }
   if (!Array.isArray(r.inputs)) fail("inputs is not an array");
   const skipped: SkippedContractInput[] = [];
   const kept: {
      index: number;
      input: InputContract;
      identity: string;
      named: Pick<
         SkippedContractInput,
         "handle" | "connectionName" | "isDeclared"
      >;
   }[] = [];
   const count = new Map<string, number>();
   for (const [index, input] of (r.inputs as unknown[]).entries()) {
      const why = inputProblem(input, index);
      // Named only by text that reads as a handle: what is quoted back
      // from the contract is no more than a finding names anyway.
      const named =
         isRecord(input) &&
         isHandleText(input.handle) &&
         isHandleText(input.connectionName)
            ? {
                 handle: input.handle,
                 connectionName: input.connectionName,
                 ...(input.kind === "virtual" && { isDeclared: true as const }),
              }
            : {};
      // Counted whenever it reads, malformed or not: an input named twice
      // has no one baseline, so a malformed copy leaves the other out too.
      const identity =
         isRecord(input) &&
         typeof input.connectionName === "string" &&
         typeof input.kind === "string" &&
         typeof input.handle === "string"
            ? readKey(
                 input.connectionName,
                 input.kind as InputKind,
                 input.handle,
              )
            : undefined;
      if (identity !== undefined) {
         count.set(identity, (count.get(identity) ?? 0) + 1);
      }
      if (why !== undefined || identity === undefined) {
         skipped.push({
            index,
            ...named,
            why: why ?? `inputs[${index}] is unreadable`,
         });
         continue;
      }
      kept.push({ index, input: input as InputContract, identity, named });
   }
   // One entry per input: the check, the inputs answer and the contract's
   // schema answers must agree on its baseline.
   const inputs: InputContract[] = [];
   for (const k of kept) {
      if (count.get(k.identity)! > 1) {
         // Named only by text that reads as a handle, as above.
         skipped.push({
            index: k.index,
            ...k.named,
            why: `inputs[${k.index}] names an input twice`,
         });
      } else {
         inputs.push(k.input);
      }
   }
   skipped.sort((a, b) => a.index - b.index);
   const contract = { ...(r as unknown as VersionContract), inputs };
   checkDialects(contract);
   return { contract, skipped };
}

/**
 * `raw` as a {@link VersionContract}, or {@link ContractUnreadableError}
 * when any of it cannot be read: for a contract this release wrote, a
 * capture's own and what crosses the package-load worker. A contract read
 * from a store or a host's location is decoded by
 * {@link decodeContractInputs}, which keeps what it can read.
 */
export function decodeContract(raw: unknown): VersionContract {
   const { contract, skipped } = decodeContractInputs(raw);
   if (skipped.length > 0) {
      throw new ContractUnreadableError(
         `The contract is unreadable: ${skipped[0].why}`,
      );
   }
   return contract;
}

/**
 * `value` as a reading a catalog gave, or undefined when it is not one. Its
 * native types are any text, not held to `rawTypeRefusal` as a column's is:
 * they are hashed, compared and reported, never pasted into SQL, and a type a
 * catalog really gives can fail that check (a struct past its length limit,
 * or with a member named `update`). Leaving such a table out would have every
 * load read it live.
 */
function readingOf(value: unknown): UpstreamSchemaReading | undefined {
   if (!isRecord(value)) return undefined;
   if (value.unread !== undefined) {
      // Only what a catalog holds is kept, never a failed read.
      return typeof value.unread === "string" &&
         !isFailedRead(value.unread as UnreadReason)
         ? { unread: value.unread as UnreadReason }
         : undefined;
   }
   if (
      // An earlier reading, in place of a read that failed.
      value.standIn !== undefined ||
      !Array.isArray(value.columns) ||
      !value.columns.every(
         (c) =>
            isRecord(c) &&
            typeof c.name === "string" &&
            typeof c.nativeType === "string",
      ) ||
      (value.dialect !== undefined && typeof value.dialect !== "string")
   ) {
      return undefined;
   }
   return {
      columns: (value.columns as { name: string; nativeType: string }[]).map(
         ({ name, nativeType }) => ({ name, nativeType }),
      ),
      ...(value.dialect !== undefined
         ? { dialect: value.dialect as string }
         : {}),
   };
}

/**
 * A contract's `upstreamSchemas` as decoded: one that does not read as a
 * catalog's reading is left out, so that table is read live, never a reason
 * to refuse the contract.
 */
function upstreamReadingsOf(
   raw: unknown,
): Record<string, UpstreamSchemaReading> | undefined {
   if (!isRecord(raw)) return undefined;
   const readings = Object.entries(raw).flatMap(([key, value]) => {
      const reading = readingOf(value);
      return reading ? [[key, reading] as const] : [];
   });
   return readings.length > 0 ? Object.fromEntries(readings) : undefined;
}

/**
 * `contract` with those of `readings` it does not hold: a capture's plan
 * readings, or what an older version's contract lacks, read once. A reading
 * it holds is never changed, and neither a failed read nor the earlier reading
 * that stands in for one is kept. `contract` itself when nothing is added.
 */
export function withUpstreamReadings(
   contract: VersionContract,
   readings: UpstreamSchemaReadings,
): VersionContract {
   const held = contract.upstreamSchemas ?? {};
   const added = Object.entries(readings).flatMap(([key, value]) => {
      const reading = Object.hasOwn(held, key) ? undefined : readingOf(value);
      return reading ? [[key, reading] as const] : [];
   });
   return added.length === 0
      ? contract
      : {
           ...contract,
           upstreamSchemas: { ...held, ...Object.fromEntries(added) },
        };
}

/** `PackageWarning.code` of the tables whose column types a contract lacks. */
export const UPSTREAM_TYPES_UNREAD = "upstream-types-unread";

/** The most tables an `upstream-types-unread` warning names. */
const UNREAD_TABLES_NAMED = 10;

/**
 * What `upstream-types-unread` says of `tables`, one or more, each name
 * redacted as a caller's text is: a DuckDB table can be a storage URL, whose
 * bucket and signature are not for a package's readers.
 */
export function upstreamTypesUnreadMessage(
   tables: readonly UpstreamTable[],
): string {
   const named = tables
      .slice(0, UNREAD_TABLES_NAMED)
      .map(
         (t) =>
            `"${redactSecrets(t.table)}" (connection "${redactSecrets(t.connectionName)}")`,
      )
      .join(", ");
   const more = tables.length - UNREAD_TABLES_NAMED;
   return (
      `The version's input contract does not hold the database's column types of ${named}${more > 0 ? ` and ${more} more` : ""}: ` +
      `they could not be read, or changed while this version loaded. A later load reads them again, and a stored table built from one of these before then may be rebuilt once.`
   );
}

/**
 * The reading of each of `tables`: the contract's where it holds one, and
 * `read`'s of the rest, which is not called when there is none.
 */
export async function readingsThroughContract(
   contract: Pick<VersionContract, "upstreamSchemas"> | undefined,
   tables: UpstreamTable[],
   read: (tables: UpstreamTable[]) => Promise<UpstreamSchemaReadings>,
): Promise<UpstreamSchemaReadings> {
   const held = contract?.upstreamSchemas ?? {};
   const missing = tables.filter(
      (t) => !Object.hasOwn(held, upstreamTableKey(t)),
   );
   const live = missing.length > 0 ? await read(missing) : {};
   return Object.fromEntries(
      tables.map((t) => {
         const key = upstreamTableKey(t);
         return [key, Object.hasOwn(held, key) ? held[key] : live[key]];
      }),
   );
}

/**
 * `skipped` as one line for a caller. A table's path, and the text that a `.sql()`
 * input is named by, are the operator's to see ({@link skippedInputsText}).
 */
export const skippedInputsForCallers = (
   skipped: readonly SkippedContractInput[],
): string =>
   skipped
      .map((s) =>
         s.handle === undefined || s.isDeclared
            ? skippedInputsText([s])
            : `an input on ${s.connectionName} (${s.why})`,
      )
      .join("; ");

/** `skipped` as one line, for a finding's `detail.reason` and a log. */
export function skippedInputsText(
   skipped: readonly SkippedContractInput[],
): string {
   return skipped
      .map((s) =>
         s.handle !== undefined && s.connectionName !== undefined
            ? `${s.handle} on ${s.connectionName} (${s.why})`
            : s.why,
      )
      .join("; ");
}

/**
 * One input as the publish answer lists it (`inputs`): what the handle
 * resolved to and why, and its contract's origin. Every handle resolves by
 * the runtime default today, the handle read as a table path; the rows of
 * `GET …/versions/{v}/inputs` (docs/inputs.md, §7) extend this one.
 */
export interface InputRowWire {
   connectionName: string;
   handle: string;
   kind: InputKind;
   /** The relation it resolved to: a table path; absent for an `.sql()` source. */
   relation?: string;
   provider: "runtime-default";
   /** Why the handle is bound as it is (docs/inputs.md, §3). */
   reason: "runtime-default" | "refused" | "healed";
   contractOrigin: "declared" | "inferred";
   /** Bound, or bound to the refusal provider; absent where nothing is enforced. */
   verdict?: "bound" | "refused";
}

/** The `inputs` rows of a version with `contract`. */
export function inputRowsOf(contract: VersionContract): InputRowWire[] {
   return contract.inputs.map((i) => ({
      connectionName: i.connectionName,
      handle: i.handle,
      kind: i.kind,
      ...(i.kind === "sql" ? {} : { relation: i.handle }),
      provider: "runtime-default",
      reason: "runtime-default",
      contractOrigin: i.origin,
   }));
}

/**
 * `row` as an answer shows it to the operator, its findings too. The last
 * step, as verdicts and findings are looked up by the exact handle.
 */
export function shownInputRow<Row extends InputRowWire>(row: Row): Row {
   return redactSecretsDeep(row, "operator");
}

/** What a load is handed, or told, about a published version's contract. */
export interface PackageLoadInputs {
   /** The stored contract to load with; the load captures none. */
   contract?: VersionContract;
   /**
    * With `contract`: this server keeps it, so the load reads the native
    * types its capture could not, once. A host's is completed by its host.
    */
   completes?: true;
   /** False: capture none (a host's version with no contract). */
   capture?: boolean;
   /**
    * The version is being published now, so its contract is captured with
    * {@link VersionContract.needsTypes}. Absent for one published before.
    */
   isNewPublish?: true;
   /**
    * `later`: the load of a version this server already accepted. It checks
    * no input and describes no extract; its caller starts the check once the
    * copy serves (docs/inputs.md, §4). Absent, a load held to a contract
    * checks its inputs before it answers.
    */
   check?: "later";
   /** What the version's last check found: what the copy starts from. */
   lastCheck?: InputCheckState;
   /**
    * Why the version's contract could not be read (a recorded location, a
    * stored contract, the store itself), as `load-contract-unreadable` reports it.
    */
   unreadable?: string;
   /**
    * Why a host's version loads with no contract (docs/inputs.md, §2): its
    * host named no `contractLocation`. The load reports `load-contract-absent`.
    */
   contractAbsent?: "no_location";
   /**
    * With `contract`, the inputs of the contract this release could not
    * decode, as `load-contract-unreadable` names them. The version does not load.
    */
   skippedInputs?: SkippedContractInput[];
   /**
    * The verdicts of the copy this load replaces: a handle whose check does
    * not finish keeps its verdict (docs/inputs.md, decided 2026-12-12), and
    * so does one not checked yet, with no {@link lastCheck}.
    */
   previousVerdicts?: ReadonlyMap<string, InputVerdict>;
   /**
    * `query` for the re-check a query's warehouse rejection started: its
    * findings carry that phase (docs/inputs.md, §4). Default `load`.
    */
   phase?: "load" | "query";
   /**
    * With `unreadable`, when the contract was refused because a declared
    * input's type holds columns the check cannot declare: the load reports
    * `load-input-type-unchecked` for each, in place of
    * `load-contract-unreadable`.
    */
   uncheckedTypes?: UncheckedInputType[];
   /**
    * The file manifest the published version was published with
    * (`versions.files`), which its stored tables' text addresses fold for
    * the files they read. Absent: none was kept, and they fold its id.
    */
   versionFiles?: VersionFiles;
   /**
    * Called when the load's compile ended with no failed read, whatever it
    * found. `fromContract`: it read `contract` alone, so its result, a
    * failure included, is the version's own. Not called by a load that
    * stopped before it compiled.
    */
   onCompiled?: (fromContract: boolean) => void;
}

/**
 * A contract in both forms, as the load that captured it returns it and a
 * host keeps it at its `contractLocation`: the generated `contracts.malloy`
 * and the machine form.
 */
export interface ContractForms {
   contractsMalloy: string;
   /** The {@link VersionContract}, opaque to a host. */
   schema: { [key: string]: unknown };
}

/** `contract` in both forms. */
export function contractForms(contract: VersionContract): ContractForms {
   return {
      contractsMalloy: contractsMalloyText(contract),
      schema: { ...contract },
   };
}

/**
 * The machine form a host's stored {@link ContractForms} holds, decoded
 * input by input ({@link decodeContractInputs}), or
 * {@link ContractUnreadableError} when it holds none this release reads.
 */
export function decodeContractForms(raw: unknown): DecodedContract {
   if (!isRecord(raw) || !("schema" in raw)) {
      throw new ContractUnreadableError(
         "The contract is unreadable: it is not an object with a `schema` (the machine form)",
      );
   }
   return decodeContractInputs(raw.schema);
}
