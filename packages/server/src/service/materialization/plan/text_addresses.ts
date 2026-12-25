// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Each planned table's text address (`publisher-stored/1`,
 * service/address/stored_address.ts): the address every plan, build, bind
 * and serve path keys its table by (plan/addressing.ts).
 *
 * Per table, the plan supplies what only the plan knows: which compiled
 * source its build reads (for the upstream fold) and which definition its
 * text is, its table fold, and the readings of its upstream tables. The
 * package supplies the rest ({@link StoredAddressPort}).
 */

import { redactSecrets } from "../../../redaction";
import { isPseudoColumn } from "../../inputs/contract";
import {
   materializeContent,
   type MaterializeContent,
} from "../../address/annotation_key_classes";
import {
   sourceColumnReads,
   type SourceColumnRead,
} from "../../address/source_column_reads";
import {
   storedTextAddress,
   storedTextKey,
   upstreamFold,
   type UpstreamColumns,
} from "../../address/stored_address";
import { ColumnReads } from "../../model/ir/column_reads";
import { parseSourceID } from "../../core/source_identity";
import { SourceMap } from "../text/source_map";
import type {
   PackageFileData,
   StoredAddressPort,
   StoredTextData,
   StoredTexts,
} from "../domain/plan_input";
import type {
   PersistedQueryName,
   PersistedViewName,
} from "../domain/package_plan";
import { columnNamed } from "../domain/column_diff";
import { readsOriginals, type TablePlan } from "../domain/table_plans";
import { isFailedRead } from "../domain/types";
import {
   sqlOutputColumns,
   type UpstreamSchemaReadings,
   upstreamTableKey,
} from "../domain/upstream_schemas";

/** What one planned table's build reads, from its model's compile. */
export interface AddressReads {
   reads: readonly SourceColumnRead[];
   /**
    * The named source a query source's query reads, an input written in
    * place followed to the source it refines (`SourceMap.queryInputSourceID`),
    * by name: its text must be among the table's ancestors.
    */
   input?: string;
   /**
    * Each `.sql()` read's whole output, the dialect it is spelled in and its
    * SQL, by its handle.
    */
   sqlOutputs: Record<
      string,
      { columns: UpstreamColumns; dialect?: string; selectStr?: string }
   >;
   /**
    * The columns of each table read whole (`all`), as the compile has them, by
    * the read's place in `reads`: a catalog may hide one.
    */
   tableColumns?: Record<number, readonly string[]>;
}

/** Which compiled source a table's build reads, and which definition its text is. */
interface Declared {
   /** The compiled source (or named query) the build reads. */
   reads: string;
   /** The definition its text is, by its name in its file. */
   text: string;
   rollup?: { grain: string[]; measures: string[] };
   /** A `#(materialize)` source's annotation content keys, canonical. */
   materialize?: MaterializeContent;
   /** A persisted view's source and view, by name. */
   view?: { source: string; view: string };
}

function declaredOf(
   sourceID: string,
   table: TablePlan,
   names: {
      persistedViews: Readonly<Record<string, PersistedViewName>>;
      persistedQueries: Readonly<Record<string, PersistedQueryName>>;
   },
): Declared | undefined {
   switch (table.kind) {
      case "materialize":
      case "pair": {
         const { inline, pairBlocks } = table.materialize;
         const content = materializeContent({
            inline,
            lanes: pairBlocks?.blocks.map((b) =>
               [b.join, ...(b.hops ?? []).map((h) => h.join)].join("."),
            ),
         });
         return {
            reads: table.materialize.sourceName,
            text: table.materialize.sourceName,
            ...(content ? { materialize: content } : {}),
         };
      }
      case "rollup":
         return {
            reads: table.rollup.baseSourceName,
            text: table.rollup.baseSourceName,
            rollup: {
               grain: [...table.rollup.grainDimensions].sort(),
               measures: table.rollup.measures.map((m) => m.name).sort(),
            },
         };
      default: {
         const view = names.persistedViews[sourceID];
         if (view) {
            return {
               reads: view.sourceName,
               text: `${view.sourceName}.${view.viewName}`,
               view: { source: view.sourceName, view: view.viewName },
            };
         }
         const query = names.persistedQueries[sourceID];
         if (query) return { reads: query.queryName, text: query.queryName };
         const name = parseSourceID(table.source.sourceID)?.name;
         return name === undefined ? undefined : { reads: name, text: name };
      }
   }
}

/** Every object under `value` (cycle-safe), for a `.sql()` read's struct. */
function* objectsOf(
   value: unknown,
   seen = new Set<object>(),
): Generator<Record<string, unknown>> {
   if (!value || typeof value !== "object" || seen.has(value)) return;
   seen.add(value);
   if (Array.isArray(value)) {
      for (const v of value) yield* objectsOf(v, seen);
      return;
   }
   const obj = value as Record<string, unknown>;
   yield obj;
   for (const v of Object.values(obj)) yield* objectsOf(v, seen);
}

/**
 * A `.sql()` read's whole output as its compile records it: each column's
 * name and its type, `rawType` where Malloy kept the warehouse's own (read
 * at compile), else Malloy's type; the fold spells each through
 * `addressSpelling/1` in the read's dialect. The addressing design names the
 * whole output schema as the fold's input but not where its types come
 * from: this is that choice.
 */
function sqlOutputOf(
   source: unknown,
   handle: string,
):
   | { columns: UpstreamColumns; dialect?: string; selectStr?: string }
   | undefined {
   const name = handle.slice("sql:".length);
   for (const obj of objectsOf(source)) {
      if (obj.type !== "sql_select" || obj.name !== name) continue;
      return {
         ...sqlOutputColumns(obj),
         ...(typeof obj.selectStr === "string"
            ? { selectStr: obj.selectStr }
            : {}),
      };
   }
   return undefined;
}

/** The types of a table's own columns, as Malloy names them. */
const COLUMN_TYPES: ReadonlySet<unknown> = new Set([
   "string",
   "number",
   "boolean",
   "date",
   "timestamp",
   "timestamptz",
   "json",
   "sql native",
   "array",
   "record",
]);

/**
 * The columns of the table `read` names, from every struct of it that the
 * model holds, since a source may leave some out (`except:`).
 */
function tableColumnsOf(contents: unknown, read: SourceColumnRead): string[] {
   const names = new Set<string>();
   for (const obj of objectsOf(contents)) {
      if (
         obj.type !== "table" ||
         obj.tablePath !== read.handle ||
         obj.connection !== read.connectionName ||
         !Array.isArray(obj.fields)
      ) {
         continue;
      }
      for (const f of obj.fields as Record<string, unknown>[]) {
         if (
            typeof f?.name === "string" &&
            f.e === undefined &&
            COLUMN_TYPES.has(f.type)
         ) {
            names.add(f.name);
         }
      }
   }
   return [...names].sort();
}

/**
 * The parts of a compiled model the reads are read from: its definitions
 * and its source registry, plain data, never the compiled model itself.
 */
interface AddressReadsModel {
   readonly contents: Readonly<Record<string, unknown>>;
   readonly sourceRegistry?: Readonly<Record<string, unknown>>;
}

/**
 * Record, for each of `tables` not yet recorded whose build reads a source
 * of `model`, what that source reads ({@link AddressReads}).
 */
export function collectAddressReads(
   into: Record<string, AddressReads>,
   model: AddressReadsModel,
   plan: {
      tables: Readonly<Record<string, TablePlan>>;
      persistedViews: Readonly<Record<string, PersistedViewName>>;
      persistedQueries: Readonly<Record<string, PersistedQueryName>>;
   },
): void {
   const { contents } = model;
   for (const [sourceID, table] of Object.entries(plan.tables)) {
      if (into[sourceID]) continue;
      const declared = declaredOf(sourceID, table, plan);
      if (!declared || !(declared.reads in contents)) continue;
      const reads = sourceColumnReads(new ColumnReads(), model, declared.reads);
      const sqlOutputs: AddressReads["sqlOutputs"] = {};
      for (const read of reads) {
         if (read.kind !== "sql") continue;
         // A query names its input source (`query: q is raw -> …`) rather
         // than embedding it, so its `.sql()` read's struct is the model's.
         const output =
            sqlOutputOf(contents[declared.reads], read.handle) ??
            sqlOutputOf(contents, read.handle);
         if (output) sqlOutputs[read.handle] = output;
      }
      const tableColumns = Object.fromEntries(
         reads.flatMap((read, i) =>
            read.kind === "table" && read.columns === "all"
               ? [[i, tableColumnsOf(contents, read)]]
               : [],
         ),
      );
      const input = SourceMap.of(model).queryInputSourceID(sourceID);
      const inputName = input && parseSourceID(input)?.name;
      into[sourceID] = {
         reads,
         sqlOutputs,
         ...(Object.keys(tableColumns).length > 0 ? { tableColumns } : {}),
         ...(inputName ? { input: inputName } : {}),
      };
   }
}

/**
 * The tables `reads` names, each once: the package says which of them is
 * one of its files (`StoredAddressPort.packageFile`).
 */
export function packageFileCandidates(
   reads: Readonly<Record<string, AddressReads>>,
): { connectionName: string; handle: string }[] {
   const out = new Map<string, { connectionName: string; handle: string }>();
   for (const { reads: list } of Object.values(reads)) {
      for (const read of list) {
         if (read.kind !== "table") continue;
         out.set(JSON.stringify([read.connectionName, read.handle]), {
            connectionName: read.connectionName,
            handle: read.handle,
         });
      }
   }
   return [...out.values()];
}

/** What {@link textAddressesOf} reads besides the plan: the port's answers, settled. */
export interface StoredAddressInputs {
   port: Omit<StoredAddressPort, "connectionIdentity" | "packageFiles">;
   /** Each connection's `storedIdentity/1`, by name. */
   identities: Readonly<Record<string, string>>;
   /** The package files each read covers, by `[connection, handle]` JSON. */
   packageFiles: ReadonlyMap<string, readonly PackageFileData[]>;
}

/**
 * The package files `reads` covers, each once: a table read's own, and, for
 * a read on the package's sandbox that is not a table read, every file of
 * the version, since its SQL may name any of them; the version's id where
 * it stands for its files (past the caps, or no manifest kept).
 * Outside a published version such a read folds nothing: the path is in
 * its SQL, which the text hashes.
 */
function packageFilesRead(
   reads: readonly SourceColumnRead[],
   inputs: StoredAddressInputs,
): readonly PackageFileData[] | { versionId: string } {
   const { packageConnection, manifestFiles, foldVersionId } = inputs.port;
   const anyFile = reads.some(
      (read) =>
         read.kind !== "table" && read.connectionName === packageConnection,
   );
   const files = new Map<string, PackageFileData>();
   for (const read of reads) {
      for (const file of inputs.packageFiles.get(
         JSON.stringify([read.connectionName, read.handle]),
      ) ?? []) {
         files.set(JSON.stringify(file), file);
      }
   }
   if (foldVersionId !== undefined && (anyFile || files.size > 0)) {
      return { versionId: foldVersionId };
   }
   if (anyFile) {
      for (const file of manifestFiles ?? []) {
         files.set(JSON.stringify(file), file);
      }
   }
   return [...files.values()];
}

import type { Untextable } from "./addressing";

/**
 * The text of a view its source re-annotates through `include:` (`source: s2
 * is s include { #(materialize) public: v }`) but an ancestor declares: the
 * re-annotating source's own text, whose ancestors hold the view's body,
 * with the view's name. Undefined unless an ancestor of that text declares
 * a view of that name, so a view no text holds stays untextable.
 */
function inheritedViewText(
   modelPath: string,
   declared: Declared,
   texts: StoredTexts,
): (StoredTextData & { inheritedView: string }) | undefined {
   if (!declared.view) return undefined;
   const { source, view } = declared.view;
   const own = texts.get(storedTextKey(modelPath, source));
   if (!own) return undefined;
   const ancestors = new Set(own.ancestors.map(([name]) => name));
   const declares = [...texts.keys()].some((key) => {
      const [, name] = JSON.parse(key) as [string, string];
      const dot = name.lastIndexOf(".");
      return (
         dot > 0 &&
         name.slice(dot + 1) === view &&
         ancestors.has(name.slice(0, dot))
      );
   });
   return declares ? { ...own, kind: "view", inheritedView: view } : undefined;
}

/** Each planned table's text address, or why it has none, by sourceID. */
export function textAddressesOf(
   plan: {
      tables: Readonly<Record<string, TablePlan>>;
      persistedViews?: Readonly<Record<string, PersistedViewName>>;
      persistedQueries?: Readonly<Record<string, PersistedQueryName>>;
      tableFolds?: Readonly<Record<string, string>>;
      upstreamSchemas?: UpstreamSchemaReadings;
      connectionTypes?: Readonly<Record<string, string>>;
      addressReads?: Readonly<Record<string, AddressReads>>;
   },
   inputs: StoredAddressInputs,
): Record<string, string | Untextable> {
   const out: Record<string, string | Untextable> = {};
   const names = {
      persistedViews: plan.persistedViews ?? {},
      persistedQueries: plan.persistedQueries ?? {},
   };
   for (const [sourceID, table] of Object.entries(plan.tables)) {
      const declared = declaredOf(sourceID, table, names);
      const connectionName = table.source.connectionName;
      const identity = inputs.identities[connectionName];
      const text: (StoredTextData & { inheritedView?: string }) | undefined =
         declared && table.modelPath !== undefined
            ? (inputs.port.texts.get(
                 storedTextKey(table.modelPath, declared.text),
              ) ??
              inheritedViewText(table.modelPath, declared, inputs.port.texts))
            : undefined;
      if (!declared || !text) {
         out[sourceID] = { untextable: "its declaration's text was not read" };
         continue;
      }
      if (identity === undefined) {
         out[sourceID] = {
            untextable: `connection ${connectionName} did not resolve`,
         };
         continue;
      }
      const reads = plan.addressReads?.[sourceID];
      // What its build reads was not recorded: no address with an empty
      // upstream fold.
      if (!reads) {
         out[sourceID] = { untextable: "what its build reads was not read" };
         continue;
      }
      // A virtual() handle names no relation until a run maps it: there is
      // nothing to key, as the stored address refuses it.
      const virtual = reads.reads.find((read) => read.kind === "virtual");
      if (virtual) {
         out[sourceID] = {
            untextable: `it reads virtual() source ${virtual.handle} on connection ${virtual.connectionName}, which cannot be keyed`,
         };
         continue;
      }
      // The compiled query's input, however it was written, must be in the
      // text the address hashes: never an address that misses its parent.
      if (
         reads.input !== undefined &&
         !text.ancestors.some(([name]) => name === reads.input)
      ) {
         out[sourceID] = {
            untextable: `its query's input ${reads.input} is not among its text's ancestors`,
         };
         continue;
      }
      // A `.sql()` read's output is known at compile: one not recorded is
      // never folded as unread.
      const unrecorded = reads.reads.find(
         (read) => read.kind === "sql" && !reads.sqlOutputs[read.handle],
      );
      if (unrecorded) {
         out[sourceID] = {
            untextable: `the output of its read ${unrecorded.handle} was not recorded`,
         };
         continue;
      }
      const readingOf = ({ connectionName, handle }: SourceColumnRead) =>
         plan.upstreamSchemas?.[
            upstreamTableKey({ connectionName, table: handle })
         ];
      // A table whose catalog read failed has no columns to fold: its
      // address is not known until a read succeeds (`upstream_unread`
      // refuses it), never one folded over the failure.
      const failed = reads.reads.find((read) => {
         if (read.kind !== "table") return false;
         const reading = readingOf(read);
         return (
            reading !== undefined &&
            "unread" in reading &&
            isFailedRead(reading.unread)
         );
      });
      if (failed) {
         out[sourceID] = {
            untextable: `the columns of "${failed.handle}" on connection ${failed.connectionName}, which its build reads, could not be read`,
         };
         continue;
      }
      // A column that the catalog hides would be left out of the fold, and a
      // change of its type would move no address.
      const hidden = reads.reads.flatMap((read, i) => {
         const reading = read.kind === "table" ? readingOf(read) : undefined;
         if (!reading || !("columns" in reading)) return [];
         const names =
            read.columns === "all"
               ? (reads.tableColumns?.[i] ?? [])
               : read.columns;
         return names
            .filter(
               (name) =>
                  !isPseudoColumn(reading.dialect, name) &&
                  !columnNamed(reading.columns, name),
            )
            .map((column) => ({ read, column }));
      })[0];
      if (hidden) {
         out[sourceID] = {
            untextable: `the type of column ${hidden.column} of "${redactSecrets(hidden.read.handle)}" on connection ${hidden.read.connectionName}, which its build reads, is not in the database's catalog`,
         };
         continue;
      }
      const upstream = upstreamFold(reads.reads, (read) => {
         if (read.kind === "sql") {
            return reads.sqlOutputs[read.handle];
         }
         const reading = readingOf(read);
         return reading && "columns" in reading
            ? { columns: reading.columns, dialect: reading.dialect }
            : undefined;
      });
      const files = packageFilesRead(reads.reads, inputs);
      out[sourceID] = storedTextAddress({
         environmentName: inputs.port.environmentName,
         packageName: inputs.port.packageName,
         connectionName,
         connectionIdentity: identity,
         dialect: plan.connectionTypes?.[connectionName] ?? "",
         text: {
            ...text,
            ...(declared.rollup
               ? { kind: "rollup" as const, rollup: declared.rollup }
               : {}),
            ...(declared.materialize
               ? { materialize: declared.materialize }
               : {}),
         },
         tableFold: plan.tableFolds?.[sourceID],
         upstream,
         ...(readsOriginals(table) ? { readsOriginals: true as const } : {}),
         ...("versionId" in files
            ? { versionId: files.versionId }
            : files.length > 0
              ? { packageFiles: files }
              : {}),
      });
   }
   return out;
}
