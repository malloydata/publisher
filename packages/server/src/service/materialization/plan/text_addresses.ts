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

import {
   objectsOf,
   tableColumnsOf,
   untypedRead,
   untypedText,
} from "../../inputs/untyped_reads";
import {
   materializeContent,
   type MaterializeContent,
} from "../../address/annotation_key_classes";
import {
   sourceColumnReads,
   type SourceColumnRead,
} from "../../address/source_column_reads";
import {
   storedTextKey,
   type UpstreamColumns,
} from "../../address/stored_address";
import {
   storedAddressOfFacts,
   type StoredTableFacts,
} from "../../address/stored_facts";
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
import { readsOriginals, type TablePlan } from "../domain/table_plans";
import {
   isUnreadTable,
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
   inputs: Omit<StoredAddressInputs, "identities">,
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

import { askedTablesOf, type Untextable } from "./addressing";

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

/** The columns of `columns` that `read` reads. */
function columnsRead(
   read: SourceColumnRead,
   columns: UpstreamColumns,
): UpstreamColumns {
   if (read.columns === "all") return columns;
   const wanted = new Set(read.columns);
   return columns.filter((c) => wanted.has(c.name));
}

/** What the facts of a plan's tables are read from. */
interface FactsPlan {
   tables: Readonly<Record<string, TablePlan>>;
   persistedViews?: Readonly<Record<string, PersistedViewName>>;
   persistedQueries?: Readonly<Record<string, PersistedQueryName>>;
   /**
    * Absent: the plan was made with no reader, and no table counts as
    * unread. A plan over a contract that holds no reading gives `{}`.
    */
   upstreamSchemas?: UpstreamSchemaReadings;
   addressReads?: Readonly<Record<string, AddressReads>>;
}

/**
 * What each planned table's address reads but its connection's identity and
 * its table fold, by sourceID, or why the table has no address.
 */
export function storedTableFactsOf(
   plan: FactsPlan,
   inputs: Omit<StoredAddressInputs, "identities">,
): Record<string, StoredTableFacts | Untextable> {
   const names = {
      persistedViews: plan.persistedViews ?? {},
      persistedQueries: plan.persistedQueries ?? {},
   };
   const asked = new Set(
      Object.entries(plan.tables).flatMap(([id, { source }]) =>
         askedTablesOf(
            source,
            plan.addressReads?.[id],
            inputs.port.keepsUntyped,
         ).map(upstreamTableKey),
      ),
   );
   return Object.fromEntries(
      Object.entries(plan.tables).map(([sourceID, table]) => [
         sourceID,
         tableFactsOf(table, declaredOf(sourceID, table, names), {
            reads: plan.addressReads?.[sourceID],
            asked,
            upstreamSchemas: plan.upstreamSchemas,
            inputs,
         }),
      ]),
   );
}

/** Told before anything else that is wrong with the table. */
const NO_TEXT: Untextable = {
   untextable: "its declaration's text was not read",
};

/** {@link storedTableFactsOf} for one table, declared as `declared`. */
function tableFactsOf(
   table: TablePlan,
   declared: Declared | undefined,
   {
      reads,
      asked,
      upstreamSchemas,
      inputs,
   }: {
      reads: AddressReads | undefined;
      /** The keys of the tables that the whole plan asks for. */
      asked: ReadonlySet<string>;
      upstreamSchemas: UpstreamSchemaReadings | undefined;
      inputs: Omit<StoredAddressInputs, "identities">;
   },
): StoredTableFacts | Untextable {
   const { texts } = inputs.port;
   const text: (StoredTextData & { inheritedView?: string }) | undefined =
      declared && table.modelPath !== undefined
         ? (texts.get(storedTextKey(table.modelPath, declared.text)) ??
           inheritedViewText(table.modelPath, declared, texts))
         : undefined;
   if (!declared || !text) {
      return NO_TEXT;
   }
   // A definition its text names but does not hold: it has no address.
   if (text.unresolved?.length) {
      return {
         untextable: `its text reads ${text.unresolved.join(", ")}, which no file it imports was found to export`,
      };
   }
   // What its build reads was not recorded: no address with an empty
   // upstream fold.
   if (!reads) return { untextable: "what its build reads was not read" };
   // A virtual() handle names no relation until a run maps it: there is
   // nothing to key, as the stored address refuses it.
   const virtual = reads.reads.find((read) => read.kind === "virtual");
   if (virtual) {
      return {
         untextable: `it reads virtual() source ${virtual.handle} on connection ${virtual.connectionName}, which cannot be keyed`,
      };
   }
   // The compiled query's input, however it was written, must be in the
   // text the address hashes: never an address that misses its parent.
   if (
      reads.input !== undefined &&
      !text.ancestors.some(([name]) => name === reads.input)
   ) {
      return {
         untextable: `its query's input ${reads.input} is not among its text's ancestors`,
      };
   }
   // A `.sql()` read's output is known at compile: one not recorded is
   // never folded as unread.
   const unrecorded = reads.reads.find(
      (read) => read.kind === "sql" && !reads.sqlOutputs[read.handle],
   );
   if (unrecorded) {
      return {
         untextable: `the output of its read ${unrecorded.handle} was not recorded`,
      };
   }
   const readingOf = (read: SourceColumnRead) =>
      upstreamSchemas?.[
         upstreamTableKey({
            connectionName: read.connectionName,
            table: read.handle,
         })
      ];
   // A table whose catalog read failed, or was not made, has no columns to
   // fold: its address is not known until a read succeeds
   // (`upstream_unread` refuses it), never one folded over the failure.
   const failed = reads.reads.find((read) => {
      if (read.kind !== "table" || !upstreamSchemas) return false;
      const { connectionName, handle: table } = read;
      const key = upstreamTableKey({ connectionName, table });
      // A version from before 0.31.0 keeps the address it has.
      return (
         (asked.has(key) || key in upstreamSchemas) &&
         isUnreadTable(
            { connectionName, table },
            upstreamSchemas,
            inputs.packageFiles,
         )
      );
   });
   if (failed) {
      return {
         untextable: `the columns of "${failed.handle}" on connection ${failed.connectionName}, which its build reads, could not be read`,
      };
   }
   // A package's file needs no types: its address holds the file.
   for (const [i, read] of reads.reads.entries()) {
      const file = JSON.stringify([read.connectionName, read.handle]);
      if (
         read.kind !== "table" ||
         inputs.port.keepsUntyped ||
         inputs.packageFiles.get(file)?.length
      ) {
         continue;
      }
      const found = untypedRead(
         read.columns,
         readingOf(read),
         reads.tableColumns?.[i],
      );
      if (!found) continue;
      const { connectionName, handle: table } = read;
      return {
         untextable: untypedText("the build", { connectionName, table }, found)
            .detail,
      };
   }
   const upstream = reads.reads.map((read) => {
      const reading =
         read.kind === "sql" ? reads.sqlOutputs[read.handle] : readingOf(read);
      if (!reading || !("columns" in reading)) return { read };
      const { columns, dialect } = reading;
      return {
         read,
         found: {
            columns: columnsRead(read, columns),
            ...(dialect !== undefined ? { dialect } : {}),
         },
      };
   });
   const files = packageFilesRead(reads.reads, inputs);
   return {
      connectionName: table.source.connectionName,
      text: {
         ...text,
         ...(declared.rollup
            ? { kind: "rollup" as const, rollup: declared.rollup }
            : {}),
         ...(declared.materialize ? { materialize: declared.materialize } : {}),
      },
      upstream,
      ...(readsOriginals(table) ? { readsOriginals: true as const } : {}),
      ...("versionId" in files
         ? { versionId: files.versionId }
         : files.length > 0
           ? { packageFiles: files }
           : {}),
   };
}

/** Each planned table's text address, or why it has none, by sourceID. */
export function textAddressesOf(
   plan: FactsPlan & {
      tableFolds?: Readonly<Record<string, string>>;
      connectionTypes?: Readonly<Record<string, string>>;
   },
   inputs: StoredAddressInputs,
): Record<string, string | Untextable> {
   const { environmentName, packageName } = inputs.port;
   const addressOf = (
      sourceID: string,
      facts: StoredTableFacts | Untextable,
   ): string | Untextable => {
      const { untextable } = facts as Partial<Untextable>;
      if (untextable === NO_TEXT.untextable) return NO_TEXT;
      const { connectionName } = plan.tables[sourceID].source;
      const connectionIdentity = inputs.identities[connectionName];
      if (connectionIdentity === undefined) {
         return { untextable: `connection ${connectionName} did not resolve` };
      }
      if ("untextable" in facts) return facts;
      return storedAddressOfFacts(facts, {
         environmentName,
         packageName,
         connectionIdentity,
         dialect: plan.connectionTypes?.[connectionName] ?? "",
         tableFold: plan.tableFolds?.[sourceID],
      });
   };
   return Object.fromEntries(
      Object.entries(storedTableFactsOf(plan, inputs)).map(
         ([sourceID, facts]) => [sourceID, addressOf(sourceID, facts)],
      ),
   );
}
