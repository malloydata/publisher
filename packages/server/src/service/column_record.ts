// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Malloy type of each column a published version's text reads, recorded
 * when it is published, and the type changes a later load finds against that
 * record (docs/schema-drift.md, section 10, "Collation and type changes").
 *
 * A change of Malloy type that still compiles (a string column that became a
 * number, read only in a `group_by:`) refuses the sources that read the
 * table, as `load-type-changed`; one on a column a gate (`#(access_filter)`,
 * `#(authorize)`) compares refuses the gated source as
 * `load-gate-compare-changed`. A database type change within one Malloy type
 * (an `INT` widened to `BIGINT`) is the same Malloy type, so it is no
 * change. A dropped column is not here: text that reads it stops compiling.
 */
import { loadFindingId, type LoadFinding } from "./load_findings";
import type { LoadContextForFindings } from "./load_refusals";
import { buildDerivationBaseMap } from "./query_text";
import {
   offsetAt,
   positionAt,
   statementAt,
   topLevelStatements,
} from "./refusal_text";

/** `connection:table` → column → Malloy type. */
export type ColumnRecord = Record<string, Record<string, string>>;

interface FieldLike {
   name?: unknown;
   type?: unknown;
   e?: unknown;
   join?: unknown;
   connection?: unknown;
   tablePath?: unknown;
   fields?: unknown;
}

/** Each table a struct reads (its own and its joins'), with its columns' Malloy types. */
function tablesOf(
   struct: FieldLike,
   into: Map<string, Record<string, string>> = new Map(),
): Map<string, Record<string, string>> {
   const fields = Array.isArray(struct.fields)
      ? (struct.fields as FieldLike[])
      : [];
   if (
      struct.type === "table" &&
      typeof struct.connection === "string" &&
      typeof struct.tablePath === "string"
   ) {
      const columns: Record<string, string> = {};
      for (const field of fields) {
         if (
            typeof field.name === "string" &&
            typeof field.type === "string" &&
            field.e === undefined &&
            field.join === undefined
         ) {
            columns[field.name] = field.type;
         }
      }
      into.set(`${struct.connection}:${struct.tablePath}`, columns);
   }
   for (const field of fields) {
      if (field.join !== undefined) tablesOf(field, into);
   }
   return into;
}

/** The sources a model declares or imports, by name. */
function sourcesOf(modelDef: unknown): [string, FieldLike][] {
   const contents = (modelDef as { contents?: Record<string, FieldLike> })
      ?.contents;
   return Object.entries(contents ?? {}).filter(
      ([, def]) => Array.isArray(def?.fields) && def.type !== "query",
   );
}

/** The record of every table the compiled models read. */
export function columnRecordOf(modelDefs: Iterable<unknown>): ColumnRecord {
   const record: ColumnRecord = {};
   for (const modelDef of modelDefs) {
      for (const [, source] of sourcesOf(modelDef)) {
         for (const [table, columns] of tablesOf(source)) {
            record[table] = { ...record[table], ...columns };
         }
      }
   }
   return record;
}

/**
 * A finding for each source of `modelPath` that reads a column whose Malloy
 * type changed since `record` was taken. `text` is the model's text, which
 * places each finding at its `source:` statement and reads its gates.
 */
export function typeChangeFindings(
   modelPath: string,
   modelDef: unknown,
   text: string | undefined,
   record: ColumnRecord,
   context: LoadContextForFindings,
): LoadFinding[] {
   const statements = text !== undefined ? topLevelStatements(text) : undefined;
   const bases = text !== undefined ? buildDerivationBaseMap(text) : undefined;
   /** Whether the text of `name`'s statement, or of a source it extends, names `column`. */
   const reads = (
      name: string,
      column: string,
      seen = new Set<string>(),
   ): boolean => {
      if (text === undefined || !statements) return true;
      if (seen.has(name)) return false;
      seen.add(name);
      const own = statements.find((st) => st.names.includes(name));
      if (
         own &&
         new RegExp(`(^|[^\\w])${escapeRegExp(column)}\\b`).test(
            text.slice(own.from, own.end),
         )
      ) {
         return true;
      }
      return [...(bases?.get(name) ?? [])].some((base) =>
         reads(base, column, seen),
      );
   };
   const findings: LoadFinding[] = [];
   for (const [name, source] of sourcesOf(modelDef)) {
      const declaredHere = (source as { location?: { url?: string } }).location
         ?.url;
      if (
         declaredHere !== undefined &&
         !decodeURI(declaredHere).endsWith(`/${modelPath}`)
      ) {
         continue;
      }
      const changed: {
         table: string;
         column: string;
         was: string;
         now: string;
      }[] = [];
      for (const [table, columns] of tablesOf(source)) {
         const recorded = record[table];
         if (!recorded) continue;
         for (const [column, now] of Object.entries(columns)) {
            const was = recorded[column];
            if (was !== undefined && was !== now && reads(name, column)) {
               changed.push({ table, column, was, now });
            }
         }
      }
      if (changed.length === 0) continue;
      const range = (
         source as {
            location?: {
               range?: { start?: { line: number; character: number } };
            };
         }
      ).location?.range?.start;
      const offset = text !== undefined && range ? offsetAt(text, range) : -1;
      const statement =
         statements && offset >= 0
            ? statementAt(statements, offset)
            : undefined;
      const head =
         text !== undefined && statement
            ? positionAt(text, statement.head)
            : range;
      const notes =
         text !== undefined && statement
            ? text.slice(statement.from, statement.head)
            : "";
      const gate = changed.find((c) =>
         gateNotes(notes).some((note) =>
            new RegExp(`(^|[^\\w.])${escapeRegExp(c.column)}\\b`).test(note),
         ),
      );
      const hit = gate ?? changed[0];
      const code = gate ? "load-gate-compare-changed" : "load-type-changed";
      const location = {
         file: modelPath,
         ...(head ? { line: head.line, character: head.character } : {}),
         sourceName: name,
      };
      const [connection, ...tableParts] = hit.table.split(":");
      findings.push({
         id: loadFindingId({
            environment: context.environment,
            package: context.package,
            versionId: context.versionId,
            scope: "source",
            code,
            subject: name,
            location,
         }),
         scope: "source",
         cause: "origin",
         code,
         severity: "error",
         message: gate
            ? `source ${name} in ${modelPath} is refused: its gate compares ${hit.column}, which changed type from ${hit.was} to ${hit.now}`
            : `source ${name} in ${modelPath} reads ${hit.column}, which changed type from ${hit.was} to ${hit.now}`,
         why: gate
            ? "A gate that compares another type may match what it did not when it was published, so the source is never served without it meaning what was published. Restore the column's type, or publish a version written for it; the next reload re-checks it."
            : "The published model's filters, measures and answers are typed by the old type. Restore the column's type, or publish a version written for it; the next reload re-checks it.",
         location,
         phase: "load",
         detectedAt: context.detectedAt,
         detail: {
            connection,
            table: tableParts.join(":"),
            tableColumn: hit.column,
         },
      });
   }
   return findings;
}

/** The gate notes (`#(access_filter)`, `#(authorize)`) among a statement's annotations. */
function gateNotes(notes: string): string[] {
   return notes
      .split("\n")
      .filter((line) => /^\s*#\((access_filter|authorize)\)/.test(line));
}

function escapeRegExp(text: string): string {
   return text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}
