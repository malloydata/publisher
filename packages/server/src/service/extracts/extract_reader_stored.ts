// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored source over an extract's reader fails the load
 * (`extract-reader-stored`), a declaration finding of the extracts contract
 * (docs/extracts.md): `<file>:<line>: [extract-reader-stored] <name> stores
 * a table over <reader>, which reads the extract into <target>: …`.
 *
 * An extract's table is the only answer its readers get. A stored table
 * over one of them would be a second, older copy of the extract's rows,
 * which an extract's refresh would not rebuild.
 *
 * What counts as reading the extract depends on what is stored:
 *
 * - `#(materialize)` (with or without `storage=`), a v1 `#@ persist`
 *   source, and a `#(rollup)` or `#@ preaggregate` store a source, whose
 *   whole compiled definition is read: its own table, every join at any
 *   depth (a rollup's join basis included), and the source a query-derived
 *   source is built over, all of which Malloy inlines.
 * - a persisted view or named query stores what its own query reads, so only
 *   its build SQL is read: a view of a source that joins a reader, whose
 *   query never uses the join, stores none of the extract's rows. When its
 *   SQL cannot be had, the whole definition is read, failing closed.
 *
 * A source reads an extract when that text names a bound physical table.
 *
 * Pure.
 */

import { identifier, stringLiteral } from "../malloy_text";
import type { ExtractFinding } from "./extract_scan";

/** The finding a stored source over an extract's reader fails the load with. */
export const EXTRACT_READER_STORED = "extract-reader-stored";

/** One table the plan holds or refused, as the finding reads it. */
export interface StoredSubject {
   /** The name its author wrote: the source, view or query. */
   name: string;
   modelPath: string;
   /** Its declaration's line, 0-based, when known. */
   line?: number;
   /**
    * Where it is declared in its model, when `line` is not given: a
    * definition, or a field of one (a view), whose line the finding names.
    */
   declaredAt?: { name: string; field?: string };
   /** The plan's origin for it (`materialize`, `persist`, `rollup`, `view`, `query`, …). */
   origin?: string;
   /** The model-level definitions it is built over, by name. */
   definitions: readonly string[];
   /** A view's or named query's own build SQL; read alone when present. */
   ownSql?: string;
   /** For a view or a named query, the Malloy text whose SQL is its own (`run: s -> v`). */
   ownQuery?: string;
   /** The plan's own record of it. */
   record: unknown;
}

/** One bound extract table: the target it binds (`credible.orders`). */
export type BoundExtracts = ReadonlyMap<string, string>;

const OWN_QUERY_ORIGINS = new Set(["view", "query"]);

/**
 * The reader `physical` is read through in `contents`: a source whose own
 * table it is, else the target's `.table()`.
 */
function readerOf(
   contents: Readonly<Record<string, unknown>>,
   physical: string,
   target: string,
): string {
   const own = Object.entries(contents)
      .filter(([, def]) => {
         const tablePath = (def as { tablePath?: unknown } | null)?.tablePath;
         return (
            typeof tablePath === "string" &&
            tablePath.toLowerCase().includes(physical)
         );
      })
      .map(([name]) => name)
      .sort();
   if (own.length > 0) return own[0];
   const [connection, ...name] = target.split(".");
   return `${identifier(connection)}.table(${stringLiteral(name.join("."))})`;
}

/** The 0-based line a definition, or a field of one, is declared at. */
function declaredLine(
   contents: Readonly<Record<string, unknown>>,
   at: { name: string; field?: string } | undefined,
): number | undefined {
   if (!at) return undefined;
   type Located = { location?: { range?: { start?: { line?: unknown } } } };
   const lineOf = (def: unknown): number | undefined => {
      const line = (def as Located | undefined)?.location?.range?.start?.line;
      return typeof line === "number" ? line : undefined;
   };
   const definition = contents[at.name] as
      | (Located & { fields?: (Located & { name?: string; as?: string })[] })
      | undefined;
   const field = at.field
      ? definition?.fields?.find((f) => (f.as ?? f.name) === at.field)
      : undefined;
   return lineOf(field) ?? lineOf(definition);
}

/**
 * One finding per subject that stores a reader: `bound` maps each bound
 * physical table (lower case) to the target it binds, `contentsOf` a
 * model's compiled definitions.
 */
export function extractReaderStoredFindings(
   subjects: readonly StoredSubject[],
   contentsOf: (modelPath: string) => Record<string, unknown> | undefined,
   bound: BoundExtracts,
): ExtractFinding[] {
   if (bound.size === 0) return [];
   const findings: ExtractFinding[] = [];
   const seen = new Set<string>();
   for (const subject of subjects) {
      const contents = contentsOf(subject.modelPath) ?? {};
      const ownOnly =
         OWN_QUERY_ORIGINS.has(subject.origin ?? "") &&
         subject.ownSql !== undefined;
      const text = (
         ownOnly
            ? subject.ownSql!
            : [
                 JSON.stringify(subject.record ?? null),
                 ...subject.definitions.map((n) =>
                    JSON.stringify(contents[n] ?? null),
                 ),
              ].join("\n")
      ).toLowerCase();
      const read = [...bound.entries()]
         .filter(([physical]) => text.includes(physical))
         .sort(([, a], [, b]) => (a < b ? -1 : a > b ? 1 : 0));
      if (read.length === 0) continue;
      const key = `${subject.modelPath}\u0000${subject.name}`;
      if (seen.has(key)) continue;
      seen.add(key);
      const [physical, target] = read[0];
      const reader = readerOf(contents, physical, target);
      const line = subject.line ?? declaredLine(contents, subject.declaredAt);
      findings.push({
         code: EXTRACT_READER_STORED,
         modelPath: subject.modelPath,
         ...(line !== undefined ? { line } : {}),
         message:
            `${subject.name} stores a table over ${reader}, which reads the extract into ${target}: ` +
            `an extract's refresh would not rebuild it. Read ${reader} live, or store over the extract query's own source`,
      });
   }
   return findings;
}
