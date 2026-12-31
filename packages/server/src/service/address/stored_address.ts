// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table's text address, `publisher-stored/1`
 * (docs/addressing-design.md §1.1): the sha256, in 64 lowercase hex
 * characters, of a canonical JSON preimage of what the table's rows are made
 * of, and nothing read from the SQL a release emits or from how it spells a
 * type.
 *
 * | Input | What is hashed |
 * |-------|----------------|
 * | scheme | `publisher-stored/1` |
 * | environment and package | their names (D2: no sharing across packages) |
 * | connection | its name and its stored identity (`storedIdentity/1`) |
 * | text | the declaration's body without its name, each ancestor's `[name, text]`, the import renames, the `given:` declarations read, the compiler flags; which definition each name stands for, only when those alone do not say; for a rollup, its grain and measures; the annotation's content keys, canonical (annotation_key_classes.ts) |
 * | table fold | `name=` where a same-build source names another table |
 * | upstream fold | each upstream column the source reads, its type spelled by `addressSpelling/1` |
 * | package files | a file inside a published version: path, size and sha256, and every file of the version for a `.sql()` or `%{}` read on the package's sandbox; else its path; past the caps, the version id |
 * | reads originals | only when its build reads the original data in place of another stored source's table, for a time zone |
 * | dialect epoch | only when not the default |
 *
 * Not hashed: the Malloy version, the emitted SQL, the package version (but
 * past the caps), credentials and the principal, and annotations that define
 * no content.
 *
 * A leaf: it imports only its own module. Its caller gathers each input.
 * Computed, not used yet: the plan carries it beside today's address, and
 * the flip makes it the address.
 */

import { addressSpelling } from "./address_spelling";
import type { MaterializeContent } from "./annotation_key_classes";
import { digest } from "./digest";
import type { SourceColumnRead } from "./source_column_reads";

export const STORED_ADDRESS_SCHEME = "publisher-stored/1";

/** A definition's text, keyed by its file and name (a view's as `<source>.<view>`). */
export function storedTextKey(modelPath: string, name: string): string {
   return JSON.stringify([modelPath, name]);
}

/**
 * Each dialect's address epoch, bumped when a Malloy, driver or Publisher
 * change alters what a build writes on it (§2). Frozen: a bump is a new
 * entry here, never an edit elsewhere. An epoch is hashed only when it is
 * not the default (absent). The first entry must settle how a `publisher` proxy is
 * planned: a bind and a run know it as `publisher`, and its host knows the
 * connection that it stands for by its own type.
 */
export const DIALECT_EPOCHS: Readonly<Record<string, number>> = Object.freeze(
   {},
);

/** The text a table's rows are defined by. */
export interface StoredText {
   kind: "source" | "query" | "view" | "rollup";
   /** The declaration's canonical text without its own name. */
   body: string;
   /** Each ancestor, `[name, canonical text]`. */
   ancestors: readonly (readonly [string, string])[];
   aliases: readonly string[];
   givens: readonly string[];
   flags: readonly string[];
   /**
    * Which definition each name the texts read stands for, only when the
    * texts and the renames alone do not say: two definitions share a name,
    * or one name is read as two.
    */
   links?: readonly unknown[];
   /** A rollup's grain and measures, canonical. */
   rollup?: { grain: readonly string[]; measures: readonly string[] };
   /** A `#(materialize)` annotation's content keys, canonical (`materializeContent`). */
   materialize?: MaterializeContent;
   /**
    * A view the source re-annotates through `include:` but an ancestor
    * declares, by its name: the text is the re-annotating source's, whose
    * ancestors hold the view's body.
    */
   inheritedView?: string;
}

/** One upstream input's columns as the fold reads them: `[name, native type]`. */
export type UpstreamColumns = readonly { name: string; nativeType: string }[];

/** What a package file a source reads is hashed as. */
export type PackageFileInput =
   | { path: string; size: number; sha256: string }
   | { path: string; refused: true }
   /** A read of a published version no file of its manifest matches: the version's id. */
   | { path: string; versionId: string }
   | { path: string };

export interface StoredAddressInput {
   environmentName: string;
   packageName: string;
   connectionName: string;
   /** The connection's `storedIdentity/1`. */
   connectionIdentity: string;
   /** The dialect, for its epoch. */
   dialect: string;
   text: StoredText;
   tableFold?: string;
   /** The upstream fold ({@link upstreamFold}). */
   upstream: readonly unknown[];
   /** The package files it reads; absent, none. */
   packageFiles?: readonly PackageFileInput[];
   /** Its build reads the original data, not a stored table (`MaterializePlan.readsOriginals`). */
   readsOriginals?: true;
   /** Folded in place of the files' hashes when they exceed the caps (D6). */
   versionId?: string;
}

/**
 * The upstream fold of `reads` (`sourceColumnReads`): each input's columns
 * the source reads, every column for `all`, each type through
 * `addressSpelling/1`, sorted. `columnsOf` answers an input's columns as
 * read (a table's from the catalog, a `.sql()` read's whole output), or
 * undefined when unread, which folds as unread.
 */
export function upstreamFold(
   reads: readonly SourceColumnRead[],
   columnsOf: (
      read: SourceColumnRead,
   ) => { columns: UpstreamColumns; dialect?: string } | undefined,
): unknown[] {
   return reads.map((read) => {
      const found = columnsOf(read);
      const head = [read.connectionName, read.kind, read.handle];
      if (!found) return [...head, "unread"];
      const wanted = read.columns === "all" ? undefined : new Set(read.columns);
      const columns = found.columns
         .filter((c) => wanted === undefined || wanted.has(c.name))
         .map((c) => [c.name, addressSpelling(c.nativeType, found.dialect)])
         .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
      return [...head, columns];
   });
}

/** `input`'s text address: 64 lowercase hex characters. */
export function storedTextAddress(
   input: StoredAddressInput,
   /** The dialect epochs: {@link DIALECT_EPOCHS}, but in a spec. */
   epochs: Readonly<Record<string, number>> = DIALECT_EPOCHS,
): string {
   const epoch = Object.hasOwn(epochs, input.dialect)
      ? epochs[input.dialect]
      : undefined;
   const preimage = [
      STORED_ADDRESS_SCHEME,
      ["package", input.environmentName, input.packageName],
      ["connection", input.connectionName, input.connectionIdentity],
      [
         "text",
         input.text.kind,
         input.text.body,
         input.text.ancestors.map(([name, text]) => [name, text]),
         input.text.aliases,
         input.text.givens,
         input.text.flags,
         ...(input.text.rollup
            ? [["rollup", input.text.rollup.grain, input.text.rollup.measures]]
            : []),
         ...(input.text.materialize
            ? [
                 [
                    "materialize",
                    [
                       ["inline", input.text.materialize.inline],
                       ...(input.text.materialize.lanes
                          ? [["lanes", input.text.materialize.lanes]]
                          : []),
                    ],
                 ],
              ]
            : []),
         ...(input.text.inheritedView !== undefined
            ? [["inherited view", input.text.inheritedView]]
            : []),
         ...(input.text.links ? [["links", input.text.links]] : []),
      ],
      ["upstream", input.upstream],
      ...(input.tableFold ? [["table", input.tableFold]] : []),
      ...(input.packageFiles?.length
         ? [
              [
                 "files",
                 [...input.packageFiles]
                    .map((f) =>
                       "sha256" in f
                          ? [f.path, f.size, f.sha256]
                          : "refused" in f
                            ? [f.path, "refused"]
                            : "versionId" in f
                              ? [f.path, "version", f.versionId]
                              : [f.path],
                    )
                    .sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0)),
              ],
           ]
         : []),
      ...(input.versionId !== undefined ? [["version", input.versionId]] : []),
      ...(input.readsOriginals ? [["reads", "originals"]] : []),
      ...(epoch !== undefined ? [["epoch", input.dialect, epoch]] : []),
   ];
   return digest(preimage as [string, ...unknown[]]);
}
