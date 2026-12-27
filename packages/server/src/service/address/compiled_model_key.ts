// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The keys of saved compiled models. A key covers everything a compile reads,
 * so equal keys mean equal output, in any package, version or environment.
 *
 * | Key | What is hashed |
 * |-----|----------------|
 * | `publisher-compiled-model/1` | what one compile reads ({@link AuthorModelInput}, {@link WrittenModelInput}) |
 * | `publisher-compiled-version/1` | a version's content hash and inputs hash, and the output number |
 * | `publisher-compile-inputs/1` | every schema a version's compiles were given |
 * | `publisher-served-revision/1` | a version's key and what is bound to it |
 *
 * Not hashed: the environment, the package, the version number, credentials,
 * a stored table's real name, and times. The **output number** stands for the
 * release's own part in the output: a release that compiles the same input to
 * something else raises it.
 *
 * Objects are hashed whole. A field added to an input is therefore in its key
 * until {@link NOT_READ_BY_A_COMPILE} lists it.
 */

import { canonicalJson, digest } from "./digest";

/** A table or SQL text a compile reads, with the columns it was given. */
export type CompileInput = {
   connection: string;
   dialect: string;
   /** The columns, in order, as the compile was given them. Null: none could be read. */
   schema: readonly unknown[] | null;
} & (
   | { kind: "table"; /** The table's fixed name. */ name: string }
   | { kind: "sql"; sql: string }
);

/** What a compile of an author's text reads: a model file, a notebook cell, a report tile. */
export interface AuthorModelInput {
   kind: "author";
   /** The file's path in its package. */
   path: string;
   /** The text's `sha256Hex`. */
   textHash: string;
   /**
    * The key of the model the text extends: a notebook cell's is the model of
    * the cells before it, a report tile's is its report. Null: a file, which
    * extends none.
    */
   over: string | null;
   /** The files it imports itself, each with its model's key. Null: no such file. */
   imports: readonly { path: string; key: string | null }[];
   /** What the text reads itself. An import's key covers what the import reads. */
   inputs: readonly CompileInput[];
   /** The names of the connections the compile may use. */
   connections: readonly string[];
   /** The style files, each with its `sha256Hex`. Null: it could not be read. */
   styles: readonly { path: string; hash: string | null }[];
   /** Whether the package limits what can be queried. */
   queriesLimited: boolean;
   outputNumber: number;
}

/**
 * What a compile of a text Publisher writes from a base model reads. The key
 * needs the base model's key, never its text.
 */
export interface WrittenModelInput {
   /** `form`: the base file over stored tables. The others: the small model that reads one. */
   kind: "form" | "rollup" | "view" | "query";
   baseKey: string;
   /**
    * The bindings of the stored tables the text reads. Their `sourceIDs` hold
    * file URLs, so they must come from a compile under one fixed root, the same
    * for every version. Under a version's own folder each version gets a key of
    * its own, and shares no save, with no error.
    */
   storedTables: readonly object[];
   /** Which block of joins the text is written for. */
   block: number;
   outputNumber: number;
}

/**
 * The fields of a binding no compile reads: the table's real name, and what
 * says how fresh it is.
 */
const NOT_READ_BY_A_COMPILE: ReadonlySet<string> = new Set([
   "tablePath",
   "freshAsOf",
   "freshnessWindowSeconds",
   "freshnessFallback",
   "freshnessMaxSeconds",
   "storeFailureFallback",
]);

/** `items` as a set: in one order, whichever order the caller has them in. */
function unordered(items: readonly unknown[]): string[] {
   return items.map(canonicalJson).sort();
}

function readByACompile(storedTable: object): object {
   return Object.fromEntries(
      Object.entries(storedTable).filter(
         ([field]) => !NOT_READ_BY_A_COMPILE.has(field),
      ),
   );
}

/** The key of one compiled model. */
export function compiledModelKey(
   input: AuthorModelInput | WrittenModelInput,
): string {
   const scheme = "publisher-compiled-model/1";
   if (input.kind === "author") {
      return digest([
         scheme,
         {
            ...input,
            imports: unordered(input.imports),
            inputs: unordered(input.inputs),
            connections: unordered(input.connections),
            styles: unordered(input.styles),
         },
      ]);
   }
   return digest([
      scheme,
      {
         ...input,
         storedTables: unordered(input.storedTables.map(readByACompile)),
      },
   ]);
}

/** The inputs hash of a version: every schema its compiles were given. */
export function compileInputsHash(inputs: readonly CompileInput[]): string {
   return digest(["publisher-compile-inputs/1", unordered(inputs)]);
}

/** The key of a version's own file, which lists its saved models. */
export function compiledVersionKey(version: {
   contentHash: string;
   inputsHash: string;
   outputNumber: number;
}): string {
   return digest(["publisher-compiled-version/1", { ...version }]);
}

/**
 * Which load answers: the same after a restart, another when the version's
 * content, its inputs or its stored tables change. `bound` is the bound
 * manifest's digest or, for tables with no manifest, the binding itself. Null:
 * nothing is bound.
 */
export function servedRevisionKey(
   versionKey: string,
   bound: { manifestDigest: string } | { binding: unknown } | null,
): string {
   return digest(["publisher-served-revision/1", versionKey, bound]);
}
