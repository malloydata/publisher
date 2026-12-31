// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The keys of saved compiled models. A key covers everything a compile reads,
 * so equal keys mean equal output, in any package, version or environment.
 *
 * | Key | What is hashed |
 * |-----|----------------|
 * | `publisher-compiled-model/1` | what one compile reads ({@link AuthorModelInput}, {@link WrittenModelInput}) |
 * | `publisher-compiled-version/1` | a version's content hash and inputs hash, and the compiler output digest |
 * | `publisher-compile-inputs/1` | every schema a version's compiles were given, every text written for a file, and what the plan of its stored tables read |
 * | `publisher-served-revision/1` | a version's key and what is bound to it |
 * | `publisher-copy-report/1` | the key of the model that the report is of |
 *
 * Not hashed: the environment, the package, the version number, credentials,
 * a stored table's real name, and times. The **compiler output digest**
 * (compiler_output.ts) stands for the release's own part in the output: a release
 * that compiles the same input to something else has another.
 *
 * Objects are hashed whole. A field added to an input is therefore in its key
 * until {@link NOT_READ_BY_A_COMPILE} lists it.
 */

import { canonicalJson, digest } from "./digest";

/** A table or SQL text a compile reads, with the schema it was given. */
export type CompileInput = {
   connection: string;
   dialect: string;
   /**
    * All that the compile was given for it, not its columns alone: a compiled
    * model also copies the path the database is read at, which can name the
    * connection's default project, and the table's description. Null: none
    * could be read.
    */
   schema: object | null;
} & (
   | { kind: "table"; /** The table's fixed name. */ name: string }
   | { kind: "sql"; sql: string }
);

/**
 * What a compile of an author's file reads. A notebook's cells, and a report's
 * tiles, compile with their file and have no key of their own. A tile compiles
 * restricted, so it cannot name a table or SQL text that the file does not.
 */
export interface AuthorModelInput {
   kind: "author";
   /** The file's path in its package. */
   path: string;
   /** The text's `sha256Hex`. */
   textHash: string;
   /** The files it imports itself, each with its model's key. Null: no such file. */
   imports: readonly { path: string; key: string | null }[];
   /**
    * The tables the text names itself (an import's key covers the import's),
    * and every SQL input of the version's contract, since only a compile tells
    * which SQL a text reads. So a key is made once the contract is whole.
    */
   inputs: readonly CompileInput[];
   /**
    * The dialect of each connection the text names. Absent: it names none.
    *
    * No list of connection names is in a key. A name that a compile reaches is
    * written in the text, or in an imported one, which the key holds; what the
    * name stands for reaches a model by its dialect and by the schemas read on
    * it, which the key holds too. A compile that asks for a connection whose
    * dialect is not here is refused and has no save (`GivenSchemas.over`). So a
    * connection added to an environment, or taken away, moves no key but that
    * of a text that names it.
    */
   dialects?: readonly { name: string; dialect: string }[];
   /** The style files, each with its `sha256Hex`. Null: it could not be read. */
   styles: readonly { path: string; hash: string | null }[];
   /** Whether the package limits what can be queried. */
   queriesLimited: boolean;
   /**
    * The text declares an extract that its package's scan did not bind, and is
    * refused for it. Another package can bind the same text.
    */
   unboundExtract?: true;
   compilerOutput: string;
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
   compilerOutput: string;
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

/**
 * `inputs` as a set of what their schemas say. Left out are the places in a text that
 * a compile writes into a schema that it is given: they are of an earlier compile. An
 * SQL text is the one that its schema says, whichever way it was asked for: a
 * connection may name the tables of a text in full, and a contract then holds that
 * text and not the one asked for, which a file's own hash holds.
 */
function answered(inputs: readonly CompileInput[]): string[] {
   const held = inputs.map((input) => {
      if (input.schema === null) return input;
      const {
         location: _,
         fields,
         ...schema
      } = input.schema as {
         location?: unknown;
         fields?: readonly { location?: unknown }[];
      };
      const { selectStr } = input.schema as { selectStr?: unknown };
      return {
         ...input,
         ...(input.kind === "sql" &&
            typeof selectStr === "string" && { sql: selectStr }),
         schema: {
            ...schema,
            ...(fields && {
               fields: fields.map(({ location: _at, ...field }) => field),
            }),
         },
      };
   });
   return [...new Set(unordered(held))];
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
            inputs: answered(input.inputs),
            ...(input.dialects && {
               dialects: [...new Set(unordered(input.dialects))],
            }),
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

/** The key of what is saved, beside a model over stored tables, of what that model says. */
export function copyReportKey(modelKey: string): string {
   return digest(["publisher-copy-report/1", modelKey]);
}

/** A file whose compile was given another text than its own, and that text's `sha256Hex`. */
export interface RewrittenFile {
   path: string;
   hash: string;
}

/**
 * The inputs hash of a version: every schema its compiles were given, and every
 * text written in place of a file's own. An extract's query decides that text, and
 * it is compiled over a table that is none of these inputs. `dialects`: those
 * its keys hold of connections that no input is on. `storedTables`: what the plan
 * of its stored tables read beside the inputs. `contractOnly`: what its file says of
 * tables and connections that only its contract has, as for the query of an extract.
 */
export function compileInputsHash(
   inputs: readonly CompileInput[],
   rewritten: readonly RewrittenFile[],
   others: {
      dialects?: AuthorModelInput["dialects"];
      storedTables?: object;
      contractOnly?: object;
   } = {},
): string {
   return digest([
      "publisher-compile-inputs/1",
      answered(inputs),
      unordered(rewritten),
      ...(Object.keys(others).length > 0 ? [others] : []),
   ]);
}

/** The key of a version's own file, which lists its saved models. */
export function compiledVersionKey(version: {
   contentHash: string;
   inputsHash: string;
   compilerOutput: string;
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
