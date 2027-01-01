// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * From a model's text to the key of its save, before it compiles.
 *
 * A parse tells which files a text imports and which tables it names. It does
 * not tell every SQL text it reads, since one with a query inside it becomes SQL
 * only while the text compiles. So every SQL input of the version is in every
 * key, and keys are made from the version's whole list of inputs.
 *
 * A parse notices a table that the list lacks, and an SQL text that is written out
 * (sql_texts.ts). The compile notices the others, and then saves nothing
 * (given_schemas.ts).
 *
 * Nothing is compiled here, and no database is read.
 */

import { Malloy, type Parse } from "@malloydata/malloy";
import { MalloySQLStatementType } from "@malloydata/malloy-sql";
import { NOTEBOOK_FILE_SUFFIX } from "../../../constants";
import {
   compiledModelKey,
   type AuthorModelInput,
   type CompileInput,
} from "../../address/compiled_model_key";
import { sha256Hex } from "../../address/digest";
import { parseMalloynb } from "../../deprecated/malloynb";
import type { OwnQueryCompiled } from "../../extracts/own_query";
import { sqlTextsOf, type SqlTexts } from "./sql_texts";

/** What every text of one version is compiled with. */
export interface CompiledWith
   extends Pick<AuthorModelInput, "queriesLimited" | "compilerOutput"> {
   /**
    * The connections the version may use. No key holds them: they say only
    * which of the connections a text names has a dialect to ask for.
    */
   connections: readonly string[];
   /**
    * Every table and SQL text the version reads, with the schema its compiles are
    * given, or null where none could be read.
    */
   inputs: readonly CompileInput[];
   /** The dialects known besides those of the inputs. Null: it cannot be known. */
   dialects?: ReadonlyMap<string, string | null>;
   /** The URL the file at `path` compiles under. */
   urlOf(path: string): URL;
   /**
    * The path of the package's file at `url`. Undefined: it is outside the
    * package. Go by where `url` leads on disk, never by how it is spelled:
    * `../1.0.0/base.malloy` is a file of version 1.0.0 and outside 2.0.0. Each
    * refuses it for its own reason, and the two would share a key.
    */
   pathOf(url: URL): string | undefined;
   /**
    * The very text the compile is handed for the file at `path`: a file read
    * again could differ from its key. Undefined: there is no such file.
    */
   textOf(path: string): Promise<string | undefined>;
   /** The style files read with `path`, those of its imports left out. */
   stylesOf(path: string): Promise<AuthorModelInput["styles"]>;
   /** Whether the file declares an extract that its package's scan did not bind. */
   declaresUnbound(path: string): Promise<boolean>;
}

/**
 * What a parse found in the text of a model file. Kept from one round of a job to
 * the next, so that a file is parsed once however often inputs are missing.
 */
interface ParsedText {
   text: string;
   /** The URLs it imports. */
   imports: string[];
   /** The connections whose dialects it asks for. */
   connections: string[];
   /** Absent until every dialect is known. */
   tables?: { connectionName: string; tablePath: string }[];
   sql: SqlTexts;
   /** Absent once a compile has it. */
   parse?: Parse;
}

/** By the path of the model file. */
export type ParsedTexts = Map<string, ParsedText>;

/** What a parse finds in one text. */
interface Named {
   /** Each file it imports: by its path in the package, or by URL when that is outside. */
   imports: string[];
   tables: CompileInput[];
   /** Whether only its compile tells some SQL text that it reads. */
   hidesSQL: boolean;
   /** The dialects it asks for. An input tells its connection's only to files that read it. */
   dialects: NonNullable<AuthorModelInput["dialects"]>;
}

interface ReadFile extends Named {
   path: string;
   textHash: string;
   styles: AuthorModelInput["styles"];
   unboundExtract?: true;
}

/** What a text reads, without its schema. */
export type MissingInput = {
   connection: string;
   /** Only the query of an extract asks for it here: no key holds it. */
   forExtract?: true;
} & (
   | {
        kind: "table";
        dialect: string;
        name: string;
        /** Of an extract's target: its query, which gives the target its columns. */
        compiled?: OwnQueryCompiled;
     }
   | { kind: "sql"; dialect: string; sql: string }
   /** Its dialect is needed before it is known what the text reads there. */
   | { kind: "connection" }
);

export interface TableName {
   connection: string;
   name: string;
}

/** The version's inputs lack what a text reads, so the text has no save. */
export class InputsNotWholeError extends Error {
   constructor(readonly missing: readonly MissingInput[]) {
      super(
         `The version's inputs lack ${missing.map(describe).join(", ")}, so the model is not saved.`,
      );
   }
}

/** A compile asked for inputs that could not be read, so the text has no save. */
export class InputsRefusedError extends Error {
   constructor(
      readonly refused: readonly MissingInput[],
      /** What the compile gave, where the text names a connection that is not configured. */
      readonly unconfigured?: unknown,
   ) {
      super(`Could not be read: ${refused.map(describe).join(", ")}.`);
   }
}

function describe(input: MissingInput): string {
   if (input.kind === "connection") {
      return `the dialect of "${input.connection}"`;
   }
   const text = input.kind === "table" ? input.name : input.sql;
   const named = text.length > 200 ? `${text.slice(0, 200)}…` : text;
   return `${input.kind} "${named}" on "${input.connection}"`;
}

/** The keys of one version's models. Made for one job: it reads each file once. */
export class ModelKeys {
   private readonly files = new Map<string, Promise<ReadFile | undefined>>();
   private readonly keys = new Map<string, Promise<string>>();
   private readonly tables = new Map<string, CompileInput>();
   private readonly dialects: Map<string, string | null>;
   private readonly sql = new Map<string, CompileInput>();

   constructor(
      private readonly given: CompiledWith,
      private readonly parsed: ParsedTexts = new Map(),
   ) {
      this.dialects = new Map(given.dialects);
      for (const input of given.inputs) {
         // As in GivenSchemas: a refused one says it only where nothing else does.
         if (input.schema !== null || !this.dialects.get(input.connection)) {
            this.dialects.set(input.connection, input.dialect);
         }
         if (input.kind === "sql")
            this.sql.set(idOf(input.connection, input.sql), input);
         else this.tables.set(idOf(input.connection, input.name), input);
      }
   }

   /** The key of the file at `path`. Undefined: there is no such file. */
   async ofFile(path: string): Promise<string | undefined> {
      const file = await this.file(path);
      if (!file) return undefined;
      let key = this.keys.get(path);
      if (!key) {
         key = this.keyOf(file);
         this.keys.set(path, key);
      }
      return key;
   }

   /** The package's files that the file at `path` imports itself. */
   async importsOf(path: string): Promise<string[]> {
      return (await this.file(path))?.imports ?? [];
   }

   /** The tables with no schema that the file at `path` names itself, not in an import. */
   async unreadTablesOf(path: string): Promise<TableName[]> {
      return ((await this.file(path))?.tables ?? []).flatMap((table) =>
         table.kind === "table" && table.schema === null
            ? { connection: table.connection, name: table.name }
            : [],
      );
   }

   /** Whether only a compile tells some SQL text that the file at `path` reads itself. */
   async hidesSQL(path: string): Promise<boolean> {
      return (await this.file(path))?.hidesSQL ?? false;
   }

   /** The file at `path`, then every file it imports, directly or not. */
   async reachedBy(path: string): Promise<string[]> {
      const file = await this.file(path);
      return file ? [...(await this.reachedFrom(file)).keys()] : [];
   }

   /**
    * The parse of the model file at `path`, for its compile to go on from, since
    * a parse is slow. Given once: a compile changes it.
    */
   takeParse(path: string): Parse | undefined {
      const parsed = this.parsed.get(path);
      const parse = parsed?.parse;
      delete parsed?.parse;
      return parse;
   }

   /** The connections whose dialects the key of `path` holds, by its text or an import's. */
   async dialectsHeldBy(path: string): Promise<ReadonlySet<string>> {
      const file = await this.file(path);
      const reached = file ? [...(await this.reachedFrom(file)).values()] : [];
      return new Set(
         reached.flatMap(({ dialects }) => dialects.map(({ name }) => name)),
      );
   }

   private async keyOf(file: ReadFile): Promise<string> {
      const reached = await this.reachedFrom(file);
      if (!hasCycle(reached)) {
         return this.key(file, await this.importKeys(file.imports));
      }
      // Files that import each other have no key of each other to hold. They fail
      // to compile, by every text on the way, so this key holds those texts.
      const files = [...reached.values()];
      return this.key(
         {
            ...file,
            tables: files.flatMap(({ tables }) => tables),
            styles: files.flatMap(({ styles }) => styles),
            dialects: files.flatMap(({ dialects }) => dialects),
            ...(files.some(({ unboundExtract }) => unboundExtract) && {
               unboundExtract: true,
            }),
         },
         files.map(({ path, textHash }) => ({ path, key: textHash })),
      );
   }

   private importKeys(
      imports: readonly string[],
   ): Promise<{ path: string; key: string | null }[]> {
      return Promise.all(
         imports.map(async (path) => ({
            path,
            key: (await this.ofFile(path)) ?? null,
         })),
      );
   }

   private key(
      { path, textHash, tables, dialects, styles, unboundExtract }: ReadFile,
      imports: AuthorModelInput["imports"],
   ): string {
      const { queriesLimited, compilerOutput } = this.given;
      return compiledModelKey({
         kind: "author",
         path,
         textHash,
         imports,
         inputs: [...new Set(tables), ...this.sql.values()],
         ...(dialects.length > 0 && { dialects }),
         styles,
         queriesLimited,
         ...(unboundExtract && { unboundExtract }),
         compilerOutput,
      });
   }

   /** `file` and every file it imports, directly or not. */
   private async reachedFrom(file: ReadFile): Promise<Map<string, ReadFile>> {
      const reached = new Map([[file.path, file]]);
      // The map grows while it is walked, and the walk takes in what is added.
      for (const { imports } of reached.values()) {
         for (const path of imports) {
            const next = reached.has(path) ? undefined : await this.file(path);
            if (next) reached.set(path, next);
         }
      }
      return reached;
   }

   private file(path: string): Promise<ReadFile | undefined> {
      let read = this.files.get(path);
      if (!read) {
         read = this.read(path);
         this.files.set(path, read);
      }
      return read;
   }

   private async read(path: string): Promise<ReadFile | undefined> {
      const text = await this.given.textOf(path);
      if (text === undefined) return undefined;
      const missing: MissingInput[] = [];
      const named = notebookTexts(path, text).map((cell) =>
         this.named(path, cell, missing),
      );
      if (missing.length > 0) throw new InputsNotWholeError(missing);
      return {
         imports: [...new Set(named.flatMap(({ imports }) => imports))],
         tables: named.flatMap(({ tables }) => tables),
         hidesSQL: named.some(({ hidesSQL }) => hidesSQL),
         dialects: named.flatMap(({ dialects }) => dialects),
         path,
         textHash: sha256Hex(text),
         styles: await this.given.stylesOf(path),
         ...((await this.given.declaresUnbound(path)) && {
            unboundExtract: true,
         }),
      };
   }

   /**
    * The files and tables `text` names, and in `missing` what the inputs lack
    * for it. A text that does not parse names none.
    */
   private named(path: string, text: string, missing: MissingInput[]): Named {
      const parsed = this.parsedOf(path, text);
      const imports = new Set(
         parsed.imports.map((asked) => {
            const file = new URL(asked);
            return this.given.pathOf(file) ?? file.href;
         }),
      );
      const connectionDialects: Record<string, string> = {};
      let known = true;
      for (const connection of parsed.connections) {
         // The compile fails on it, and nothing of it is saved. Once it is
         // configured its dialect is in the key, so the key is another then.
         if (!this.given.connections.includes(connection)) continue;
         const dialect = this.dialects.get(connection);
         if (dialect === undefined) {
            known = false;
            missing.push({ kind: "connection", connection });
         } else if (dialect !== null) {
            connectionDialects[connection] = dialect;
         }
      }
      const found = parsed.tables ?? tablesOf(parsed, connectionDialects);
      if (known) parsed.tables = found;
      const tables: CompileInput[] = [];
      for (const { connectionName: connection, tablePath: name } of found) {
         const table = this.tables.get(idOf(connection, name));
         const dialect = connectionDialects[connection];
         if (table) tables.push(table);
         else missing.push({ kind: "table", connection, dialect, name });
      }
      for (const { connection, sql } of parsed.sql.whole) {
         const dialect = connectionDialects[connection];
         if (dialect && !this.sql.has(idOf(connection, sql))) {
            missing.push({ kind: "sql", connection, dialect, sql });
         }
      }
      const dialects = Object.entries(connectionDialects).map(
         ([name, dialect]) => ({ name, dialect }),
      );
      const hidesSQL = parsed.sql.others;
      return { imports: [...imports], tables, hidesSQL, dialects };
   }

   private parsedOf(path: string, text: string): ParsedText {
      const before = this.parsed.get(path);
      if (before?.text === text) return before;
      const parse = Malloy.parse({ url: this.given.urlOf(path), source: text });
      const { urls = [], connectionDialects = {} } = askedBy(parse);
      const parsed: ParsedText = {
         text,
         imports: urls,
         connections: Object.keys(connectionDialects),
         sql: sqlTextsOf(parse),
         parse,
      };
      // Each cell of a notebook is a text of its own.
      if (!path.endsWith(NOTEBOOK_FILE_SUFFIX)) this.parsed.set(path, parsed);
      return parsed;
   }
}

/** What a compile of `parse` asks for before it starts, as far as it was not told. */
function askedBy(parse: Parse) {
   // MALLOY-GAP(unfiled): the imports and tables a text names, without a compile
   const translator = parse._translator;
   return translator.importsAndTablesStep.step(translator) as {
      connectionDialects?: Record<string, unknown>;
      tables?: Record<string, { connectionName: string; tablePath: string }>;
      urls?: string[];
   };
}

/**
 * The tables `parsed` names. Malloy writes a table's path in its dialect's way,
 * so it asks for the tables only once it knows every dialect.
 */
function tablesOf(
   parsed: ParsedText,
   connectionDialects: Record<string, string>,
): NonNullable<ParsedText["tables"]> {
   const parse = parsed.parse!;
   parse._translator.update({ connectionDialects });
   return Object.values(askedBy(parse).tables ?? {});
}

/** The Malloy texts of the file: a notebook's cells, or its one text. */
export function notebookTexts(path: string, text: string): string[] {
   if (!path.endsWith(NOTEBOOK_FILE_SUFFIX)) return [text];
   try {
      return parseMalloynb(text, path).statements.flatMap((statement) =>
         statement.type === MalloySQLStatementType.MALLOY ? statement.text : [],
      );
   } catch (error) {
      // Out of stack, it tells nothing about the text.
      if (error instanceof RangeError) throw error;
      // The compile fails on it in the same way, by this text alone.
      return [];
   }
}

/** Whether some of `files` import each other, or one imports itself. */
function hasCycle(files: ReadonlyMap<string, ReadFile>): boolean {
   // Take away the files that import none of those left, until none can go.
   const left = new Map(files);
   for (let before = -1; before !== left.size; ) {
      before = left.size;
      for (const [path, { imports }] of left) {
         if (!imports.some((other) => left.has(other))) left.delete(path);
      }
   }
   return left.size > 0;
}

const idOf = (connection: string, text: string) =>
   JSON.stringify([connection, text]);
