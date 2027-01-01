// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The columns of the extracts' targets, for the job that makes a version's saves. A
 * file that reads an extract reads its target, which no contract holds: its columns
 * are those that the extract's own query gives. That query compiles here, in the
 * job, over the inputs that a job is given. The main thread only turns its output
 * into the columns of a table.
 *
 * What a query reads is no input of the files, and is in no key: the target's columns
 * are. An SQL text is the exception, for every text of a version is in every key.
 */

import type {
   Connection,
   LookupConnection,
   ModelDef,
   URLReader,
} from "@malloydata/malloy";
import { compileURL } from "../../core/compile_root";
import {
   type KeptVerdicts,
   LIVE_CHECK,
   type LiveSides,
   mismatchIn,
} from "../../extracts/extract_live_check";
import {
   compiledModel,
   compileOwnQuery,
   compileSides,
   type ExtractOwnQueries,
   type ExtractOwnQuery,
   failureTextOf,
   ownTextModel,
   type OwnQueryCompiled,
   readsOwnTarget,
   writtenFile,
} from "../../extracts/own_query";
import { extractTargetTableOf } from "../../extracts/extract_scan";
import { modelDefOfModel } from "../../model/ir/compiled_model";
import type { SavesJob } from "./make_saves";
import type { RecordedExtracts } from "./version_file";
import {
   GivenSchemas,
   type GivenInput,
   type Read,
   type ReadInputs,
} from "./given_schemas";
import {
   InputsNotWholeError,
   InputsRefusedError,
   type MissingInput,
} from "./model_keys";

type CompileOver = <T>(
   compile: (schemas: LookupConnection<Connection>) => Promise<T>,
) => Promise<T>;
type WrittenFile = { model: ModelDef } | { error: string };
type MissingTable = Extract<MissingInput, { kind: "table" }>;

/**
 * The extracts of a job, over its `read`. `inputs` and `connections`: what is known
 * from the start. Undefined: it has none.
 */
export function extractTargetsOf(
   {
      extracts,
      inputs,
      connections,
   }: ReadInputs & { extracts?: ExtractOwnQueries },
   read: Read<ReadInputs>,
): ExtractTargets | undefined {
   if (!extracts || extracts.queries.length === 0) return undefined;
   return new ExtractTargets(
      extracts,
      { inputs: [...inputs], connections: [...connections] },
      read,
   );
}

/** `read`, for a job whose files alone are asked for: see {@link ExtractTargets.read}. */
export const withExtractTargets = (
   job: Parameters<typeof extractTargetsOf>[0],
   read: Read<ReadInputs>,
): Read<ReadInputs> => extractTargetsOf(job, read)?.read ?? read;

/** An extract that a job compared, by {@link ComparedQuery.id}. */
export interface ComparedSides extends LiveSides {
   id: string;
}

/**
 * The verdicts on the extracts of `job`, from what it answered. One that it could not
 * compare has none: a load compares it. Without an answer, those that it was given.
 */
export function verdictsOf(
   { extracts, verdicts }: Pick<SavesJob, "extracts" | "verdicts">,
   sides: readonly ComparedSides[],
): KeptVerdicts | undefined {
   const declared = new Map(
      (extracts?.queries ?? []).flatMap(({ compared }) =>
         compared ? [[compared.id, compared.declared] as const] : [],
      ),
   );
   if (declared.size === 0) return verdicts;
   const found = sides.map(({ id, ...each }) => {
      const d = declared.get(id);
      if (!d)
         throw new Error("A job compared an extract that it was not given.");
      const mismatch = mismatchIn(d, each);
      return { id, ...(mismatch && { mismatch }) };
   });
   return {
      check: LIVE_CHECK,
      verdicts: found.sort((a, b) => (a.id < b.id ? -1 : 1)),
   };
}

/** What the version file keeps of the extracts of `job`, whose saves were made over `inputs`. */
export function recordedExtracts(
   { extracts, storedTables }: Pick<SavesJob, "extracts" | "storedTables">,
   inputs: readonly GivenInput[],
): RecordedExtracts | undefined {
   if (!extracts) return undefined;
   const targets = new Set(
      extracts.queries.map((one) => nameOf(one.connection, one.target)),
   );
   // In one order everywhere: a folder is listed in another one on another disk.
   const byPath = <T extends { modelPath: string }>(files: readonly T[]) =>
      [...files].sort((a, b) => (a.modelPath < b.modelPath ? -1 : 1));
   return {
      job: {
         ...extracts,
         // A later job has the verdicts, and compares nothing.
         queries: extracts.queries.map(({ compared: _, ...query }) => query),
         bound: byPath(extracts.bound),
         rewrites: byPath(extracts.rewrites),
      },
      targets: inputs.flatMap((input): GivenInput[] => {
         const target =
            input.kind === "table"
               ? extractTargetTableOf(input.connection, input.name)
               : undefined;
         if (
            target === undefined ||
            !targets.has(nameOf(input.connection, target))
         ) {
            return [];
         }
         // Environments share the file, so it holds only what is the same for all of them.
         return input.schema !== null
            ? [input]
            : [{ ...input, refused: NO_COLUMNS }];
      }),
      readerStored: storedTables?.extractReaderStored ?? [],
   };
}

const NO_COLUMNS =
   "its extract's query gave no columns when the version was made";

class ExtractTargets {
   /** By connection and target. */
   private readonly queries: ReadonlyMap<string, ExtractOwnQuery>;
   private readonly compiled = new Map<ExtractOwnQuery, OwnQueryCompiled>();
   private readonly definitions: readonly string[];
   /** The definitions that compiled, by their place: each query that follows them extends them. */
   private readonly models = new Map<number, ModelDef>();
   /** The files that declare them, by path, as their authors wrote them. */
   private readonly written = new Map<string, WrittenFile>();
   /** The SQL texts that a query asked for, until the job has them. */
   private texts: GivenInput[] = [];

   constructor(
      { definitions, queries }: ExtractOwnQueries,
      /** All that was read, for the files or for a query. */
      private readonly known: ReadInputs,
      private readonly ask: Read<ReadInputs>,
   ) {
      this.definitions = definitions;
      this.queries = new Map(
         queries.map((one) => [nameOf(one.connection, one.target), one]),
      );
   }

   /**
    * `Read` for the job's files: an extract's target is asked for only with its query
    * compiled (`MissingInput.compiled`). What the query lacks is read first, and
    * marked `forExtract`.
    */
   readonly read = async (
      missing: readonly MissingInput[],
   ): Promise<ReadInputs> => {
      const answer = await this.readAll(missing, []);
      const asked = new Set(answer.inputs.map(textOf));
      const texts = this.texts.filter((input) => !asked.has(textOf(input)));
      this.texts = [];
      return { ...answer, inputs: [...answer.inputs, ...texts] };
   };

   /**
    * Each extract that is to be compared, both sides compiled over the inputs. `files`
    * reads the package's files as their authors wrote them. Ask once the files'
    * saves are made: what is read here is for no key. One that does not compile, or
    * whose input cannot be read, is left out.
    */
   async compare(files: URLReader): Promise<ComparedSides[]> {
      const sides: ComparedSides[] = [];
      for (const query of this.queries.values()) {
         const { compared } = query;
         if (!compared) continue;
         const file = await this.writtenOf(compared.modelPath, files, query);
         if ("error" in file) continue;
         const each = await this.whole([query], false, async (over) => {
            const definitions = await this.definitionsOf(compared, over);
            return over((schemas) =>
               compileSides(
                  ownTextModel(schemas, compared.text, definitions),
                  query.name,
                  compiledModel(schemas, file.model),
                  compared.expression,
               ),
            );
         });
         if (!("error" in each)) sides.push({ id: compared.id, ...each });
      }
      return sides;
   }

   /** The file that declares `query`, compiled once for all its extracts, or once found not to. */
   private async writtenOf(
      modelPath: string,
      files: URLReader,
      query: ExtractOwnQuery,
   ): Promise<WrittenFile> {
      const known = this.written.get(modelPath);
      if (known) return known;
      const file = await this.whole([query], false, (over) =>
         over(async (schemas) => ({
            model: await writtenFile(schemas, files, compileURL(modelPath)),
         })),
      );
      this.written.set(modelPath, file);
      return file;
   }

   /** `within`: the queries whose compiles wait for this read, the outermost first. */
   private async readAll(
      missing: readonly MissingInput[],
      within: readonly ExtractOwnQuery[],
   ): Promise<ReadInputs> {
      const targets: { input: MissingTable; query: ExtractOwnQuery }[] = [];
      const others: MissingInput[] = [];
      for (const input of missing) {
         const query = this.queryOf(input);
         if (query) targets.push({ input: input as MissingTable, query });
         else others.push(input);
      }
      const forExtract = within.length > 0 && { forExtract: true as const };
      const found =
         others.length > 0
            ? await this.askFor(
                 others.map((input) => ({ ...input, ...forExtract })),
              )
            : { inputs: [], connections: [] };
      for (const { input, query } of targets) {
         if (within.includes(query)) {
            const refused = readsOwnTarget(
               `${query.connection}.${query.target}`,
            );
            const own: GivenInput = { ...input, schema: null, refused };
            // Kept, or the query that waits for it would ask again without end.
            this.known.inputs.push(own);
            found.inputs.push(own);
            continue;
         }
         const compiled = await this.compiledOf(query, within);
         const { inputs } = await this.askFor([
            { ...input, ...forExtract, compiled },
         ]);
         found.inputs.push(...inputs);
      }
      return found;
   }

   private async askFor(missing: MissingInput[]): Promise<ReadInputs> {
      const { inputs, connections } = await this.ask(missing);
      const answer = {
         // An input is hashed with every field it has.
         inputs: inputs.map((input) => {
            const {
               compiled: _,
               forExtract: __,
               ...given
            } = input as GivenInput & Partial<MissingTable>;
            return given as GivenInput;
         }),
         connections: [...connections],
      };
      this.known.inputs.push(...answer.inputs);
      this.known.connections.push(...answer.connections);
      return answer;
   }

   private async compiledOf(
      query: ExtractOwnQuery,
      within: readonly ExtractOwnQuery[],
   ): Promise<OwnQueryCompiled> {
      const known = this.compiled.get(query);
      if (known) return known;
      const compiled = await this.compile(query, [...within, query]);
      this.compiled.set(query, compiled);
      return compiled;
   }

   private compile(
      query: ExtractOwnQuery,
      within: readonly ExtractOwnQuery[],
   ): Promise<OwnQueryCompiled> {
      return this.whole(within, true, async (over) => {
         const definitions = await this.definitionsOf(query, over);
         return over(async (schemas) => {
            const { sql, connectionName, fields } = await compileOwnQuery(
               ownTextModel(schemas, query.text, definitions),
               query.name,
            );
            return { sql, connectionName, fields };
         });
      });
   }

   /**
    * What `work` gives once it lacks nothing, or why it cannot be. `keepsTexts`:
    * the SQL texts that it asked for are inputs of the version.
    */
   private async whole<T extends object>(
      within: readonly ExtractOwnQuery[],
      keepsTexts: boolean,
      work: (over: CompileOver) => Promise<T>,
   ): Promise<T | { error: string; isUnread?: true }> {
      // Each turn puts all that the last one lacked into `known`, or returns.
      for (;;) {
         const { inputs, connections } = this.known;
         // Why it does not compile, in the compiler's words.
         let own: unknown;
         const given = new GivenSchemas(inputs, connections);
         // No save is made of it, so no key need hold its dialects.
         const held = new Set(connections.map(({ name }) => name));
         const over: CompileOver = (compile) =>
            given.over(async (schemas) => {
               try {
                  return await compile(schemas);
               } catch (error) {
                  own = error;
                  throw error;
               }
            }, held);
         try {
            return await work(over);
         } catch (error) {
            if (!(error instanceof InputsNotWholeError)) {
               const isUnread =
                  error instanceof InputsRefusedError &&
                  error.refused.some((input) => this.isUnread(input));
               return {
                  error: failureTextOf(own ?? error),
                  ...(isUnread && { isUnread }),
               };
            }
            const { missing } = error;
            const answer = await this.readAll(missing, within);
            if (keepsTexts)
               this.texts.push(
                  ...answer.inputs.filter(
                     ({ kind, schema }) => kind === "sql" && schema !== null,
                  ),
               );
            const answered = new Set([
               ...answer.inputs.map(textOf),
               ...answer.connections
                  .filter(({ dialect, refused }) => dialect ?? refused)
                  .map(({ name }) => nameOf(name, "")),
            ]);
            // Asked again, it would be answered no better.
            if (!missing.every((input) => answered.has(textOf(input)))) {
               return { error: failureTextOf(error), isUnread: true };
            }
         }
      }
   }

   /** Kept only once `over` found that they lack nothing: a query that extends them asks for none of it. */
   private async definitionsOf(
      { follows }: Pick<ExtractOwnQuery, "follows">,
      over: CompileOver,
   ): Promise<ModelDef | undefined> {
      if (follows === undefined) return undefined;
      const known = this.models.get(follows);
      if (known) return known;
      const model = await over(async (schemas) =>
         modelDefOfModel(
            await ownTextModel(schemas, this.definitions[follows]!).getModel(),
         ),
      );
      this.models.set(follows, model);
      return model;
   }

   /** Whether what refused `input` is a read, and not the text of the extract that writes it. */
   private isUnread(input: MissingInput): boolean {
      const query = this.queryOf(input);
      if (!query) return true;
      const compiled = this.compiled.get(query);
      return compiled !== undefined && "isUnread" in compiled;
   }

   private queryOf(input: MissingInput): ExtractOwnQuery | undefined {
      if (input.kind !== "table") return undefined;
      const target = extractTargetTableOf(input.connection, input.name);
      return target === undefined
         ? undefined
         : this.queries.get(nameOf(input.connection, target));
   }
}

const nameOf = (connection: string, name: string) =>
   JSON.stringify([connection, name]);

const textOf = (input: MissingInput | GivenInput) =>
   input.kind === "connection"
      ? nameOf(input.connection, "")
      : nameOf(
           input.connection,
           input.kind === "table" ? input.name : input.sql,
        );
