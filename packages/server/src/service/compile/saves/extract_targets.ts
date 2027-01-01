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
} from "@malloydata/malloy";
import {
   compileOwnQuery,
   type ExtractOwnQueries,
   type ExtractOwnQuery,
   failureTextOf,
   ownTextModel,
   type OwnQueryCompiled,
   readsOwnTarget,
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
type MissingTable = Extract<MissingInput, { kind: "table" }>;

/**
 * `read`, which is asked for an extract's target only with its query compiled
 * (`MissingInput.compiled`). What the query lacks is read first, and marked
 * `forExtract`. `inputs` and `connections`: what is known from the start.
 */
export function withExtractTargets(
   {
      extracts,
      inputs,
      connections,
   }: ReadInputs & { extracts?: ExtractOwnQueries },
   read: Read<ReadInputs>,
): Read<ReadInputs> {
   if (!extracts || extracts.queries.length === 0) return read;
   const targets = new ExtractTargets(
      extracts,
      { inputs: [...inputs], connections: [...connections] },
      read,
   );
   return (missing) => targets.read(missing);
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

   async read(missing: readonly MissingInput[]): Promise<ReadInputs> {
      const answer = await this.readAll(missing, []);
      const asked = new Set(answer.inputs.map(textOf));
      const texts = this.texts.filter((input) => !asked.has(textOf(input)));
      this.texts = [];
      return { ...answer, inputs: [...answer.inputs, ...texts] };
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

   private async compile(
      query: ExtractOwnQuery,
      within: readonly ExtractOwnQuery[],
   ): Promise<OwnQueryCompiled> {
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
            const definitions = await this.definitionsOf(query, over);
            return await over(async (schemas) => {
               const { sql, connectionName, fields } = await compileOwnQuery(
                  ownTextModel(schemas, query.text, definitions),
                  query.name,
               );
               return { sql, connectionName, fields };
            });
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
      { follows }: ExtractOwnQuery,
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
