// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Makes the saves of files whose inputs are not all known: it reads what the
 * maker says is missing and asks again, until nothing is. A first publish goes this
 * way, inside one job of the load worker, so that each file is parsed once. The
 * main thread reads the databases, and writes the version's own file at the end.
 */

import {
   compiledVersionKey,
   compileInputsHash,
   type AuthorModelInput,
   type RewrittenFile,
} from "../../address/compiled_model_key";
import { VERSION_OUTPUT } from "../../address/compiler_output";
import { sha256Hex } from "../../address/digest";
import { managedTextFact } from "../../connections/managed_catalog_scope";
import type {
   AuthorSqlFact,
   AuthorSqlText,
} from "../../model/author_sql_facts";
import {
   GivenSchemas,
   type GivenConnection,
   type GivenInput,
   type Read,
   type ReadInputs,
} from "./given_schemas";
import {
   type ComparedSides,
   extractTargetsOf,
   recordedExtracts,
   verdictsOf,
} from "./extract_targets";
import { makeSaves, type MadeSave, type SavesJob } from "./make_saves";
import type { MissingInput, ParsedTexts } from "./model_keys";
import {
   dialectsOf,
   listedDialects,
   otherPathsOf,
   type VersionContract,
} from "../../inputs/contract";
import { isPlaceOfExtract } from "../../extracts/extract_scan";
import { type BoundExtracts, PackageFiles } from "./package_files";
import type { PlanDiagnostic } from "../../materialization/domain/plan_diagnostic";
import type { BuildModels } from "../../materialization/plan/build_models";
import type { AskedTable } from "../../materialization/plan/stored_tables";
import {
   hashedOf,
   type PlannedTables,
   type StoredTablesJob,
} from "./stored_tables_job";
import { SaveStore } from "./save_store";
import type { SavedFailure, SavedModel } from "./saved_model";
import type { VersionFile, VersionFiles } from "./version_file";
import {
   makeWrittenSaves,
   type WrittenJob,
   type WrittenSave,
} from "./written_saves";

export type { MissingInput as WantedInput };
export type { SavesJob };

/**
 * How often a database is asked. The first two rounds may find the dialects and
 * the tables, and each later one a step in a chain of SQL texts, each built from
 * a query over the one before.
 */
export const MOST_READS = 20;

export type WholeSaves = {
   made: MadeSave[];
   /** The files that compiled from the text an extract scan wrote. */
   rewritten: RewrittenFile[];
   /** The dialects in their keys of connections that no input is on. */
   dialects: NonNullable<AuthorModelInput["dialects"]>;
   /** Of a job that asked for them: the facts, and what they were made from. */
   storedTables?: { facts?: PlannedTables; from: object };
   /** The tables whose types that plan asks for, to be read for the version's contract. */
   askedTables: AskedTable[];
   /** The extracts that were compared with their live queries. */
   compared?: ComparedSides[];
   /** What their plan reports. The caller logs it. */
   diagnostics: PlanDiagnostic[];
   /** How long that plan took. Absent: none was made. */
   planMs?: number;
   /** Of a job that asked for them. */
   buildModels?: BuildModels;
} & ReadInputs;

/**
 * The saves of `job`, and the inputs they were compiled over: `job`'s own and
 * those read, with why one could not be. A file that reads an input that could not
 * be read, or that was not reached in {@link MOST_READS} reads, is `refused`.
 */
export async function makeWholeSaves(
   job: SavesJob,
   read: Read<ReadInputs>,
): Promise<WholeSaves> {
   let { inputs, connections } = job;
   const targets = extractTargetsOf(job, read);
   const readWithTargets = targets?.read ?? read;
   const parsed: ParsedTexts = new Map();
   const rewritten = (job.extracts?.rewrites ?? []).map(
      ({ modelPath, source }) => ({ path: modelPath, hash: sha256Hex(source) }),
   );
   for (let reads = 0; ; reads++) {
      const answer = await makeSaves({ ...job, inputs, connections }, parsed);
      if ("made" in answer) {
         const {
            made,
            dialects,
            storedTables: facts,
            askedTables,
            diagnostics,
            planMs,
            buildModels,
         } = answer;
         const compared =
            targets &&
            !job.plansOnly &&
            (await targets.compare(
               // Without the texts that the scan wrote.
               new PackageFiles(job.folder, {
                  bound: job.extracts!.bound,
                  rewrites: [],
               }).urlReader,
            ));
         return {
            made,
            ...(compared && { compared }),
            dialects,
            rewritten,
            ...(job.storedTables && {
               storedTables: {
                  facts,
                  from: hashedOf(job.storedTables, inputs, askedTables),
               },
            }),
            askedTables,
            diagnostics,
            ...(planMs !== undefined && { planMs }),
            ...(buildModels && { buildModels }),
            inputs,
            connections,
         };
      }
      const { missing } = answer;
      const found =
         reads < MOST_READS
            ? await readWithTargets(missing)
            : { inputs: [], connections: [] };
      const answered = new Set(
         [
            ...found.inputs,
            ...found.connections
               .filter(({ dialect, refused }) => dialect ?? refused)
               .map(({ name }) => ({
                  kind: "connection" as const,
                  connection: name,
               })),
         ].map(idOf),
      );
      // Each round so adds every input it was asked for, and the loop ends.
      const refused = refusedOf(
         missing.filter((input) => !answered.has(idOf(input))),
         reads < MOST_READS
            ? "was asked for, and nothing was answered"
            : `was still not reached after ${MOST_READS} rounds of reading`,
      );
      inputs = [...inputs, ...found.inputs, ...refused.inputs];
      const added = [...found.connections, ...refused.connections];
      const names = new Set(added.map(({ name }) => name));
      connections = [
         ...connections.filter(({ name }) => !names.has(name)),
         ...added,
      ];
   }
}

/**
 * {@link makeWholeSaves} on the worker, for a job that came as a message. `read`
 * asks the main thread. Throws for a job or an answer of another shape: what is
 * missing in it would otherwise be missing in the saves.
 */
export async function runSavesJob(
   message: unknown,
   read: Read<unknown>,
): Promise<WholeSaves | WrittenSave[]> {
   const written = (message as Partial<WrittenJob> | null)?.written;
   const job = (message ?? {}) as Partial<Record<keyof SavesJob, unknown>>;
   const wrong = [
      ...(["folder", "directory"] as const).filter(
         (field) => typeof job[field] !== "string",
      ),
      ...(["inputs", "connections"] as const).filter(
         (field) => !Array.isArray(job[field]),
      ),
      ...(Array.isArray(written ?? job.paths) ? [] : ["paths"]),
      ...(each(written ?? [], ["key", "modelPath", "baseKey", "kind"])
         ? []
         : ["written"]),
      ...(holdsExtracts(job.extracts) ? [] : ["extracts"]),
      ...(each(job.trial ?? [], ["path", "text"]) ? [] : ["trial"]),
      ...(typeof job.queriesLimited === "boolean" ? [] : ["queriesLimited"]),
      ...(holdsStoredTables(job.storedTables) ? [] : ["storedTables"]),
      ...(job.buildModels === undefined ||
      (job.buildModels === true && job.storedTables)
         ? []
         : ["buildModels"]),
   ];
   if (wrong.length > 0) {
      throw new Error(
         `A job that makes saves has no valid ${wrong.join(", ")}.`,
      );
   }
   const readInputs: Read<ReadInputs> = async (missing) => {
      const found = await read(missing);
      if (!holdsInputs(found)) {
         throw new Error("The read of a job's inputs gave no valid answer.");
      }
      return found;
   };
   return written
      ? await makeWrittenSaves(message as WrittenJob, readInputs)
      : await makeWholeSaves(job as SavesJob, readInputs);
}

/** What the answer of a job on the worker says. Throws for one of another shape. */
export function savesAnswerOf(message: unknown): WholeSaves {
   if (
      !holdsInputs(message) ||
      !each((message as Partial<WholeSaves>).made, ["path", "state"]) ||
      !each((message as Partial<WholeSaves>).rewritten, ["path", "hash"]) ||
      !each((message as Partial<WholeSaves>).dialects, ["name", "dialect"]) ||
      !each((message as Partial<WholeSaves>).askedTables, [
         "connectionName",
         "table",
      ]) ||
      !each((message as Partial<WholeSaves>).diagnostics, [
         "code",
         "message",
      ]) ||
      !each((message as Partial<WholeSaves>).compared ?? [], ["id"]) ||
      !holdsPlanned((message as Partial<WholeSaves>).storedTables?.facts) ||
      !holdsBuilds((message as Partial<WholeSaves>).buildModels)
   ) {
      throw new Error("The job that makes saves gave no valid answer.");
   }
   return message as WholeSaves;
}

/** {@link savesAnswerOf} for a job that names what to write. */
export function writtenAnswerOf(message: unknown): WrittenSave[] {
   if (!each(message, ["key", "state"])) {
      throw new Error("The job that writes models gave no valid answer.");
   }
   return message as WrittenSave[];
}

/** What the save of each file of `made` holds, one in memory at a time. Undefined: it has none. */
export async function* savedFiles(
   directory: string,
   made: readonly { path: string; key: string | null; state: string }[],
): AsyncGenerator<{ path: string; save?: SavedModel | SavedFailure }> {
   const store = new SaveStore(directory);
   for (const { path, key, state } of made) {
      if (state === "refused" || state === "unsaved" || key === null) {
         yield { path };
         continue;
      }
      const read = await store.get(key);
      if (!read.found) {
         throw new Error(`The save of ${path} could not be read back.`, {
            cause: read,
         });
      }
      yield { path, save: read.value as SavedModel | SavedFailure };
   }
}

function holdsPlanned(facts: PlannedTables | undefined): boolean {
   if (facts === undefined || "failed" in facts) return true;
   return (
      each(facts.strings, ["sourceID", "connection", "dialect"]) &&
      each(facts.access, ["modelPath", "source", "sourceID"])
   );
}

function holdsBuilds(builds: BuildModels | undefined): boolean {
   return (
      builds === undefined ||
      (Array.isArray(builds.models) &&
         each(
            Object.values(builds.tables ?? {}).map(({ source }) => source),
            ["sourceID"],
         ))
   );
}

function holdsInputs(message: unknown): message is ReadInputs {
   const { inputs, connections } = (message ?? {}) as Partial<ReadInputs>;
   return each(inputs, ["kind", "connection"]) && each(connections, ["name"]);
}

function holdsExtracts(extracts: unknown): boolean {
   if (extracts === undefined) return true;
   const { bound, rewrites, views, definitions, queries } = (extracts ??
      {}) as Partial<BoundExtracts>;
   return (
      each(bound, ["modelPath", "sha256"]) &&
      each(rewrites, ["modelPath", "source"]) &&
      Array.isArray(definitions) &&
      definitions.every((text) => typeof text === "string") &&
      each(queries, ["connection", "target", "text", "name"]) &&
      queries!.every(
         ({ follows }) =>
            follows === undefined || typeof definitions[follows] === "string",
      ) &&
      (views === undefined || each(views, ["generated", "view"]))
   );
}

function holdsStoredTables(message: unknown): boolean {
   if (message === undefined) return true;
   const job = (message ?? {}) as Partial<StoredTablesJob>;
   return (
      typeof job.materialization === "object" &&
      typeof job.versionScoped === "boolean" &&
      (job.keepsUntyped === undefined || job.keepsUntyped === true) &&
      each(job.extractReaderStored, ["modelPath", "sourceName"]) &&
      (job.version === undefined || typeof job.version?.id === "string")
   );
}

/** Whether `items` is a list whose every item has a text in each of `fields`. */
function each(items: unknown, fields: string[]): boolean {
   return (
      Array.isArray(items) &&
      items.every((item) =>
         fields.every((field) => typeof item?.[field] === "string"),
      )
   );
}

function refusedOf(missing: MissingInput[], why: string): ReadInputs {
   const inputs: GivenInput[] = [];
   const connections: GivenConnection[] = [];
   for (const input of missing) {
      const refused = `${input.kind === "sql" ? "An SQL text" : input.kind === "table" ? `The table "${input.name}"` : "The dialect"} of the connection "${input.connection}" ${why}.`;
      if (input.kind === "connection") {
         connections.push({ name: input.connection, refused });
      } else inputs.push({ ...input, schema: null, refused });
   }
   return { inputs, connections };
}

function idOf(input: GivenInput | MissingInput): string {
   const text =
      input.kind === "connection"
         ? ""
         : input.kind === "table"
           ? input.name
           : input.sql;
   return JSON.stringify([input.kind, input.connection, text]);
}

/** The dialect of each connection that the files of `saves` name. */
export function dialectsNamed({
   inputs,
   connections,
   dialects,
}: Pick<WholeSaves, "inputs" | "connections" | "dialects">): Map<
   string,
   string
> {
   const known = new GivenSchemas(inputs, connections).dialects;
   const names = [
      ...inputs.map((i) => i.connection),
      ...dialects.map((d) => d.name),
   ];
   return new Map(
      names.flatMap((name) => {
         const dialect = known.get(name);
         return dialect ? [[name, dialect] as const] : [];
      }),
   );
}

/**
 * `VersionFile.readAt`: of the tables that the job was given, and of those that only
 * `contract` has. The query of an extract is no file's, so the job was not given all
 * that it reads.
 */
export function placesOf(
   inputs: readonly GivenInput[],
   contract: VersionContract | undefined,
): VersionFile["readAt"] {
   const given = inputs.flatMap((input) =>
      input.kind === "table" && input.schema
         ? [
              {
                 connection: input.connection,
                 asked: input.name,
                 held: input.schema.tablePath,
              },
           ]
         : [],
   );
   const named = new Set(given.map(nameOf));
   const others = (contract?.inputs ?? []).flatMap((input) => {
      if (input.kind !== "table") return [];
      const { connectionName: connection, handle: held } = input;
      const paths = otherPathsOf(input);
      return (paths.length > 0 ? paths : [held])
         .map((asked) => ({ connection, asked, held }))
         .filter((place) => !named.has(nameOf(place)));
   });
   return [...given, ...others]
      .filter(
         ({ connection, asked, held }) =>
            !isPlaceOfExtract(connection, asked, held),
      )
      .sort((a, b) => (nameOf(a) < nameOf(b) ? -1 : 1));
}

const nameOf = ({
   connection,
   asked,
}: Pick<VersionFile["readAt"][number], "connection" | "asked">) =>
   JSON.stringify([connection, asked]);

/**
 * What `said` holds that the job's `inputs` and `dialects`, which the key of its file
 * holds, do not say. Environments share a version file, and each is told what it says,
 * so its key holds this too. Undefined: there is none.
 */
function onlyInContract(
   said: Pick<VersionFile, "readAt" | "dialects">,
   { inputs, dialects }: Pick<WholeSaves, "inputs" | "dialects">,
): Pick<VersionFile, "readAt" | "dialects"> | undefined {
   const given = new Set(
      inputs.flatMap((input) =>
         input.kind === "table" && input.schema
            ? [nameOf({ connection: input.connection, asked: input.name })]
            : [],
      ),
   );
   const inKey = [
      ...inputs.map(({ connection: name, dialect }) => ({ name, dialect })),
      ...dialects,
   ];
   const only = {
      readAt: said.readAt.filter((place) => !given.has(nameOf(place))),
      dialects: said.dialects.filter(({ name, dialect }) => {
         const held = inKey.filter((one) => one.name === name);
         return (
            held.length === 0 || held.some((one) => one.dialect !== dialect)
         );
      }),
   };
   return only.readAt.length + only.dialects.length > 0 ? only : undefined;
}

/**
 * Writes the file of the version whose saves `made` are, after them, and
 * answers it with its key and the inputs hash in it, for the version's row: a start cannot
 * work that out without a compile. Undefined: a file has no save for a reason that may pass, so
 * there is no version file, and the version is made again at the next start.
 */
export async function writeVersionFile(
   versions: VersionFiles,
   {
      contentHash,
      contract,
      made,
      rewritten,
      inputs,
      connections,
      dialects,
      storedTables,
      listing,
      compared = [],
      job = {},
   }: Omit<WholeSaves, "askedTables" | "diagnostics" | "buildModels"> &
      Pick<VersionFile, "contentHash" | "listing"> & {
         /** The job that made them. */
         job?: Pick<SavesJob, "extracts" | "storedTables" | "verdicts">;
         /** What it was made over, whole or not: it holds what the extracts' own queries read. */
         contract?: VersionContract;
      },
): Promise<{ key: string; inputsHash: string; file: VersionFile } | undefined> {
   if (made.some(({ save }) => save)) {
      throw new Error(
         "A trial's saves are not in the store: no version has them.",
      );
   }
   // Files import each other, so they hold many of the same texts.
   const parsed = new Map<string, ReturnType<typeof managedTextFact>>();
   const readsOf = async ({ connection, what, sql }: AuthorSqlText) => {
      const known = parsed.get(sql) ?? managedTextFact(connection, what, sql);
      parsed.set(sql, known);
      return (await known).reads;
   };
   const files: VersionFile["files"] = [];
   for (const each of made) {
      const {
         path,
         key,
         unconfigured: _,
         unreadTables: __,
         reads: ___,
         ...outcome
      } = each;
      if (key === null || outcome.state === "unsaved") return undefined;
      if (outcome.state !== "saved") {
         files.push({ path, key, ...outcome });
         continue;
      }
      const authorSql: AuthorSqlFact[] = [];
      for (const text of outcome.authorSql) {
         authorSql.push({ ...text, reads: await readsOf(text) });
      }
      files.push({ path, key, ...outcome, authorSql });
   }
   files.sort((a, b) => (a.path < b.path ? -1 : 1));
   const compilerOutput = VERSION_OUTPUT;
   const named = dialectsNamed({ inputs, connections, dialects });
   const said = {
      readAt: placesOf(inputs, contract),
      // What the contract says stands.
      dialects: listedDialects(new Map([...named, ...dialectsOf(contract)])),
   };
   const contractOnly = onlyInContract(said, { inputs, dialects });
   const inputsHash = compileInputsHash(
      new GivenSchemas(inputs, connections).inputs,
      rewritten,
      {
         ...(dialects.length > 0 && { dialects }),
         ...(storedTables && { storedTables: storedTables.from }),
         ...(contractOnly && { contractOnly }),
      },
   );
   const key = compiledVersionKey({ contentHash, inputsHash, compilerOutput });
   const refusedSql = inputs.flatMap((input) => {
      if (input.kind !== "sql" || input.schema !== null) return [];
      const { connection, dialect, sql } = input;
      return [{ connection, dialect, sql }];
   });
   const extracts = recordedExtracts(job, inputs);
   const liveCheck = verdictsOf(job, compared);
   const file = await versions.put(key, {
      contentHash,
      compilerOutput,
      files,
      ...said,
      ...(listing && { listing }),
      ...(storedTables?.facts && { storedTables: storedTables.facts }),
      ...(refusedSql.length > 0 && { refusedSql }),
      ...(extracts && { extracts }),
      ...(liveCheck && { liveCheck }),
   });
   return { key, inputsHash, file };
}
