// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one job that compiles model files: it makes the saves a list of files
 * needs, over the schemas it is given, and reads no database.
 *
 * A file whose save is there is skipped. The others compile one after another,
 * each over the saved models of its imports, so a changed file costs its own
 * compile and that of the files that import it. A text that does not compile is
 * saved too, with why, and is not compiled again.
 *
 * Runs on the load worker, encoding and writing included.
 */

import {
   type CacheManager,
   Malloy,
   Runtime,
   type Connection,
   type LookupConnection,
   type ModelDef,
} from "@malloydata/malloy";
import { fileURLToPath } from "url";
import { MODEL_FILE_SUFFIX, NOTEBOOK_FILE_SUFFIX } from "../../../constants";
import { placeholderGivens } from "../../governance/givens";
import { protectedGivens } from "../../governance/protected_givens";
import "../../core/annotations/tag_copies";
import "../../core/native_type_names";
import { COMPILER_OUTPUT } from "../../address/compiler_output";
import { byCodepoint } from "../../core/annotations/annotation_reader";
import { COMPILE_ROOT, compileFile } from "../../core/compile_root";
import { logger } from "../../../logger";
import { errMessage, importOutsidePackageProblem } from "../../../utils";
import { withheldFatalMessage } from "../../../duckdb_fatal";
import { FileImports } from "../../model/file_imports";
import { importReadOrder } from "../../model/import_order";
import { modelDefOfModel } from "../../model/ir/compiled_model";
import {
   GivenSchemas,
   type GivenConnection,
   type GivenInput,
} from "./given_schemas";
import {
   InputsNotWholeError,
   InputsRefusedError,
   ModelKeys,
   type MissingInput,
   type ParsedTexts,
   type TableName,
} from "./model_keys";
import { readReportTagOfText } from "../../reports/report";
import { reportReadingOf } from "../../reports/report_manifest";
import { overlayKey } from "../../core/overlay_key";
import type { AuthorModelInput } from "../../address/compiled_model_key";
import { digest, sha256Hex } from "../../address/digest";
import type { KeptVerdicts } from "../../extracts/extract_live_check";
import { declaresStoredTable } from "../../extracts/extract_scan";
import type { IndexedDimension } from "../../materialization/domain/index_upstreams";
import type { PlanDiagnostic } from "../../materialization/domain/plan_diagnostic";
import type { BuildModels } from "../../materialization/plan/build_models";
import type { AccessReads } from "../../materialization/domain/access_reads";
import type { StringReads } from "../../materialization/domain/string_reads";
import {
   basesOfUnplanned,
   refusingDeclarations,
   StoredTablesPlanner,
   accessReadsOf,
   sourcesOverExtracts,
   stringReadsOf,
   type AskedTable,
   type PlannedFile,
   type ReachingSource,
} from "../../materialization/plan/stored_tables";
import { storedAddressFilesOf } from "../../package/stored_address_files";
import { PackageFiles, type BoundExtracts } from "./package_files";
import {
   targetsIn,
   typesOf,
   type PlannedTables,
   type StoredTablesJob,
} from "./stored_tables_job";
import {
   notebookOf,
   savedFailureOf,
   savedModelOf,
   type SavedFailure,
   type SavedModel,
} from "./saved_model";
import { SaveStore } from "./save_store";
import type { AuthorSqlText } from "../../model/author_sql_facts";
import { type ModelReads, modelReadsOf } from "../../inputs/model_reads";
import { outcomeOf, type FileOutcome } from "./version_file";

/** Plain data: it crosses to the worker as it is. */
export interface SavesJob {
   /** The package's folder on disk. */
   folder: string;
   /** The folder of the saves. */
   directory: string;
   /** The model files to have a save of, by their paths in the package. */
   paths: string[];
   /** Every input of the version, with the schema its compiles are given. */
   inputs: GivenInput[];
   /** The connections the version may use. */
   connections: GivenConnection[];
   /** Whether the package limits what can be queried. */
   queriesLimited: boolean;
   /** Absent: the package's scan bound no extract. One that a file declares is then refused. */
   extracts?: BoundExtracts;
   /** What was found of them before, for a job that is given none to compare. */
   verdicts?: KeptVerdicts;
   /**
    * Edited texts, read in place of the package's files or beside them. Nothing is
    * saved then: the answer holds what would be, whole, for every file that an edit
    * reaches. An empty list checks the files as they are. `extracts` come from a
    * scan of the same texts.
    */
   trial?: { path: string; text: string }[];
   /** Absent: the stored tables are not planned. */
   storedTables?: StoredTablesJob;
   /**
    * For a run: what its builds need that no file holds, in place of the plan of the
    * `storedTables`. The job fails where it cannot be made, for a run then has nothing
    * to build from.
    */
   buildModels?: true;
   /** What the models read is known, and not answered again. */
   plansOnly?: true;
}

export type MadeSave = {
   path: string;
   /** Null: the package has no such file, or it leads out of the package. */
   key: string | null;
   /** Of a trial: what would be saved, unless the store has it. */
   save?: SavedModel | SavedFailure;
   /** Of one that has a model, but for a trial's. No file holds it. */
   reads?: ModelReads;
   /**
    * Of one that is `refused` for a connection that is not configured: what the
    * compiler says of it. It names the connections there are, so only an author
    * hears it, and no file holds it.
    */
   unconfigured?: SavedFailure["failed"];
   /**
    * Of one that is `refused`: the tables that could not be read and that its own
    * text names. Its `inputs` have an import's too. No file holds it.
    */
   unreadTables?: TableName[];
} & Outcome;

type Outcome =
   | FileOutcome<AuthorSqlText>
   /** There is no save, and what went wrong is not known to be the text's fault. */
   | { state: "unsaved"; reason: string };

type Dialects = NonNullable<AuthorModelInput["dialects"]>;

/** The saves, or what must be read first, as far as it is known. */
export type SavesAnswer =
   | {
        made: MadeSave[];
        /** The dialects in their keys of connections that no input is on: an input has its own. */
        dialects: Dialects;
        /** Absent too when a file is `unsaved`. */
        storedTables?: PlannedTables;
        /** With the job's `storedTables`: the tables whose types their plan asks for. */
        askedTables: AskedTable[];
        /** What the plan of the stored tables reports, to be logged. */
        diagnostics: PlanDiagnostic[];
        /** How long that plan took. */
        planMs?: number;
        /** With the job's `buildModels`. */
        buildModels?: BuildModels;
     }
   | { missing: MissingInput[] };

/**
 * Makes the saves of `job`. What the inputs lack is found first, at the least
 * cost: a parse of every file tells the tables and the SQL texts that are written
 * out, then the files with an SQL text built from another source compile. Every
 * SQL text is in every key, so when one is missing, those files compile again with
 * the next inputs, and so does each file they import. The others compile once.
 *
 * `parsed` keeps what was found in each text for the next call with more inputs.
 */
export async function makeSaves(
   job: SavesJob,
   parsed: ParsedTexts = new Map(),
): Promise<SavesAnswer> {
   const maker = new Maker(job, parsed);
   await maker.files.checkRewrites();
   for (const path of job.paths) await maker.parse(path);
   if (maker.missing.size > 0) return { missing: [...maker.missing.values()] };
   for (const hidden of [true, false]) {
      for (const path of job.paths) {
         if ((await maker.hidesSQL(path)) === hidden) await maker.make(path);
      }
      if (maker.missing.size > 0)
         return { missing: [...maker.missing.values()] };
   }
   const made: MadeSave[] = [];
   for (const path of job.paths) made.push(await maker.madeOf(path));
   const unsaved = made.find((one) => one.state === "unsaved");
   if (unsaved && job.buildModels) {
      throw new Error(`${unsaved.path} has no save: ${unsaved.reason}`);
   }
   let planned: Awaited<ReturnType<Maker["planTables"]>> & { planMs?: number } =
      { askedTables: [], diagnostics: [] };
   if (job.storedTables && !unsaved) {
      const startedAt = performance.now();
      planned = await maker.planTables(job.storedTables, job.buildModels);
      planned.planMs = performance.now() - startedAt;
   }
   if (maker.missing.size > 0) {
      return { missing: [...maker.missing.values()] };
   }
   return { made, dialects: await maker.dialects(), ...planned };
}

/** Of a model file that is a link out of the package. */
function outsideOutcome(): Outcome {
   const { message, problems } = importOutsidePackageProblem();
   return { state: "failed", failed: { message, status: 424, problems } };
}

class Maker {
   readonly missing = new Map<string, MissingInput>();
   readonly files: PackageFiles;
   private readonly outcomes = new Map<
      string,
      Outcome & Pick<MadeSave, "unconfigured" | "unreadTables">
   >();
   /** What is worked out once every file has its save: each model file's. */
   private readonly models = new Map<string, SavedModel>();
   /** What is not written, by key. */
   private readonly held = new Map<string, SavedModel | SavedFailure>();
   private readonly store: SaveStore;
   private readonly given: GivenSchemas;
   private readonly keys: ModelKeys;
   /** Asked for already, so files that import each other end. */
   private readonly asked = new Set<string>();

   constructor(
      private readonly job: SavesJob,
      parsed: ParsedTexts,
   ) {
      this.store = new SaveStore(job.directory);
      this.files = new PackageFiles(job.folder, job.extracts, job.trial);
      this.given = new GivenSchemas(job.inputs, job.connections);
      const { urlOf, pathOf, textOf, stylesOf, declaresUnbound } = this.files;
      this.keys = new ModelKeys(
         {
            inputs: this.given.inputs,
            dialects: this.given.dialects,
            connections: job.connections.map(({ name }) => name),
            queriesLimited: job.queriesLimited,
            compilerOutput: COMPILER_OUTPUT,
            urlOf,
            pathOf,
            textOf,
            stylesOf,
            declaresUnbound,
         },
         parsed,
      );
   }

   /** Notes what the inputs lack of what the file names. */
   async parse(path: string): Promise<void> {
      await this.keys.ofFile(path).catch((error) => this.lacks(error));
   }

   /** Whether only a compile tells some SQL text that the file reads itself. */
   readonly hidesSQL = (path: string) => this.keys.hidesSQL(path);

   async madeOf(path: string): Promise<MadeSave> {
      const key = (await this.keys.ofFile(path)) ?? null;
      const outcome =
         this.outcomes.get(path) ??
         ((await this.files.leadsOut(path))
            ? outsideOutcome()
            : {
                 state: "unsaved" as const,
                 reason: "The package has no such file.",
              });
      const save = this.held.get(key ?? "");
      const reads = await this.readsOf(path);
      const made = {
         path,
         key,
         ...(save && { save }),
         ...(reads && { reads }),
         ...outcome,
      };
      if (outcome.state !== "failed" && outcome.state !== "refused") {
         return made;
      }
      const report = await this.brokenReport(path);
      return { ...made, ...(report && { report }) };
   }

   private async readsOf(path: string): Promise<ModelReads | undefined> {
      const saved = this.models.get(path);
      if (!saved || this.job.trial || this.job.plansOnly) return undefined;
      const cells = (saved.cells ?? []).flatMap((cell) =>
         cell.type === "code" ? [cell.model] : [],
      );
      return modelReadsOf(path, [saved.model, ...cells]);
   }

   /** The report that a file with no model is listed as, with its error. */
   private async brokenReport(
      path: string,
   ): Promise<FileOutcome<never>["report"]> {
      if (!path.endsWith(MODEL_FILE_SUFFIX)) return undefined;
      const tag = readReportTagOfText((await this.files.textOf(path)) ?? "");
      const reading = reportReadingOf(path, tag);
      return reading.status === "served"
         ? { layout: reading.layout }
         : undefined;
   }

   /** Throws any other `error`. */
   private lacks(error: unknown): void {
      if (!(error instanceof InputsNotWholeError)) throw error;
      for (const input of error.missing) {
         this.missing.set(JSON.stringify(input), input);
      }
   }

   async make(path: string): Promise<void> {
      const key = await this.keys.ofFile(path);
      if (key === undefined || this.asked.has(path)) return;
      this.asked.add(path);
      const parse = this.keys.takeParse(path);
      const saved = await this.store.get(key);
      if (saved.found) {
         this.done(path, saved.value as SavedModel | SavedFailure);
         return;
      }
      if (saved.reason === "unreadable") {
         this.unsaved(path, saved.error);
         return;
      }
      const [, ...imported] = await this.keys.reachedBy(path);
      for (const file of await this.keys.importsOf(path)) await this.make(file);
      const compiled = this.given.over(
         async (connections) => {
            const url = this.files.urlOf(path);
            const over = this.compilerOver(connections, url.href);
            const runtime = new Runtime(over);
            const texts = await this.files.texts([path, ...imported]);
            const text = texts.get(compileFile(path))!;
            const importBaseURL = new URL(".", url);
            try {
               // A kept parse and a notebook's cells are not asked of the reader.
               await this.files.refuseUnbound(path);
               const { materializer, cells, problems } = path.endsWith(
                  NOTEBOOK_FILE_SUFFIX,
               )
                  ? {
                       ...(await notebookOf(
                          runtime,
                          importBaseURL,
                          path,
                          text,
                       )),
                       problems: undefined,
                    }
                  : await modelOf(runtime, {
                       ...over,
                       importBaseURL,
                       ...(parse ? { parse } : { url }),
                    });
               const models = [
                  modelDefOfModel(await materializer.getModel()),
                  ...(cells ?? []).flatMap((cell) =>
                     cell.type === "code" ? cell.modelDef : [],
                  ),
               ];
               const reached = [
                  ...new Set(
                     models.flatMap(({ dependencies }) =>
                        importReadOrder(dependencies),
                     ),
                  ),
               ];
               // An import can spell a file's URL in another way.
               for (const url of reached) {
                  const text = await this.files.textAtURL(url);
                  if (text !== undefined) texts.set(fileURLToPath(url), text);
               }
               const saved = await savedModelOf(
                  materializer,
                  {
                     path,
                     compiledAt: {
                        file: compileFile(path),
                        folder: COMPILE_ROOT,
                     },
                     text,
                     styles: await this.files.mergedStyles([
                        path,
                        ...reached.flatMap(
                           (url) => this.files.pathOf(new URL(url)) ?? [],
                        ),
                     ]),
                     texts,
                     connections,
                     queriesLimited: this.job.queriesLimited,
                     problems,
                  },
                  cells,
               );
               return {
                  ...saved,
                  problems: this.toldAsWritten(saved.problems),
               };
            } catch (error) {
               const { failed } = await savedFailureOf(error, {
                  texts,
                  textOf: (url) => this.files.textAtURL(url),
                  connections,
               });
               return {
                  failed: {
                     ...failed,
                     message: this.files.asWritten(failed.message),
                     ...(failed.problems && {
                        problems: this.toldAsWritten(failed.problems),
                     }),
                  },
               };
            }
         },
         await this.keys.dialectsHeldBy(path),
      );
      let save;
      try {
         save = await compiled;
      } catch (error) {
         if (error instanceof InputsNotWholeError) this.lacks(error);
         else if (error instanceof InputsRefusedError) {
            const inputs = [...error.refused];
            const failure = error.unconfigured as SavedFailure | undefined;
            // An author waits for what a trial says.
            if (failure && this.job.trial) {
               this.held.set(key, failure);
               this.done(path, failure);
               return;
            }
            const unreadTables = await this.keys.unreadTablesOf(path);
            this.outcomes.set(path, {
               state: "refused",
               inputs,
               ...(unreadTables.length > 0 && { unreadTables }),
               ...(failure?.failed && { unconfigured: failure.failed }),
            });
         } else this.unsaved(path, error);
         return;
      }
      // With an input missing, no key made from this list is asked for again.
      if (this.missing.size > 0) {
         this.held.set(key, save);
         return;
      }
      if (this.job.trial) {
         this.held.set(key, save);
         this.done(path, save);
         return;
      }
      try {
         await this.store.put(key, save);
         this.done(path, save);
      } catch (error) {
         if (ofTheDisk(error)) throw error;
         this.unsaved(path, error);
      }
   }

   private toldAsWritten<T extends { message: string }>(problems: T[]): T[] {
      return problems.map((problem) => ({
         ...problem,
         message: this.files.asWritten(problem.message),
      }));
   }

   async dialects(): Promise<Dialects> {
      const held = new Set<string>();
      for (const path of this.job.paths) {
         for (const name of await this.keys.dialectsHeldBy(path))
            held.add(name);
      }
      for (const { connection } of this.job.inputs) held.delete(connection);
      return [...held]
         .sort()
         .map((name) => ({ name, dialect: this.given.dialects.get(name)! }));
   }

   /**
    * The plan of the stored tables, over the models just made, and what a run builds
    * them from, as `asks` says. What it lacks goes to `missing`. It throws where a run
    * would have nothing to build from.
    */
   async planTables(
      job: StoredTablesJob,
      forBuilds = false,
   ): Promise<{
      storedTables?: PlannedTables;
      buildModels?: BuildModels;
      askedTables: AskedTable[];
      diagnostics: PlanDiagnostic[];
   }> {
      const planner = new StoredTablesPlanner({ forBuilds });
      const { diagnostics, asked: askedTables } = planner;
      try {
         for (const path of this.job.paths) {
            if (!path.endsWith(MODEL_FILE_SUFFIX)) continue;
            const save = this.models.get(path);
            if (!save) planner.leaveOut(path);
            else {
               await this.given.over(
                  (connections) =>
                     planner.add(this.plannedFile(path, save, connections)),
                  await this.keys.dialectsHeldBy(path),
               );
            }
         }
         return {
            ...(forBuilds
               ? {
                    buildModels: {
                       ...(await planner.buildModels(this.addressed(job))),
                       files: await this.buildFiles(),
                    },
                 }
               : { storedTables: await this.factsOf(planner, job) }),
            askedTables,
            diagnostics,
         };
      } catch (error) {
         if (error instanceof InputsNotWholeError) {
            this.lacks(error);
            return { askedTables, diagnostics };
         }
         if (forBuilds || ofTheMachine(error)) throw error;
         const refusing = [...this.models].flatMap(([path, { model }]) =>
            refusingDeclarations(
               path,
               model,
               job.materialization?.freshness?.fallback,
            ),
         );
         return {
            storedTables: {
               // The version's file is the same wherever the version lies.
               failed: planFailure(error, diagnostics).replaceAll(
                  this.job.folder,
                  "",
               ),
               refusing: [
                  ...new Map(refusing.map((r) => [JSON.stringify(r), r])),
               ]
                  .sort(([a], [b]) => byCodepoint(a, b))
                  .map(([, r]) => r),
               sourceBases: basesOfUnplanned(
                  this.models,
                  this.job.folder,
                  refusing,
               ),
            },
            askedTables,
            diagnostics,
         };
      }
   }

   /** What each model file says as written, for a run to know its tables' files by. */
   private async buildFiles(): Promise<NonNullable<BuildModels["files"]>> {
      const files: NonNullable<BuildModels["files"]> = {};
      for (const path of this.job.paths) {
         if (!path.endsWith(MODEL_FILE_SUFFIX)) continue;
         const texts: [path: string, hash: string][] = [];
         for (const reached of await this.keys.reachedBy(path)) {
            const text = await this.files.authorTextOf(reached);
            texts.push([reached, sha256Hex(text ?? "")]);
         }
         const own = await this.files.authorTextOf(path);
         files[path] = {
            texts: digest(["author-texts", ...texts.sort()]),
            storesTables: own !== undefined && declaresStoredTable(own),
         };
      }
      return files;
   }

   private async factsOf(
      planner: StoredTablesPlanner,
      job: StoredTablesJob,
   ): Promise<PlannedTables> {
      const { version: _, ...rest } = job;
      const planned = await planner.finish({
         ...rest,
         ...this.addressed(job),
         dialectOf: (name) => this.given.dialects.get(name) ?? "",
         holdsExtract: (this.job.extracts?.bound.length ?? 0) > 0,
      });
      const reads = await this.readsOfSources(
         planner.reaching,
         planned.gateGivens,
      );
      return { ...planned, ...reads };
   }

   /** What the addresses of the tables are made of, beside the models. */
   private addressed({
      version,
      keepsUntyped,
   }: StoredTablesJob): Parameters<StoredTablesPlanner["buildModels"]>[0] {
      return {
         typesOf: typesOf(this.job.inputs),
         isTarget: targetsIn(this.job.inputs),
         addressFilesOf: (models) =>
            storedAddressFilesOf({
               packagePath: this.job.folder,
               models,
               // No fact holds a name.
               environmentName: "",
               packageName: "",
               versionId: version?.id,
               keepsUntyped,
               ...(version?.files ? { files: version.files } : {}),
            }),
      };
   }

   /**
    * How each source compares strings, and what its access rules compare. One compile
    * for each source and for the gates on one, and one for each field of a source where
    * that fails. An error in them fails no plan: a source that is left out is one of
    * which it is not known how it compares strings, and that no warning speaks of.
    */
   private async readsOfSources(
      sources: readonly ReachingSource[],
      gateGivens: readonly string[],
   ): Promise<{ strings: StringReads[]; access: AccessReads[] }> {
      const strings: StringReads[] = [];
      const access: AccessReads[] = [];
      const seen = new Set(sources.map(({ source }) => source.sourceID));
      for (const [path, save] of this.models) {
         const own = sources.filter(({ modelPath }) => modelPath === path);
         const overExtracts = (
            this.job.extracts?.bound.length
               ? sourcesOverExtracts(path, save.model)
               : []
         ).filter(({ source: { sourceID } }) => !seen.has(sourceID));
         for (const { source } of overExtracts) seen.add(source.sourceID);
         if (own.length + overExtracts.length === 0) continue;
         const asked = this.given.over(
            async (connections) => {
               const { materializer } = this.plannedFile(
                  path,
                  save,
                  connections,
               );
               const compiles = {
                  load: (query: string) => materializer.loadQuery(query),
                  givens: placeholderGivens(save.givens),
                  mustThrow: ofTheMachine,
               };
               const guarded = protectedGivens(save.model, gateGivens);
               for (const source of own) {
                  const reads = await stringReadsOf(source, compiles);
                  if (reads) strings.push(reads);
               }
               for (const source of [...own, ...overExtracts]) {
                  const rules = await accessReadsOf(source, compiles, (given) =>
                     guarded.has(given),
                  );
                  if (rules) access.push(rules);
               }
            },
            await this.keys.dialectsHeldBy(path),
         );
         await asked.catch((error: unknown) => {
            const isLacking = error instanceof InputsNotWholeError;
            if (isLacking || ofTheMachine(error)) throw error;
            logger.warn(
               "Could not work out how the sources of a file compare strings, so what compares strings on them is not answered from a stored table",
               { file: path, error },
            );
         });
      }
      const bySource = (a: { sourceID: string }, b: { sourceID: string }) =>
         byCodepoint(a.sourceID, b.sourceID);
      return { strings: strings.sort(bySource), access: access.sort(bySource) };
   }

   private plannedFile(
      path: string,
      save: SavedModel,
      connections: LookupConnection<Connection>,
   ): PlannedFile {
      const { model, entities, sourceInfos } = save;
      const importBaseURL = new URL(".", this.files.urlOf(path));
      const runtime = new Runtime(this.compilerOver(connections));
      const materializer = runtime._loadModelFromModelDef(model);
      return {
         modelPath: path,
         packagePath: this.job.folder,
         materializer,
         runtime,
         getRuntime: async (written) => ({
            runtime: new Runtime(
               this.compilerOver(connections, undefined, written),
            ),
            importBaseURL,
         }),
         exports: model.exports,
         sourceInfos: sourceInfos ?? [],
         indexed:
            entities?.status === "planned" ? indexedOf(path, entities) : [],
      };
   }

   /**
    * What a compile reads: the package's files, and saved models for its imports.
    * `own`: the URL of the file it compiles. `written`: the texts that stand in
    * for files or beside them, by URL.
    */
   private compilerOver(
      connections: LookupConnection<Connection>,
      own?: string,
      written: ReadonlyMap<string, string> = new Map(),
   ) {
      const { readURL } = this.files.urlReader;
      return {
         urlReader: {
            readURL: async (url: URL) =>
               written.get(overlayKey(url)) ?? readURL(url),
         },
         connections,
         cacheManager: new SavedImports({ connections }, own, async (url) =>
            (await this.readsOneOf(written, url))
               ? undefined
               : this.savedImport(url),
         ),
      };
   }

   /** Whether the file at `url`, or one it imports, is among `written`. */
   private async readsOneOf(
      written: ReadonlyMap<string, string>,
      url: string,
   ): Promise<boolean> {
      if (written.size === 0) return false;
      const path = this.files.pathOf(new URL(url));
      const reached = path === undefined ? [] : await this.keys.reachedBy(path);
      return [
         new URL(url),
         ...reached.map((one) => this.files.urlOf(one)),
      ].some((one) => written.has(overlayKey(one)));
   }

   private done(path: string, save: SavedModel | SavedFailure): void {
      if (!("failed" in save)) this.models.set(path, save);
      this.outcomes.set(path, outcomeOf(save, this.files.pathOf));
   }

   private unsaved(path: string, error: unknown): void {
      this.outcomes.set(path, { state: "unsaved", reason: errMessage(error) });
   }

   /** The saved model of the import at `url`. Undefined: Malloy compiles its text. */
   private async savedImport(url: string): Promise<ModelDef | undefined> {
      const path = this.files.pathOf(new URL(url));
      // An import can name a package's file by a folder outside the compile's: the reader refuses it.
      if (
         path === undefined ||
         this.files.urlOf(path).href !== overlayKey(url)
      ) {
         return undefined;
      }
      const key = await this.keys.ofFile(path);
      if (key === undefined) return undefined;
      let saved = structuredClone(this.held.get(key));
      if (!saved) {
         const read = await this.store.get(key);
         if (!read.found) return undefined;
         saved = read.value as SavedModel | SavedFailure;
      }
      // The importer reports what is wrong with an import.
      return "failed" in saved ? undefined : saved.model;
   }
}

/** Its code is the system's (ENOSPC). The runtime's own codes start with ERR_. */
function ofTheDisk(error: unknown): boolean {
   const { code } = error as NodeJS.ErrnoException;
   return code !== undefined && !code.startsWith("ERR_");
}

/** Out of stack, or an error of the disk: it may pass at another time. */
const ofTheMachine = (error: unknown) =>
   error instanceof RangeError || ofTheDisk(error);

/** The `#(index)` fields of a file, with what each one's own query reads. */
function indexedOf(
   modelPath: string,
   { entities }: Extract<SavedModel["entities"], { status: "planned" }>,
): IndexedDimension[] {
   return entities.flatMap(({ entity }) => {
      const fingerprint = entity.dim_index_fingerprint;
      if (!fingerprint) return [];
      const { recorded_build_ids: recorded } = fingerprint;
      return {
         modelPath,
         sourceName: entity.source ?? "",
         fieldName: entity.name,
         sqlHash: fingerprint.sql_fingerprint,
         requiredFilterDimensions: fingerprint.required_filter_dimensions,
         ...(recorded && { recorded }),
      };
   });
}

/** The model of one file. `Runtime.loadModel` takes no parse, so this compiles beside it. */
async function modelOf(
   runtime: Runtime,
   request: Parameters<typeof Malloy.compile>[0],
) {
   const model = await Malloy.compile(request);
   return {
      materializer: runtime._loadModelFromModelDef(modelDefOfModel(model)),
      cells: undefined,
      problems: model.problems,
   };
}

/** Hands a compile the saved models of its imports, never its own, and keeps nothing. */
class SavedImports extends FileImports {
   constructor(
      over: FileImports["over"],
      private readonly own: string | undefined,
      private readonly modelOf: (url: string) => Promise<ModelDef | undefined>,
   ) {
      super(over);
   }

   override async getCachedModelDef(
      ...[reader, url]: Parameters<CacheManager["getCachedModelDef"]>
   ): ReturnType<CacheManager["getCachedModelDef"]> {
      const modelDef = url === this.own ? undefined : await this.modelOf(url);
      return modelDef
         ? { modelDef, invalidationKeys: {} }
         : super.getCachedModelDef(reader, url);
   }
}

/** Why no table could be planned, after the path of the model file that it failed on. */
function planFailure(
   error: unknown,
   diagnostics: readonly PlanDiagnostic[],
): string {
   const message = withheldFatalMessage(error) ?? errMessage(error);
   const path = diagnostics.find(({ code }) => code === "plan_failed_on_model")
      ?.fields.modelPath;
   return typeof path === "string" && !message.startsWith(`${path}: `)
      ? `${path}: ${message}`
      : message;
}
