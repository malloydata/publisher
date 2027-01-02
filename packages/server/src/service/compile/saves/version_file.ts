// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The file of one version: which save each of its model files has, and what is
 * read of the version without reading a save.
 *
 * Its key is `compiledVersionKey` (service/address/), made of the version's files,
 * its inputs and the compiler's output. So it holds what follows from those
 * alone: never a setting, a policy, an address of a stored table or an answer of
 * a database. It is written after the saves it lists. A version of which a save
 * could not be made for another reason has no file, and is made again at the next
 * start.
 */

import type { DocumentLocation } from "@malloydata/malloy";
import * as path from "path";
import {
   type AuthorSqlFact,
   type AuthorSqlText,
} from "../../model/author_sql_facts";
import {
   isKeptVerdicts,
   type KeptVerdicts,
} from "../../extracts/extract_live_check";
import { logger } from "../../../logger";
import { settings } from "../../../settings";
import type { ConnectionDialect } from "../../inputs/contract";
import type { GivenInput } from "./given_schemas";
import type { MissingInput } from "./model_keys";
import type { BoundExtracts } from "./package_files";
import type { SavedFailure, SavedModel, SavedReport } from "./saved_model";
import { SaveStore, type SaveRead } from "./save_store";
import type { UnplannedTables } from "../../materialization/domain/package_plan";
import type { PlannedTables, StoredTablesJob } from "./stored_tables_job";

export interface VersionFile {
   /** The version's files and `VERSION_OUTPUT`, as its key holds them. */
   contentHash: string;
   compilerOutput: string;
   /** Every model file, the notebooks among them, in the order of their paths. */
   files: VersionModelFile[];
   /**
    * Where the version reads each table, for each name that its files, its contract and
    * the queries of its extracts ask for it by. In the order of the connections and names. Not the
    * target of an extract, which has another address in each package. It says where
    * each name led when the version was made. The inputs hash holds all of it: by the
    * inputs, and beside them what only the contract has.
    */
   readAt: { connection: string; asked: string; held: string }[];
   /** Every connection that the version names, with the dialect it is compiled for. In the inputs hash too. */
   dialects: ConnectionDialect[];
   /**
    * What the package shows of itself that follows from its files and inputs alone:
    * its reports, its warnings, what search reads. `service/package/` writes and
    * reads it (`version_listing.ts`). Absent: it was not worked out.
    */
   listing?: object;
   /** Absent: they were not planned. */
   storedTables?: PlannedTables;
   /**
    * The SQL texts that could not be read. Every key in `files` holds them, and no
    * contract does: a job that makes one of those keys again is given them. Absent: none.
    */
   refusedSql?: { connection: string; dialect: string; sql: string }[];
   /**
    * Read with {@link VersionFiles.extractsOf}: `get` leaves it out. Absent: the
    * package declares none, or an earlier release wrote the file.
    */
   extracts?: RecordedExtracts;
   /**
    * Which extracts match their live queries, and why another does not: a load compares
    * none that is here. Absent: as for `extracts`, or it was not found.
    */
   liveCheck?: KeptVerdicts;
   /** Only in what `get` answers: the file has `extracts`. */
   hasExtracts?: true;
}

/** What was worked out for a package's extracts when the keys in a version's file were made. */
export interface RecordedExtracts {
   /** The texts that its files compile as, and the extracts' own queries. */
   job: BoundExtracts;
   /** The columns of each target that a file reads, or that it has none. */
   targets: GivenInput[];
   readerStored: StoredTablesJob["extractReaderStored"];
}

/** A name a file exports, and where what it names is declared. */
interface ExportedName {
   name: string;
   /** In the package's file at `path`. Absent: Malloy gives no place. */
   declaredAt?: { path: string; line: number; character: number };
}

type VersionModelFile = {
   /** Its path in the package. */
   path: string;
   /** Of its save: a notebook's cells, and a report's tiles, are in their file's one save. */
   key: string;
} & FileOutcome<AuthorSqlFact>;

/** What came of a model file, and what is read of it without its save. */
export type FileOutcome<SqlText> = {
   /** Of a `.malloy` file served as a report, one that does not compile among them. */
   report?: Pick<SavedReport, "layout">;
} & (
   | {
        state: "saved";
        /** The names its export closure lists: what it publishes when the package lists it. */
        exports: { sources: ExportedName[]; queries: ExportedName[] };
        /** Every SQL text and path that its authors wrote on a DuckDB connection. */
        authorSql: SqlText[];
     }
   /** The text is at fault. The save holds the same. */
   | ({ state: "failed" } & SavedFailure)
   /**
    * It has no save, for it reads `inputs`, which could not be read. The key
    * changes once they can. Why they could not is no fact of the version: it is
    * with the last try to read them.
    */
   | { state: "refused"; inputs: MissingInput[] }
);

/** What is read of `save` without it. `pathOf`: the package's path of a file's URL. */
export function outcomeOf(
   save: SavedModel | SavedFailure,
   pathOf: (url: URL) => string | undefined,
): FileOutcome<AuthorSqlText> {
   if ("failed" in save) return { state: "failed", failed: save.failed };
   const { model, sources, queries, report } = save;
   const exported = new Set(model.exports);
   const named = (items: readonly { name?: string }[]): ExportedName[] =>
      items.flatMap(({ name }) => {
         if (name === undefined || !exported.has(name)) return [];
         const { location } = model.contents[name] as {
            location?: DocumentLocation;
         };
         const path = location && pathOf(new URL(location.url));
         if (path === undefined) return [{ name }];
         const { line, character } = location!.range.start;
         return [{ name, declaredAt: { path, line, character } }];
      });
   return {
      state: "saved",
      exports: { sources: named(sources), queries: named(queries) },
      ...(report && { report: { layout: report.layout } }),
      authorSql: textsOnce(save.authorSql.byConnection),
   };
}

/** Many places of a model can hold one text, and what is marked at one of them holds for it. */
function textsOnce(
   texts: SavedModel["authorSql"]["byConnection"],
): AuthorSqlText[] {
   const once = new Map<string, AuthorSqlText>();
   for (const text of texts) {
      const key = JSON.stringify([text.connection, text.what, text.sql]);
      const isMarked =
         text.minusBeforeArgument ?? once.get(key)?.minusBeforeArgument;
      once.set(key, {
         ...text,
         definitions: text.definitions ?? [],
         ...(isMarked && { minusBeforeArgument: true }),
      });
   }
   return [...once.values()];
}

/** `gone`: the paths of the files whose saves are to be made again. */
type VersionRead =
   | { found: true; version: VersionFile; gone: string[] }
   | Extract<SaveRead, { found: false }>;

/**
 * At the start, before anything reads or writes there: empties the folder of
 * saves when `packageLoad.rebuildCompiledModels` asks for it. The version files
 * go first, so a start that is stopped halfway leaves none without its saves.
 */
export async function emptySavesIfAsked(directory: string): Promise<void> {
   if (!settings.get("packageLoad.rebuildCompiledModels")) return;
   let deleted = 0;
   for (const store of [
      new VersionFiles(directory).store,
      new SaveStore(directory),
   ]) {
      for (const key of (await store.list()).keys()) {
         await store.delete(key);
         deleted++;
      }
   }
   logger.info("Deleted the compiled models kept on disk, to make them again", {
      deleted,
   });
}

/**
 * `version` as it is held: without the texts of its extracts, which are long, and
 * without verdicts that are damaged. Its extracts are then compared at the load.
 */
function asHeld(version: VersionFile): VersionFile {
   const { extracts, liveCheck, ...rest } = version;
   return {
      ...rest,
      ...(isKeptVerdicts(liveCheck) && { liveCheck }),
      ...(extracts && { hasExtracts: true }),
   };
}

/** Whether `list`, read from a disk, has a text under each of `names` in each entry. */
const listsTexts = (list: unknown, names: readonly string[]): boolean =>
   Array.isArray(list) &&
   list.every((each: Record<string, unknown> | null) =>
      names.every((name) => typeof each?.[name] === "string"),
   );

export class VersionFiles {
   private readonly saves: SaveStore;
   /** The version files alone, by their keys. */
   readonly store: SaveStore;

   /** `directory`: the folder of the saves. */
   constructor(directory: string) {
      this.saves = new SaveStore(directory);
      this.store = new SaveStore(path.join(directory, "versions"));
   }

   /** Answers the file as {@link get} would. */
   async put(key: string, version: VersionFile): Promise<VersionFile> {
      const { readBack } = await this.store.put(key, version);
      return asHeld(readBack as VersionFile);
   }

   /**
    * The file of `key`: `written` when the caller has what {@link put} answered. It
    * looks whether each save is there and reads none. Throws when the disk does not
    * say.
    */
   async get(key: string, written?: VersionFile): Promise<VersionRead> {
      const read = written
         ? { found: true as const, value: written }
         : await this.store.get(key);
      if (!read.found) return read;
      const version = written ?? asHeld(read.value as VersionFile);
      // Written by a build that did not record them, or damaged: it is made again.
      if (
         !listsTexts(version.readAt, ["connection", "asked", "held"]) ||
         !listsTexts(version.dialects, ["name", "dialect"])
      ) {
         return { found: false, reason: "missing" };
      }
      const { storedTables } = version;
      // Read as "no source has a base", it would let a `refuse` source answer live.
      if (
         storedTables &&
         !("failed" in storedTables
            ? (storedTables as Partial<UnplannedTables>).sourceBases
            : (storedTables.plan as Partial<typeof storedTables.plan>)
                 .sourceBases)
      ) {
         return {
            found: false,
            reason: "damaged",
            error: new Error(
               "The version file does not say what its sources are written over.",
            ),
         };
      }
      const gone: string[] = [];
      for (const file of version.files) {
         const there =
            file.state !== "saved" || (await this.saves.has(file.key));
         if (!there) gone.push(file.path);
      }
      return { found: true, version, gone };
   }

   /** What the file of `key` records of the package's extracts. Undefined: nothing, or it cannot be read. */
   async extractsOf(key: string): Promise<RecordedExtracts | undefined> {
      const read = await this.store.get(key);
      return read.found ? (read.value as VersionFile).extracts : undefined;
   }
}
