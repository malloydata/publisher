// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What `service/package/` lists a version from, out of the version's saves. */

import type { Connection, LookupConnection } from "@malloydata/malloy";
import { NOTEBOOK_FILE_SUFFIX } from "../../../constants";
import type { LoadPackageOutcome } from "../../package/load/package_load_pool";
import type { ListingJob, VersionToList } from "../../package/version_listing";
import { savedTargetPath } from "../../core/saved_target";
import { GivenSchemas } from "./given_schemas";
import type { SavedFailure, SavedModel } from "./saved_model";
import { savedFiles, type WholeSaves } from "./whole_saves";

type CompiledFile = LoadPackageOutcome["models"][number];
type Saves = Pick<
   WholeSaves,
   "made" | "inputs" | "connections" | "storedTables"
>;

/** The job that lists the version that `saves`, which are in `directory`, make. */
export function listingJob({
   directory,
   saves: { made, inputs, connections, storedTables },
   targets = [],
   ...version
}: Pick<
   ListingJob,
   "environmentName" | "packageName" | "folder" | "directory" | "dryRun"
> & { saves: Saves; targets?: ListingJob["targets"] }): ListingJob {
   const extracted = new Set(
      targets.map(({ table }) => savedTargetPath(table)),
   );
   return {
      ...version,
      directory,
      targets,
      made: made.map(({ path, key, state, reads }) => ({
         path,
         key,
         state,
         ...(reads && {
            reads: {
               reaches: reads.reaches,
               ruled: reads.ruled,
            },
         }),
      })),
      // One whose dialect was refused has none, as one that is not known.
      dialects: [...new GivenSchemas(inputs, connections).dialects].flatMap(
         ([name, dialect]) =>
            dialect ? [[name, dialect] as [string, string]] : [],
      ),
      stored: storedTables?.facts,
      // The listing holds the schemas of the extracts' copies alone.
      inputs: inputs.filter(
         ({ kind, schema }) =>
            kind === "table" &&
            extracted.has(
               (schema as { tablePath?: string } | null)?.tablePath ?? "",
            ),
      ),
   };
}

/** `job`, as the version is listed from it. */
export function toList({
   made,
   directory,
   dialects,
   targets,
   ...version
}: ListingJob): VersionToList {
   return {
      ...version,
      paths: made.map(({ path }) => path),
      files: filesToList(directory, made),
      dialects: connectionsByDialect(new Map(dialects)),
      extractTargets: () => targets,
   };
}

async function* filesToList(
   directory: string,
   made: ListingJob["made"],
): VersionToList["files"] {
   const reads = new Map(made.map((file) => [file.path, file.reads]));
   for await (const { path, save } of savedFiles(directory, made)) {
      yield {
         path,
         reads: reads.get(path),
         ...(save && { compiled: compiledFileOf(path, save) }),
         renderTags: save && !("failed" in save) ? save.chartTagFindings : [],
      };
   }
}

/** The connections that the saves were compiled over: their names and dialects, and no more. */
function connectionsByDialect(
   dialects: ReadonlyMap<string, string>,
): LookupConnection<Connection> {
   return {
      lookupConnection: async (name = "duckdb") => {
         const dialectName = dialects.get(name);
         if (!dialectName) {
            throw new Error(`The dialect of "${name}" is not known.`);
         }
         return {
            name,
            dialectName,
            // Nothing made of a save may depend on which database it is for.
            getDigest: () => name,
         } as unknown as Connection;
      },
   };
}

/** The model file at `modelPath`, by its save, as the load worker would answer it. */
export function compiledFileOf(
   modelPath: string,
   save: SavedModel | SavedFailure,
): CompiledFile {
   const modelType = modelPath.endsWith(NOTEBOOK_FILE_SUFFIX)
      ? "notebook"
      : "model";
   if ("failed" in save) {
      const { message, status, problems } = save.failed;
      return {
         modelPath,
         modelType,
         compilationError: {
            name: "Error",
            message,
            malloyProblems: problems,
            isBadRequest: status === 400,
            isCompilationError: status === 424,
         },
      };
   }
   const { model, info, filters, styles, text, cells, entities } = save;
   return {
      modelPath,
      modelType,
      modelDef: model,
      modelInfo: info,
      sourceInfos: save.sourceInfos,
      sources: save.sources,
      queries: save.queries,
      filterMap: filters,
      givens: save.givens,
      dataStyles: styles,
      gateWarnings: save.gateWarnings,
      governsAccess: save.governsAccess,
      annotationFindings: save.annotationFindings,
      authorSql: save.authorSql,
      physicalTableReads: save.physicalTableReads,
      ...(cells
         ? {
              notebookCells: cells.map((cell) =>
                 cell.type === "markdown"
                    ? cell
                    : {
                         type: cell.type,
                         text: cell.text,
                         line: cell.line,
                         cellModelDef: cell.model,
                         cellQueryDef: cell.query,
                         newSources: cell.newSources,
                         queryInfo: cell.queryInfo,
                      },
              ),
           }
         : { modelSourceText: text, declaredTexts: save.declaredTexts }),
      ...(entities && {
         entities:
            entities.status === "failed"
               ? entities
               : { ...entities, durationMs: 0, indexReachMs: 0 },
      }),
   };
}
