// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What `service/package/` lists a version from, out of the version's saves. */

import type { Connection, LookupConnection } from "@malloydata/malloy";
import { NOTEBOOK_FILE_SUFFIX } from "../../../constants";
import type { LoadPackageOutcome } from "../../package/load/package_load_pool";
import type { VersionToList } from "../../package/version_listing";
import { GivenSchemas } from "./given_schemas";
import type { SavedFailure, SavedModel } from "./saved_model";
import { savedFiles, type WholeSaves } from "./whole_saves";

type CompiledFile = LoadPackageOutcome["models"][number];
type Saves = Pick<
   WholeSaves,
   "made" | "inputs" | "connections" | "storedTables"
>;

/** `saves`, which are in `directory`, as the version that they make is listed from. */
export function toList(
   directory: string,
   saves: Saves,
): Pick<VersionToList, "paths" | "files" | "dialects" | "stored" | "inputs"> {
   return {
      paths: saves.made.map(({ path }) => path),
      files: filesToList(directory, saves),
      dialects: connectionsByDialect(saves),
      stored: saves.storedTables?.facts,
      inputs: saves.inputs,
   };
}

async function* filesToList(
   directory: string,
   { made }: Saves,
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

/** The connections that `saves` were compiled over: their names and dialects, and no more. */
function connectionsByDialect({
   inputs,
   connections,
}: Saves): LookupConnection<Connection> {
   const { dialects } = new GivenSchemas(inputs, connections);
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
