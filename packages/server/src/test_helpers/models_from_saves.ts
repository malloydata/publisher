// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import * as fs from "fs";
import * as path from "path";
import type {
   GivenConnection,
   GivenInput,
} from "../service/compile/saves/given_schemas";
import type { MadeSave } from "../service/compile/saves/make_saves";
import type { MissingInput } from "../service/compile/saves/model_keys";
import { SaveStore } from "../service/compile/saves/save_store";
import type {
   SavedFailure,
   SavedModel,
} from "../service/compile/saves/saved_model";
import { makeWholeSaves } from "../service/compile/saves/whole_saves";
import { queryBoundaryActive } from "../service/core/package_manifest";
import type {
   LoadPackageOutcome,
   PackageLoadPool,
} from "../service/package/load/package_load_pool";

type Loaded = LoadPackageOutcome["models"][number];

/** Reads what the maker lacks from an empty DuckDB: the packages hold their rows. */
async function readOf(missing: MissingInput[], duckdb: DuckDBConnection) {
   const connections: GivenConnection[] = [];
   const inputs: GivenInput[] = [];
   for (const input of missing) {
      if (input.kind === "connection") {
         connections.push({ name: input.connection, dialect: "duckdb" });
      } else if (input.kind === "sql") {
         const { structDef, error } = await duckdb.fetchSchemaForSQLStruct(
            {
               type: "sql_select",
               name: input.sql,
               selectStr: input.sql,
               connection: input.connection,
               dialect: "duckdb",
               fields: [],
            } as unknown as Parameters<
               DuckDBConnection["fetchSchemaForSQLStruct"]
            >[0],
            {},
         );
         if (!structDef) throw new Error(error);
         inputs.push({ ...input, schema: structDef });
      } else {
         const { schemas, errors } = await duckdb.fetchSchemaForTables(
            { table: input.name },
            {},
         );
         if (!schemas.table) throw new Error(errors.table);
         inputs.push({ ...input, schema: schemas.table });
      }
   }
   return { inputs, connections };
}

/** What the maker makes of the model files `paths` of the package in `folder`. */
export async function savesOf(
   folder: string,
   paths: string[],
   duckdb: DuckDBConnection,
): Promise<MadeSave[]> {
   const directory = fs.mkdtempSync(path.join(folder, "..", "saves-"));
   try {
      const { made } = await makeWholeSaves(
         {
            folder,
            directory,
            paths,
            inputs: [],
            connections: [{ name: "duckdb" }],
            queriesLimited: true,
         },
         (missing) => readOf(missing, duckdb),
      );
      return made;
   } finally {
      fs.rmSync(directory, { recursive: true, force: true });
   }
}

/**
 * What the load worker answered, with every model in place of its own taken
 * from a save: made by the maker, each file over the saves of its imports,
 * and read back from disk. The saves go to `saves`, which may hold those of
 * other versions, or to a folder of this load's own.
 */
export async function withModelsFromSaves(
   outcome: LoadPackageOutcome,
   {
      packagePath,
   }: Pick<Parameters<PackageLoadPool["loadPackage"]>[0], "packagePath">,
   saves?: string,
): Promise<LoadPackageOutcome> {
   const directory =
      saves ?? fs.mkdtempSync(path.join(packagePath, "..", "saves-"));
   const duckdb = new DuckDBConnection("duckdb", ":memory:", packagePath);
   try {
      const { made } = await makeWholeSaves(
         {
            folder: packagePath,
            directory,
            paths: outcome.models.map(({ modelPath }) => modelPath),
            inputs: [],
            connections: [{ name: "duckdb" }],
            queriesLimited: queryBoundaryActive(outcome.packageMetadata),
         },
         (missing) => readOf(missing, duckdb),
      );
      const store = new SaveStore(directory);
      const models: Loaded[] = [];
      for (const { path: modelPath, key, ...rest } of made) {
         const read = await store.get(key!);
         if (!read.found) throw new Error(JSON.stringify(rest));
         models.push(
            modelOf(modelPath, read.value as SavedModel | SavedFailure),
         );
      }
      return { ...outcome, models };
   } finally {
      await duckdb.close();
      if (!saves) fs.rmSync(directory, { recursive: true, force: true });
   }
}

/** A save as the load worker would answer the model. Every field is the save's. */
function modelOf(modelPath: string, save: SavedModel | SavedFailure): Loaded {
   const modelType = modelPath.endsWith(".malloynb") ? "notebook" : "model";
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
            isCompilationError: status === 424 && !problems,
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
         : { modelSourceText: text }),
      ...(entities && {
         entities:
            entities.status === "failed"
               ? entities
               : { ...entities, durationMs: 0, indexReachMs: 0 },
      }),
   };
}
