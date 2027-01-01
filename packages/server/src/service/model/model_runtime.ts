// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import "../core/native_type_names";
import "../core/annotations/tag_copies";
import {
   FixedConnectionMap,
   MalloyConfig,
   type Connection,
   type ModelDef,
   type ModelMaterializer,
   type QueryMaterializer,
   Runtime,
   type VirtualMap,
} from "@malloydata/malloy";
import { fileURLToPath } from "url";
import * as Malloy from "@malloydata/malloy-interfaces";
import { DataStyles } from "@malloydata/render";
import * as fs from "fs/promises";
import { MODEL_FILE_SUFFIX, NOTEBOOK_FILE_SUFFIX } from "../../constants";
import { HackyDataStylesAccumulator } from "./data_styles";
import { ModelNotFoundError } from "../../errors";
import { logger } from "../../logger";
import type { SerializedNotebookCell } from "../package/load/notebook_cell_wire";
import { safeJoinUnderRoot } from "../../path_safety";
import { BuildManifest } from "../materialization/domain/types";
import {
   confinedPackagePath,
   ImportOutsidePackageError,
   importOutsidePackageProblem,
   packageRelativePath,
   packageURLReader,
} from "../../utils";
import { parseMalloynb } from "../deprecated/malloynb";
import { compileURL } from "../core/compile_root";
import { FileImports } from "./file_imports";
import { overlayKey } from "../core/overlay_key";
import { extractRerooterOf } from "../extracts/extract_rerooter";
import { copiedFileOf } from "../core/variant_copy";
import {
   compileNotebookCells,
   type RunnableNotebookCell,
} from "./model_notebook_cell";

export type ModelType = "model" | "notebook";

export type ModelConnectionInput = MalloyConfig | Map<string, Connection>;

/**
 * `overlay` maps an absolute `file://` URL to text served INSTEAD of reading
 * that path from disk. It lets pre-aggregation's synthesized (never written)
 * model live at a URL inside the package directory, so its `import` of the
 * author's model resolves, and serves a request's `files` overlay
 * (`request_overlay.ts`). `modelPath` must exist on disk unless the overlay
 * holds it.
 */
export async function createModelRuntime(
   packagePath: string,
   modelPath: string,
   malloyConfig: ModelConnectionInput,
   options?: {
      buildManifest?: BuildManifest["entries"];
      overlay?: ReadonlyMap<string, string>;
      /**
       * Overlay keys whose text is read as written, never re-rooted. Each
       * must be an `overlay` entry Publisher generated from re-rooted text
       * (a variant's file at an author file's URL, declaring_file_variant.ts),
       * never author or request text. A key the overlay does not hold is
       * read from disk and re-rooted as any other file is.
       */
      written?: ReadonlySet<string>;
      /** What the model is loaded with, for its imports. */
      virtualMap?: VirtualMap;
   },
): Promise<{
   runtime: Runtime;
   modelURL: URL;
   importBaseURL: URL;
   dataStyles: DataStyles;
   modelType: ModelType;
   /** The bytes the compiler read for the model's own `url`, first read
    *  winning; undefined until a compile has read it, and for any other url. */
   compiledTextFor: (url: URL) => string | undefined;
   /**
    * The text the compiler was handed for the model's own `url` when an
    * extract's re-root rewrote it (so the IR's locations index it, not
    * {@link compiledTextFor}'s); undefined when it was read as it is.
    */
   rerootedTextFor: (url: URL) => string | undefined;
}> {
   // Contain the caller-supplied model path inside the package directory;
   // a path that resolves outside it is reported as a missing model, which
   // is all a caller is entitled to learn.
   let fullModelPath: string;
   try {
      fullModelPath = safeJoinUnderRoot(packagePath, modelPath);
   } catch {
      throw new ModelNotFoundError(`${modelPath} does not exist.`);
   }
   const modelURL = compileURL(modelPath);
   // A model the overlay holds is the overlay's, whether or not it is on disk.
   const overlaidModel = options?.overlay?.has(overlayKey(modelURL)) === true;
   if (!overlaidModel) {
      // A model file that is a link out of the package is refused before it
      // is looked at, the same whether or not its target exists.
      // A package that is not there has no models, rather than a link out.
      try {
         await fs.realpath(packagePath);
      } catch {
         throw new ModelNotFoundError(`${modelPath} does not exist.`);
      }
      try {
         await confinedPackagePath(packagePath, modelURL);
      } catch (error) {
         if (error instanceof ImportOutsidePackageError) {
            throw importOutsidePackageProblem();
         }
         throw error;
      }
      try {
         if (!(await fs.stat(fullModelPath)).isFile()) {
            throw new ModelNotFoundError(`${modelPath} is not a file.`);
         }
      } catch {
         throw new ModelNotFoundError(`${modelPath} does not exist.`);
      }
   }

   let modelType: ModelType;
   if (modelPath.endsWith(MODEL_FILE_SUFFIX)) {
      modelType = "model";
   } else if (modelPath.endsWith(NOTEBOOK_FILE_SUFFIX)) {
      modelType = "notebook";
   } else {
      throw new ModelNotFoundError(
         `${modelPath} is not a valid model name.  Model files must end in .malloy or .malloynb.`,
      );
   }

   const baseUrl = new URL(".", modelURL);
   const importBaseURL = baseUrl;
   const overlay = options?.overlay;
   // Disk reads stay inside the package; the overlay's virtual files are
   // served before the disk is asked.
   const diskReader = packageURLReader(packagePath);
   const inner =
      overlay && overlay.size > 0
         ? {
              readURL: async (url: URL) =>
                 overlay.get(overlayKey(url)) ??
                 (await diskReader.readURL(url)),
           }
         : diskReader;
   // The build plan, the served copy's and the legs' compiles read through
   // here too.
   const asCompiled = packageCompiledText(packagePath, malloyConfig);
   // Only the model's own text: the Runtime lives as long as the Model, and imports' text is never asked for.
   let modelText: string | undefined;
   let rerootedModelText: string | undefined;
   const urlReader = new HackyDataStylesAccumulator({
      readURL: async (url: URL) => {
         const contents = await inner.readURL(url);
         const text =
            typeof contents === "string" ? contents : contents.contents;
         const key = overlayKey(url);
         const compiled =
            overlay?.has(key) && options?.written?.has(key)
               ? text
               : await asCompiled(url, text);
         if (
            modelText === undefined &&
            url.toString() === modelURL.toString()
         ) {
            modelText = text;
            if (compiled !== text) rerootedModelText = compiled;
         }
         if (compiled === text) return contents;
         return typeof contents === "string"
            ? compiled
            : { ...contents, contents: compiled };
      },
   });

   // Request runtimes borrow the cached package MalloyConfig. The package
   // owns release; callers must not release this runtime per request.
   const config = toMalloyConfig(malloyConfig);
   const runtime = new Runtime({
      urlReader,
      config,
      cacheManager: new FileImports({
         connections: config.connections,
         virtualMap: options?.virtualMap,
      }),
      buildManifest: options?.buildManifest
         ? { entries: options.buildManifest, strict: false }
         : undefined,
   });
   const dataStyles = urlReader.getHackyAccumulatedDataStyles();
   return {
      runtime,
      modelURL,
      importBaseURL,
      dataStyles,
      modelType,
      compiledTextFor: (url: URL) =>
         url.toString() === modelURL.toString() ? modelText : undefined,
      rerootedTextFor: (url: URL) =>
         url.toString() === modelURL.toString() ? rerootedModelText : undefined,
   };
}

export function toMalloyConfig(input: ModelConnectionInput): MalloyConfig {
   if (input instanceof MalloyConfig) {
      return input;
   }

   const malloyConfig = new MalloyConfig({ connections: {} });
   malloyConfig.wrapConnections(() => new FixedConnectionMap(input, "duckdb"));
   return malloyConfig;
}

export async function createModelMaterializer(
   runtime: Runtime,
   importBaseURL: URL,
   modelURL: URL,
   modelPath: string,
): Promise<{
   modelMaterializer: ModelMaterializer | undefined;
   runnableNotebookCells: RunnableNotebookCell[] | undefined;
}> {
   if (modelPath.endsWith(MODEL_FILE_SUFFIX)) {
      const modelMaterializer = await getStandardModelMaterializer(
         runtime,
         importBaseURL,
         modelURL,
         modelPath,
      );
      return {
         modelMaterializer,
         runnableNotebookCells: undefined,
      };
   } else if (modelPath.endsWith(NOTEBOOK_FILE_SUFFIX)) {
      const { modelMaterializer: mm, runnableNotebookCells: rnc } =
         await getNotebookModelMaterializer(
            runtime,
            importBaseURL,
            modelURL,
            modelPath,
         );
      return {
         modelMaterializer: mm,
         runnableNotebookCells: rnc,
      };
   } else {
      throw new Error(
         `${modelPath} is not a valid model name.  Model files must end in .malloy or .malloynb.`,
      );
   }
}

async function getStandardModelMaterializer(
   runtime: Runtime,
   importBaseURL: URL,
   modelURL: URL,
   modelPath: string,
): Promise<ModelMaterializer> {
   const mm = runtime.loadModel(modelURL, { importBaseURL });
   if (!mm) {
      throw new Error(`Invalid model ${modelPath}.`);
   }
   return mm;
}

async function getNotebookModelMaterializer(
   runtime: Runtime,
   importBaseURL: URL,
   modelURL: URL,
   modelPath: string,
): Promise<{
   modelMaterializer: ModelMaterializer | undefined;
   runnableNotebookCells: RunnableNotebookCell[];
}> {
   let fileContents = undefined;
   let parse = undefined;

   try {
      // Through the runtime's reader: confined to the package, overlay first.
      const read = await runtime.urlReader.readURL(modelURL);
      fileContents = typeof read === "string" ? read : read.contents;
   } catch (error) {
      if (error instanceof ImportOutsidePackageError) {
         throw importOutsidePackageProblem();
      }
      throw new ModelNotFoundError("Model not found: " + modelPath);
   }

   try {
      parse = parseMalloynb(fileContents, modelPath);
   } catch {
      throw new Error("Could not parse model: " + modelPath);
   }

   const { materializer, cells } = await compileNotebookCells(
      runtime,
      importBaseURL,
      parse.statements,
   );
   return {
      modelMaterializer: materializer,
      runnableNotebookCells: cells.map(
         (cell): RunnableNotebookCell =>
            cell.type === "markdown"
               ? cell
               : {
                    type: "code",
                    text: cell.text,
                    ...(cell.line !== undefined ? { line: cell.line } : {}),
                    runnable: cell.query?.runnable,
                    modelDef: cell.modelDef,
                    newSources: cell.newSources,
                    queryInfo: cell.queryInfo,
                 },
      ),
   };
}

// ──────────────────────────────────────────────────────────────────────
// Helpers for hydrating worker-compiled models on the main thread
// ──────────────────────────────────────────────────────────────────────

/**
 * How each package file's text reads to a compile under `malloyConfig`, as
 * the package's load compiles it: an extract's target answered from its
 * stored copy, never live, and a note the load did not bind refused
 * (extracts/extract_binding.ts, rerootedText). Other text is as read.
 */
function packageCompiledText(
   packagePath: string,
   malloyConfig: ModelConnectionInput,
): (url: URL, text: string) => Promise<string> {
   const binder = extractRerooterOf(malloyConfig);
   return async (url, text) => {
      if (!binder || url.protocol !== "file:") return text;
      // As spelled, or through the package's realpath, which the reader
      // also accepts; a file outside, the reader refuses.
      const relative = packageRelativePath(packagePath, fileURLToPath(url));
      if (relative === undefined) return text;
      // A variant's copy of a declaring file reads as the file it copies.
      return binder.rerootedText(copiedFileOf(relative), text);
   };
}

/**
 * The `_` methods are `@internal` in Malloy but are the only way to build a
 * materializer from an existing modelDef/queryDef without recompiling.
 */
export type HydrationRuntime = Runtime & {
   _loadModelFromModelDef(modelDef: ModelDef): ModelMaterializer;
};
export type HydrationMaterializer = ModelMaterializer & {
   _loadQueryFromQueryDef(query: unknown): QueryMaterializer;
};

export function makeHydrationRuntime(
   packagePath: string,
   malloyConfig: ModelConnectionInput,
   buildManifest?: BuildManifest["entries"],
): HydrationRuntime {
   // A compile on the hydrated model that reads a file reads it as every
   // other compile of the package does.
   const asCompiled = packageCompiledText(packagePath, malloyConfig);
   const diskReader = packageURLReader(packagePath);
   const urlReader = new HackyDataStylesAccumulator({
      readURL: async (url: URL) => {
         const read = await diskReader.readURL(url);
         return asCompiled(
            url,
            typeof read === "string" ? read : read.contents,
         );
      },
   });
   const config = toMalloyConfig(malloyConfig);
   // Malloy substitutes a persisted source for its materialized table at
   // getSQL time only when the runtime carries the manifest; without it the
   // hydrated model recomputes from base tables. `strict: false` serves live
   // any source absent from the manifest.
   return new Runtime({
      urlReader,
      config,
      buildManifest: buildManifest
         ? { entries: buildManifest, strict: false }
         : undefined,
   }) as HydrationRuntime;
}

/** Build live `RunnableNotebookCell[]` from worker-emitted cell data, without recompiling. */
export function hydrateNotebookCells(
   runtime: HydrationRuntime,
   notebookCells: SerializedNotebookCell[] | undefined,
): RunnableNotebookCell[] {
   if (!notebookCells) return [];
   return notebookCells.map((sc): RunnableNotebookCell => {
      if (sc.type === "markdown") {
         return { type: "markdown", text: sc.text };
      }
      const cellModelDef = sc.cellModelDef as ModelDef | undefined;
      let modelMaterializer: ModelMaterializer | undefined;
      let runnable: QueryMaterializer | undefined;
      if (cellModelDef) {
         modelMaterializer = runtime._loadModelFromModelDef(cellModelDef);
         if (sc.cellQueryDef !== undefined) {
            try {
               runnable = (
                  modelMaterializer as HydrationMaterializer
               )._loadQueryFromQueryDef(sc.cellQueryDef);
            } catch (error) {
               // Only possible if Malloy's internal shape drifts; drop the
               // runnable rather than fail the whole notebook.
               logger.warn("Failed to hydrate notebook cell queryDef", {
                  error,
               });
            }
         }
      }
      return {
         type: "code",
         text: sc.text,
         ...(sc.line !== undefined ? { line: sc.line } : {}),
         runnable,
         modelDef: cellModelDef,
         newSources: sc.newSources as Malloy.SourceInfo[] | undefined,
         queryInfo: sc.queryInfo as Malloy.QueryInfo | undefined,
      };
   });
}

/**
 * Cells for a notebook with no `modelDef` (all markdown), so `getNotebook()`
 * can still serve the raw text.
 */
export function hydrateMarkdownOnlyCells(
   notebookCells: SerializedNotebookCell[] | undefined,
): RunnableNotebookCell[] | undefined {
   if (!notebookCells) return undefined;
   return notebookCells.map((sc): RunnableNotebookCell => {
      if (sc.type === "markdown") return { type: "markdown", text: sc.text };
      return { type: "code", text: sc.text };
   });
}
