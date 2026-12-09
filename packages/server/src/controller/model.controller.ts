// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { components } from "../api";
import { BuildPlanRefreshingError, ModelNotFoundError } from "../errors";
import { logger } from "../logger";
import type { PackageLookup } from "../service/environment_ports";
import { withAnnotationFacts } from "../service/annotation_facts";
import { lockedForCaller } from "../service/discovery_lock";
import type { GivenValue } from "@malloydata/malloy";
import type { VersionRef } from "../service/identity";
import type { Model } from "../service/model";
import { loadedPackage } from "./loaded_package";

type ApiModel = components["schemas"]["Model"];
type ApiCompiledModel = components["schemas"]["CompiledModel"];

/**
 * `includeHiddenFilesAndSources`: also show the files a package's surface hides. It
 * changes what the model routes show, never what a query can reach, and
 * Publisher does not decide who may ask: the gateway in front of it does.
 */
export interface ModelReadOptions {
   includeHiddenFilesAndSources?: boolean;
   /** The published version to read; absent, empty or null means `latest`. */
   versionId?: VersionRef;
   /**
    * The caller's givens as the trusted tier set them. A source whose
    * `#(authorize)` lock cannot admit the caller on the `#(secure)` givens is
    * omitted from the compiled model, with its queries and source info
    * (service/discovery_lock.ts). Absent: every published source.
    */
   givens?: Record<string, GivenValue>;
}

/**
 * The compiled model without the sources the caller cannot enter: their
 * `sources` entries, the named `queries` over them, and their `sourceInfos`
 * (JSON strings, matched on their `name`).
 */
async function withoutLockedSources(
   model: Pick<Model, "lockOutcome">,
   compiled: ApiCompiledModel,
   givens: Record<string, GivenValue>,
): Promise<ApiCompiledModel> {
   const locked = await lockedForCaller(
      model,
      (compiled.sources ?? []).flatMap((s) => (s.name ? [s.name] : [])),
      givens,
   );
   if (locked.size === 0) return compiled;
   const nameOfInfo = (info: string): string | undefined => {
      try {
         return (JSON.parse(info) as { name?: string }).name;
      } catch {
         return undefined;
      }
   };
   return {
      ...compiled,
      ...(compiled.sources
         ? {
              sources: compiled.sources.filter(
                 (s) => !locked.has(s.name ?? ""),
              ),
           }
         : {}),
      ...(compiled.queries
         ? {
              queries: compiled.queries.filter(
                 (q) => !q.sourceName || !locked.has(q.sourceName),
              ),
           }
         : {}),
      ...(compiled.sourceInfos
         ? {
              sourceInfos: compiled.sourceInfos.filter(
                 (info) => !locked.has(nameOfInfo(info) ?? ""),
              ),
           }
         : {}),
   };
}

export class ModelController {
   private environmentStore: PackageLookup;

   constructor(environmentStore: PackageLookup) {
      this.environmentStore = environmentStore;
   }

   public async listModels(
      environmentName: string,
      packageName: string,
      options: ModelReadOptions = {},
   ): Promise<ApiModel[]> {
      const p = await loadedPackage(
         this.environmentStore,
         environmentName,
         packageName,
         options.versionId,
      );
      return p.listModels(options);
   }

   public async getModel(
      environmentName: string,
      packageName: string,
      modelPath: string,
      options: ModelReadOptions = {},
   ): Promise<ApiCompiledModel> {
      const includeHiddenFilesAndSources =
         options.includeHiddenFilesAndSources === true;
      const p = await loadedPackage(
         this.environmentStore,
         environmentName,
         packageName,
         options.versionId,
      );
      const model = p.getModel(modelPath);
      if (!model) {
         throw new ModelNotFoundError(`${modelPath} does not exist`);
      }
      if (model.getType() === "notebook") {
         throw new ModelNotFoundError(`${modelPath} is a notebook`);
      }
      // A file nobody can query is not shown either: same rule, same 404
      // text as the query route.
      if (!includeHiddenFilesAndSources) model.assertFileOnSurface();
      // The file text is read without the package lock (callers reachable
      // from `Model.getModel()` must not take it): a mid-swap read sees the
      // old file, the new one, or ENOENT, and ENOENT only withholds the text.
      const [compiled, sourceText] = await Promise.all([
         model.getModel(),
         // Withheld when the text names a source the file does not publish,
         // unless the caller asked to see the files off the surface.
         p
            .getModelFileText(modelPath)
            .then((text) =>
               includeHiddenFilesAndSources || model.showsFileText(text)
                  ? text
                  : undefined,
            )
            .catch((error: unknown) => {
               logger.warn("getModel: model source text unavailable", {
                  environmentName,
                  packageName,
                  modelPath,
                  error: error instanceof Error ? error.message : String(error),
               });
               return undefined;
            }),
      ]);
      const withFacts = withAnnotationFacts(
         compiled,
         model.annotationFacts(),
         servedPlanIfAvailable(p),
      );
      const shown = options.givens
         ? await withoutLockedSources(model, withFacts, options.givens)
         : withFacts;
      return sourceText === undefined ? shown : { ...shown, sourceText };
   }
}

/**
 * The plan `…/build-plan` serves, or undefined while it is not available
 * (not derived, or its extracts still planning): a model read never waits
 * on the plan, and omits the facts read from it instead.
 */
function servedPlanIfAvailable(p: {
   isBuildPlanUnavailable(): boolean;
   getServedBuildPlan(): components["schemas"]["BuildPlan"];
}): components["schemas"]["BuildPlan"] | undefined {
   if (p.isBuildPlanUnavailable()) return undefined;
   try {
      return p.getServedBuildPlan();
   } catch (error) {
      if (error instanceof BuildPlanRefreshingError) return undefined;
      throw error;
   }
}
