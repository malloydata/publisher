// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { components } from "../api";
import { BuildPlanRefreshingError, modelNotQueryable } from "../errors";
import { logger } from "../logger";
import type { PackageLookup } from "../service/server_root/environment_ports";
import { withAnnotationFacts } from "../service/core/annotations/annotation_facts";
import { lockedForCaller } from "../service/governance/discovery_lock";
import { isUnconditionalDenyAuthorize } from "../service/governance/access_gates";
import { malloyIdentifiers } from "../service/core/query_text";
import { parseSourceID } from "../service/core/source_identity";
import type { GivenValue } from "@malloydata/malloy";
import type { VersionRef } from "../service/core/identity";
import {
   ALL_MODEL_READ_PARTS,
   type Model,
   type ModelReadParts,
} from "../service/package/model";
import { withModel } from "../service/package/load_package";
import { loadedPackage } from "./loaded_package";

type ApiModel = components["schemas"]["Model"];
type ApiCompiledModel = components["schemas"]["CompiledModel"];

/**
 * `includeHiddenFilesAndSources`: also show the files a package's surface hides. It
 * changes what the model routes show, never what a query can reach, and
 * Publisher does not decide who may ask: the gateway in front of it does.
 */
interface ModelReadOptions {
   includeHiddenFilesAndSources?: boolean;
   /** The published version to read; absent, empty or null means `latest`. */
   versionId?: VersionRef;
   /**
    * The caller's givens as the trusted tier set them. A source whose
    * `#(authorize)` lock cannot admit the caller on the `#(secure)` givens is
    * omitted from the compiled model, with its queries, source info, model
    * definition and model info entries (service/governance/discovery_lock.ts). Absent:
    * every published source but those locked with `#(authorize) false`,
    * which no caller may enter.
    */
   givens?: Record<string, GivenValue>;
   /**
    * The larger parts to build and return (the read's `include`). Absent:
    * every part, and the served `modelDef` besides, as a read has always
    * been answered. Given: only those parts, and never `modelDef`.
    */
   include?: ReadonlySet<ModelReadInclude>;
}

/** The larger parts a model read may name in its `include` query parameter. */
export const MODEL_READ_INCLUDES = [
   "content",
   "modelInfo",
   "sourceInfos",
] as const;
export type ModelReadInclude = (typeof MODEL_READ_INCLUDES)[number];

/** The parts of the compiled model to build for a read's `include`. */
function partsFor(
   include: ReadonlySet<ModelReadInclude> | undefined,
): ModelReadParts {
   if (!include) return ALL_MODEL_READ_PARTS;
   return {
      modelDef: false,
      modelInfo: include.has("modelInfo"),
      sourceInfos: include.has("sourceInfos"),
   };
}

/**
 * The sources of `compiled` the caller cannot enter: those locked with an
 * unconditional deny (`#(authorize) false`), whatever the givens, and, with
 * `givens`, those whose `#(authorize)` lock cannot admit the caller on the
 * `#(secure)` givens (service/governance/discovery_lock.ts). `deniedByGivens` is the
 * second set alone.
 */
async function lockedSourcesOf(
   model: Pick<Model, "lockOutcome">,
   compiled: ApiCompiledModel,
   givens: Record<string, GivenValue> | undefined,
): Promise<{ locked: Set<string>; deniedByGivens: Set<string> }> {
   const sources = compiled.sources ?? [];
   const deniedByGivens = await lockedForCaller(
      model,
      sources.flatMap((s) => (s.name ? [s.name] : [])),
      givens,
   );
   const locked = new Set(deniedByGivens);
   for (const source of sources) {
      if (source.name && isUnconditionalDenyAuthorize(source)) {
         locked.add(source.name);
         // Denied to every caller, whatever the givens: not this caller's.
         deniedByGivens.delete(source.name);
      }
   }
   return { locked, deniedByGivens };
}

/**
 * The names among `names` that a model file's text names as a source or a
 * query: one it declares, one it refers to as a source or query (a run, an
 * extension, a join; `references` of the raw model), or one its `export`
 * lists. A field or an alias that only shares the name does not count.
 */
function namedInText(
   text: string,
   modelDef: unknown,
   names: ReadonlySet<string>,
): boolean {
   if (names.size === 0) return false;
   const def = (modelDef ?? {}) as {
      modelID?: unknown;
      contents?: Record<string, { location?: { url?: unknown } }>;
      references?: {
         type?: unknown;
         text?: unknown;
         location?: { url?: unknown };
      }[];
   };
   const file = typeof def.modelID === "string" ? def.modelID : undefined;
   for (const name of names) {
      if (file && def.contents?.[name]?.location?.url === file) return true;
   }
   for (const ref of def.references ?? []) {
      if (
         (ref.type === "exploreReference" || ref.type === "queryReference") &&
         typeof ref.text === "string" &&
         names.has(ref.text) &&
         (file === undefined || ref.location?.url === file)
      ) {
         return true;
      }
   }
   for (const list of text.matchAll(/\bexport\s*\{([^}]*)\}/g)) {
      if (malloyIdentifiers(list[1]).some((name) => names.has(name))) {
         return true;
      }
   }
   return false;
}

/** The `name` of a JSON-string entry (a `SourceInfo`), or undefined. */
function nameOfJson(info: string): string | undefined {
   try {
      return (JSON.parse(info) as { name?: string }).name;
   } catch {
      return undefined;
   }
}

/** The source a modelDef `contents` query entry runs over, when it names one. */
function querySourceOf(entry: unknown): string | undefined {
   if (!entry || typeof entry !== "object") return undefined;
   const { type, structRef } = entry as { type?: unknown; structRef?: unknown };
   if (type !== "query") return undefined;
   if (typeof structRef === "string") return structRef;
   if (structRef && typeof structRef === "object") {
      const ref = structRef as { as?: unknown; name?: unknown };
      if (typeof ref.as === "string") return ref.as;
      if (typeof ref.name === "string") return ref.name;
   }
   return undefined;
}

/**
 * `modelDef` (the served JSON) without the `hidden` names: their `contents`
 * entries (a source's SQL or table path, its fields and its annotations,
 * gate text included), their `exports`, and their `sourceRegistry` entries.
 * A named query over a hidden source is hidden with it, and its name is
 * added to `hidden`.
 */
function modelDefWithout(
   modelDef: string,
   hidden: Set<string>,
): { modelDef: string; runsKept?: boolean[] } {
   let def: {
      contents?: Record<string, unknown>;
      exports?: unknown;
      sourceRegistry?: Record<string, unknown>;
      queryList?: unknown[];
   };
   try {
      def = JSON.parse(modelDef);
   } catch {
      return { modelDef };
   }
   const contents = { ...(def.contents ?? {}) };
   for (const [name, entry] of Object.entries(contents)) {
      const over = querySourceOf(entry);
      if (over !== undefined && hidden.has(over)) hidden.add(name);
   }
   for (const name of hidden) delete contents[name];
   const registry = def.sourceRegistry
      ? Object.fromEntries(
           Object.entries(def.sourceRegistry).filter(([key, value]) => {
              const entry = (
                 value as { entry?: { name?: unknown; as?: unknown } }
              )?.entry;
              const names = [
                 parseSourceID(key)?.name ?? key,
                 entry?.name,
                 entry?.as,
              ].filter((n): n is string => typeof n === "string");
              return !names.some((n) => hidden.has(n));
           }),
        )
      : undefined;
   // A top-level `run:` reads its source inline, schema and gate included:
   // kept only when it names a source still shown (`runReadsPublished`,
   // as curation keeps them).
   const runsKept = Array.isArray(def.queryList)
      ? def.queryList.map((query) => {
           const over = querySourceOf({ type: "query", ...(query as object) });
           return over !== undefined && !hidden.has(over);
        })
      : undefined;
   const shownDef = JSON.stringify({
      ...def,
      contents,
      ...(runsKept
         ? { queryList: def.queryList!.filter((_, k) => runsKept[k]) }
         : {}),
      // Editor go-to-definition data, which names every source the file
      // uses and its fields; nothing that reads this response uses it.
      references: [],
      ...(Array.isArray(def.exports)
         ? {
              exports: (def.exports as unknown[]).filter(
                 (n) => typeof n !== "string" || !hidden.has(n),
              ),
           }
         : {}),
      ...(registry ? { sourceRegistry: registry } : {}),
   });
   return { modelDef: shownDef, runsKept };
}

/**
 * The compiled model without the `locked` sources: their `sources` entries,
 * the named `queries` over them, their `sourceInfos` (JSON strings, matched
 * on their `name`), their `modelDef` entries ({@link modelDefWithout}) and
 * their `modelInfo` entries. Returns the names it hid, queries included.
 */
function withoutLockedSources(
   compiled: ApiCompiledModel,
   locked: Set<string>,
   /**
    * The served `modelDef` text, for a read that did not build it: what a
    * hidden source takes with it is read from it. Built only when something
    * is locked; never returned.
    */
   servedModelDef?: () => string | undefined,
): { shown: ApiCompiledModel; hidden: Set<string> } {
   const hidden = new Set(locked);
   if (locked.size === 0) return { shown: compiled, hidden };
   for (const query of compiled.queries ?? []) {
      if (query.name && query.sourceName && locked.has(query.sourceName)) {
         hidden.add(query.name);
      }
   }
   const served = compiled as ApiCompiledModel & { modelDef?: string };
   const built =
      typeof served.modelDef === "string" ? served.modelDef : undefined;
   // The served `modelDef` decides what a hidden source takes with it: an
   // entry built over it (a query-shaped source, a named query) joins
   // `hidden`, so its source, source info and model info entry go too, and a
   // run that reads it is dropped. The one this read returns, else, for a read
   // that named its parts, one built for this alone and never returned: a
   // read that leaves `modelDef` out hides exactly what a full read hides.
   const text = built ?? servedModelDef?.();
   // Without it, an entry built over a locked source could not be found and
   // would be shown: refuse, as the read did before a model too large to
   // write could be served at all.
   if (text === undefined && servedModelDef !== undefined) {
      throw new Error(
         "The model is too large to write as JSON, so the sources this caller's access locks cannot be withheld from it; the read is refused.",
      );
   }
   const def = text === undefined ? undefined : modelDefWithout(text, hidden);
   const modelDef = built === undefined ? undefined : def?.modelDef;
   let modelInfo = compiled.modelInfo;
   if (modelInfo !== undefined) {
      try {
         const info = JSON.parse(modelInfo) as {
            entries?: { name?: string }[];
            anonymous_queries?: unknown[];
         };
         const runs = info.anonymous_queries;
         // Index-aligned with `queryList`; when they disagree, show none.
         const runsKept = def?.runsKept;
         modelInfo = JSON.stringify({
            ...info,
            ...(info.entries
               ? {
                    entries: info.entries.filter(
                       (e) => !e.name || !hidden.has(e.name),
                    ),
                 }
               : {}),
            ...(runs
               ? {
                    anonymous_queries:
                       runsKept && runsKept.length === runs.length
                          ? runs.filter((_, k) => runsKept[k])
                          : [],
                 }
               : {}),
         });
      } catch {
         modelInfo = undefined;
      }
   }
   const shown = {
      ...compiled,
      ...(compiled.sources
         ? {
              sources: compiled.sources.filter(
                 (s) => !hidden.has(s.name ?? ""),
              ),
           }
         : {}),
      ...(compiled.queries
         ? {
              queries: compiled.queries.filter(
                 (q) =>
                    !hidden.has(q.name ?? "") &&
                    (!q.sourceName || !hidden.has(q.sourceName)),
              ),
           }
         : {}),
      ...(compiled.sourceInfos
         ? {
              sourceInfos: compiled.sourceInfos.filter(
                 (info) => !hidden.has(nameOfJson(info) ?? ""),
              ),
           }
         : {}),
      ...(modelDef !== undefined ? { modelDef } : {}),
      ...(modelInfo !== undefined ? { modelInfo } : {}),
   } as ApiCompiledModel;
   if (modelInfo === undefined) delete shown.modelInfo;
   return { shown, hidden };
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
      return withModel(p, modelPath, async (model) => {
         // No such file, a notebook and a file off the surface answer the same
         // 404 text as the query route, so the read cannot tell them apart.
         if (!model || model.getType() === "notebook") {
            throw modelNotQueryable(modelPath);
         }
         if (!includeHiddenFilesAndSources) model.assertFileOnSurface();
         // The file text is read without the package lock (callers reachable
         // from `Model.getModel()` must not take it): a mid-swap read sees the
         // old file, the new one, or ENOENT, and ENOENT only withholds the text.
         const wantsText = !options.include || options.include.has("content");
         const parts = partsFor(options.include);
         const hidden =
            parts.modelDef || parts.modelInfo || parts.sourceInfos
               ? await p.hiddenSources(
                    model,
                    model.joinTargets(),
                    options.givens,
                    includeHiddenFilesAndSources
                       ? undefined
                       : model.publishedSourceIds(),
                 )
               : undefined;
         const [compiled, sourceText] = await Promise.all([
            // A join says of a source hidden from this caller only what the
            // join itself wrote (service/model/hidden_joins.ts).
            model.getModel(parts, hidden),
            // Withheld when the text names a source the file does not publish,
            // unless the caller asked to see the files off the surface. Not read
            // at all when `include` leaves `content` out.
            wantsText
               ? p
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
                          error:
                             error instanceof Error
                                ? error.message
                                : String(error),
                       });
                       return undefined;
                    })
               : undefined,
         ]);
         const withFacts = withAnnotationFacts(
            compiled,
            model.annotationFacts(),
            servedPlanIfAvailable(p),
         );
         // A source the caller cannot enter is withheld with all it shows:
         // its schema, its SQL, its gate. So is a file text that names one the
         // caller's lock denies, whatever the caller asked to see; a source
         // every caller is denied (`#(authorize) false`) leaves the text to
         // curation, as before, so an admitted caller's editor reads it.
         const { locked, deniedByGivens } = await lockedSourcesOf(
            model,
            withFacts,
            options.givens,
         );
         const { shown } = withoutLockedSources(withFacts, locked, () =>
            model.servedModelDefText(),
         );
         const textShown =
            sourceText !== undefined &&
            !namedInText(sourceText, model.getModelDef(), deniedByGivens);
         const imports = p.importedModelPaths(modelPath);
         return textShown
            ? { ...shown, imports, sourceText }
            : { ...shown, imports };
      });
   }
}

/**
 * The plan `…/build-plan` serves, or undefined while it is not available
 * (not derived, or its extracts still planning): a model read never waits
 * on the plan, and omits the facts read from it instead.
 */
function servedPlanIfAvailable(p: {
   isBuildPlanUnavailable(): boolean;
   getBuildPlan(): components["schemas"]["BuildPlan"];
}): components["schemas"]["BuildPlan"] | undefined {
   if (p.isBuildPlanUnavailable()) return undefined;
   try {
      return p.getBuildPlan();
   } catch (error) {
      if (error instanceof BuildPlanRefreshingError) return undefined;
      throw error;
   }
}
