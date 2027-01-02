// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Compiles the generated `#(materialize)` build companion (see
 * build_file_generator.ts), as rollup_compile.ts compiles the rollup
 * companion: the text is served from an overlay at a URL beside the author's
 * model, so its `import` resolves while it never shows up in
 * `getModelPaths()`, the API or the package's own compile, and cannot go stale
 * against the author's edits.
 */

import {
   buildSQL,
   declaredBuild,
   buildTargetsOf,
} from "../../governance/build_statement";
import { mkSourceID, parseSourceID } from "../../core/source_identity";
import { storesOwnOutput } from "../domain/identity_build";
import { errorCodeOf } from "../../../error_code";
import { redactSecrets } from "../../../redaction";
import type { RefusedReason } from "../domain/types";
import {
   hiddenAccess,
   modelDefIfAny,
   modelDefOf,
   modelDefOfModel,
} from "../../model/ir/compiled_model";
import {
   type Runtime,
   type Model as MalloyModel,
   type ModelMaterializer,
} from "@malloydata/malloy";
import * as path from "path";
import { identifier, stringLiteral } from "../../core/malloy_text";
import { fileURLToPath, pathToFileURL } from "url";
import { reportPlanDiagnostic } from "./plan_diagnostics";
import { plannedSources, presentAs } from "./addressing";
import type { OtherFileBases } from "./stored_base_copy";
import type { PersistSource } from "@malloydata/malloy";
import type { Omission } from "../domain/omitted_sources";
import { capabilitiesOf } from "../domain/dialect";
import {
   keyCheckCompilerKey,
   type KeyCheckCompiler,
} from "../domain/key_check";
import {
   type JoinedCopySide,
   buildCopyDeclarationAt,
   buildCopyName,
   buildCopyText,
   chainCopyName,
   crossFileCopyTexts,
   storedSourcesCopyText,
} from "./materialize_build_copy";
import {
   chainLevels,
   generatedNamesOf,
   generateBuildFiles,
   givenReadTerms,
   levelFileName,
   MATERIALIZE_COMPANION_SUFFIX,
   withoutParent,
} from "./build_file_generator";
import {
   chainVerdict,
   queryHopOptsOut,
   storedParentOf,
   extensionRefusal,
   chainReachesPersisted,
   chainThroughFile,
   chainWithinFile,
   crossFileEntries,
   crossFileJoinedCandidates,
   withCrossFileJoinedStored,
   withOriginalsPassedOn,
   type ModelContext,
   planModelMaterialize,
   materializedUnbuiltReason,
   incoherentIncrementalReason,
   materializeRefusal,
} from "./materialize_plan";
import type { MaterializeRefusal } from "./refusal";
import { MATERIALIZE_INVALID_CODE } from "../../core/annotations/annotation_reader";
import { tableOwnerOf } from "./declaration";
import { type MaterializePlan } from "../domain/table_plans";
import {
   UPSTREAM_TABLE_UNUSABLE_REASON,
   optsOutOwn,
   readsInATimeZone,
   readsWithOtherArguments,
} from "./downstream_upstreams";
import type { TermUse } from "../domain/read_time_terms";
import { declarationOf } from "./materialize_read_time";
import { importRewrites } from "../text/declaration_text";
import type { SourceDefLike } from "./build_file_generator";
import {
   companionFailure,
   companionOmissions,
   type CompanionFailure,
   declaredInModel,
   GeneratedFiles,
   type SynthesizedRuntimeFactory,
} from "../text/generated_files";
import {
   exportListedNames,
   persistBlankedText,
} from "../text/persist_blanking";
import { stepsOutside } from "../../../path_safety";
import { SourceMap, reachableSourceIDs } from "../text/source_map";
import { fileKey, overlayKey } from "../../core/overlay_key";
import { leftOutWindowTerms } from "./rolling_window";
import { storedColumnsOfOutput } from "../stored_column_types";
import {
   probeSourceDependence,
   type FieldDependence,
   type ProbeCompiler,
} from "../../model/probe_compiler";

interface GeneratedMaterialize {
   /** The sources the generator planned. Never empty. */
   plans: MaterializePlan[];
   /** The compiled companion: its build targets are the generated sources. */
   model: MalloyModel;
   materializer: ModelMaterializer;
   runtime: Runtime;
   /** The generated text, for logging and tests. */
   text: string;
   /**
    * The build copies of the author's model, by the sourceID of the source each is for
    *: the author's text with that source's read-time terms taken out.
    */
   buildCopies?: ReadonlyMap<string, string>;
   /**
    * The URL of every file generated beside the author's (the companion, its
    * level files and the build copies). A source declared in one that no plan
    * names (a parent a build copy re-roots) shares a generated source's
    * table and is no build of its own.
    */
   generatedURLs: ReadonlySet<string>;
   /**
    * The text of every file generated beside the author's, by URL: what a
    * compile that imports a generated build source needs (rollup_compile.ts,
    * a rollup over a stored `#(materialize)` base), and the companions of the
    * files an extension's parent is declared in (`buildsOver.crossFile`),
    * which its build copies import.
    */
   files: ReadonlyMap<string, string>;
   /**
    * The author's sourceID of each generated build source this companion's
    * builds may name, by the generated source's own sourceID: its own plans'
    * and those of the companions it compiled over.
    */
   renames: ReadonlyMap<string, string>;
   /**
    * Each uniqueness check's compiler over a run's compiler manifest, by
    * {@link keyCheckCompilerKey}: compiled through the companion, which only
    * this process holds.
    */
   checkCompilers: ReadonlyMap<string, KeyCheckCompiler>;
}

/** Where the generated companion for `modelPath` lives, as an absolute URL. */
function materializeCompanionURL(packagePath: string, modelPath: string): URL {
   // pathToFileURL, not `file://${path}`: on Windows the path is `D:\…`, and
   // the overlay key must match the URL Malloy normalizes to.
   return pathToFileURL(
      `${path.join(packagePath, modelPath)}${MATERIALIZE_COMPANION_SUFFIX}`,
   );
}

/**
 * `foreign` with each plan that builds from the original data passed on to
 * the plans over it ({@link withOriginalsPassedOn}), none keeping a parent.
 */
function overOriginalsOnly(foreign: CrossFileParents): CrossFileParents {
   const plans = withOriginalsPassedOn(foreign.plans);
   const unlinked = new Set(
      plans.flatMap((p) => (p.readsOriginals ? [p.sourceID] : [])),
   );
   return {
      ...foreign,
      plans,
      parents: new Map(
         [...foreign.parents].filter(([id]) => !unlinked.has(id)),
      ),
   };
}

/**
 * Whether a build of `sourceID` over stored `sides` of other files must read
 * the original data: a time zone is set in what it or a side reads. A side is
 * read in its own file, which sees a zone this one's import can hide.
 */
function linksInATimeZone(
   sourceID: string,
   map: SourceMap,
   contents: unknown,
   sides: { sourceID: string; plan?: MaterializePlan; map?: SourceMap }[],
): boolean {
   return (
      readsInATimeZone(map.node(sourceID)?.def, { contents }, map) ||
      sides.some(
         (side) =>
            side.plan?.readsOriginals ||
            (side.map !== undefined &&
               readsInATimeZone(
                  side.map.node(side.sourceID)?.def,
                  side.map.model(),
                  side.map,
               )),
      )
   );
}

/**
 * Whether `plan`'s build reads the original data, not the table of `parent`,
 * a stored source of another file it reaches at `entryID` there: for a time
 * zone ({@link linksInATimeZone}), or an argument other than the parent's
 * default ({@link readsWithOtherArguments}), as either file shows it.
 */
function readsPast(
   parent: MaterializePlan,
   parentMap: SourceMap,
   entryID: string,
   plan: MaterializePlan,
   ownMap: SourceMap,
): boolean {
   const { sourceID } = parent;
   const { contents } = ownMap.model() as { contents?: unknown };
   const side = { sourceID, plan: parent, map: parentMap };
   if (linksInATimeZone(plan.sourceID, ownMap, contents, [side])) return true;
   const stored = { sourceID, def: parentMap.node(sourceID)?.def };
   const past = (id: string, map: SourceMap) =>
      readsWithOtherArguments(map.node(id)?.def, map.model(), map, stored);
   return past(plan.sourceID, ownMap) || past(entryID, parentMap);
}

/**
 * Plan, generate and compile the build companion for one author model.
 * `generated` is undefined when the model declares no plannable
 * `#(materialize)`, or when the companion does not compile: a failure is a
 * publisher bug (the text is generated), so it is logged at `error` level and
 * costs that model its generated builds and nothing else. `refused` holds the
 * declarations the generator would not plan, for the caller to report; the
 * eligibility gates judge the generated sources like any persist source once
 * they are in the plan.
 */
export async function tryCompileMaterializeCompanion(args: {
   packagePath: string;
   modelPath: string;
   contents: Record<string, unknown>;
   /**
    * The author model's `ModelDef.givens`, which its read-time terms read.
    * Required: without it every given-reading `where:` is refused.
    */
   givens: Record<string, unknown>;
   getRuntime: SynthesizedRuntimeFactory;
   /**
    * Compiles probes against the author's model: which of each planned
    * source's computed dimensions read a given, the current time or the query
    * time zone. Absent: the IR walks alone decide.
    */
   probe?: ProbeCompiler;
   /**
    * The model files whose companions are being compiled up the stack, for
    * a parent's companion compiled for an extension in another file: one
    * already on it is not compiled again (an import cycle).
    */
   crossFileStack?: ReadonlySet<string>;
   /**
    * Each model file's companion as a cross-file parent's file, compiled
    * once per package plan and shared by every file that imports it, and by
    * the companions compiled for it in turn (see {@link crossFileParents}).
    */
   crossFileCompanions?: CrossFileCompanions;
   /**
    * The author model's source registry, with `contents` what a later
    * model's cross-file walk reads of this one when it finds this model's
    * companion in {@link crossFileCompanions}.
    */
   sourceRegistry?: unknown;
   /** The author model's imports, which the cross-file walk reads too. */
   imports?: unknown;
}): Promise<{
   generated?: GeneratedMaterialize;
   refused: MaterializeRefusal[];
   /** The sources a failure left out of the plan (see omitted_sources). */
   omitted?: Omission[];
   /** Why the companion failed, for the caller to report. */
   failure?: CompanionFailure;
}> {
   const modelFile = path.resolve(args.packagePath, args.modelPath);
   const refused: MaterializeRefusal[] = [];
   // The author's sourceIDs each generated source is presented as, once
   // planned; until then a failure cannot name them.
   let plannedIDs: string[] | undefined;
   try {
      const planned = await planWithProbes(args, modelFile);
      refused.push(...planned.refused);
      const exported = await exportedOnly(planned.plans, modelFile, args);
      refused.push(...exported.refused);
      plannedIDs = planned.plans.map((p) => p.sourceID);
      let foreign = await crossFileParents(
         exported.plans,
         args,
         modelFile,
      ).catch((error: unknown): CrossFileParents => {
         // Each extension whose chain reaches a persisted source in another
         // file is refused, never built over the raw chain.
         reportPlanDiagnostic(
            "warn",
            "cross_file_chain_failed",
            "A model's extension tables could not be chained on parents in other files; they are refused",
            {
               modelPath: args.modelPath,
               code: errorCodeOf(error),
            },
         );
         const unchained = crossFileEntries(
            exported.plans,
            args.contents,
            modelContextOf(args),
         )
            .filter(
               ({ entry, queryHop }) =>
                  !queryHop &&
                  chainReachesPersisted(
                     args.contents,
                     entry.sourceID,
                     modelContextOf(args),
                  ),
            )
            .map(({ plan }) =>
               extensionRefusal(
                  plan,
                  undefined,
                  `whose parent in another file could not be planned here ` +
                     `(${errorCodeOf(error) ?? "error"})`,
               ),
            );
         const ids = new Set(unchained.map((r) => r.sourceID));
         return {
            plans: exported.plans.filter((p) => !ids.has(p.sourceID)),
            parents: new Map(),
            refused: unchained,
         };
      });
      refused.push(...foreign.refused);
      // A stored source in another file that a plan's build reaches through
      // a join is re-rooted on its build source there, as an in-file one is;
      // when it cannot be, it is read from its origin, never refused.
      const joined = await crossFileJoined(
         foreign.plans,
         args,
         modelFile,
      ).catch((error: unknown) => {
         reportPlanDiagnostic(
            "warn",
            "joined_side_not_rerooted",
            "A #(materialize) model's joins to stored sources in other files could not be planned; they are read from their origins",
            { modelPath: args.modelPath, code: errorCodeOf(error) },
         );
         return undefined;
      });
      if (joined) foreign = { ...foreign, ...joined };
      foreign = overOriginalsOnly(foreign);
      const compile = companionCompiler(args, modelFile, refused, foreign);
      let round = await compile(foreign.plans);
      // Three checks of a compiled round, each once and in this order,
      // outside compileContained's loop, where they would add compiles and a
      // later check's recompile would reopen an earlier one's decision.
      round = await withoutLeakedBuilds(round, compile, refused, {
         modelFile,
         foreign,
      });
      round = await withCrossFileColumnsKept(
         round,
         compile,
         args,
         refused,
         foreign,
      );
      // Shared with every later model that imports this one: its companion
      // is not compiled again as a cross-file parent's.
      if (
         round.generated &&
         args.crossFileCompanions &&
         !args.crossFileCompanions.has(modelFile)
      ) {
         const generated = withStoredColumns(round.generated);
         const modelDef = {
            contents: args.contents,
            sourceRegistry: args.sourceRegistry,
            imports: args.imports,
         } as unknown as ReturnType<typeof modelDefOf>;
         const href = pathToFileURL(modelFile).href;
         args.crossFileCompanions.set(
            modelFile,
            GeneratedFiles.over(args.getRuntime)
               .read(pathToFileURL(modelFile))
               .then((text) => ({
                  generated,
                  // Blanked as a cold compile's is (compileCrossFileCompanion):
                  // a parent's copy reads the same text whichever model
                  // compiled the file first.
                  text: persistBlankedText(modelDef, href, text),
                  modelFile,
                  modelDef,
               }))
               .catch((error: unknown) => {
                  // Said once, where the failure is cached: a later model's
                  // downstreams lose this file's bases, and say why.
                  reportPlanDiagnostic(
                     "warn",
                     "cross_file_parent_unplanned",
                     "A stored base's model text could not be read for another model's downstreams; its stored sources are unavailable to downstream planning, and each downstream reports its own outcome",
                     {
                        modelPath: args.modelPath,
                        parentFile: path.relative(args.packagePath, modelFile),
                        code: errorCodeOf(error),
                     },
                  );
                  return { unplanned: "its model text could not be read" };
               }),
         );
      }
      return round.generated
         ? { generated: withStoredColumns(round.generated), refused }
         : { refused };
   } catch (error) {
      return {
         refused,
         failure: companionFailure("materialize", error),
         omitted: companionOmissions(
            "materialize",
            plannedIDs
               ? {
                    sourceIDs: plannedIDs.filter(
                       (id) => !refused.some((r) => r.sourceID === id),
                    ),
                 }
               : { file: pathToFileURL(modelFile).href, names: undefined },
         ),
      };
   }
}

type CompanionArgs = Parameters<typeof tryCompileMaterializeCompanion>[0];

/**
 * `plans`, the sources `modelFile` declares, without those its
 * `export { … }` lists leave out, each refused (`generated_build_failed`): a generated
 * build imports a stored source from its file, so a stored source must be
 * exported by its file. Refused, it is answered live.
 */
async function exportedOnly(
   plans: readonly MaterializePlan[],
   modelFile: string,
   args: Pick<CompanionArgs, "getRuntime" | "contents">,
): Promise<{ plans: MaterializePlan[]; refused: MaterializeRefusal[] }> {
   // Unread or unlexed, nothing is refused here: the companion's compile
   // still refuses a source it cannot import.
   const text = await GeneratedFiles.over(args.getRuntime)
      .readIfAny(pathToFileURL(modelFile))
      .catch(() => undefined);
   const listed = text === undefined ? null : exportListedNames(text);
   if (!listed) return { plans: [...plans], refused: [] };
   const kept: MaterializePlan[] = [];
   const refused: MaterializeRefusal[] = [];
   for (const plan of plans) {
      if (listed.has(plan.sourceName)) {
         kept.push(plan);
         continue;
      }
      // Set aside before its build source exists: its incremental keys as
      // written are judged here, so an invalid declaration fails the load.
      const incoherent = incoherentIncrementalReason(
         Object.values(args.contents).find(
            (d) =>
               (d as { sourceID?: unknown } | null)?.sourceID === plan.sourceID,
         ),
         args.contents,
      );
      if (incoherent !== undefined) {
         refused.push(
            materializeRefusal(plan, incoherent, {
               malformed: MATERIALIZE_INVALID_CODE,
            }),
         );
         continue;
      }
      refused.push(
         materializeRefusal(
            plan,
            `its file's \`export { … }\` list leaves it out, so its build ` +
               `cannot import it: a stored source must be exported by its file; ` +
               `add '${plan.sourceName}' to the list`,
            { refused: "generated_build_failed" },
         ),
      );
   }
   return { plans: kept, refused };
}

/** Why a stored source under a dot-directory is not planned. */
export const DOT_DIRECTORY_UNPLANNED =
   "its file is under a dot-directory, which is in no model list, so it is not planned";

/**
 * Whether the package-relative path `relative` is under a dot-directory
 * (`.shared/`, `..shared/`): `listPackageTree` lists no such file.
 */
export function underDotDirectory(relative: string): boolean {
   return relative
      .split(path.sep)
      .slice(0, -1)
      .some((segment) => segment.startsWith("."));
}

/** One compile of the companion: the plans it holds, their build copies, and the model. */
interface CompanionRound {
   plans: MaterializePlan[];
   copies: Map<string, BuildCopy>;
   generated?: GeneratedMaterialize;
}

/** Compiles the companion over a set of plans, each source's failure its own. */
type CompanionCompile = (from: MaterializePlan[]) => Promise<CompanionRound>;

/**
 * Plan the model's sources, only those it declares itself. Caller-dependent
 * dimensions: plan once from the IR, probe the computed dimensions that plan
 * would store, and plan again with the answers. A probe only ever leaves a
 * dimension out or refuses a source, so every dimension the second plan stores
 * was probed.
 */
async function planWithProbes(
   args: CompanionArgs,
   modelFile: string,
): Promise<ReturnType<typeof planModelMaterialize>> {
   // Not a local file (a host, another scheme): planned.
   const declaredHere = declaredInModel(modelFile, true);
   const probed = args.probe
      ? await probeMaterializeDimensions(
           args.probe,
           planModelMaterialize(args.contents, declaredHere, args.givens).plans,
           args.contents,
        )
      : undefined;
   return planModelMaterialize(
      args.contents,
      declaredHere,
      args.givens,
      probed?.fields,
      probed?.zoneFreeRows,
   );
}

/**
 * The companion's compiler: each round gives the plans their build copies,
 * then compiles them, one source's generated text that does not compile
 * costing that source alone (see compileContained). Each source is refused
 * into `refused` at most once across rounds.
 */
function companionCompiler(
   args: CompanionArgs,
   modelFile: string,
   refused: MaterializeRefusal[],
   foreign: CrossFileParents = NO_CROSS_FILE_PARENTS,
): CompanionCompile {
   // The text the author's model was compiled from, through the reader
   // the companion compiles with: a worker's file map or an overlay, not
   // necessarily the file on disk, and the compiled locations the terms are found by are
   // positions in that text. Read once.
   const files = GeneratedFiles.over(args.getRuntime);
   let modelText: Promise<string> | undefined;
   const readModelText = () =>
      (modelText ??= files
         .read(pathToFileURL(modelFile))
         .then((text) =>
            persistBlankedText(
               { contents: args.contents },
               pathToFileURL(modelFile).href,
               text,
            ),
         ));
   // A build copy compiled on its own, beside the author's model, so its
   // imports resolve as the author's do; never run. The hidden-field check
   // reads which hidden fields the copy lets the build select off it.
   const compileCopy = async (fileName: string, text: string) => {
      const url = pathToFileURL(path.join(path.dirname(modelFile), fileName));
      const { model } = await files.compile(url, new Map([[url.href, text]]));
      return {
         contents: modelDefOf(model).contents as Record<string, unknown>,
         url: url.href,
      };
   };
   const refusedIDs = new Set<string>();
   const prepare = async (from: MaterializePlan[]) => {
      const out = await withBuildCopies(
         from,
         modelFile,
         readModelText,
         compileCopy,
         args.contents,
         foreign.parents,
         foreign.joined,
         foreign.joinedClosures,
      );
      for (const r of out.refused) {
         if (r.sourceID !== undefined && refusedIDs.has(r.sourceID)) continue;
         if (r.sourceID !== undefined) refusedIDs.add(r.sourceID);
         refused.push(r);
      }
      return out;
   };
   return (from) =>
      compileContained({ ...args, foreign }, from, prepare, (refusal) => {
         if (refusedIDs.has(refusal.sourceID as string)) return;
         refusedIDs.add(refusal.sourceID as string);
         refused.push(refusal);
      });
}

/**
 * Refuse `plan`, an extension table that cannot be built over its parent's
 * table, as `upstream_table_unusable` naming the parent and `why`: it is
 * never built over the raw chain from the warehouse instead, and answers
 * live. Once per source.
 */
function refuseUnchained(
   refused: MaterializeRefusal[],
   plan: MaterializePlan,
   why: string,
): void {
   if (refused.some((r) => r.sourceID === plan.sourceID)) return;
   refused.push(unchainedRefusal(plan, why));
}

/** The refusal {@link refuseUnchained} records. */
function unchainedRefusal(
   plan: MaterializePlan,
   why: string,
): MaterializeRefusal {
   return extensionRefusal(plan, plan.buildsOver?.sourceName, why);
}

/** Why an extension table is refused rather than built over the raw chain. */
function unchainedReason(plan: MaterializePlan, why: string): string {
   return unchainedRefusal(plan, why).reason;
}

/**
 * A build copy re-declares its whole file, so a `#@ persist` source the
 * copied source reads (its base, a join) would enter the plan a second time
 * under the copy's URL: a build node that no planned source names. A chained
 * source is refused (`upstream_table_unusable`); a source whose given term needs
 * the copy is refused into `refused`, and the companion compiled again
 * without it.
 */
async function withoutLeakedBuilds(
   round: CompanionRound,
   compile: CompanionCompile,
   refused: MaterializeRefusal[],
   { modelFile, foreign }: { modelFile: string; foreign: CrossFileParents },
): Promise<CompanionRound> {
   let { plans, copies, generated } = round;
   let leaked = generated
      ? withoutRerootedSides(
           await copyDeclaredBuilds(generated, modelFile, copies),
           plans,
           foreign.parents,
           foreign.joinedClosures,
        )
      : new Map<string, string[]>();
   const chainedLeaks = plans.filter(
      (p) => p.buildsOver && leaked.has(p.sourceID),
   );
   if (chainedLeaks.length > 0) {
      for (const plan of chainedLeaks) {
         refuseUnchained(
            refused,
            plan,
            `whose build copy declares a persisted source the plan does not ` +
               `name (${(leaked.get(plan.sourceID) ?? []).join(", ")})`,
         );
      }
      const ids = new Set(chainedLeaks.map((p) => p.sourceID));
      ({ plans, copies, generated } = await compile(
         plans.filter((p) => !ids.has(p.sourceID)),
      ));
      leaked = generated
         ? withoutRerootedSides(
              await copyDeclaredBuilds(generated, modelFile, copies),
              plans,
              foreign.parents,
              foreign.joinedClosures,
           )
         : new Map<string, string[]>();
   }
   if (leaked.size === 0) return { plans, copies, generated };
   for (const plan of plans) {
      const names = leaked.get(plan.sourceID);
      if (!names) continue;
      if (
         givenReadTerms(plan).length === 0 &&
         leftOutWindowTerms(plan.readTimeTerms).length === 0
      ) {
         // A copy made only to store hidden columns: build from the
         // author's file instead, storing the public ones.
         copies.delete(plan.sourceID);
         const columns = plan.columns.filter((c) => !c.access);
         const kept = new Set(columns.map((c) => c.column));
         if (
            columns.length > 0 &&
            (plan.readTimeTerms ?? []).every((t) =>
               t.columns.every((c) => kept.has(c)),
            )
         ) {
            leaked.delete(plan.sourceID);
            plans = plans.map((p) => (p === plan ? { ...plan, columns } : p));
            continue;
         }
      }
      refused.push(
         materializeRefusal(
            plan,
            givenReadTerms(plan).length > 0 ||
               leftOutWindowTerms(plan.readTimeTerms).length > 0
               ? "a `where:` reading a given or keeping rows older than a " +
                    "moving cut-off cannot yet be left out of the " +
                    "build of a source that reads a #@ persist source " +
                    `(${names.join(", ")}): its build would declare that source ` +
                    "a second time"
               : "the source stores only hidden fields, which its build " +
                    "cannot read while it reads a #@ persist source " +
                    `(${names.join(", ")})`,
            {
               refused:
                  givenReadTerms(plan).length > 0
                     ? "reads_given"
                     : leftOutWindowTerms(plan.readTimeTerms).length > 0
                       ? "current_time"
                       : "no_stored_columns",
            },
         ),
      );
   }
   return compile(plans.filter((p) => !leaked.has(p.sourceID)));
}

/**
 * Each plan with its build source's compiled output columns
 * ({@link MaterializePlan.storedColumns}): what a database build writes,
 * which its serve binding declares. A nested column is kept only where a
 * table holds nests natively (`nestedColumns`: DuckDB, BigQuery); elsewhere a
 * nest is stored as JSON, which the served copy cannot declare, so the column
 * is left out and the source serves live.
 */
function withStoredColumns(
   generated: GeneratedMaterialize,
): GeneratedMaterialize {
   const contents = modelDefIfAny(
      generated.model as unknown as {
         _modelDef?: { contents?: Record<string, unknown> };
      },
   )?.contents;
   return {
      ...generated,
      plans: generated.plans.map((plan) => {
         const def = contents?.[plan.buildSourceName] as
            | { fields?: unknown[]; dialect?: unknown }
            | undefined;
         if (!def?.fields) return plan;
         const storedColumns = storedColumnsOfOutput(def.fields, {
            nested: capabilitiesOf(def.dialect).nestedColumns,
         });
         // A `#@ persist` synonym's build source is the source itself: its
         // fields include the dimensions its `extend` computes at read,
         // which the build does not write. Only the planned columns are
         // stored.
         const written = new Set(plan.columns.map((c) => c.column));
         return {
            ...plan,
            storedColumns: plan.persistSynonym
               ? storedColumns.filter((c) => written.has(c.name))
               : storedColumns,
         };
      }),
   };
}

/**
 * The probe compiler's answers for each plan's own computed dimensions, by
 * `sourceID` then dimension, and the sources whose rows it found the same in
 * every query time zone. Compiled against the author's model by the
 * source's name there; never run.
 */
async function probeMaterializeDimensions(
   compiler: ProbeCompiler,
   plans: readonly MaterializePlan[],
   contents: Record<string, unknown>,
): Promise<{
   fields: Map<string, Map<string, FieldDependence>>;
   zoneFreeRows: Set<string>;
}> {
   const fields = new Map<string, Map<string, FieldDependence>>();
   const zoneFreeRows = new Set<string>();
   for (const plan of plans) {
      // Every plan is probed, one with no computed dimension too: its rows
      // can depend on the zone through its own `where:` or base relation.
      const computed = plan.columns
         .filter((c) => c.computed && c.join === undefined)
         .map((c) => c.dimension);
      // By sourceID (the keying rule); the probe names the source as this
      // model does, which for a source planned here is its own name.
      const def = Object.values(contents).find(
         (o) =>
            !!o &&
            typeof o === "object" &&
            (o as { sourceID?: unknown }).sourceID === plan.sourceID,
      ) as { fields?: { name?: unknown; as?: unknown }[] } | undefined;
      const reserved = new Set(
         (def?.fields ?? []).map((f) => String(f.as ?? f.name)),
      );
      const answer = await probeSourceDependence(
         compiler,
         plan.sourceName,
         computed,
         reserved,
      );
      if (computed.length > 0) fields.set(plan.sourceID, answer.fields);
      if (answer.rowsZoneFree) zoneFreeRows.add(plan.sourceID);
   }
   return { fields, zoneFreeRows };
}

/** A planned source's build copy: its file name beside the model, and text. */
interface BuildCopy {
   fileName: string;
   text: string;
   /**
    * For an extension whose parent is in another file: the copy of that
    * file re-rooted on the parent's build source, and a copy of each file
    * the chain passes through on the way, by URL, each importing the next
    * one's copy in the file's place ({@link crossFileCopyTexts}).
    */
   chainCopies?: { url: string; text: string }[];
   /**
    * For a chained copy: the declaration off the chain a place in the
    * copy lies in, if any, by sourceID and its range in the author's file
    * ({@link buildCopyDeclarationAt}).
    */
   declarationAt?: (at: {
      line: number;
      character: number;
   }) => { sourceID: string; declaration: TermUse } | undefined;
}

/** Generate and compile one companion, or undefined when nothing is planned. */
async function compileCompanion(
   args: {
      packagePath: string;
      modelPath: string;
      getRuntime: SynthesizedRuntimeFactory;
      foreign?: CrossFileParents;
      /** The author model's compiled contents, whose `#@` lines are blanked. */
      contents: Readonly<Record<string, unknown>>;
   },
   plans: MaterializePlan[],
   copies: ReadonlyMap<string, BuildCopy>,
): Promise<GeneratedMaterialize | undefined> {
   const used = new Map(
      plans.flatMap((p) => {
         const copy = copies.get(p.sourceID);
         return copy ? [[p.sourceID, copy] as const] : [];
      }),
   );
   const modelFile = path.resolve(args.packagePath, args.modelPath);
   const files = generateBuildFiles(
      plans,
      path.basename(args.modelPath),
      (declaringURL) => {
         let declaringFile: string;
         try {
            declaringFile = fileURLToPath(declaringURL);
         } catch {
            return undefined;
         }
         if (path.resolve(declaringFile) === modelFile) return undefined;
         return path
            .relative(path.dirname(modelFile), declaringFile)
            .split(path.sep)
            .join("/");
      },
      new Map([...used].map(([name, c]) => [name, c.fileName])),
   );
   if (!files) return undefined;
   // Each cross-file parent's build source, imported so the companion's
   // build targets list it, as an in-file parent's level file is: the
   // extension's build then orders after it and reads its table.
   const own = new Set(plans.map((p) => p.buildSourceName));
   const parentImports = new Map<string, string>();
   for (const plan of plans) {
      const over = plan.buildsOver;
      const name = args.foreign?.parents.get(plan.sourceID)?.plan
         .buildSourceName;
      if (!over?.crossFile?.buildSourceURL || !name || own.has(name)) {
         continue;
      }
      let from: string;
      try {
         from = path
            .relative(
               path.dirname(modelFile),
               fileURLToPath(over.crossFile.buildSourceURL),
            )
            .split(path.sep)
            .join("/");
      } catch {
         continue;
      }
      parentImports.set(name, from);
   }
   const text = parentImports.size
      ? files.entry.replace(
           /^(##![^\n]*\n)/,
           `$1${[...parentImports]
              .map(
                 ([name, from]) =>
                    `import { ${identifier(name)} } from ${stringLiteral(from)}\n`,
              )
              .join("")}`,
        )
      : files.entry;
   const url = materializeCompanionURL(args.packagePath, args.modelPath);
   // The author's files with their source-level `#@` lines blanked: a
   // `#@ persist` on a source is `#(materialize)`'s synonym, which the
   // companion's build must never ask Malloy to read from a table of its own.
   const generatedFiles = GeneratedFiles.over(args.getRuntime);
   const authorFiles =
      (await generatedFiles.blanked({ contents: args.contents })) ??
      new Map<string, string>();
   const overlay = new Map([...authorFiles, [url.href, text]]);
   const dir = path.dirname(modelFile);
   const renames = new Map<string, string>();
   mergeForeignCompanions(plans, args.foreign, overlay, renames);
   for (const copy of used.values()) {
      overlay.set(pathToFileURL(path.join(dir, copy.fileName)).href, copy.text);
      for (const c of copy.chainCopies ?? []) overlay.set(c.url, c.text);
   }
   for (const [name, level] of files.levels) {
      overlay.set(pathToFileURL(path.join(dir, name)).href, level);
   }
   const { runtime, materializer } = await generatedFiles.load(url, overlay);
   const copyOwners = new Map(
      [...used].flatMap(([sourceID, c]) => [
         [pathToFileURL(path.join(dir, c.fileName)).href, sourceID] as const,
         ...(c.chainCopies ?? []).map((f) => [f.url, sourceID] as const),
      ]),
   );
   const model = await materializer.getModel().catch((error: unknown) => {
      throw new CompanionCompileError(error, overlay, copyOwners);
   });
   const checkCompilers = new Map<string, KeyCheckCompiler>();
   // The inlined join_one checks' SQL, compiled now (never run here) so a build
   // runs it against the joined source's connection before it writes anything.
   // Each check can also be compiled again over a run's compiler manifest, so a
   // run whose parent build reads the joined source's persisted table checks
   // that table (inline_uniqueness.ts).
   for (const plan of plans) {
      // The key type probe's SQL, which a build describes and never runs.
      if (plan.keyTypeProbe) {
         plan.keyTypeProbe.sql = await buildSQL(
            declaredBuild(
               materializer.loadQueryByName(plan.keyTypeProbe.queryName),
            ),
         ).catch((error: unknown) => {
            throw new CompanionCompileError(
               error,
               overlay,
               copyOwners,
               plan.sourceID,
            );
         });
      }
      for (const check of plan.uniquenessChecks ?? []) {
         check.sql = await buildSQL(
            declaredBuild(materializer.loadQueryByName(check.queryName)),
         ).catch((error: unknown) => {
            throw new CompanionCompileError(
               error,
               overlay,
               copyOwners,
               plan.sourceID,
            );
         });
         checkCompilers.set(
            keyCheckCompilerKey(plan.sourceID, check.queryName),
            (buildManifest, connectionDigests) =>
               buildSQL(
                  declaredBuild(materializer.loadQueryByName(check.queryName)),
                  { buildManifest, connectionDigests },
               ),
         );
      }
   }
   const contents = modelDefOf(model).contents as Record<string, unknown>;
   for (const plan of plans) {
      const id = (contents[plan.buildSourceName] as { sourceID?: unknown })
         ?.sourceID;
      if (typeof id === "string") renames.set(id, plan.sourceID);
   }
   return {
      plans,
      model,
      materializer,
      runtime,
      text,
      generatedURLs: new Set(overlay.keys()),
      // The companion as another file's compile imports it: without the
      // imports of its own cross-file parents' build sources, which only
      // make them this companion's build targets. Imported again there, each
      // would be reached twice per level of a chain, and a compile of a deep
      // chain would read each file once per path to it.
      files:
         text === files.entry
            ? overlay
            : new Map([...overlay, [url.href, files.entry]]),
      renames,
      checkCompilers,
      ...(used.size > 0
         ? {
              buildCopies: new Map(
                 [...used].map(([name, c]) => [name, c.text] as const),
              ),
           }
         : {}),
   };
}

/**
 * Into `overlay` and `renames`, the companions of the files a cross-file
 * parent or a cross-file joined side of `plans` is declared in, which a
 * build copy's re-rooted parent or side imports its build source from, at
 * their own URLs: the same build sources there as in that file's own
 * companion, so the parent's or side's build source is the same build.
 */
function mergeForeignCompanions(
   plans: readonly MaterializePlan[],
   foreign: CrossFileParents | undefined,
   overlay: Map<string, string>,
   renames: Map<string, string>,
): void {
   const merge = (from: {
      overlay: ReadonlyMap<string, string>;
      renames: ReadonlyMap<string, string>;
   }) => {
      for (const [u, t] of from.overlay) overlay.set(u, t);
      for (const [a, b] of from.renames) renames.set(a, b);
   };
   for (const plan of plans) {
      const parent = foreign?.parents.get(plan.sourceID);
      if (plan.buildsOver?.crossFile && parent) {
         merge(parent);
         for (const side of parent.foreignSides ?? []) merge(side);
      }
      for (const side of plan.joinedStored ?? []) {
         const joined = side.crossFile
            ? foreign?.joined?.get(side.sourceID)
            : undefined;
         if (joined) merge(joined);
      }
      const closure = foreign?.joinedClosures?.get(plan.sourceID);
      for (const side of closure?.sides ?? []) merge(side);
   }
}

/** The plan of `sourceID` among `plans`. */
function planOf(
   plans: readonly MaterializePlan[],
   sourceID: string,
): MaterializePlan | undefined {
   return plans.find((p) => p.sourceID === sourceID);
}

/**
 * For each planned source whose build plans a source only its build copy
 * declares, the names of those sources. A `sourceID` is `name@<declaring
 * URL>`, so a build copy's own are told apart by the copy's URL. A copy's
 * source on the table of a generated source (a parent an extension's copy
 * re-roots on its build source, and the extension over it) shares that
 * table: no build of its own, so not one the copy declared.
 */
async function copyDeclaredBuilds(
   generated: GeneratedMaterialize,
   modelFile: string,
   copies: ReadonlyMap<string, BuildCopy>,
): Promise<Map<string, string[]>> {
   const out = new Map<string, string[]>();
   if (!generated.buildCopies?.size) return out;
   const dir = path.dirname(modelFile);
   const ownerByURL = new Map(
      [...generated.buildCopies.keys()].flatMap((name) => {
         const copy = copies.get(name);
         return [
            [pathToFileURL(path.join(dir, copy?.fileName ?? "")).href, name],
            ...(copy?.chainCopies ?? []).map((f) => [f.url, name]),
         ] as [string, string][];
      }),
   );
   const urlOf = (id: string) => parseSourceID(id)?.url;
   const targets = await buildTargetsOf(generated.runtime, generated.model);
   const groups = [
      ...targets.connections.flatMap((c) =>
         c.targets.map((t) => t.sources.map((s) => s.sourceID)),
      ),
      ...targets.unbuildable.map((u) => [u.source.sourceID]),
   ];
   for (const ids of groups) {
      const sharesGenerated = ids.some((id) => {
         const url = urlOf(id);
         return (
            url !== undefined &&
            generated.generatedURLs.has(url) &&
            !ownerByURL.has(url)
         );
      });
      if (sharesGenerated) continue;
      for (const id of ids) {
         const url = urlOf(id);
         const owner = url === undefined ? undefined : ownerByURL.get(url);
         if (owner === undefined) continue;
         const name = parseSourceID(id)!.name;
         const names = out.get(owner) ?? [];
         if (!names.includes(name)) names.push(name);
         out.set(owner, names.sort());
      }
   }
   return out;
}

/**
 * `leaked` less, for each plan, the stored sides it re-roots in a copy of
 * another file: a joined side declared there (`joinedStored` with
 * `crossFile`), and a side its parent in another file joins (`parents`,
 * {@link CrossFileParent.sides}). Such a side is declared there on its own
 * build source, which that file's companion plans, so its build is that
 * companion's, not one the copy adds. Malloy names it a build of its own
 * only because the build source it re-roots on is imported from that
 * companion rather than declared beside it.
 */
function withoutRerootedSides(
   leaked: Map<string, string[]>,
   plans: readonly MaterializePlan[],
   parents: CrossFileParents["parents"],
   closures: ReadonlyMap<string, JoinClosure> = new Map(),
): Map<string, string[]> {
   for (const plan of plans) {
      const names = leaked.get(plan.sourceID);
      if (!names) continue;
      const rerooted = new Set([
         ...(plan.joinedStored ?? [])
            .filter((j) => j.crossFile !== undefined)
            .map((j) => j.sourceName),
         ...(parents.get(plan.sourceID)?.sides ?? []).map(
            (s) => s.plan.sourceName,
         ),
         ...(parents.get(plan.sourceID)?.foreignSides ?? []).map(
            (s) => s.plan.sourceName,
         ),
         ...(closures.get(plan.sourceID)?.sides ?? []).map(
            (s) => s.plan.sourceName,
         ),
      ]);
      const kept = names.filter((n) => !rerooted.has(n));
      if (kept.length > 0) leaked.set(plan.sourceID, kept);
      else leaked.delete(plan.sourceID);
   }
   return leaked;
}

/**
 * The field of the build copy's source a hidden column is read through: an
 * inlined join's column through its join (the join is what is hidden, and
 * what the lift must make readable), any other through its own dimension.
 */
function liftedName(c: { dimension: string; join?: string }): string {
   return c.join ?? c.dimension;
}

/**
 * Give each plan that needs one a build copy of the author's model, whose
 * text is read back here: a plan with given-reading terms or
 * current-time terms holding an upper bound (Rolling windows), which the copy
 * takes out; an extension table that builds over its parent's build
 * source, whose copy re-roots the parent on it; and a plan with hidden
 * columns, whose own access modifiers the copy lifts. One copy does all
 * three a plan needs.
 *
 * Given terms: a source with given-reading `where:` terms must be declared in
 * that model and read givens declared in local files; otherwise, or when the
 * file cannot be read or a term not placed in it, the plan is refused (fail
 * closed: built from the author's file, the term would be baked into the table
 * with the given's default). Each given declared in another file is imported
 * from that file. A current-time term the build leaves out must be written in
 * the model file itself, its own declaration or a base declared there;
 * otherwise the plan is refused the same way (built from the author's file, the
 * table would hold only the rows older than the build's cut-off).
 *
 * Extension tables: one whose copy cannot be written (its parent no longer
 * planned, a declaration that does not re-root) builds over the raw chain
 * instead, which a source with given-reading terms or hidden fields still gets
 * a copy for.
 *
 * Hidden columns: which ones the build can select is settled by compiling the
 * copy over the raw chain (`compileCopy`) and reading its source: a field
 * public there is stored, any other is dropped from the plan and stays
 * computed at read (live), such as a field private on a source this one
 * extends. The same set is stored whether or not the plan chains, so a
 * chained build (whose parent's re-root reads hidden parent columns as plain
 * stored ones) never stores a field the raw chain could not select. A copy
 * that cannot be made or compiled drops them all. A plan left with no column,
 * or with a read-time term over a dropped column, is refused.
 *
 * Plans are visited parents first, so a copy imports its parent's build
 * source from the parent's level file as it finally stands, and re-roots the
 * parent over the columns its table finally stores; the returned plans keep
 * `plans`' order.
 */
async function withBuildCopies(
   input: MaterializePlan[],
   modelFile: string,
   readModelText: () => Promise<string>,
   compileCopy: CopyCompiler,
   /** The author model's contents, to trace a chained copy's problems. */
   contents: Record<string, unknown> = {},
   /** Each cross-file extension's parent, by the extension's sourceID. */
   foreign: ReadonlyMap<string, CrossFileParent> = new Map(),
   /** Each joined stored side in another file, by the side's sourceID. */
   joinedForeign: ReadonlyMap<string, CrossFileJoined> = new Map(),
   /** Past each plan's joined sides in other files, by the plan's sourceID. */
   joinedClosures: ReadonlyMap<string, JoinClosure> = new Map(),
): Promise<{
   plans: MaterializePlan[];
   copies: Map<string, BuildCopy>;
   refused: MaterializeRefusal[];
}> {
   // An extension whose parent is no longer planned (refused after planning)
   // is refused in turn when its copy is made, never built over the raw chain.
   const plans = input;
   const copies = new Map<string, BuildCopy>();
   const refused: MaterializeRefusal[] = [];
   if (
      !plans.some(
         (p) =>
            givenReadTerms(p).length > 0 ||
            leftOutWindowTerms(p.readTimeTerms).length > 0 ||
            p.buildsOver ||
            (p.joinedStored?.length ?? 0) > 0 ||
            hiddenColumnsOf(p).length > 0,
      )
   ) {
      return { plans, copies, refused };
   }
   let text: string | undefined;
   let unreadable: string | undefined;
   try {
      text = await readModelText();
   } catch (error) {
      unreadable = error instanceof Error ? error.message : String(error);
   }
   const ctx: CopyContext = {
      modelFile,
      modelFileName: path.basename(modelFile),
      text,
      unreadable,
      compileCopy,
      contents,
      copies,
      foreign,
      joinedForeign,
      joinedClosures,
   };
   // Parents and joined stored sides first: a stable sort by level.
   const depth = chainLevels(plans);
   const visitOrder = plans
      .map((plan, index) => ({ plan, index }))
      .sort(
         (a, b) =>
            (depth.get(a.plan.sourceID) ?? 0) -
               (depth.get(b.plan.sourceID) ?? 0) || a.index - b.index,
      );
   const kept = new Map<string, MaterializePlan>();
   const levels = new Map<string, number>();
   for (const { plan: original } of visitOrder) {
      const copied = await copiedPlan(original, ctx, kept, levels);
      if ("reason" in copied) {
         refused.push(
            materializeRefusal(copied.plan, copied.reason, {
               refused: copied.refusal,
            }),
         );
         continue;
      }
      kept.set(copied.plan.sourceID, copied.plan);
      levels.set(copied.plan.sourceID, copied.level);
   }
   return {
      plans: plans.flatMap((p) => {
         const k = kept.get(p.sourceID);
         return k ? [k] : [];
      }),
      copies,
      refused,
   };
}

/** Compiles a build copy on its own, beside the author's model; never run. */
type CopyCompiler = (
   fileName: string,
   text: string,
) => Promise<{ contents: Record<string, unknown>; url: string }>;

/** What making one plan's build copy reads, and the copies made so far. */
interface CopyContext {
   modelFile: string;
   modelFileName: string;
   /** The author's model text, unless it could not be read (`unreadable`). */
   text?: string;
   unreadable?: string;
   compileCopy: CopyCompiler;
   contents: Record<string, unknown>;
   copies: Map<string, BuildCopy>;
   /** Each cross-file extension's parent, by the extension's sourceID. */
   foreign: ReadonlyMap<string, CrossFileParent>;
   /** Each joined stored side in another file, by the side's sourceID. */
   joinedForeign: ReadonlyMap<string, CrossFileJoined>;
   /** Past each plan's joined sides in other files, by the plan's sourceID. */
   joinedClosures: ReadonlyMap<string, JoinClosure>;
}

function hiddenColumnsOf(plan: MaterializePlan): MaterializePlan["columns"] {
   return plan.columns.filter((c) => c.access !== undefined);
}

function localPath(url: string): string | undefined {
   try {
      return path.resolve(fileURLToPath(url));
   } catch {
      return undefined;
   }
}

/**
 * One plan as its build copy leaves it, with its level in the chain, and its
 * copy added to `ctx.copies` when it needs one; or why it is refused.
 * `kept` and `levels` hold the plans visited before it, parents first.
 */
async function copiedPlan(
   original: MaterializePlan,
   ctx: CopyContext,
   kept: ReadonlyMap<string, MaterializePlan>,
   levels: ReadonlyMap<string, number>,
): Promise<
   | { plan: MaterializePlan; level: number }
   | { plan: MaterializePlan; reason: string; refusal: RefusedReason }
> {
   const { modelFile, modelFileName, text } = ctx;
   const declaredIn = original.declaration
      ? localPath(original.declaration.url)
      : undefined;
   const lifted = await liftedColumnsOf(original, declaredIn, ctx);
   const columns = original.columns.filter(
      (c) => c.access === undefined || lifted?.has(liftedName(c)),
   );
   const withColumns: MaterializePlan =
      columns.length === original.columns.length
         ? original
         : { ...original, columns };
   // Each joined stored side kept before this plan (lower in the level
   // order), re-rooted on its build source; any other is read from its
   // origin, as a side that is not stored is.
   // A side in another file is kept when that file's companion plans it.
   const joinedKept = (withColumns.joinedStored ?? []).filter(
      (j) =>
         (j.crossFile
            ? ctx.joinedForeign.has(j.sourceID)
            : kept.has(j.sourceID)) &&
         text !== undefined &&
         !withColumns.buildsOver?.crossFile,
   );
   let plan = withJoinedStored(withColumns, joinedKept);
   const liftAccess = lifted !== undefined;
   const given = givenReadTerms(plan).length > 0;
   const givens = (plan.givenDeclarations ?? []).map((g) => ({
      ...g,
      file: localPath(g.url),
   }));
   const windowsOut = leftOutWindowTerms(plan.readTimeTerms);
   const reason = copyRefusal(plan, ctx, {
      declaredIn,
      given,
      givens,
      windowsOut,
   });
   if (reason) return { plan, ...reason };
   const leftOut = given || windowsOut.length > 0;
   const foreign = plan.buildsOver?.crossFile
      ? ctx.foreign.get(plan.sourceID)
      : undefined;
   const parent = plan.buildsOver?.crossFile
      ? foreign?.plan
      : plan.buildsOver
        ? kept.get(plan.buildsOver.sourceID)
        : undefined;
   const unchained = (why: string) => ({
      plan,
      reason: unchainedReason(plan, why),
      refusal: UPSTREAM_TABLE_UNUSABLE_REASON,
   });
   if (plan.buildsOver && !parent) {
      return unchained(
         "which is not planned, so it has no table to build over",
      );
   }
   if (plan.buildsOver && text === undefined) {
      return unchained(
         `and its model text could not be read to write its build over that ` +
            `table${ctx.unreadable ? ` (${ctx.unreadable})` : ""}`,
      );
   }
   if (
      plan.buildsOver &&
      localPath(plan.buildsOver.declaration.url) !==
         (foreign ? foreign.modelFile : modelFile)
   ) {
      return unchained(
         "declared in a file its build copy cannot re-root it in",
      );
   }
   if (plan.buildsOver?.crossFile && foreign) {
      const made = crossFileCopy(plan, foreign, ctx, liftAccess);
      if (made) {
         ctx.copies.set(plan.sourceID, made);
         return {
            plan: given ? withGivenImports(plan, givens, modelFile) : plan,
            level: 0,
         };
      }
      return unchained(
         "declared in another file, whose chain its build copy cannot carry",
      );
   }
   const joinedSides = (p: MaterializePlan): JoinedCopySide[] =>
      (p.joinedStored ?? [])
         .filter((j) => !j.crossFile)
         .map((j) => ({
            plan: kept.get(j.sourceID) as MaterializePlan,
            declaration: j.declaration,
            importFrom: levelFileName(
               modelFileName,
               levels.get(j.sourceID) ?? 0,
            ),
         }));
   if (
      !leftOut &&
      !plan.buildsOver &&
      !liftAccess &&
      (plan.joinedStored?.length ?? 0) === 0
   ) {
      return { plan, level: 0 };
   }
   // The copies of the other files its joined sides are declared in.
   const crossFileJoins = crossFileJoinedCopies(plan, ctx);
   const parentLevel = parent ? (levels.get(parent.sourceID) ?? 0) : 0;
   const chainOf = (p: MaterializePlan) =>
      p.buildsOver && parent
         ? {
              parent,
              importFrom: levelFileName(modelFileName, parentLevel),
           }
         : undefined;
   // One copy per source: its terms taken out, its parent and joined stored
   // sides re-rooted, and its access modifiers lifted, as it needs.
   let copy =
      crossFileJoins === undefined
         ? { reason: JOINED_FILE_NOT_COPIED }
         : buildCopyText(text as string, plan, chainOf(plan), {
              liftAccess,
              joined: joinedSides(plan),
              crossFileJoined: crossFileJoins.options,
           });
   if ("reason" in copy && (plan.joinedStored?.length ?? 0) > 0) {
      // A joined side that does not re-root is read from its origin.
      plan = withJoinedStored(plan, []);
      if (!leftOut && !plan.buildsOver && !liftAccess) {
         return { plan, level: 0 };
      }
      copy = buildCopyText(text as string, plan, chainOf(plan), {
         liftAccess,
      });
   }
   if ("reason" in copy && plan.buildsOver) {
      return unchained(
         `whose table its build copy cannot re-root: ${copy.reason}`,
      );
   }
   if ("reason" in copy) {
      return { plan, reason: copy.reason, refusal: "generated_build_failed" };
   }
   const chain = chainOf(plan);
   const located = plan;
   const joined = joinedSides(plan);
   const chainCopies =
      (plan.joinedStored ?? []).some((j) => j.crossFile) && crossFileJoins
         ? crossFileJoins.chainCopies
         : [];
   ctx.copies.set(plan.sourceID, {
      fileName: buildCopyName(modelFileName, ctx.copies.size),
      text: copy.copy,
      ...(chainCopies.length > 0 ? { chainCopies } : {}),
      ...(chain || joined.length > 0
         ? {
              declarationAt: (at: { line: number; character: number }) =>
                 buildCopyDeclarationAt(
                    text as string,
                    located,
                    chain,
                    {
                       liftAccess,
                       joined,
                       ...(chainCopies.length > 0 && crossFileJoins
                          ? { crossFileJoined: crossFileJoins.options }
                          : {}),
                    },
                    ctx.contents,
                    at,
                 ),
           }
         : {}),
   });
   // Above its parent and every joined side it re-roots in this file, as
   // chainLevels levels it; a side in another file is built by that file's
   // companion, on no level here.
   const below = [
      ...(plan.buildsOver ? [parentLevel] : []),
      ...(plan.joinedStored ?? []).flatMap((j) =>
         j.crossFile ? [] : [levels.get(j.sourceID) ?? 0],
      ),
   ];
   return {
      plan: given ? withGivenImports(plan, givens, modelFile) : plan,
      level: below.length > 0 ? Math.max(...below) + 1 : 0,
   };
}

const JOINED_FILE_NOT_COPIED =
   "a joined stored source's file could not be copied with the source " +
   "re-rooted on its build source";

/**
 * The copies of the files `plan`'s cross-file joined sides are declared in,
 * each beside its file with its sides re-rooted on their build sources
 * ({@link storedSourcesCopyText}), and the import rewrite that points the
 * plan's file at them; none when it has no such side, undefined when a copy
 * cannot be written (its sides are then read from their origins).
 */
function crossFileJoinedCopies(
   plan: MaterializePlan,
   ctx: CopyContext,
):
   | {
        options: {
           importOf: (written: string) => string | undefined;
           files: number;
        };
        chainCopies: { url: string; text: string }[];
     }
   | undefined {
   const direct: ClosureSide[] = [];
   for (const side of plan.joinedStored ?? []) {
      if (!side.crossFile) continue;
      const found = ctx.joinedForeign.get(side.sourceID);
      if (found === undefined) return undefined;
      direct.push({ ...found, declaration: side.declaration });
   }
   const closure = ctx.joinedClosures.get(plan.sourceID);
   const made = joinClosureCopies(
      closure?.files ?? new Map(),
      [...direct, ...(closure?.sides ?? [])],
      (file) =>
         chainCopyName(path.basename(file), ctx.modelFileName, ctx.copies.size),
   );
   if (made === undefined) return undefined;
   const files = new Set(direct.map((s) => s.modelFile)).size;
   return {
      options: { importOf: made.importOf(ctx.modelFile), files },
      chainCopies: made.chainCopies,
   };
}

/** `plan` with `sides` as its joined stored sides; none removes the field. */
function withJoinedStored(
   plan: MaterializePlan,
   sides: NonNullable<MaterializePlan["joinedStored"]>,
): MaterializePlan {
   if (sides.length === (plan.joinedStored?.length ?? 0)) return plan;
   const { joinedStored: _joined, ...rest } = plan;
   return sides.length > 0 ? { ...rest, joinedStored: sides } : rest;
}

/**
 * Hidden fields: the columns the build copy lets the build select, read off the
 * copy compiled over the raw chain, when it lets it select at least one of the
 * plan's hidden columns; undefined otherwise (none is lifted).
 */
async function liftedColumnsOf(
   original: MaterializePlan,
   declaredIn: string | undefined,
   ctx: CopyContext,
): Promise<Set<string> | undefined> {
   const hidden = hiddenColumnsOf(original);
   if (
      hidden.length === 0 ||
      declaredIn !== ctx.modelFile ||
      ctx.text === undefined
   ) {
      return undefined;
   }
   const probe = buildCopyText(ctx.text, withoutParent(original), undefined, {
      liftAccess: true,
   });
   if (!("copy" in probe)) return undefined;
   const compiled = await ctx
      .compileCopy(
         buildCopyName(ctx.modelFileName, ctx.copies.size),
         probe.copy,
      )
      .catch(() => undefined);
   // The copy's own declaration of the source: its sourceID names
   // the copy's file in place of the author's (the keying rule).
   const declared = parseSourceID(original.sourceID);
   const copyID =
      compiled && declared
         ? mkSourceID(declared.name, compiled.url)
         : undefined;
   const fields = (
      Object.values(compiled?.contents ?? {}).find(
         (d) => (d as { sourceID?: unknown } | null)?.sourceID === copyID,
      ) as
         | {
              fields?: {
                 name?: unknown;
                 as?: unknown;
                 accessModifier?: unknown;
              }[];
           }
         | undefined
   )?.fields;
   const selectable = new Set(
      (fields ?? [])
         .filter((f) => hiddenAccess(f) === undefined)
         .map((f) => String(f.as ?? f.name)),
   );
   return hidden.some((c) => selectable.has(liftedName(c)))
      ? selectable
      : undefined;
}

/**
 * Why a plan cannot be given the build copy it needs, or undefined: no column
 * left, a read-time term over a column the build cannot select, a given term
 * outside local files, a term the build cannot leave out of another file, or
 * a model file that could not be read.
 */
function copyRefusal(
   plan: MaterializePlan,
   ctx: Pick<CopyContext, "modelFile" | "text" | "unreadable">,
   facts: {
      declaredIn: string | undefined;
      given: boolean;
      givens: { file: string | undefined }[];
      windowsOut: ReturnType<typeof leftOutWindowTerms>;
   },
): { reason: string; refusal: RefusedReason } | undefined {
   const { modelFile, text, unreadable } = ctx;
   const { declaredIn, given, givens, windowsOut } = facts;
   if (plan.columns.length === 0) {
      return {
         reason: "the source has no dimension the build can store",
         refusal: "no_stored_columns",
      };
   }
   const stored = new Set(plan.columns.map((c) => c.column));
   const unstored = (plan.readTimeTerms ?? []).find(
      (t) => !t.columns.every((c) => stored.has(c)),
   );
   if (unstored) {
      return {
         reason:
            `\`where: ${unstored.code}\` reads a field the build cannot ` +
            "select (one private on a source this one extends, or hidden " +
            "where the build copy cannot lift it), so it could not be " +
            "re-applied over the table at read",
         refusal:
            unstored.kind === "given"
               ? "given_where_over_unstored_field"
               : "current_time",
      };
   }
   if (given && (declaredIn !== modelFile || givens.some((g) => !g.file))) {
      return {
         reason:
            "a `where:` reading a given can only be left out of the build " +
            "for a source declared in a local model file, reading givens " +
            "declared in local files",
         refusal: "reads_given",
      };
   }
   if (given && text === undefined) {
      return {
         reason:
            "the model file could not be read to leave its given-reading " +
            `\`where:\` out of the build: ${unreadable}`,
         refusal: "reads_given",
      };
   }
   // An upper-bound current-time term: taken out of the copy
   // wherever this file writes it, the source's own or a base's.
   const elsewhere = windowsOut.find((t) =>
      t.at.some((use) => localPath(use.url) !== modelFile),
   );
   if (elsewhere) {
      return {
         reason:
            `\`where: ${elsewhere.code}\` keeps rows older than a moving ` +
            "cut-off and is written in another file than this source's " +
            "model, so the build cannot leave it out. Write it in this " +
            "file, or materialize the source in the file that writes it",
         refusal: "current_time",
      };
   }
   if (windowsOut.length > 0 && text === undefined) {
      return {
         reason:
            "the model file could not be read to leave its `where:` keeping " +
            `rows older than a moving cut-off out of the build: ${unreadable}`,
         refusal: "current_time",
      };
   }
   return undefined;
}

/**
 * The plan with each given its terms read imported from where it is declared:
 * a given declared in another file than the model's, by its path from it.
 */
function withGivenImports(
   plan: MaterializePlan,
   givens: (NonNullable<MaterializePlan["givenDeclarations"]>[number] & {
      file: string | undefined;
   })[],
   modelFile: string,
): MaterializePlan {
   return {
      ...plan,
      givenDeclarations: givens.map(({ file, ...g }) =>
         file === modelFile
            ? g
            : {
                 ...g,
                 from: path
                    .relative(path.dirname(modelFile), file as string)
                    .split(path.sep)
                    .join("/"),
              },
      ),
   };
}

/**
 * A generated companion that did not compile, with what is needed to tell
 * whose generated text the failure is in: every generated file's text by URL,
 * the source each build copy is for by its URL, and, when known outright, the
 * failing source.
 */
class CompanionCompileError extends Error {
   constructor(
      readonly error: unknown,
      readonly overlay: ReadonlyMap<string, string>,
      readonly copyOwners: ReadonlyMap<string, string>,
      readonly sourceID?: string,
   ) {
      super(error instanceof Error ? error.message : String(error));
   }
}

/** A compile problem's message and where it is, as Malloy reports it. */
interface CompileProblem {
   message?: unknown;
   at?: { url?: unknown; range?: { start?: { line?: unknown } } };
}

/** A compile failure's problems, as Malloy reports them. */
function problemsOf(
   failure: Pick<CompanionCompileError, "error">,
): CompileProblem[] {
   return ((failure.error as { problems?: unknown } | null)?.problems ??
      []) as CompileProblem[];
}

/** The problems Malloy names a file for, in order, each with its URL as `fileKey` has it. */
function locatedProblems(
   problems: CompileProblem[],
): (CompileProblem & { at: { url: string } })[] {
   return problems.flatMap((p) =>
      typeof p?.at?.url === "string"
         ? [{ ...p, at: { ...p.at, url: fileKey(p.at.url) } }]
         : [],
   );
}

/**
 * The planned source whose generated text a companion's compile failure is
 * in, by sourceID, or undefined when it cannot be told. A problem in a build
 * copy is the copy's source's (a copy is one source's text, and a problem in
 * one leaves the files importing it with problems of their own, so a copy's
 * comes first); one in a generated file is the plan named on its line, or on
 * the nearest line above it naming exactly one plan (a `select:` list sits
 * under its build source's line).
 */
function failingSourceOf(
   failure: CompanionCompileError,
   plans: readonly MaterializePlan[],
): string | undefined {
   if (failure.sourceID !== undefined) return failure.sourceID;
   const located = locatedProblems(problemsOf(failure));
   const inCopy = located.find((p) => failure.copyOwners.has(p.at.url));
   if (inCopy) return failure.copyOwners.get(inCopy.at.url);
   const names = plans.map((plan) => ({
      sourceID: plan.sourceID,
      patterns: generatedNamesOf(plan).map(
         (name) =>
            new RegExp(
               `(^|[^A-Za-z0-9_])${name.replace(/[^A-Za-z0-9_]/g, "\\$&")}($|[^A-Za-z0-9_])`,
            ),
      ),
   }));
   for (const problem of located) {
      const text = failure.overlay.get(problem.at.url);
      const line = problem.at.range?.start?.line;
      if (text === undefined || typeof line !== "number") continue;
      const lines = text.split("\n");
      for (let at = Math.min(line, lines.length - 1); at >= 0; at--) {
         const named = names.filter((n) =>
            n.patterns.some((re) => re.test(lines[at])),
         );
         if (named.length === 1) return named[0].sourceID;
         if (named.length > 1) return undefined;
      }
      return undefined;
   }
   return undefined;
}

/**
 * The declarations off the chain that the problems in `plan`'s chained build
 * copy lie in, each with its range in the author's file and each named once,
 * leaving out any the copy already omits. Empty when every problem is on the
 * chain (the plan's own declaration, its parent's or one between) or in no
 * declaration. All of them at once, so a file with many siblings that do not
 * compile over the re-root settles in one round rather than one per sibling.
 */
function copyOmissions(
   failure: CompanionCompileError,
   copy: BuildCopy | undefined,
   plan: MaterializePlan,
): { sourceID: string; declaration: TermUse }[] {
   if (!copy?.declarationAt) return [];
   const url = [...failure.copyOwners].find(
      ([, id]) => id === plan.sourceID,
   )?.[0];
   if (url === undefined) return [];
   const problems = locatedProblems(problemsOf(failure));
   const key = (d: TermUse) =>
      `${d.url}:${d.range.start.line}:${d.range.start.character}`;
   const seen = new Set((plan.buildsOver?.omit ?? []).map(key));
   const out: { sourceID: string; declaration: TermUse }[] = [];
   for (const problem of problems) {
      if (problem.at.url !== url) continue;
      const start = problem.at.range?.start as
         | { line?: unknown; character?: unknown }
         | undefined;
      if (typeof start?.line !== "number") continue;
      const found = copy.declarationAt({
         line: start.line,
         character: typeof start.character === "number" ? start.character : 0,
      });
      if (found === undefined || seen.has(key(found.declaration))) continue;
      seen.add(key(found.declaration));
      out.push(found);
   }
   return out;
}

/**
 * The compile problem a failure is logged and refused with: the first
 * problem Malloy located, or, when none is located, the first problem, or
 * the error's own message. Its message is its first line; `file` and `line`
 * (1-based) are where that same problem is, never another's. `file` is a
 * generated file (a companion, a level file or a build copy) or an author's:
 * a problem in generated text is blamed on the plan its line names, which
 * need not be the plan whose compile wrote that file, so the log says which
 * file it was. Never the line's text, which can hold a `sql()` block.
 */
export function compileProblemOf(
   failure: Pick<CompanionCompileError, "error" | "message">,
): {
   message: string;
   file?: string;
   line?: number;
} {
   const problems = problemsOf(failure);
   const problem = locatedProblems(problems)[0] ?? problems[0];
   const message = redactSecrets(
      (typeof problem?.message === "string"
         ? problem.message
         : failure.message
      ).split("\n")[0],
   );
   const url = problem?.at?.url;
   const line = problem?.at?.range?.start?.line;
   return {
      message,
      ...(typeof url === "string" ? { file: url } : {}),
      ...(typeof url === "string" && typeof line === "number"
         ? { line: line + 1 }
         : {}),
   };
}

/** The log fields of {@link compileProblemOf}. */
function compileProblemFields(failure: CompanionCompileError): {
   problem: string;
   problemFile?: string;
   problemLine?: number;
} {
   const { message, file, line } = compileProblemOf(failure);
   return {
      problem: message,
      ...(file !== undefined ? { problemFile: file } : {}),
      ...(line !== undefined ? { problemLine: line } : {}),
   };
}

/**
 * How many rounds one chained source may leave declarations out of its build
 * copy before it builds over the raw chain instead. Each round leaves out
 * every declaration its copy's problems lie in, so more rounds are needed
 * only where leaving one out fails another that reads it.
 */
const MAX_OMISSION_ROUNDS = 4;

/**
 * Prepare `from` (build copies) and compile its companion, so that
 * a failure in one source's generated text costs that source alone. The
 * source a failure is in ({@link failingSourceOf}) is an extension table
 * built over its parent's build source: it alone builds over the raw
 * chain instead, with the same rows, and every other extension keeps reading
 * its parent's table. Any other source is refused (`refuse`, reported as
 * `materialize-not-built`) and answers live, and the rest are compiled again.
 * A failure no source can be told for sends every extension to the raw chain
 * once; one that still cannot be told throws, costing the model its builds
 * (logged by the caller as a Publisher bug).
 */
async function compileContained(
   args: Parameters<typeof compileCompanion>[0],
   from: MaterializePlan[],
   prepare: (
      plans: MaterializePlan[],
   ) => Promise<{ plans: MaterializePlan[]; copies: Map<string, BuildCopy> }>,
   refuse: (refusal: MaterializeRefusal) => void,
): Promise<{
   plans: MaterializePlan[];
   copies: Map<string, BuildCopy>;
   generated?: GeneratedMaterialize;
}> {
   let input = from;
   // How many rounds each chained source has left declarations out of its
   // copy. Past MAX_OMISSION_ROUNDS it builds over the raw chain instead.
   const omissionRounds = new Map<string, number>();
   // Each round leaves declarations out of one copy (at most
   // MAX_OMISSION_ROUNDS times per source), unchains or drops one source, or
   // unchains every one once, so this many rounds always settle.
   const rounds = (MAX_OMISSION_ROUNDS + 2) * from.length + 2;
   for (let round = 0; round < rounds; round++) {
      const { plans, copies } = await prepare(input);
      try {
         return {
            plans,
            copies,
            generated: await compileCompanion(args, plans, copies),
         };
      } catch (error) {
         if (!(error instanceof CompanionCompileError)) throw error;
         input = nextRound(error, plans, copies, {
            modelPath: args.modelPath,
            omissionRounds,
            refuse,
         });
      }
   }
   throw new Error(
      "the generated #(materialize) companion did not settle on sources that compile",
   );
}

/**
 * The plans the next round of {@link compileContained} compiles, after
 * `error` in this round's: the failing chained copy leaves the declarations
 * its problems lie in out, or builds over the raw chain; any other failing
 * source is refused alone; a failure no source can be told for sends every
 * extension to the raw chain. One that still cannot be told throws.
 */
function nextRound(
   error: CompanionCompileError,
   plans: MaterializePlan[],
   copies: Map<string, BuildCopy>,
   ctx: {
      modelPath: string;
      omissionRounds: Map<string, number>;
      refuse: (refusal: MaterializeRefusal) => void;
   },
): MaterializePlan[] {
   const { modelPath, omissionRounds } = ctx;
   const failing = failingSourceOf(error, plans);
   const plan = failing === undefined ? undefined : planOf(plans, failing);
   // In a chained copy, a problem in another source's declaration (one that
   // reads the parent and does not compile over its re-root) is that
   // source's: the copy leaves it out, empty, and keeps the chain.
   const omitted =
      plan?.buildsOver &&
      (omissionRounds.get(plan.sourceID) ?? 0) < MAX_OMISSION_ROUNDS
         ? copyOmissions(error, copies.get(plan.sourceID), plan)
         : [];
   if (plan?.buildsOver && omitted.length > 0) {
      omissionRounds.set(
         plan.sourceID,
         (omissionRounds.get(plan.sourceID) ?? 0) + 1,
      );
      reportPlanDiagnostic(
         "warn",
         "chained_copy_omits_declarations",
         "A chained #(materialize) build copy leaves out declarations that do not compile over the parent's build source",
         {
            modelPath,
            sourceName: plan.sourceName,
            omitted: omitted.map((o) => parseSourceID(o.sourceID)?.name),
         },
      );
      const omit = omitted.map((o) => o.declaration);
      return plans.map((p) =>
         p === plan && p.buildsOver
            ? {
                 ...p,
                 buildsOver: {
                    ...p.buildsOver,
                    omit: [...(p.buildsOver.omit ?? []), ...omit],
                 },
              }
            : p,
      );
   }
   if (plan?.joinedStored?.length) {
      // A build that does not compile over its joined stored sides' tables
      // reads them from their origins, as before they were re-rooted.
      reportPlanDiagnostic(
         "warn",
         "joined_side_not_rerooted",
         "A #(materialize) build did not compile over the tables of the stored sources it joins; it reads them from their origins",
         {
            modelPath,
            sourceName: plan.sourceName,
            joined: plan.joinedStored.map((j) => j.sourceName),
            code: errorCodeOf(error),
            ...compileProblemFields(error),
         },
      );
      return plans.map((p) => (p === plan ? withJoinedStored(p, []) : p));
   }
   if (plan?.buildsOver) {
      reportPlanDiagnostic(
         "warn",
         "extension_not_over_parent",
         "An extension table of a #(materialize) model did not compile over its parent's build source; it is refused",
         {
            modelPath,
            sourceName: plan.sourceName,
            count: 1,
            code: errorCodeOf(error),
            ...compileProblemFields(error),
         },
      );
      ctx.refuse(
         unchainedRefusal(
            plan,
            `whose table its build does not compile over: ${compileProblemOf(error).message}`,
         ),
      );
      return plans.filter((p) => p !== plan);
   }
   if (plan) {
      reportPlanDiagnostic(
         "error",
         "generated_build_failed",
         "A #(materialize) source's generated build did not compile; it is not built, and the model's other sources are",
         {
            modelPath,
            sourceName: plan.sourceName,
            code: errorCodeOf(error),
            ...compileProblemFields(error),
         },
      );
      ctx.refuse(
         materializeRefusal(
            plan,
            "its generated build did not compile, so it is not built " +
               `(a Publisher bug; please report it): ${compileProblemOf(error).message}`,
            { refused: "generated_build_failed" },
         ),
      );
      return plans.filter((p) => p !== plan);
   }
   if (plans.some((p) => p.buildsOver)) {
      // No source to blame: every extension over its parent's table is
      // refused, never built over the raw chain.
      reportPlanDiagnostic(
         "warn",
         "extension_not_over_parent",
         "Extension tables of a #(materialize) model did not compile over their parents' build sources; they are refused",
         {
            modelPath,
            count: plans.filter((p) => p.buildsOver).length,
            code: errorCodeOf(error),
            ...compileProblemFields(error),
         },
      );
      for (const p of plans.filter((q) => q.buildsOver)) {
         ctx.refuse(
            unchainedRefusal(
               p,
               `and the model's builds over their parents' tables do not ` +
                  `compile: ${compileProblemOf(error).message}`,
            ),
         );
      }
      return plans.filter((p) => !p.buildsOver);
   }
   throw error.error;
}

/**
 * The parent of an extension table declared in another file (across
 * files), as that file's own companion plans it.
 */
interface CrossFileParent {
   /** The parent's plan, as its own file's companion finally has it. */
   plan: MaterializePlan;
   /** The parent's model file, as an absolute path. */
   modelFile: string;
   /** That file's text as the compile reads it. */
   text: string;
   /** Every file that companion compiled over, by URL. */
   overlay: ReadonlyMap<string, string>;
   /** That companion's {@link GeneratedMaterialize.renames}. */
   renames: ReadonlyMap<string, string>;
   /** That companion's model, which declares the parent's build source. */
   model: MalloyModel;
   /**
    * For a query over a parent whose build source is not the source itself:
    * the stored sources the parent's declaration joins, declared in its file
    * and planned by its companion, each with the URL of its build source.
    * The parent's copy re-roots each, as a parent whose build source is the
    * source itself carries them ({@link parentFileSides}).
    */
   sides: {
      plan: MaterializePlan;
      declaration: TermUse;
      buildSourceURL: string;
   }[];
   /**
    * The same, for the stored sources the parent joins that are declared in
    * a file its own file imports: each copied beside that file, re-rooted,
    * and the parent's copy imports that copy ({@link parentForeignSides}).
    */
   foreignSides?: (CrossFileJoined & { declaration: TermUse })[];
   /**
    * Every other file the walk from the parent passed through, with its
    * text: each copied so its imports reach the re-rooted sources.
    */
   closureFiles?: ReadonlyMap<string, string>;
   /**
    * The files the chain passes through between the extension's and the
    * parent's (`buildsOver.crossFile.via`), the extension's side first: each
    * one's path, text and compiled contents.
    */
   via: {
      modelFile: string;
      text: string;
      contents?: Record<string, unknown>;
   }[];
}

/**
 * A model file's companion, compiled as a cross-file parent's file, or a
 * file a chain passes through; `generated` is absent when it plans nothing.
 */
interface CrossFileCompanion {
   generated?: GeneratedMaterialize;
   /** Set when that file's companion failed, so which sources it plans is unknown. */
   failed?: true;
   text: string;
   modelFile: string;
   modelDef: ReturnType<typeof modelDefOf>;
}

/**
 * {@link CrossFileCompanion}s by model file, for one package plan. Made by
 * the plan's caller ({@link newCrossFileCompanions}) and passed to every
 * model's companion compile.
 */
export type CrossFileCompanions = Map<
   string,
   Promise<CrossFileCompanion | CrossFileCompanionFailure>
>;

/** Why a model file could not be planned as a cross-file parent's file. */
interface CrossFileCompanionFailure {
   unplanned: string;
   /**
    * A dot-directory file's own compile (its sources are never planned): a
    * chain stopped there is refused when it reaches a stored source in it.
    */
   dotDirectory?: ModelContext & { contents: Record<string, unknown> };
}

/** An empty {@link CrossFileCompanions}, for one package plan. */
export function newCrossFileCompanions(): CrossFileCompanions {
   return new Map();
}

/** The compiled model's registry and imports a chain walk reads. */
function modelContextOf(args: {
   sourceRegistry?: unknown;
   imports?: unknown;
}): ModelContext {
   return { sourceRegistry: args.sourceRegistry, imports: args.imports };
}

/** The plans, each cross-file extension with its parent set, and the parents. */
interface CrossFileParents {
   plans: MaterializePlan[];
   /** By the extension's sourceID. */
   parents: ReadonlyMap<string, CrossFileParent>;
   /**
    * The extensions whose parent in another file they cannot be built over,
    * refused (`upstream_table_unusable`) and left out of `plans`.
    */
   refused: MaterializeRefusal[];
   /**
    * Each joined stored side declared in another file (`joinedStored` with
    * `crossFile`), by the side's sourceID.
    */
   joined?: ReadonlyMap<string, CrossFileJoined>;
   /**
    * Past a plan's joined sides in other files, the walk of their own joins
    * ({@link joinClosure}), by the plan's sourceID.
    */
   joinedClosures?: ReadonlyMap<string, JoinClosure>;
}

/**
 * A stored source declared in another model file that a plan here reaches
 * through a join, as that file's own companion plans it: the build copy
 * imports a copy of that file with the side re-rooted on its build source.
 */
interface CrossFileJoined {
   /** The side's plan, as its own file's companion finally has it. */
   plan: MaterializePlan;
   /** Its model file, as an absolute path. */
   modelFile: string;
   /** That file's text as the compile reads it. */
   text: string;
   /** The file its build source is declared in, as an absolute path. */
   buildSourceFile: string;
   /** Every file that companion compiled over, by URL. */
   overlay: ReadonlyMap<string, string>;
   /** That companion's {@link GeneratedMaterialize.renames}. */
   renames: ReadonlyMap<string, string>;
}

const NO_CROSS_FILE_PARENTS: CrossFileParents = {
   plans: [],
   parents: new Map(),
   refused: [],
};

/**
 * The companion of the model file `file`, compiled as a cross-file parent's
 * file (or a file a chain passes through), as that file's own model plan
 * compiles it; or why it is not planned here.
 */
async function compileCrossFileCompanion(
   args: CompanionArgs,
   file: string,
   stack: ReadonlySet<string>,
   companions: CrossFileCompanions,
): Promise<CrossFileCompanion | CrossFileCompanionFailure> {
   const files = GeneratedFiles.over(args.getRuntime);
   const relative = path.relative(args.packagePath, file);
   if (stack.has(file)) {
      return {
         unplanned:
            "the chain re-enters a file already on it (an import cycle)",
      };
   }
   // `..shared/` is a dot-directory inside the package; `../` is outside.
   if (relative === "" || stepsOutside(relative)) {
      return { unplanned: "the file is outside the package" };
   }
   // In no model list, so nothing builds its tables: none is a parent.
   if (underDotDirectory(relative)) {
      const def = modelDefOf((await files.compile(pathToFileURL(file))).model);
      return {
         unplanned: DOT_DIRECTORY_UNPLANNED,
         dotDirectory: {
            contents: (def.contents ?? {}) as Record<string, unknown>,
            ...modelContextOf(
               def as { sourceRegistry?: unknown; imports?: unknown },
            ),
         },
      };
   }
   const url = pathToFileURL(file);
   const { model, materializer } = await files.compile(url);
   const def = modelDefOf(model);
   const modelPath = relative.split(path.sep).join("/");
   const { generated, failure } = await tryCompileMaterializeCompanion({
      packagePath: args.packagePath,
      modelPath,
      contents: (def.contents ?? {}) as Record<string, unknown>,
      givens: (def.givens ?? {}) as Record<string, unknown>,
      sourceRegistry: (def as { sourceRegistry?: unknown }).sourceRegistry,
      imports: (def as { imports?: unknown }).imports,
      getRuntime: args.getRuntime,
      // Probed as the file's own collection is, whoever compiles it first:
      // the plan is cached and shared, so it must be the one the package
      // builds.
      probe: materializer,
      crossFileStack: stack,
      crossFileCompanions: companions,
   });
   if (failure) reportCompanionFailure(failure, modelPath);
   // A file that plans nothing is kept too: a chain may pass through it to
   // a parent in a file beyond.
   return {
      ...(generated ? { generated } : {}),
      ...(failure ? { failed: true as const } : {}),
      text: persistBlankedText(def, url.href, await files.read(url)),
      modelFile: file,
      modelDef: def,
   };
}

/**
 * The `#(materialize)` companions of `files`, other model files of the
 * package whose stored sources a downstream of `args.modelPath` reads, as
 * that downstream's second compile reads them ({@link OtherFileBases}): each
 * compiled once per package plan and shared through
 * `args.crossFileCompanions`. A file whose companion fails or plans nothing
 * is left out, so its sources' downstreams name it unplanned.
 */
export async function otherFileBases(
   args: Pick<
      CompanionArgs,
      "packagePath" | "modelPath" | "getRuntime" | "crossFileCompanions"
   >,
   files: Iterable<string>,
): Promise<Map<string, OtherFileBases>> {
   const out = new Map<string, OtherFileBases>();
   const companions: CrossFileCompanions =
      args.crossFileCompanions ?? new Map();
   const modelFile = path.resolve(args.packagePath, args.modelPath);
   const stack = new Set([modelFile]);
   for (const file of files) {
      let found = companions.get(file);
      if (!found) {
         found = compileCrossFileCompanion(
            { ...args, contents: {}, givens: {} },
            file,
            stack,
            companions,
         ).catch((error: unknown) => {
            // Said once, where the failure is cached, as the extension
            // chain's own lookup says it (crossFileParents).
            reportPlanDiagnostic(
               "warn",
               "cross_file_parent_unplanned",
               "A stored base's model in another file could not be compiled here; its stored sources are unavailable to downstream planning, and each downstream reports its own outcome",
               {
                  modelPath: args.modelPath,
                  parentFile: path.relative(args.packagePath, file),
                  code: errorCodeOf(error),
               },
            );
            return {
               unplanned: `its model did not compile here (${errorCodeOf(error) ?? "error"})`,
            };
         });
         companions.set(file, found);
      }
      const companion = await found;
      if ("unplanned" in companion || !companion.generated) continue;
      const { generated } = companion;
      const byName = new Map(
         generated.plans.map((p) => [p.buildSourceName, p]),
      );
      // One file whose targets cannot be walked is left out alone; the other
      // files' bases stay available to their downstreams.
      let targets;
      try {
         targets = await buildTargetsOf(generated.runtime, generated.model);
      } catch (error) {
         reportPlanDiagnostic(
            "warn",
            "cross_file_parent_unplanned",
            "A stored base's model in another file could not be walked for its build targets; its stored sources are unavailable to downstream planning, and each downstream reports its own outcome",
            {
               modelPath: args.modelPath,
               parentFile: path.relative(args.packagePath, file),
               code: errorCodeOf(error),
            },
         );
         continue;
      }
      const planned = new Map<string, PersistSource>();
      for (const source of plannedSources(targets)) {
         const plan = byName.get(source.name);
         if (!plan || planned.has(plan.sourceID)) continue;
         planned.set(
            plan.sourceID,
            presentAs(source, {
               name: plan.sourceName,
               sourceID: plan.sourceID,
            }),
         );
      }
      out.set(file, {
         plans: generated.plans,
         files: generated.files,
         planned,
      });
   }
   return out;
}

/**
 * What each source declared in one of `files` reaches in its own file's
 * compile, by sourceID: the step a downstream's compile cannot see past
 * (`m`'s compile of `o2`, from `f2`, names `o1` from `f1` but not the
 * `orders` from `a` that `o1` extends). Following it from file to file
 * finds a stored base at any depth. A source that opts out with its own
 * `#@ -persist` reaches nothing: what is beyond it is read from the
 * warehouse. Files that did not compile are left out.
 */
export async function crossFileReach(
   companions: CrossFileCompanions,
   files: Iterable<string>,
   /**
    * Filled with each stored source a dot-directory file among `files`
    * declares: none is planned, so none has a table to read.
    */
   unplannedStored?: Set<string>,
): Promise<Map<string, string[]>> {
   const out = new Map<string, string[]>();
   for (const file of files) {
      const companion = await companions.get(file)?.catch(() => undefined);
      if (!companion) continue;
      // A dot-directory file plans nothing, but its own compile still says
      // what its sources reach and which of them are stored.
      const dot =
         "dotDirectory" in companion ? companion.dotDirectory : undefined;
      if (!dot && !("modelDef" in companion)) continue;
      const def = (dot ?? (companion as CrossFileCompanion).modelDef) as {
         contents?: Record<string, unknown>;
      };
      const map = SourceMap.of(def);
      const own = overlayKey(pathToFileURL(file).href);
      const contents = (def.contents ?? {}) as Record<string, unknown>;
      for (const entry of Object.values(contents)) {
         const { sourceID, location } = entry as {
            sourceID?: unknown;
            location?: { url?: unknown };
         };
         if (typeof sourceID !== "string" || out.has(sourceID)) continue;
         if (typeof location?.url !== "string") continue;
         if (overlayKey(location.url) !== own) continue;
         if (
            dot &&
            tableOwnerOf(
               entry as Parameters<typeof tableOwnerOf>[0],
               contents,
            ) !== "none"
         ) {
            unplannedStored?.add(sourceID);
         }
         out.set(
            sourceID,
            optsOutOwn(map, sourceID)
               ? []
               : [...reachableSourceIDs([entry], def)].filter(
                    (id) => id !== sourceID,
                 ),
         );
      }
   }
   return out;
}

/**
 * `plans` with `buildsOver` set on each extension table whose nearest
 * materialized ancestor is declared in another local file of the package
 * ({@link crossFileAncestors}), when that file's own companion plans the
 * ancestor and the pair may chain ({@link chainVerdict}); with each such
 * parent. The parent's companion is compiled here, as its own model's plan
 * compiles it (the same text at the same URLs, so its build source is the
 * same build), and never twice up one stack of files.
 *
 * Every failure to reach the parent refuses the extension
 * (`upstream_table_unusable`, naming the file and why), never building it
 * over the raw chain; an extension whose chain reaches no persisted source
 * has no parent.
 */
async function crossFileParents(
   plans: MaterializePlan[],
   args: CompanionArgs,
   modelFile: string,
): Promise<CrossFileParents> {
   const candidates = crossFileEntries(
      plans,
      args.contents,
      modelContextOf(args),
   );
   if (candidates.length === 0)
      return { plans, parents: new Map(), refused: [] };
   const companionOf = cachedCompanions(args, modelFile, (file, error) =>
      reportPlanDiagnostic(
         "warn",
         "cross_file_parent_unplanned",
         "An extension table's parent in another file could not be planned here; the extension is refused",
         {
            modelPath: args.modelPath,
            parentFile: path.relative(args.packagePath, file),
            code: errorCodeOf(error),
         },
      ),
   );
   // Each extension's own compiled source, which a computed watermark is
   // compared on (chainVerdict).
   const ownMap = SourceMap.of({
      ...modelContextOf(args),
      contents: args.contents,
   });
   const parents = new Map<string, CrossFileParent>();
   const chained = new Map<string, MaterializePlan>();
   const refused: MaterializeRefusal[] = [];
   const authorMap = SourceMap.of({ contents: args.contents });
   for (const { plan, entry, path: below, queryHop } of candidates) {
      // A query over a source that opts out with `#@ -persist` recomputes
      // from the warehouse: no stored parent beyond it is read.
      if (queryHop && queryHopOptsOut(authorMap, entry.sourceID)) continue;
      // The chain enters `file` at `entryID`. A file that plans no parent on
      // it and declares no `#(materialize)` there is passed through: the
      // walk goes on into the file it is built on, each companion compiled
      // once for the package plan (`companions`), so a deep chain costs one
      // compile per file. Every way the walk can stop short of a parent is
      // a refusal naming the file, unless no persisted source lies past it
      // (the extension then has no parent, and reads the warehouse as any
      // root does).
      let file = localPath(entry.url);
      let entryID = entry.sourceID;
      let pathBelow = below;
      const via: CrossFileParent["via"] = [];
      // A query over another file's stored source reads its table: a
      // `#(materialize)` source's, or a `#@ persist` one's when that table is
      // the source's own output, as Malloy's own persistence read it;
      // otherwise it is built from the warehouse, never refused.
      const synonym = queryHop === true;
      const refuse = (at: string | undefined, why: string) => {
         if (synonym) return;
         refused.push(
            extensionRefusal(
               plan,
               undefined,
               `through ${at ? `'${path.relative(args.packagePath, at) || at}'` : "another file"}, where ${why}`,
            ),
         );
      };
      const stopAt = (at: string | undefined, fromID: string, why: string) => {
         if (
            chainReachesPersisted(args.contents, fromID, modelContextOf(args))
         ) {
            refuse(at, why);
         }
      };
      let hops = 0;
      for (; file !== undefined && hops < 64; hops++) {
         const companion = await companionOf(file);
         if ("unplanned" in companion) {
            // A dot-directory file plans none of its stored sources: a
            // chain that reaches one there has no table to build over.
            const dot = companion.dotDirectory;
            if (dot && chainReachesPersisted(dot.contents, entryID, dot)) {
               refuse(file, companion.unplanned);
            } else {
               stopAt(file, entryID, companion.unplanned);
            }
            break;
         }
         const found = chainOver(
            plan,
            ownMap.node(plan.sourceID)?.def,
            companion,
            entryID,
            pathBelow,
            via,
            synonym,
         );
         if (found && "refuse" in found) {
            if (!synonym) refused.push(found.refuse);
            break;
         }
         // A query hop reads the parent's table unless the parent is a
         // `#@ persist` source whose table is not its own output, or its
         // build leaves a current-time term out (which the query would
         // consume); then it builds from the warehouse.
         if (
            found &&
            synonym &&
            (!(
               !found.parent.plan.persistSynonym ||
               storesOwnOutput(found.parent.plan)
            ) ||
               !!found.plan.buildsOver?.mode.leftOutParentTerms?.length)
         ) {
            break;
         }
         if (found) {
            const closure =
               synonym && !storesOwnOutput(found.parent.plan)
                  ? await parentJoinClosure(
                       found.parent,
                       companion,
                       companionOf,
                    )
                  : { sides: [], foreignSides: [], closureFiles: new Map() };
            if ("refuse" in closure) {
               refused.push(
                  extensionRefusal(
                     plan,
                     found.parent.plan.sourceName,
                     closure.refuse,
                  ),
               );
               break;
            }
            const map = SourceMap.of(companion.modelDef);
            if (readsPast(found.parent.plan, map, entryID, plan, ownMap)) {
               chained.set(plan.sourceID, { ...plan, readsOriginals: true });
               break;
            }
            chained.set(plan.sourceID, found.plan);
            parents.set(plan.sourceID, { ...found.parent, ...closure });
            break;
         }
         const through = chainThroughFile(
            companion.modelDef as {
               contents?: unknown;
               sourceRegistry?: unknown;
            },
            entryID,
         );
         // A source the walk passes that declares `#(materialize)` in this
         // file and that this file's companion did not plan (it refused it
         // there) has no table: the walk passes through it, as through any
         // other declaration, to a parent beyond, as a refused source in the
         // extension's own file is passed. Only a file whose companion did
         // not compile cannot say which of its sources it plans.
         if (through.declares && companion.failed) {
            refuse(file, "its build companion did not compile");
            break;
         }
         // The chain ends in this file, at a table or a query-shaped hop,
         // with no persisted source on it: no parent.
         if (!through.next) break;
         const next = localPath(through.next.url);
         if (next === undefined || next === file) {
            stopAt(
               file,
               through.next.sourceID,
               "the next file on the chain cannot be found",
            );
            break;
         }
         via.push({
            modelFile: file,
            text: companion.text,
            contents: (
               companion.modelDef as { contents?: Record<string, unknown> }
            ).contents,
         });
         pathBelow = [...through.declarations, ...pathBelow];
         entryID = through.next.sourceID;
         file = next;
      }
      if (hops >= 64) refuse(file, "the chain is too deep to walk");
   }
   const refusedIDs = new Set(refused.map((r) => r.sourceID));
   return {
      plans: plans
         .filter((p) => !refusedIDs.has(p.sourceID))
         .map((p) => chained.get(p.sourceID) ?? p),
      parents,
      refused,
   };
}

/**
 * Each model file's companion as `modelFile`'s cross-file walk reads it:
 * from the package plan's {@link CrossFileCompanions}, compiled there once
 * when it is not yet ({@link compileCrossFileCompanion}). A file whose
 * companion fails is told to `failed` once and answered as unplanned.
 */
function cachedCompanions(
   args: CompanionArgs,
   modelFile: string,
   failed: (file: string, error: unknown) => void,
): (file: string) => Promise<CrossFileCompanion | CrossFileCompanionFailure> {
   const stack = new Set([...(args.crossFileStack ?? []), modelFile]);
   const companions = args.crossFileCompanions ?? new Map();
   return (file) => {
      let found = companions.get(file);
      if (!found) {
         found = compileCrossFileCompanion(args, file, stack, companions).catch(
            (error: unknown) => {
               failed(file, error);
               return {
                  unplanned: `its model did not compile here (${errorCodeOf(error) ?? "error"})`,
               };
            },
         );
         companions.set(file, found);
      }
      return found;
   };
}

/**
 * `plans` with each stored source another model file declares, which a
 * plan's build reaches through a join (or, for a plan that stores its own
 * output, carries to the builds that read its table), recorded as a joined
 * stored side (`crossFile`, {@link withCrossFileJoinedStored}), when that
 * file's own companion plans it; with each such side. A side that file does
 * not plan, or whose build source cannot be found, is not recorded: the
 * build reads it from its origin, and nothing is refused.
 */
async function crossFileJoined(
   plans: MaterializePlan[],
   args: CompanionArgs,
   modelFile: string,
): Promise<{
   plans: MaterializePlan[];
   joined: ReadonlyMap<string, CrossFileJoined>;
   joinedClosures?: ReadonlyMap<string, JoinClosure>;
}> {
   const sides = new Map<string, CrossFileJoined>();
   const map = SourceMap.of({ contents: args.contents });
   const candidates = crossFileJoinedCandidates(plans, map);
   if (candidates.size === 0) return { plans, joined: sides };
   const sideMaps = new Map<string, SourceMap>();
   const companionOf = cachedCompanions(args, modelFile, (file, error) =>
      reportPlanDiagnostic(
         "warn",
         "joined_side_not_rerooted",
         "A stored source's model file could not be planned for a build that joins it; the build reads it from its origin",
         {
            modelPath: args.modelPath,
            parentFile: path.relative(args.packagePath, file),
            code: errorCodeOf(error),
         },
      ),
   );
   for (const sourceID of candidates) {
      const url = parseSourceID(sourceID)?.url;
      const file = url === undefined ? undefined : localPath(url);
      if (file === undefined || file === modelFile) continue;
      const companion = await companionOf(file);
      if ("unplanned" in companion || !companion.generated) continue;
      const plan = companion.generated.plans.find(
         (p: MaterializePlan) => p.sourceID === sourceID,
      );
      if (!plan) continue;
      // Read through modelDefOfModel, whose parameter keeps the model's
      // type (K-1): only its definition is read here.
      const buildSourceID = (
         modelDefOfModel(companion.generated.model).contents?.[
            plan.buildSourceName
         ] as { sourceID?: unknown } | undefined
      )?.sourceID;
      const buildSourceURL =
         typeof buildSourceID === "string"
            ? parseSourceID(buildSourceID)?.url
            : undefined;
      const buildSourceFile =
         buildSourceURL === undefined ? undefined : localPath(buildSourceURL);
      if (buildSourceFile === undefined) continue;
      sides.set(sourceID, {
         plan,
         modelFile: file,
         text: companion.text,
         buildSourceFile,
         overlay: companion.generated.files,
         renames: companion.generated.renames,
      });
      sideMaps.set(
         sourceID,
         SourceMap.of(
            companion.modelDef as {
               contents?: unknown;
               sourceRegistry?: unknown;
            },
         ),
      );
   }
   if (sides.size === 0) return { plans, joined: sides };
   const joined = withCrossFileJoinedStored(
      plans,
      map,
      new Map([...sides].map(([id, s]) => [id, s] as const)),
      (plan, joinedSides) =>
         linksInATimeZone(
            plan.sourceID,
            map,
            args.contents,
            joinedSides.map(({ sourceID }) => ({
               sourceID,
               plan: sides.get(sourceID)?.plan,
               map: sideMaps.get(sourceID),
            })),
         ),
   );
   // Past each joined side in another file, the stored sources it reaches
   // through its own joins, in its file or beyond, live sources included.
   const closures = new Map<string, JoinClosure>();
   for (const plan of joined) {
      const start = (plan.joinedStored ?? []).flatMap((j) => {
         const sideMap = sideMaps.get(j.sourceID);
         return j.crossFile && sideMap
            ? [
                 {
                    file: j.crossFile.modelFile,
                    map: sideMap,
                    sourceID: j.sourceID,
                 },
              ]
            : [];
      });
      if (start.length === 0) continue;
      const closure = await joinClosure({
         rootFile: modelFile,
         rootMap: map,
         start,
         companionOf,
      });
      // A side beyond that cannot be read either way is read from its
      // origin, as a side of this file is when its copy cannot be written.
      if (!("refuse" in closure)) closures.set(plan.sourceID, closure);
   }
   return { plans: joined, joined: sides, joinedClosures: closures };
}

/**
 * The parent the chain entering `companion`'s file at `entryID` builds over
 * there: the nearest source on the chain that file's own companion plans
 * ({@link chainWithinFile}; that file's compile, not this one's, tells its
 * own `#(materialize)` from one it shares with its base), with the
 * extension's plan given its `buildsOver`. `"stop"` when that source may not
 * be chained on ({@link chainVerdict}) or its build source cannot be found,
 * the extension's refusal; undefined when the file plans no source on the
 * chain.
 */
function chainOver(
   plan: MaterializePlan,
   /** The extension's own compiled source. */
   ownDef: unknown,
   companion: CrossFileCompanion,
   entryID: string,
   below: TermUse[],
   via: CrossFileParent["via"],
   /**
    * A query over a `#@ persist` source: the walk goes on through that
    * file's unstored query-shaped sources ({@link chainWithinFile}).
    */
   throughQueries = false,
):
   | { plan: MaterializePlan; parent: CrossFileParent }
   | { refuse: MaterializeRefusal }
   | undefined {
   const generated = companion.generated;
   const parentDef = companion.modelDef as {
      contents?: unknown;
      sourceRegistry?: unknown;
   };
   const parentMap = SourceMap.of(parentDef);
   for (const candidate of chainWithinFile(parentDef, entryID, {
      throughQueries,
   })) {
      const parent = generated?.plans.find(
         (p: MaterializePlan) => p.sourceID === candidate.sourceID,
      );
      if (!parent || !generated) {
         // A parent refused for an unbound parameter, an unkeyable build or
         // its file's export list builds no table: its extension is
         // refused, never built over the raw chain.
         const listed = exportListedNames(companion.text);
         const unbuiltWhy = materializedUnbuiltReason(
            companion.modelDef as {
               contents?: unknown;
               sourceRegistry?: unknown;
            },
            candidate.sourceID,
            listed ? (name) => listed.has(name) : undefined,
         );
         if (unbuiltWhy !== undefined) {
            return {
               refuse: extensionRefusal(
                  plan,
                  parseSourceID(candidate.sourceID)?.name,
                  unbuiltWhy,
               ),
            };
         }
         continue;
      }
      const verdict = chainVerdict(plan, storedParentOf(parent), {
         own: ownDef,
         parent: parentMap.node(parent.sourceID)?.def,
      });
      if ("refuse" in verdict) {
         return {
            refuse: extensionRefusal(plan, parent.sourceName, verdict.refuse),
         };
      }
      const buildSourceID = (
         modelDefOf(generated.model).contents?.[parent.buildSourceName] as
            | { sourceID?: unknown }
            | undefined
      )?.sourceID;
      const buildSourceURL =
         typeof buildSourceID === "string"
            ? parseSourceID(buildSourceID)?.url
            : undefined;
      if (buildSourceURL === undefined) {
         return {
            refuse: extensionRefusal(
               plan,
               parent.sourceName,
               `declared in ${path.basename(companion.modelFile)}, whose ` +
                  `generated build source could not be found`,
            ),
         };
      }
      return {
         plan: {
            ...plan,
            buildsOver: {
               sourceID: parent.sourceID,
               sourceName: parent.sourceName,
               declaration: candidate.declaration,
               mode: verdict.link,
               path: [...candidate.path, ...below],
               crossFile: {
                  modelFile: companion.modelFile,
                  buildSourceURL,
                  ...(via.length > 0
                     ? { via: via.map((v) => v.modelFile) }
                     : {}),
               },
            },
         },
         parent: {
            plan: parent,
            modelFile: companion.modelFile,
            text: companion.text,
            overlay: generated.files,
            renames: generated.renames,
            model: generated.model,
            sides: [],
            via: [...via],
         },
      };
   }
   return undefined;
}

/** A stored source in another file that a join closure re-roots there. */
type ClosureSide = CrossFileJoined & { declaration: TermUse };

/**
 * What a walk of joins reaches from its start sources ({@link joinClosure}):
 * the stored sources to re-root, in the root file (`rootSides`) and in other
 * files (`sides`), and every other file the walk passed through, by
 * absolute path, with its text (`files`): each is copied beside itself with
 * its imports of the others pointed at their copies, so a source the walk
 * passes, live or stored, reaches every stored source beyond it re-rooted.
 */
interface JoinClosure {
   rootSides: CrossFileParent["sides"];
   sides: ClosureSide[];
   files: Map<string, string>;
}

/**
 * Every source reachable through the joins of `start`, at any depth and in
 * any file, the way a parent whose build source is the source itself
 * carries its joins: through a live source as through a stored one, and
 * past a file that is not planned without re-rooting what it declares.
 * Each stored source reached is re-rooted on its build source, except one
 * joined with arguments, whose table holds only its defaults' rows, so it
 * is read from its origin, as Malloy's own persistence reads it. Only a
 * stored source that cannot be read either way refuses the walk: a pair
 * table, which no build over it can stack on, or one whose build source
 * cannot be found. Sources of `rootFile` are walked with `rootMap` and
 * re-rooted only when `rootCompanion` plans them; the start sources
 * themselves are never re-rooted here.
 */
async function joinClosure(args: {
   rootFile: string;
   rootMap: SourceMap;
   rootCompanion?: CrossFileCompanion;
   start: { file: string; map: SourceMap; sourceID: string }[];
   companionOf: (
      file: string,
   ) => Promise<CrossFileCompanion | CrossFileCompanionFailure>;
}): Promise<JoinClosure | { refuse: string }> {
   const out: JoinClosure = { rootSides: [], sides: [], files: new Map() };
   const queue = [...args.start];
   const seen = new Set(args.start.map((s) => s.sourceID));
   // A source any join reads with arguments stays on its origin for every
   // join of it, as joinedStoredSides rules: its copy would re-root the
   // whole declaration, read with the defaults.
   const withArguments = new Set<string>();
   while (queue.length > 0) {
      const { map, sourceID } = queue.shift()!;
      for (const join of map.joinsOf(sourceID)) {
         const id = join.sourceID;
         if (id !== undefined && Object.keys(join.arguments).length > 0) {
            withArguments.add(id);
         }
         if (id === undefined || seen.has(id)) continue;
         seen.add(id);
         const declaration = declarationOf(map.node(id)?.def as SourceDefLike);
         const file =
            declaration === undefined ? undefined : localPath(declaration.url);
         if (declaration === undefined || file === undefined) continue;
         let found: CrossFileCompanion | undefined;
         let nextMap: SourceMap;
         if (file === args.rootFile) {
            found = args.rootCompanion;
            nextMap = args.rootMap;
         } else {
            const companion = await args.companionOf(file);
            // A file that is not planned stores nothing a build can read:
            // what it declares is read from its origin.
            if ("unplanned" in companion) continue;
            found = companion;
            nextMap = SourceMap.of(
               companion.modelDef as {
                  contents?: unknown;
                  sourceRegistry?: unknown;
               },
            );
            out.files.set(file, companion.text);
         }
         queue.push({ file, map: nextMap, sourceID: id });
         const side = found?.generated?.plans.find(
            (p: MaterializePlan) => p.sourceID === id,
         );
         if (!found?.generated || !side) continue;
         if (Object.keys(join.arguments).length > 0) continue;
         if (side.pair !== undefined || side.pairBlocks !== undefined) {
            return {
               refuse: `it joins ${side.sourceName}, a pair table, which a build over the parent cannot read`,
            };
         }
         const buildSourceID = (
            modelDefOfModel(found.generated.model).contents?.[
               side.buildSourceName
            ] as { sourceID?: unknown } | undefined
         )?.sourceID;
         const url =
            typeof buildSourceID === "string"
               ? parseSourceID(buildSourceID)?.url
               : undefined;
         const buildSourceFile = url === undefined ? undefined : localPath(url);
         if (url === undefined || buildSourceFile === undefined) {
            return {
               refuse: `it joins ${side.sourceName}, whose build source was not found`,
            };
         }
         if (file === args.rootFile) {
            out.rootSides.push({
               plan: side,
               declaration,
               buildSourceURL: url,
            });
         } else {
            out.sides.push({
               plan: side,
               declaration,
               modelFile: file,
               text: found.text,
               buildSourceFile,
               overlay: found.generated.files,
               renames: found.generated.renames,
            });
         }
      }
   }
   out.rootSides = out.rootSides.filter(
      (s) => !withArguments.has(s.plan.sourceID),
   );
   out.sides = out.sides.filter((s) => !withArguments.has(s.plan.sourceID));
   return out;
}

/**
 * The copies of the files a join closure passed through ({@link
 * JoinClosure}), each beside its file with its stored sides re-rooted on
 * their build sources and its imports of the other files pointed at their
 * copies; with the rewrite that points an import, written in a given file,
 * at those copies. Undefined when a copy cannot be written.
 */
function joinClosureCopies(
   files: ReadonlyMap<string, string>,
   sides: readonly ClosureSide[],
   copyName: (file: string) => string,
):
   | {
        chainCopies: { url: string; text: string }[];
        importOf: (fromFile: string) => (written: string) => string | undefined;
     }
   | undefined {
   const posix = (from: string, to: string) => {
      const relative = path.relative(from, to).split(path.sep).join("/");
      return relative.startsWith(".") ? relative : `./${relative}`;
   };
   const texts = new Map(files);
   for (const side of sides) texts.set(side.modelFile, side.text);
   const copyOf = new Map<string, string>();
   for (const file of texts.keys()) {
      copyOf.set(
         pathToFileURL(file).href,
         path.join(path.dirname(file), copyName(file)),
      );
   }
   const importOf = (fromFile: string) => (written: string) => {
      let href: string;
      try {
         href = overlayKey(new URL(written, pathToFileURL(fromFile)));
      } catch {
         return undefined;
      }
      const copy = copyOf.get(href);
      return copy === undefined
         ? undefined
         : posix(path.dirname(fromFile), copy);
   };
   const chainCopies: { url: string; text: string }[] = [];
   for (const [file, text] of texts) {
      const imports = importRewrites(text, importOf(file));
      if (imports === undefined) return undefined;
      const own = sides.filter((s) => s.modelFile === file);
      const copy = storedSourcesCopyText(
         text,
         own.map((s) => ({
            plan: s.plan,
            declaration: s.declaration,
            importFrom: posix(path.dirname(file), s.buildSourceFile),
         })),
         imports,
      );
      if (copy === undefined) return undefined;
      chainCopies.push({
         url: pathToFileURL(copyOf.get(pathToFileURL(file).href)!).href,
         text: copy,
      });
   }
   return { chainCopies, importOf };
}

/**
 * Every stored source a query over `parent` reaches through the parent's
 * joins ({@link joinClosure}, walked from the parent in its own file, whose
 * companion is `companion`): those in the parent's file are re-rooted in
 * the parent's copy (`sides`), the rest in a copy of each file that
 * declares one (`foreignSides`), and every file the walk passed is copied
 * so its imports reach them (`closureFiles`).
 */
async function parentJoinClosure(
   parent: CrossFileParent,
   companion: CrossFileCompanion,
   companionOf: (
      file: string,
   ) => Promise<CrossFileCompanion | CrossFileCompanionFailure>,
): Promise<
   | Pick<CrossFileParent, "sides" | "foreignSides" | "closureFiles">
   | { refuse: string }
> {
   const rootMap = SourceMap.of(
      companion.modelDef as { contents?: unknown; sourceRegistry?: unknown },
   );
   const closure = await joinClosure({
      rootFile: companion.modelFile,
      rootMap,
      rootCompanion: companion,
      start: [
         {
            file: companion.modelFile,
            map: rootMap,
            sourceID: parent.plan.sourceID,
         },
      ],
      companionOf,
   });
   if ("refuse" in closure) return closure;
   return {
      sides: closure.rootSides,
      foreignSides: closure.sides,
      closureFiles: closure.files,
   };
}

/**
 * A cross-file extension's build copy ({@link crossFileCopyTexts}): its own
 * file with its own edits and its `import`s of the parent's file pointed at
 * the parent's file re-rooted on the parent's build source; undefined when
 * it cannot be written, and the extension is refused.
 */
function crossFileCopy(
   plan: MaterializePlan,
   parent: CrossFileParent,
   ctx: CopyContext,
   liftAccess: boolean,
): BuildCopy | undefined {
   const over = plan.buildsOver;
   if (!over?.crossFile || ctx.text === undefined) return undefined;
   const posix = (from: string, to: string) => {
      const relative = path.relative(from, to).split(path.sep).join("/");
      return relative.startsWith(".") ? relative : `./${relative}`;
   };
   let buildSourceFile: string;
   try {
      if (over.crossFile.buildSourceURL === undefined) return undefined;
      buildSourceFile = fileURLToPath(over.crossFile.buildSourceURL);
   } catch {
      return undefined;
   }
   // Each file on the chain past the extension's, and its copy beside it:
   // the files between, then the parent's.
   const copyOf = new Map<string, string>(
      [...parent.via.map((v) => v.modelFile), parent.modelFile].map((file) => [
         pathToFileURL(file).href,
         path.join(
            path.dirname(file),
            chainCopyName(
               path.basename(file),
               ctx.modelFileName,
               ctx.copies.size,
            ),
         ),
      ]),
   );
   // An import, written in `fromFile`, of a file on the chain points at
   // that file's copy instead.
   const importOf = (fromFile: string) => (written: string) => {
      let href: string;
      try {
         href = overlayKey(new URL(written, pathToFileURL(fromFile)));
      } catch {
         return undefined;
      }
      const copy = copyOf.get(href);
      return copy === undefined
         ? undefined
         : posix(path.dirname(fromFile), copy);
   };
   const parentDir = path.dirname(parent.modelFile);
   // The files the walk from the parent passed through, each copied beside
   // itself with its stored sources re-rooted; the parent's copy imports
   // them.
   const closure = joinClosureCopies(
      parent.closureFiles ?? new Map(),
      parent.foreignSides ?? [],
      (file) =>
         chainCopyName(path.basename(file), ctx.modelFileName, ctx.copies.size),
   );
   if (closure === undefined) return undefined;
   const sideCopies = closure.chainCopies;
   const parentImportOf = closure.importOf(parent.modelFile);
   const made = crossFileCopyTexts({
      text: ctx.text,
      parentText: parent.text,
      plan,
      parent: parent.plan,
      buildSourceFrom: posix(parentDir, buildSourceFile),
      importOf: importOf(ctx.modelFile),
      between: parent.via.map((v) => ({
         text: v.text,
         importOf: importOf(v.modelFile),
      })),
      liftAccess,
      parentSides: parent.sides.flatMap((side) => {
         try {
            return [
               {
                  plan: side.plan,
                  declaration: side.declaration,
                  importFrom: posix(
                     parentDir,
                     fileURLToPath(side.buildSourceURL),
                  ),
               },
            ];
         } catch {
            return [];
         }
      }),
      ...(sideCopies.length > 0 ? { parentImportOf } : {}),
   });
   if ("reason" in made) {
      reportPlanDiagnostic(
         "warn",
         "cross_file_parent_not_rerooted",
         "An extension table's build copy could not read its parent in another file re-rooted; it is refused",
         { sourceName: plan.sourceName, reason: made.reason },
      );
      return undefined;
   }
   const urlOf = (file: string) =>
      pathToFileURL(copyOf.get(pathToFileURL(file).href)!).href;
   return {
      fileName: buildCopyName(ctx.modelFileName, ctx.copies.size),
      text: made.copy,
      chainCopies: [
         ...parent.via.map((v, k) => ({
            url: urlOf(v.modelFile),
            text: made.betweenCopies[k],
         })),
         { url: urlOf(parent.modelFile), text: made.parentCopy },
         ...sideCopies,
      ],
   };
}

/**
 * The round with every cross-file extension whose build over its parent's
 * build source does not keep the columns, and each column's type, its build
 * over the raw chain has, refused (`upstream_table_unusable`): compared field by
 * field with the author's compiled source, or, for a column of an inlined
 * join, with the companion compiled once more without those parents. A re-rooted
 * parent changes where the rows are read from, never which columns the
 * extension stores; the compiler, not the rewrite, is what says so.
 */
async function withCrossFileColumnsKept(
   round: CompanionRound,
   compile: CompanionCompile,
   args: CompanionArgs,
   refused: MaterializeRefusal[],
   foreign: CrossFileParents,
): Promise<CompanionRound> {
   const chained = round.plans.filter((p) => p.buildsOver?.crossFile);
   if (!round.generated || chained.length === 0) return round;
   // The raw chain's shape: each stored column as the author's compiled
   // source types its field, which is what the build over the raw chain
   // selects. Compiled again over the raw chain only where that cannot be
   // read (a column of an inlined join).
   const authored = (p: MaterializePlan) => {
      if (p.columns.some((c) => c.join !== undefined)) return undefined;
      const def = Object.values(args.contents).find(
         (d) => (d as { sourceID?: unknown } | null)?.sourceID === p.sourceID,
      ) as
         | { fields?: { name?: unknown; as?: unknown; type?: unknown }[] }
         | undefined;
      const types = new Map(
         (def?.fields ?? []).map((f) => [String(f.as ?? f.name), f.type]),
      );
      const out: [string, string][] = [];
      for (const c of p.columns) {
         const type = types.get(c.dimension);
         if (typeof type !== "string") return undefined;
         out.push([c.column, type]);
      }
      return JSON.stringify(out);
   };
   let raw: CompanionRound | undefined;
   const rawShape = async (p: MaterializePlan) => {
      raw ??= await companionCompiler(
         args,
         path.resolve(args.packagePath, args.modelPath),
         [],
      )(
         foreign.plans.map((q) =>
            q.buildsOver?.crossFile ? withoutParent(q) : q,
         ),
      );
      return shape(raw.generated, p.buildSourceName);
   };
   const shape = (
      generated: GeneratedMaterialize | undefined,
      name: string,
   ) => {
      const def = (
         generated
            ? modelDefIfAny(
                 generated.model as unknown as {
                    _modelDef?: { contents?: Record<string, unknown> };
                 },
              )?.contents?.[name]
            : undefined
      ) as
         | { fields?: { name?: unknown; as?: unknown; type?: unknown }[] }
         | undefined;
      return def?.fields
         ? JSON.stringify(
              def.fields.map((f) => [String(f.as ?? f.name), String(f.type)]),
           )
         : undefined;
   };
   // The build source's stored columns, as `authored` lists them: a
   // `#@ persist` synonym's build source is the source itself, so its
   // fields include the dimensions its `extend` computes, which no table
   // stores.
   const storedShape = (
      generated: GeneratedMaterialize | undefined,
      p: MaterializePlan,
   ) => {
      const def = (
         generated
            ? modelDefIfAny(
                 generated.model as unknown as {
                    _modelDef?: { contents?: Record<string, unknown> };
                 },
              )?.contents?.[p.buildSourceName]
            : undefined
      ) as
         | { fields?: { name?: unknown; as?: unknown; type?: unknown }[] }
         | undefined;
      const types = new Map(
         (def?.fields ?? []).map((f) => [String(f.as ?? f.name), f.type]),
      );
      const out: [string, string][] = [];
      for (const c of p.columns) {
         const type = types.get(c.column);
         if (typeof type !== "string") return undefined;
         out.push([c.column, type]);
      }
      return JSON.stringify(out);
   };
   const differ: MaterializePlan[] = [];
   for (const p of chained) {
      const fromAuthor = authored(p);
      const kept =
         p.persistSynonym && fromAuthor !== undefined
            ? storedShape(round.generated, p)
            : shape(round.generated, p.buildSourceName);
      if (kept === undefined || kept !== (fromAuthor ?? (await rawShape(p)))) {
         differ.push(p);
      }
   }
   if (differ.length === 0) return round;
   for (const plan of differ) {
      reportPlanDiagnostic(
         "warn",
         "cross_file_columns_differ",
         "An extension table over its parent in another file does not keep its columns over the parent's build source; it is refused",
         { modelPath: args.modelPath, sourceName: plan.sourceName },
      );
      refuseUnchained(
         refused,
         plan,
         `declared in another file, whose table its build would not store ` +
            `the same columns, with the same types, over`,
      );
   }
   const ids = new Set(differ.map((p) => p.sourceID));
   return compile(round.plans.filter((p) => !ids.has(p.sourceID)));
}

/** How a companion failure is logged, by its kind. */
const COMPANION_FAILURE_TEXT: Record<CompanionFailure["kind"], string> = {
   materialize:
      "Failed to plan or compile the generated #(materialize) companion",
   persisted_view:
      "Failed to plan or compile the generated persisted-view companion",
   rollup: "Failed to plan or compile the generated #(rollup) companion",
   rollup_blanking:
      "A #(rollup) companion was not built: a `#@` line of the author's files could not be left out of it",
};

/**
 * Report a generated companion's failure once, at `error`: a publisher bug,
 * since the text is generated.
 */
export function reportCompanionFailure(
   failure: CompanionFailure,
   modelPath: string,
): void {
   reportPlanDiagnostic(
      "error",
      "companion_failed",
      COMPANION_FAILURE_TEXT[failure.kind],
      {
         modelPath,
         kind: failure.kind,
         code: errorCodeOf(failure.error),
      },
   );
}
