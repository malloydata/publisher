// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Compiles the generated `#(rollup)` build companion (see rollup_plan.ts),
 * as materialize_compile.ts compiles the `#(materialize)` one: the text is
 * served from an overlay at a URL beside the declaring model, so its `import`
 * resolves while it never shows up in `getModelPaths()`, the API or the
 * package's own compile.
 *
 * **Planned over the author's rows** (pinned in preaggregate_variants.spec.ts).
 * The companion reads the author's files with every source-level `#@` line
 * blanked (positions kept), so Malloy's planner sees no persisted source under
 * a rollup: the plan's addresses, edges and SQL are the author's rows'. That
 * is what lets a rollup build without a downstream definition in its file.
 * The content address is unchanged by the blanking: Malloy keys a target on
 * its fully inlined SQL.
 *
 * **Built over a database base's stored table when a run holds it.** A
 * database rollup over a database `#@ persist` base has a second compile,
 * made at plan time ({@link GeneratedRollups.overStoredBases}), with
 * the base's own `#@ persist` kept: the run builds the rollup from that
 * source, at the same address, only when its build manifest holds the base's
 * table (instructed_build.ts), so the build reads the table, not the
 * warehouse. The rows are the base's rows either way.
 *
 * A database rollup over a database `#(materialize)` base is offered the
 * same, in the same second compile: Malloy sees no `#@ persist` on the base,
 * so the companion imports the base from a copy of its file that re-roots it
 * on its generated build source (as an extension's build copy re-roots its
 * parent), beside the `#(materialize)` companion's own files. The
 * build source is persisted, so the build reads the base's table through the
 * run's build manifest. The re-root moves the rollup's SQL, so the run checks
 * the build source, not the rollup, against the plan's addresses.
 */

import type { SqlBuildSource } from "../../governance/governed_runnable";
import {
   buildSQL,
   declaredBuild,
   buildTargetsOf,
} from "../../governance/build_statement";
import { mkSourceID } from "../../core/source_identity";
import type {
   Model as MalloyModel,
   ModelMaterializer,
   Runtime,
} from "@malloydata/malloy";
import { rollupLabel } from "../domain/rollup_measures";
import { errorCodeOf } from "../../../error_code";
import * as path from "path";
import { pathToFileURL } from "url";
import { reportPlanDiagnostic } from "./plan_diagnostics";
import { queryGivenUsageIds } from "../../model/ir/prepared_query";
import {
   companionFailure,
   companionOmissions,
   type CompanionFailure,
   declaredInModel,
   GeneratedFiles,
   type SynthesizedRuntimeFactory,
} from "../text/generated_files";
import {
   measureRefusalKey,
   planModelRollups,
   grainJoinKeyCheckQuery,
   parentKeyCheckQuery,
   readsAsJoinMany,
   rollupKeyCheckQuery,
   type JoinedKeyNeed,
   type ParentKeyNeed,
} from "./rollup_plan";
import type { RollupRefusal } from "./refusal";
import {
   generateRollupBuildFile,
   packageRelativeSourceID,
   ROLLUP_COMPANION_SUFFIX,
   readsBuildCopy,
   rollupBuildCopyName,
   rollupBuildCopyText,
} from "../text/read_text";
import { overlayKey } from "../../core/overlay_key";
import type { PersistSource } from "@malloydata/malloy";
import type { AnnotationsDef } from "../../core/annotations/annotations";
import { plannedSources } from "./addressing";
import { storedTablesRead } from "./over_stored_proof";
import { SourceMap } from "../text/source_map";
import type { Omission } from "../domain/omitted_sources";
import {
   type GrainJoinKeyCheck,
   type OverStoredBase,
   type ParentKeyCheck,
   type RollupVariantPlan,
} from "../domain/table_plans";
import {
   argumentsOtherThanDefaults,
   type SourceJoin,
} from "../../model/ir/source_graph";
import { keyTypeProblem } from "../../model/ir/key_type";
import { capabilitiesOf } from "../domain/dialect";
import { bigintKeySides } from "../domain/key_type_probe";
import { keyTypeProbePipeline } from "../text/key_check_text";
import {
   storedBaseBuildSource,
   overStoredOf,
   storedBaseCopies,
   storedMaterializeUpstreams,
   type StoredBaseCopy,
   type MaterializedBases,
   type StoredMaterializeBase,
} from "./stored_base_copy";
import { modelDefOf } from "../../model/ir/compiled_model";
export type { MaterializedBases } from "./stored_base_copy";
import type { RefusedReason } from "../domain/types";
import { reachedUpstreams } from "./downstream_upstreams";

interface GeneratedRollups {
   /** The rollups the companion declares. Never empty. */
   plans: RollupVariantPlan[];
   model: MalloyModel;
   materializer: ModelMaterializer;
   runtime: Runtime;
   text: string;
   /**
    * The rollups that may be built over their bases' stored tables, by
    * sourceID, each as the companion compiled a second time over each
    * base's stored copy ({@link overStoredBaseNotes}), so the build reads the
    * base's table. Compiled at plan time, so the plan records the decision
    * (build_plan.ts proves each against its planned table). Empty when no
    * rollup qualifies or no stored variant compiles: a rollup then left with
    * no variant over a persisted upstream is refused by the plan
    * (`upstream_table_unusable`); one with no persisted upstream builds from
    * the warehouse.
    */
   overStoredBases: ReadonlyMap<string, OverStoredBase>;
   /** The sourceIDs {@link overStoredBases} may hold: the reuse candidates. */
   overStoredCandidates: ReadonlySet<string>;
}

/**
 * The rollups that may read their base's stored tables, and what their
 * second compile needs: a database rollup whose base is, extends or joins
 * database `#(materialize)` sources (or their `#@ persist` synonym), in this
 * model file or another, each planned as a plain table (`stored`, by the
 * base's declared name).
 */
function overStoredBaseNotes(
   map: SourceMap,
   plans: readonly RollupVariantPlan[],
   companionHref: string,
   modelDef: unknown,
   modelFile: string,
   materialized: MaterializedBases | undefined,
): {
   rollups: Set<string>;
   stored: Map<string, StoredMaterializeBase[]>;
} {
   // By the sourceID the companion declares each rollup under.
   const rollups = new Set<string>();
   const stored = new Map<string, StoredMaterializeBase[]>();
   for (const plan of plans) {
      // A base read from its build copy is never its stored table.
      if (readsBuildCopy(plan)) continue;
      const def = map.node(plan.baseSourceID)?.def as
         | { annotations?: AnnotationsDef }
         | undefined;
      // The base's own `#(materialize)`, or the sources it extends or joins
      // that declare one.
      const bases = storedMaterializeUpstreams(
         map,
         def,
         modelDef,
         modelFile,
         materialized,
      );
      if (!bases || "unusable" in bases) continue;
      stored.set(plan.baseDeclaredName, bases);
      rollups.add(mkSourceID(plan.rollupSourceName, companionHref));
   }
   return { rollups, stored };
}

/**
 * The build copy of each base whose rollups read one ({@link readsBuildCopy}:
 * its declaring file, the author's model, with its given-reading terms left
 * out and, for a private grain dimension, its own access modifiers lifted),
 * keyed by the copy's URL beside the model. A base whose copy cannot be made
 * has its rollups refused, by the reason the copy was for.
 */
function rollupBuildCopies(
   plans: readonly RollupVariantPlan[],
   text: string | undefined,
   modelFile: string,
): {
   files: Map<string, string>;
   refused: (RollupRefusal & { plan: RollupVariantPlan })[];
} {
   const files = new Map<string, string>();
   const refused: (RollupRefusal & { plan: RollupVariantPlan })[] = [];
   const bases = new Map<string, RollupVariantPlan[]>();
   for (const p of plans.filter(readsBuildCopy)) {
      bases.set(p.baseSourceID, [...(bases.get(p.baseSourceID) ?? []), p]);
   }
   for (const of of bases.values()) {
      const first = of[0] as RollupVariantPlan;
      const made =
         text === undefined
            ? { reason: "its file could not be read" }
            : rollupBuildCopyText(
                 text,
                 first,
                 of.some((p) => (p.privateGrain ?? []).length > 0),
              );
      if ("copy" in made) {
         const name = rollupBuildCopyName(
            path.basename(modelFile),
            first.baseDeclaredName,
         );
         files.set(
            pathToFileURL(path.join(path.dirname(modelFile), name)).href,
            made.copy,
         );
         continue;
      }
      for (const plan of of) {
         refused.push({
            plan,
            kind: "rollup",
            reason: `${rollupLabel(plan)} is not built, so its measures are served live: ${made.reason}.`,
            sourceName: plan.baseSourceName,
            outcome: {
               refused: measureRefusalKey(
                  plan.baseSourceID,
                  plan.baseDeclaredName,
                  undefined,
                  // A given-reading `where:` the build copy could not leave
                  // out, as `#(materialize)` names it.
                  plan.readTimeTerms?.length ? "reads_given" : "hidden_field",
                  { grain: plan.grainDimensions },
               ),
            },
         });
      }
   }
   return { files, refused };
}

/**
 * The database rollups whose base is persisted and whose base's table they
 * cannot be built from, each refused at plan time with which upstream and
 * why, since a rollup is never built by recomputing its base from raw, in
 * any build:
 *
 *  - a base read through a build copy ({@link readsBuildCopy}): a
 *    given-reading term the base re-applies at read (`reads_given` on the
 *    base's rows, refused as `inherited_where_with_given`) or a private
 *    grain dimension (`hidden_field`), which the base's table cannot serve
 *    a rollup grouped from it exactly.
 *
 * A rollup over a base no persisted source is under is not a downstream,
 * and builds from its rows as planned.
 */
function strictRollupRefusals(
   plans: readonly RollupVariantPlan[],
   modelDef: unknown,
): (RollupRefusal & { plan: RollupVariantPlan })[] {
   const map = SourceMap.of(modelDef);
   const out: (RollupRefusal & { plan: RollupVariantPlan })[] = [];
   for (const plan of plans) {
      const base = map.node(plan.baseSourceID)?.def;
      if (base === undefined) continue;
      const upstreams = reachedUpstreams(base, modelDef, map);
      if (upstreams.length === 0) continue;
      let why: string | undefined;
      let reason: RefusedReason | undefined;
      if ((plan.readTimeTerms ?? []).length > 0) {
         why =
            `its base reads a given in a term it re-applies at read, so its ` +
            `upstream '${upstreams[0].name}''s table holds rows the rollup ` +
            `cannot be grouped from exactly, and a rollup is never built by ` +
            `recomputing its base from raw`;
         reason = "inherited_where_with_given";
      } else if ((plan.privateGrain ?? []).length > 0) {
         why =
            `its grain reads ${plan.privateGrain!.map((g) => `'${g}'`).join(", ")}, ` +
            `which its upstream '${upstreams[0].name}' keeps private, so ` +
            `its table cannot be grouped from exactly, and a rollup is never ` +
            `built by recomputing its base from raw`;
         reason = "hidden_field";
      }
      if (why === undefined || reason === undefined) continue;
      out.push({
         plan,
         kind: "rollup",
         reason: `${rollupLabel(plan)} is not built, so its measures are served live: ${why}.`,
         sourceName: plan.baseSourceName,
         outcome: {
            refused: measureRefusalKey(
               plan.baseSourceID,
               plan.baseDeclaredName,
               undefined,
               reason,
               { grain: plan.grainDimensions },
            ),
         },
      });
   }
   return out;
}

/** Where the rollup companion for `modelPath` lives, as an absolute URL. */
function rollupCompanionURL(packagePath: string, modelPath: string): URL {
   return pathToFileURL(
      `${path.join(packagePath, modelPath)}${ROLLUP_COMPANION_SUFFIX}`,
   );
}

/**
 * Plan, generate and compile the rollup companion for one author model: the
 * rollups of every source the model DECLARES. `generated` is undefined when it
 * declares none, or when the companion does not compile (a publisher bug: the
 * text is generated, so it is logged at `error` and costs that model its
 * rollups and nothing else). `refused` holds the declarations not planned.
 */
export async function tryCompileRollupCompanion(args: {
   packagePath: string;
   modelPath: string;
   modelDef: unknown;
   getRuntime: SynthesizedRuntimeFactory;
   /** The model's `#(materialize)` companion, when it compiled one. */
   materialized?: MaterializedBases;
}): Promise<{
   generated?: GeneratedRollups;
   refused: RollupRefusal[];
   /** The rollups a failure left out of the plan (see omitted_sources). */
   omitted?: Omission[];
   /** Why the companion failed, for the caller to report. */
   failure?: CompanionFailure;
}> {
   const modelFile = path.resolve(args.packagePath, args.modelPath);
   const companionHref = rollupCompanionURL(
      args.packagePath,
      args.modelPath,
   ).href;
   let refused: RollupRefusal[] = [];
   // Named once planned; until then a failure cannot name them.
   let plannedNames: string[] | undefined;
   try {
      const planned = planModelRollups(
         SourceMap.of(args.modelDef),
         {
            packageRelativeSourceID: (id) =>
               packageRelativeSourceID(args.packagePath, id),
         },
         declaredInModel(modelFile, true),
      );
      refused = planned.refused;
      plannedNames = planned.plans.map((p) => p.rollupSourceName);
      if (planned.plans.length === 0) return { refused };
      const url = rollupCompanionURL(args.packagePath, args.modelPath);
      const files = GeneratedFiles.over(args.getRuntime);
      // The shared, checked blanking (persist_blanking.ts): each compiler
      // span must hold its note and the file must lex the same once blanked.
      const overlay = await files.blanked(args.modelDef);
      // A base's build copy is made from its file as the companion reads it:
      // blanked, where it has a `#@` line to blank.
      const modelURL = pathToFileURL(modelFile);
      const copies = overlay
         ? rollupBuildCopies(
              planned.plans,
              overlay.get(overlayKey(modelURL)) ??
                 (await files.readIfAny(modelURL)),
              modelFile,
           )
         : { files: new Map<string, string>(), refused: [] };
      refused = [...refused, ...copies.refused];
      planned.plans = planned.plans.filter(
         (p) => !copies.refused.some((r) => r.plan === p),
      );
      // Classified once, here: a database rollup over a persisted base is
      // built from its base's table, or refused, in every build.
      const strict = strictRollupRefusals(planned.plans, args.modelDef);
      refused = [...refused, ...strict];
      planned.plans = planned.plans.filter(
         (p) => !strict.some((r) => r.plan === p),
      );
      const text = generateRollupBuildFile(
         planned.plans,
         path.basename(args.modelPath),
      );
      if (!text) return { refused };
      if (!overlay) {
         // Building over the author's files as they are would chain a rollup
         // onto its base's table; build nothing instead.
         return {
            refused,
            failure: {
               kind: "rollup_blanking",
               error: "a `#@` line of the author's files could not be set aside",
            },
            omitted: companionOmissions("rollup_blanking", {
               file: companionHref,
               names: plannedNames,
            }),
         };
      }
      overlay.set(url.href, text);
      for (const [copy, copyText] of copies.files) overlay.set(copy, copyText);
      const { runtime, materializer, model } = await files.compile(
         url,
         overlay,
      );
      await compileRollupKeyChecks(planned.plans, materializer, args.modelPath);
      const overStored = overStoredBaseNotes(
         SourceMap.of(args.modelDef),
         planned.plans,
         url.href,
         args.modelDef,
         modelFile,
         args.materialized,
      );
      const overStoredBases = await compileOverStoredBases({
         files,
         modelDef: args.modelDef,
         modelPath: args.modelPath,
         modelFile,
         companionURL: url,
         text,
         plans: planned.plans,
         copies: copies.files,
         overStored,
         materialized: args.materialized,
      });
      return {
         generated: {
            plans: planned.plans,
            model,
            materializer,
            runtime,
            text,
            overStoredBases,
            overStoredCandidates: overStored.rollups,
         },
         refused,
      };
   } catch (error) {
      return {
         refused,
         failure: companionFailure("rollup", error),
         omitted: companionOmissions("rollup", {
            file: companionHref,
            names: plannedNames,
         }),
      };
   }
}

/**
 * The companion compiled a second time, over the bases' stored tables: each
 * `#@ persist` base with its own notes kept, and each `#(materialize)` base
 * imported from its re-rooted copy beside the `#(materialize)` companion's
 * files ({@link GeneratedRollups.overStoredBases}). A rollup whose base's copy
 * or build source is missing gets no stored-base variant. Each copy is
 * compile-checked on its own, and one that fails is left out alone; when
 * none is left, or the copies still fail together, no rollup gets one (a
 * rollup reads a stored base only through its copy, so a compile with none
 * would set nothing). A rollup with no variant over a persisted upstream is
 * refused by the plan (`upstream_table_unusable`); one with no persisted
 * upstream builds from the warehouse.
 */
async function compileOverStoredBases(args: {
   files: GeneratedFiles;
   modelDef: unknown;
   modelPath: string;
   modelFile: string;
   companionURL: URL;
   /** The planned companion's text. */
   text: string;
   plans: readonly RollupVariantPlan[];
   /** The bases' build copies ({@link rollupBuildCopies}), by URL. */
   copies: ReadonlyMap<string, string>;
   overStored: ReturnType<typeof overStoredBaseNotes>;
   materialized: MaterializedBases | undefined;
}): Promise<ReadonlyMap<string, OverStoredBase>> {
   const { files, modelFile, overStored } = args;
   const url = args.companionURL;
   const out = new Map<string, OverStoredBase>();
   if (overStored.rollups.size === 0) return out;
   let kept: Map<string, string> | undefined;
   let stored: Map<string, StoredBaseCopy>;
   try {
      kept = await files.blanked(args.modelDef);
      if (!kept) return out;
      const read = kept;
      stored = await storedBaseCopies(
         overStored.stored,
         modelFile,
         async (u) => read.get(overlayKey(u)) ?? (await files.readIfAny(u)),
      );
   } catch (error) {
      warnWarehouse(args.modelPath, error);
      return out;
   }
   for (const [copy, copyText] of args.copies) kept.set(copy, copyText);
   // Each stored copy checked on its own: one that does not compile (a base
   // whose kept `rename:` names a column its build source never had, say) is left
   // out, so only its own rollups get no stored-base variant.
   const materializedFiles = new Map(kept);
   for (const [file, fileText] of args.materialized?.files ?? []) {
      materializedFiles.set(file, fileText);
   }
   for (const [name, copy] of [...stored]) {
      try {
         await files.compile(
            new URL(copy.url),
            new Map([
               ...materializedFiles,
               ...copy.overlay,
               [copy.url, copy.text],
            ]),
         );
      } catch (error) {
         reportPlanDiagnostic(
            "warn",
            "rollup_base_copy_failed",
            "A #(materialize) base's copy over its stored table did not compile: its rollups get no stored-base variant, and the plan refuses those over a persisted upstream",
            {
               modelPath: args.modelPath,
               base: name,
               count: 1,
               code: errorCodeOf(error),
            },
         );
         stored.delete(name);
      }
   }
   if (stored.size === 0) return out;
   try {
      await compileOverStored(stored);
   } catch (error) {
      // Together the copies still failed: no rollup gets a stored-base
      // variant.
      reportPlanDiagnostic(
         "warn",
         "rollup_base_copy_failed",
         "The rollups' companion over their #(materialize) bases' stored tables did not compile: no rollup gets a stored-base variant, and the plan refuses those over a persisted upstream",
         {
            modelPath: args.modelPath,
            count: stored.size,
            code: errorCodeOf(error),
         },
      );
      out.clear();
   }
   return out;

   /** Compile the companion over `copies`, filling `out`. Throws on a Malloy error. */
   async function compileOverStored(
      copies: ReadonlyMap<string, StoredBaseCopy>,
   ): Promise<void> {
      const overlay = new Map(materializedFiles);
      overlay.set(
         url.href,
         generateRollupBuildFile(
            args.plans,
            path.basename(args.modelPath),
            new Set(copies.keys()),
         ) as string,
      );
      for (const copy of copies.values()) {
         for (const [file, fileText] of copy.overlay) {
            overlay.set(file, fileText);
         }
         overlay.set(copy.url, copy.text);
      }
      const compiled = await files.compile(url, overlay);
      const sources = plannedSources(
         await buildTargetsOf(compiled.runtime, compiled.model),
      );
      // Each rollup base's stored bases, each with its build source as this
      // compile holds it.
      const built = new Map<
         string,
         { base: StoredMaterializeBase; buildSource?: PersistSource }[]
      >();
      for (const [name, bases] of overStored.stored) {
         built.set(
            name,
            bases.map((base) => ({
               base,
               buildSource: storedBaseBuildSource(
                  sources,
                  base,
                  modelDefOf(compiled.model),
               ),
            })),
         );
      }
      const baseOf = new Map(
         args.plans.map((p) => [
            mkSourceID(p.rollupSourceName, url.href),
            p.baseDeclaredName,
         ]),
      );
      for (const source of sources) {
         if (!overStored.rollups.has(source.sourceID)) continue;
         const base = baseOf.get(source.sourceID) as string;
         if (!overStored.stored.has(base)) continue;
         const declared = copies.has(base) ? built.get(base) : undefined;
         if (!declared?.length || declared.some((b) => !b.buildSource)) {
            continue;
         }
         const bases = basesRead(source, declared);
         const [first, ...rest] = bases;
         out.set(source.sourceID, {
            source,
            ...overStoredOf(first!, rest),
            upstreamSourceIDs: bases.map((b) => b.base.plan.sourceID),
         });
      }
   }
}

/**
 * Of a rollup's declared stored bases, the ones its build SQL reads: each
 * base whose table, alone in the manifest, the build renders a read of
 * ({@link storedTablesRead}). A base the rollup's base only joins, with no
 * field of the build reading it, is not recorded, so the rollup neither
 * waits on its table nor is refused without it. A base read only by a `where:`
 * or a gate the build keeps is read. When the render cannot tell, or reads
 * none, the declared set is kept, and the plan's proof decides as before.
 */
function basesRead<T extends { buildSource?: PersistSource }>(
   source: PersistSource,
   declared: readonly T[],
): readonly T[] {
   const read = storedTablesRead(
      source,
      declared.map((b) => b.buildSource!),
   );
   if (read === undefined) return declared;
   const kept = declared.filter((_, k) => read[k]);
   return kept.length > 0 ? kept : declared;
}

/**
 * Log that no stored-base variant could be prepared for a model's rollups,
 * and why: the plan then refuses each over a persisted upstream and builds
 * the others from the warehouse.
 */
function warnWarehouse(modelPath: string, error: unknown): void {
   reportPlanDiagnostic(
      "warn",
      "rollups_from_warehouse",
      "No stored-base variant could be prepared for a model's rollups: the plan refuses those over a persisted upstream, and builds the others from the warehouse",
      {
         modelPath,
         code: errorCodeOf(error),
      },
   );
}

/**
 * The `compile` {@link compileParentKeyChecks} takes, over the author's model
 * `materializer`: the check's SQL, refused when the check reads a given (as
 * Malloy records it, `givenUsage`: a `where:` that reads one, say). Compiled
 * once at plan time, such a check reads the rows of the given's default (or
 * does not compile without one), not the rows each caller's query reads, so a
 * key it finds unique may repeat for another caller; refused, the
 * join-to-rollup branch reads that source's key as unknown and declines.
 */
export function parentKeyCheckCompiler(materializer: {
   loadQuery(text: string): SqlBuildSource & {
      getPreparedQuery(): Promise<unknown>;
   };
}): (text: string) => Promise<string> {
   return async (text) => {
      const query = materializer.loadQuery(text);
      const givens = queryGivenUsageIds(await query.getPreparedQuery());
      if (givens === undefined || givens.length > 0) {
         throw new Error(
            givens === undefined
               ? "the check's given usage could not be read"
               : "the check reads a given, so it would describe one caller's rows, not each caller's",
         );
      }
      return buildSQL(declaredBuild(query));
   };
}

/**
 * Attach to each database rollup in `plans` the primary key checks of the
 * query sources that read it through a join read as a join_many
 * (`readsAsJoinMany`), each compiled once by its `compile` (the author's
 * model that names the source). To each rollup also attach the check of its base's own primary key when a
 * join reaches the base on another column (`joinedKeys`, see
 * {@link JoinedKeyNeed}): the join-to-rollup branch serves a count, sum or
 * average of the base through such a join only when that key is unique and
 * never NULL. A check that does not compile is left off, logged: the branch
 * then reads that source's key as unknown and declines.
 */
export async function compileParentKeyChecks(
   plans: Iterable<RollupVariantPlan>,
   needs: readonly {
      need: ParentKeyNeed;
      compile: (text: string) => Promise<string>;
   }[],
   joinedKeys: readonly {
      need: JoinedKeyNeed;
      compile: (text: string) => Promise<string>;
   }[] = [],
): Promise<void> {
   const compiled = new Map<string, Promise<string | undefined>>();
   const compileOnce = (
      sourceID: string,
      name: string,
      keyColumn: string,
      compile: (text: string) => Promise<string>,
   ): Promise<string | undefined> => {
      let sql = compiled.get(sourceID);
      if (sql === undefined) {
         sql = compile(parentKeyCheckQuery(name, keyColumn)).catch((error) => {
            reportPlanDiagnostic(
               "warn",
               "parent_key_check_uncompiled",
               "A source's primary key check did not compile; queries it answers through a #(rollup) rollup read through a join are answered live",
               {
                  sourceName: name,
                  keyColumn,
                  code: errorCodeOf(error),
               },
            );
            return undefined;
         });
         compiled.set(sourceID, sql);
      }
      return sql;
   };
   for (const plan of plans) {
      // A plan that is no rollup variant is never read through a join.
      if (plan.variant !== true) continue;
      const checks: ParentKeyCheck[] = [];
      const seen = new Set<string>();
      // A query source's key is checked over its rows.
      for (const { need, compile } of needs) {
         if (seen.has(need.sourceID) || !readsAsJoinMany(plan, need)) continue;
         seen.add(need.sourceID);
         const text = await compileOnce(
            need.sourceID,
            need.name,
            need.keyColumn,
            compile,
         );
         if (text === undefined) continue;
         checks.push({
            sourceID: need.sourceID,
            keyColumn: need.keyColumn,
            connectionName: need.connectionName,
            sql: text,
         });
      }
      for (const { need, compile } of joinedKeys) {
         if (need.sourceID !== plan.baseSourceID || seen.has(need.sourceID)) {
            continue;
         }
         seen.add(need.sourceID);
         const text = await compileOnce(
            need.sourceID,
            need.name,
            need.keyColumn,
            compile,
         );
         if (text === undefined) continue;
         checks.push({
            sourceID: need.sourceID,
            keyColumn: need.keyColumn,
            connectionName: need.connectionName,
            sql: text,
         });
      }
      if (checks.length > 0) plan.parentKeyChecks = checks;
      else delete plan.parentKeyChecks;
   }
}

/** A joined source a grain join key check can read by name (see {@link compileGrainJoinKeyChecks}). */
export interface GrainJoinKeySource {
   /** Its name in the model `compile` compiles against. */
   name: string;
   connectionName: string | undefined;
   /** Every sourceID it reads (`reachableSourceIDs`), itself included. */
   reads(): Iterable<string>;
   /**
    * Its own definition, whose parameters' defaults a check by its name
    * reads it at (`argumentsOtherThanDefaults`).
    */
   declaration: unknown;
   compile: (text: string) => Promise<string>;
}

/**
 * Attach to each rollup in `plans` the key check of each join_one its grain
 * reads (`RollupVariantPlan.joinOneGrain`, `grainJoinKeyChecks`), compiled
 * once per joined source and key by its `compile` (the author's model that
 * names the source), so it reads the joined source as a query of it does,
 * its own `where:` included. No check, and a query that reads none of the
 * join's fields answers live, for a join that is:
 *
 *  - `uncovered` (`joinOneGrain`): the build joins past it for the grain,
 *    through another join no check of this one covers;
 *  - keyed on anything but one column of the joined source, or on a source
 *    no model names (an inline `extend`), which a query by name would not
 *    read as the join does;
 *  - invoking its source with arguments other than its declaration's
 *    defaults (`argumentsOtherThanDefaults`): a check by the source's name
 *    reads it at those defaults, not at the join's arguments;
 *  - keyed on two sides that may not compare in one type
 *    (`keyTypeProblem`): the check groups the joined column in its own
 *    type, which proves one row per value of that type only;
 *  - over a source that reads a table the run stores (`stored`), whose rows
 *    the build may have joined at another time than the check reads;
 *  - one whose check does not compile, or reads a given (the compiler
 *    refuses it), logged.
 */
export async function compileGrainJoinKeyChecks(
   plans: Iterable<RollupVariantPlan>,
   joinsOf: (baseSourceID: string) => readonly SourceJoin[],
   sourceOf: (sourceID: string) => GrainJoinKeySource | undefined,
   stored: ReadonlySet<string>,
): Promise<void> {
   const compiled = new Map<string, Promise<string | undefined>>();
   for (const plan of plans) {
      if (plan.variant !== true) continue;
      const checks: GrainJoinKeyCheck[] = [];
      for (const { join, uncovered } of plan.joinOneGrain ?? []) {
         if (uncovered) {
            reportPlanDiagnostic(
               "info",
               "grain_join_unchecked",
               "A #(rollup) rollup's grain join key is not checked; queries that read nothing through the join are answered live",
               {
                  rollup: plan.rollupSourceName,
                  join,
                  reason: "the build joins past it, through another join",
               },
            );
            continue;
         }
         const j = joinsOf(plan.baseSourceID).find(
            (x) => x.name === join && x.relationship === "one",
         );
         const source = j?.sourceID ? sourceOf(j.sourceID) : undefined;
         const why =
            j?.sourceID === undefined || j.keyColumn === undefined
               ? "its join is not keyed on one column of a declared source"
               : source === undefined
                 ? "no model names the joined source"
                 : [...source.reads()].some((id) => stored.has(id))
                   ? "the joined source reads a table the run stores"
                   : argumentsOtherThanDefaults(j.arguments, source.declaration)
                          .length > 0
                     ? "the join invokes its source with arguments other than its defaults, and the check reads it by its name"
                     : j.keySides !== undefined &&
                         keyTypeProblem(
                            j.keySides.joined,
                            j.keySides.joining.type,
                         ) !== undefined
                       ? "the join's key sides may not compare in one type, and the check groups the joined column in its own"
                       : undefined;
         if (why !== undefined || !j?.sourceID || !j.keyColumn || !source) {
            reportPlanDiagnostic(
               "info",
               "grain_join_unchecked",
               "A #(rollup) rollup's grain join key is not checked; queries that read nothing through the join are answered live",
               { rollup: plan.rollupSourceName, join, reason: why },
            );
            continue;
         }
         const { sourceID, keyColumn } = j;
         const key = `${sourceID}\u0000${keyColumn}`;
         let sql = compiled.get(key);
         if (sql === undefined) {
            sql = source
               .compile(grainJoinKeyCheckQuery(source.name, keyColumn))
               .catch((error) => {
                  reportPlanDiagnostic(
                     "warn",
                     "grain_join_check_uncompiled",
                     "A #(rollup) rollup's grain join key check did not compile; queries that read nothing through the join are answered live",
                     {
                        rollup: plan.rollupSourceName,
                        join,
                        sourceName: source.name,
                        keyColumn,
                        code: errorCodeOf(error),
                     },
                  );
                  return undefined;
               });
            compiled.set(key, sql);
         }
         const text = await sql;
         if (text === undefined) continue;
         const keyTypes = await grainJoinKeyTypes(
            plan,
            j,
            source,
            sourceOf(plan.baseSourceID),
         );
         if (keyTypes === "uncompiled") continue;
         checks.push({
            join,
            sourceID,
            keyColumn,
            connectionName: source.connectionName,
            sql: text,
            ...(keyTypes ? { keyTypesSql: keyTypes } : {}),
         });
      }
      if (checks.length > 0) plan.grainJoinKeyChecks = checks;
      else delete plan.grainJoinKeyChecks;
   }
}

/**
 * The key type probe of a grain join's key over the rollup's base
 * (`GrainJoinKeyCheck.keyTypesSql`): compiled where both sides of the key
 * are `bigint` fields and the joined source's dialect has
 * `mixedBigintKeys`; undefined where none is needed. `uncompiled` (logged)
 * when one is needed, or the joined source records no dialect, and no model
 * names the base, the other side is not a field, or the probe does not
 * compile: the join's key is then not checked, and a query that reads
 * nothing through it answers live.
 */
async function grainJoinKeyTypes(
   plan: RollupVariantPlan,
   join: SourceJoin,
   joined: GrainJoinKeySource,
   base: GrainJoinKeySource | undefined,
): Promise<string | "uncompiled" | undefined> {
   const sides = join.keySides;
   if (
      join.keyColumn === undefined ||
      sides === undefined ||
      !bigintKeySides(sides.joined, sides.joining.type)
   ) {
      return undefined;
   }
   // The joined source's dialect, which the join's `=` compares in: read off
   // the source the check already resolved, never off a base no model names.
   const dialect = (joined.declaration as { dialect?: unknown } | undefined)
      ?.dialect;
   const label = sides.joining.label;
   const failed = (reason: string) => {
      reportPlanDiagnostic(
         "info",
         "grain_join_unchecked",
         "A #(rollup) rollup's grain join key is not checked; queries that read nothing through the join are answered live",
         { rollup: plan.rollupSourceName, join: join.name, reason },
      );
      return "uncompiled" as const;
   };
   if (typeof dialect !== "string") {
      return failed("the dialect its bigint key compares in is not recorded");
   }
   if (!capabilitiesOf(dialect).mixedBigintKeys) return undefined;
   if (!base || !("field" in label)) {
      return failed(
         "the native types its bigint key compares in cannot be read",
      );
   }
   // malloy-text: keyTypeProbePipeline writes its names through identifier and quotedPath
   const text = `run: ${keyTypeProbePipeline(base.name, [
      { joined: [join.name, join.keyColumn], joining: [label.field] },
   ])}`;
   return base
      .compile(text)
      .catch(() =>
         failed(
            "the probe of the native types its bigint key compares in did not compile",
         ),
      );
}

/**
 * Compile each rollup's key check (see
 * `rollupKeyCheckQuery`) against the companion, onto its plan. A check that
 * does not compile is left off, logged: its rollup's join_one is then never
 * known unique, and the join-to-rollup branch declines it.
 */
async function compileRollupKeyChecks(
   plans: RollupVariantPlan[],
   materializer: ModelMaterializer,
   modelPath: string,
): Promise<void> {
   for (const plan of plans) {
      const text = rollupKeyCheckQuery(plan);
      const keyColumn = plan.grainDimensions[0];
      if (text === undefined || keyColumn === undefined) continue;
      try {
         const sql = await buildSQL(
            declaredBuild(materializer.loadQuery(text)),
         );
         plan.keyCheck = { keyColumn, sql };
      } catch (error) {
         reportPlanDiagnostic(
            "warn",
            "rollup_key_check_uncompiled",
            "A #(rollup) rollup's key check did not compile",
            {
               modelPath,
               rollup: plan.rollupSourceName,
               code: errorCodeOf(error),
            },
         );
      }
   }
}
