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
 * is what lets a rollup over a `#@ persist storage=` base build at all (the
 * chained storage build lifts a downstream's definition from its file, and a
 * rollup has none). The content address is unchanged by the blanking: Malloy
 * keys a target on its fully inlined SQL.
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
import { queryGivenUsageIds } from "../../governance/ir/prepared_query";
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
   type RollupRefusal,
} from "./rollup_plan";
import {
   generateRollupBuildFile,
   packageRelativeSourceID,
   ROLLUP_COMPANION_SUFFIX,
   readsBuildCopy,
   rollupBuildCopyName,
   rollupBuildCopyText,
} from "../text/read_text";
import { overlayKey } from "../../overlay_key";
import { ROLLUP_NOT_BUILT_CODE } from "../../annotation_reader";
import type { PersistSource } from "@malloydata/malloy";
import {
   ownLevelNotes,
   type AnnotationsDef,
   type NotePosition,
} from "../../annotations";
import { routeOfNote } from "../../annotation_reader";
import { declaredNotes } from "../../governance/ir/declared_notes";
import {
   ACCESS_FILTER_ROUTE,
   AUTHORIZE_ROUTE,
   canonicalAuthorizeRoute,
} from "../../authorize_routes";
import {
   notesDeclarePersist,
   placementOf,
   readNotesIfAny,
} from "./declaration";
import { noteSpanKey } from "../text/persist_blanking";
import { persistOwnerAlongChain } from "./persist_plan";
import { plannedSources } from "./addressing";
import { SourceMap } from "../text/source_map";
import type { Omission } from "../domain/omitted_sources";
import {
   splitSourceID,
   type GrainJoinKeyCheck,
   type OverStoredBase,
   type ParentKeyCheck,
   type RollupVariantPlan,
} from "../domain/table_plans";
import {
   argumentsOtherThanDefaults,
   type SourceJoin,
} from "../../governance/ir/source_graph";
import { keyTypeProblem } from "../../governance/ir/key_type";
import {
   storedBaseCopies,
   storedMaterializeUpstream,
   type MaterializedBases,
   type StoredMaterializeBase,
} from "./stored_base_copy";
export type { MaterializedBases } from "./stored_base_copy";
import type { RefusedReason } from "../domain/types";
import {
   reachedUpstreams,
   storedElsewhereReason,
   UPSTREAM_TABLE_UNUSABLE_REASON,
} from "./downstream_upstreams";

interface GeneratedRollups {
   /** The rollups the companion declares. Never empty. */
   plans: RollupVariantPlan[];
   model: MalloyModel;
   materializer: ModelMaterializer;
   runtime: Runtime;
   text: string;
   /**
    * The rollups that may be built over their base's stored table, by sourceID,
    * each as the companion compiled over the author's files with its base's
    * own `#@ persist` kept ({@link overStoredBaseNotes}), so Malloy's planner
    * reads the base's table through a run's build manifest. Compiled at plan
    * time, so the plan records the decision (build_plan.ts proves each
    * against its planned table). Empty when no rollup qualifies or the
    * compile fails (each rollup then builds from the warehouse, as planned).
    */
   overStoredBases: ReadonlyMap<string, OverStoredBase>;
   /** The sourceIDs {@link overStoredBases} may hold: the reuse candidates. */
   overStoredCandidates: ReadonlySet<string>;
   /**
    * The `storage=` rollups that may build over their base's stored table in
    * their destination ({@link storedBaseBuildsOf}), by sourceID: each with
    * its base and its own generated build file, which a run compiles there
    * over the base re-rooted on that table.
    */
   storedBaseBuilds: ReadonlyMap<string, StoredBaseBuild>;
}

/**
 * What a `storage=` rollup's build over its base's stored table compiles: the
 * rollup's own generated build file, served at `url` beside the base's model
 * (it imports the base from it), over the base re-rooted on its table there.
 */
interface StoredBaseBuild {
   baseSourceID: string;
   /**
    * The planned source whose table the base reads, when not the base: the
    * `#@ persist` source an extension that only inherits it is a chain over,
    * whose table is the base's (it has no plan entry of its own).
    */
   tableSourceID?: string;
   companion: { url: string; text: string };
}

/**
 * The `storage=` rollups that may build over their base's stored table: a
 * rollup over a base stored in the same destination, read from the base
 * itself (no build copy, so no given-reading term is left out of the base's
 * rows). The base's own notes declare `#@ persist` there, or a
 * `#(materialize)` there that `materialized` planned as a plain table (not a
 * pair table, which holds a row per pair, and with no read-time term, whose
 * rows its source filters again at read). Each with the one-rollup build
 * file that a run compiles in the destination over the base re-rooted on its
 * table, which reads nothing but that table (storage_build_strategy.ts).
 */
function storedBaseBuildsOf(
   map: SourceMap,
   modelDef: unknown,
   plans: readonly RollupVariantPlan[],
   companionHref: string,
   modelFileName: string,
   materialized: MaterializedBases | undefined,
): Map<string, StoredBaseBuild> {
   const out = new Map<string, StoredBaseBuild>();
   for (const plan of plans) {
      if (plan.storage === undefined || readsBuildCopy(plan)) continue;
      // A gated base's table holds every caller's rows, as its source's do:
      // the gates apply at read, so a rollup grouped from it holds what one
      // grouped from the warehouse would.
      const def = map.node(plan.baseSourceID)?.def as
         | { annotations?: AnnotationsDef; type?: unknown }
         | undefined;
      const notes = ownLevelNotes(def?.annotations);
      const own = notes.filter((n) => routeOfNote(n.text) === "@");
      // The persisted source whose table the base reads, if any: a `#@
      // persist` on a source that is not query-shaped builds no table.
      const owner = persistOwnerAlongChain(modelDef, plan.baseSourceID);
      if (gatedInheritingExtension(owner, plan.baseSourceID, def, modelDef)) {
         continue;
      }
      const ownerNotes = owner
         ? ownLevelNotes(
              (map.node(owner)?.def as { annotations?: AnnotationsDef })
                 ?.annotations,
           ).filter((n) => routeOfNote(n.text) === "@")
         : [];
      const stored = owner
         ? persistStoredIn(ownerNotes)
         : notesDeclarePersist(own)
           ? undefined
           : materializeStoredIn(notes, plan.baseSourceID, materialized);
      if (stored === undefined || stored !== plan.storage) continue;
      const text = generateRollupBuildFile([plan], modelFileName);
      if (text === undefined) continue;
      out.set(`${plan.rollupSourceName}@${companionHref}`, {
         baseSourceID: plan.baseSourceID,
         ...(owner !== undefined && owner !== plan.baseSourceID
            ? { tableSourceID: owner }
            : {}),
         companion: { url: companionHref, text },
      });
   }
   return out;
}

/**
 * Whether a rollup's base is an extension that only inherits `#@ persist`
 * (its table is `owner`'s) and declares a row-level gate of its own
 * (`#(access_filter)` or `#(authorize)`). No build over the owner's table is
 * offered such a rollup: the extension has no table plan of its own, so a
 * build cannot attribute its gate, and the rollup is refused at plan
 * (`upstream_table_unusable`), as it was when the extension was planned at
 * its base's address.
 */
function gatedInheritingExtension(
   owner: string | undefined,
   baseSourceID: string,
   baseDef: unknown,
   modelDef: unknown,
): boolean {
   if (owner === undefined || owner === baseSourceID || !baseDef) return false;
   // Its own statement's notes, not the ones it inherits from its base.
   const own = declaredNotes(
      baseDef as Parameters<typeof declaredNotes>[0],
      ((modelDef as { contents?: Record<string, unknown> })?.contents ??
         {}) as Parameters<typeof declaredNotes>[1],
   );
   return own.some((n) => {
      const route = canonicalAuthorizeRoute(routeOfNote(n.text));
      return route === ACCESS_FILTER_ROUTE || route === AUTHORIZE_ROUTE;
   });
}

/** The destination a base's own `#@ persist` notes store it in, if any. */
function persistStoredIn(own: readonly { text: string }[]): string | undefined {
   const tag = readNotesIfAny(own, "@");
   const placed = tag ? placementOf(tag, "persist") : undefined;
   return placed && "placement" in placed && placed.placement.tier === "storage"
      ? placed.placement.destination
      : undefined;
}

/**
 * The destination a base's own `#(materialize)` notes store it in, when the
 * companion planned it there as a plain table: no pair table, no table of
 * several inlined paths, no read-time term. Undefined otherwise.
 */
function materializeStoredIn(
   notes: readonly { text: string }[],
   baseSourceID: string,
   materialized: MaterializedBases | undefined,
): string | undefined {
   const own = notes.filter((n) => routeOfNote(n.text) === "materialize");
   if (own.length === 0 || !materialized) return undefined;
   const tag = readNotesIfAny(own, "materialize");
   const placed = tag ? placementOf(tag) : undefined;
   if (!placed || !("placement" in placed)) return undefined;
   if (placed.placement.tier !== "storage") return undefined;
   const plan = materialized.plans.find((p) => p.sourceID === baseSourceID);
   if (
      !plan ||
      plan.pair ||
      plan.pairBlocks ||
      plan.persist.storage !== placed.placement.destination ||
      (plan.readTimeTerms ?? []).length > 0
   ) {
      return undefined;
   }
   return plan.persist.storage;
}

/**
 * The rollups that may read their base's stored table, and what their second
 * compile needs: a database rollup over a base whose own notes declare a
 * database `#@ persist` (its notes kept, `keep`), or a database
 * `#(materialize)` that `materialized` planned as a plain table (its copy,
 * `stored`, by the base's declared name), in either tier. A rollup over a
 * base built into a `storage=` destination is not offered it: the
 * destination cannot be read from the base's warehouse.
 */
function overStoredBaseNotes(
   map: SourceMap,
   modelDef: unknown,
   plans: readonly RollupVariantPlan[],
   companionHref: string,
   modelFile: string,
   materialized: MaterializedBases | undefined,
): {
   keep: Set<string>;
   rollups: Set<string>;
   stored: Map<string, StoredMaterializeBase>;
   persistOwners: Map<string, string>;
} {
   const keep = new Set<string>();
   // By the sourceID the companion declares each rollup under.
   const rollups = new Set<string>();
   const stored = new Map<string, StoredMaterializeBase>();
   // The `#@ persist` source whose table each rollup reads, by rollup.
   const persistOwners = new Map<string, string>();
   for (const plan of plans) {
      // A base read from its build copy is never its stored table. A
      // `storage=` rollup's build runs in the warehouse too, so it reads a
      // database base's table as a database rollup does.
      if (readsBuildCopy(plan)) continue;
      const node = map.node(plan.baseSourceID);
      const def = node?.def as { annotations?: AnnotationsDef } | undefined;
      // The source whose table the base reads: itself, or the persisted
      // source an extension that only inherits `#@ persist` is a chain over.
      const owner = persistOwnerAlongChain(modelDef, plan.baseSourceID);
      if (gatedInheritingExtension(owner, plan.baseSourceID, def, modelDef)) {
         continue;
      }
      const ownerDef = owner
         ? (map.node(owner)?.def as
              | { annotations?: AnnotationsDef }
              | undefined)
         : def;
      const notes = ownLevelNotes(ownerDef?.annotations);
      const own = notes.filter((n) => routeOfNote(n.text) === "@");
      if (owner === undefined && notesDeclarePersist(own)) continue;
      if (owner === undefined) {
         // The base's own `#(materialize)`, or the one source it extends
         // that declares one, in this model.
         const base = storedMaterializeUpstream(
            map,
            def,
            modelDef,
            modelFile,
            materialized,
         );
         if (!base || "unusable" in base) continue;
         stored.set(plan.baseDeclaredName, base);
         rollups.add(`${plan.rollupSourceName}@${companionHref}`);
         continue;
      }
      const tag = readNotesIfAny(own, "@");
      const placed = tag ? placementOf(tag, "persist") : undefined;
      if (!placed || !("placement" in placed)) continue;
      if (placed.placement.tier !== "database") continue;
      const spans = own.flatMap((n) => {
         const at = (n as { at?: NotePosition }).at;
         return at ? [noteSpanKey(at.url, at.range)] : [];
      });
      if (spans.length !== own.length) continue;
      for (const span of spans) keep.add(span);
      rollups.add(`${plan.rollupSourceName}@${companionHref}`);
      persistOwners.set(`${plan.rollupSourceName}@${companionHref}`, owner);
   }
   return { keep, rollups, stored, persistOwners };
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
            tier: "unservable",
            code: ROLLUP_NOT_BUILT_CODE,
            message: `${rollupLabel(plan)} is not built, so its measures are served live: ${made.reason}.`,
            sourceName: plan.baseSourceName,
            refused: measureRefusalKey(
               plan.baseSourceID,
               plan.baseDeclaredName,
               undefined,
               // A given-reading `where:` the build copy could not leave
               // out, as `#(materialize)` names it.
               plan.readTimeTerms?.length ? "reads_given" : "hidden_field",
               { grain: plan.grainDimensions, storage: plan.storage },
            ),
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
 *  - an upstream declared `storage=`, whose table lives in a storage
 *    destination a build in the warehouse cannot read
 *    (`upstream_table_unusable`);
 *  - a base read through a build copy ({@link readsBuildCopy}): a
 *    given-reading term the base re-applies at read (`reads_given` on the
 *    base's rows, refused as `inherited_where_with_given`) or a private
 *    grain dimension (`hidden_field`), which the base's table cannot serve
 *    a rollup grouped from it exactly.
 *
 * A rollup over a base no persisted source is under is not a downstream,
 * and builds from its rows as planned. A `storage=` rollup is unchanged.
 */
function strictRollupRefusals(
   plans: readonly RollupVariantPlan[],
   modelDef: unknown,
): (RollupRefusal & { plan: RollupVariantPlan })[] {
   const map = SourceMap.of(modelDef);
   const out: (RollupRefusal & { plan: RollupVariantPlan })[] = [];
   for (const plan of plans) {
      if (plan.storage !== undefined) continue;
      const base = map.node(plan.baseSourceID)?.def;
      if (base === undefined) continue;
      const upstreams = reachedUpstreams(base, modelDef, map);
      if (upstreams.length === 0) continue;
      const stored = storedElsewhereReason(upstreams);
      let why: string | undefined;
      let reason: RefusedReason | undefined;
      if (stored !== undefined) {
         why = stored;
         reason = UPSTREAM_TABLE_UNUSABLE_REASON;
      } else if ((plan.readTimeTerms ?? []).length > 0) {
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
         tier: "unservable",
         code: ROLLUP_NOT_BUILT_CODE,
         message: `${rollupLabel(plan)} is not built, so its measures are served live: ${why}.`,
         sourceName: plan.baseSourceName,
         refused: measureRefusalKey(
            plan.baseSourceID,
            plan.baseDeclaredName,
            undefined,
            reason,
            { grain: plan.grainDimensions, storage: plan.storage },
         ),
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
         args.modelDef,
         planned.plans,
         url.href,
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
            storedBaseBuilds: storedBaseBuildsOf(
               SourceMap.of(args.modelDef),
               args.modelDef,
               planned.plans,
               url.href,
               path.basename(args.modelPath),
               args.materialized,
            ),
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
 * or build source is missing is left out, and builds from the warehouse.
 * Each copy is compile-checked on its own, and one that fails is left out
 * alone; when the copies still fail together, the companion is compiled
 * again with none of them, so the `#@ persist` rollups still read their
 * bases' tables; when that fails too, every rollup builds from the warehouse.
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
   const modelURL = pathToFileURL(modelFile);
   const out = new Map<string, OverStoredBase>();
   if (overStored.rollups.size === 0) return out;
   let kept: Map<string, string> | undefined;
   let stored: Map<string, { url: string; text: string }>;
   try {
      kept = await files.blanked(args.modelDef, overStored.keep);
      if (!kept) return out;
      stored = storedBaseCopies(
         overStored.stored,
         kept.get(overlayKey(modelURL)) ?? (await files.readIfAny(modelURL)),
         modelFile,
      );
   } catch (error) {
      warnWarehouse(args.modelPath, error);
      return out;
   }
   for (const [copy, copyText] of args.copies) kept.set(copy, copyText);
   // Each stored copy checked on its own: one that does not compile (a base
   // whose kept `rename:` names a column its build source never had, say) is left
   // out, so only its own rollups build from the warehouse.
   const materializedFiles = new Map(kept);
   for (const [file, fileText] of args.materialized?.files ?? []) {
      materializedFiles.set(file, fileText);
   }
   for (const [name, copy] of [...stored]) {
      try {
         await files.compile(
            new URL(copy.url),
            new Map([...materializedFiles, [copy.url, copy.text]]),
         );
      } catch (error) {
         reportPlanDiagnostic(
            "warn",
            "rollup_base_copy_failed",
            "A rollup builds from the warehouse: its #(materialize) base's copy over the stored table did not compile",
            {
               modelPath: args.modelPath,
               base: name,
               code: errorCodeOf(error),
            },
         );
         stored.delete(name);
      }
   }
   try {
      await compileOverStored(stored);
   } catch (error) {
      if (stored.size === 0) {
         warnWarehouse(args.modelPath, error);
         return out;
      }
      // Together the copies still failed: the `#@ persist` rollups compile
      // without any `#(materialize)` copy, as they would with none declared.
      reportPlanDiagnostic(
         "warn",
         "rollup_bases_copy_failed",
         "The rollups over #(materialize) bases build from the warehouse: their companion over the bases' stored tables did not compile",
         {
            modelPath: args.modelPath,
            code: errorCodeOf(error),
         },
      );
      out.clear();
      try {
         await compileOverStored(new Map());
      } catch (retryError) {
         warnWarehouse(args.modelPath, retryError);
      }
   }
   return out;

   /** Compile the companion over `copies`, filling `out`. Throws on a Malloy error. */
   async function compileOverStored(
      copies: ReadonlyMap<string, { url: string; text: string }>,
   ): Promise<void> {
      const overlay = new Map(
         copies.size === 0 ? (kept as Map<string, string>) : materializedFiles,
      );
      overlay.set(
         url.href,
         copies.size === 0
            ? args.text
            : (generateRollupBuildFile(
                 args.plans,
                 path.basename(args.modelPath),
                 new Set(copies.keys()),
              ) as string),
      );
      for (const { url: copy, text: copyText } of copies.values()) {
         overlay.set(copy, copyText);
      }
      const compiled = await files.compile(url, overlay);
      const sources = plannedSources(
         await compiled.runtime.getBuildTargets(compiled.model),
      );
      // Each stored base's build source, as this compile holds it.
      const buildSources = new Map<string, PersistSource>();
      for (const [name, base] of overStored.stored) {
         const declaring = pathToFileURL(
            path.join(path.dirname(modelFile), base.importFrom),
         ).href;
         const found = sources.find(
            (s) =>
               s.name === base.plan.buildSourceName &&
               overlayKey(splitSourceID(s.sourceID)?.url ?? "") ===
                  overlayKey(declaring),
         );
         if (found) buildSources.set(name, found);
      }
      const baseOf = new Map(
         args.plans.map((p) => [
            `${p.rollupSourceName}@${url.href}`,
            p.baseDeclaredName,
         ]),
      );
      const baseIDOf = new Map(
         args.plans.map((p) => [
            `${p.rollupSourceName}@${url.href}`,
            p.baseSourceID,
         ]),
      );
      for (const source of sources) {
         if (!overStored.rollups.has(source.sourceID)) continue;
         const base = baseOf.get(source.sourceID) as string;
         if (!overStored.stored.has(base)) {
            out.set(source.sourceID, {
               source,
               upstreamSourceIDs: [
                  overStored.persistOwners.get(source.sourceID) ??
                     (baseIDOf.get(source.sourceID) as string),
               ],
            });
            continue;
         }
         const baseBuildSource = copies.has(base)
            ? buildSources.get(base)
            : undefined;
         if (baseBuildSource) {
            const rerootedSourceID = overStored.stored.get(base)!.plan.sourceID;
            out.set(source.sourceID, {
               source,
               baseBuildSource,
               rerootedSourceID,
               upstreamSourceIDs: [rerootedSourceID],
            });
         }
      }
   }
}

/** Log that a model's rollups build from the warehouse, and why. */
function warnWarehouse(modelPath: string, error: unknown): void {
   reportPlanDiagnostic(
      "warn",
      "rollups_from_warehouse",
      "The rollups of a model build from the warehouse: their companion over the bases' stored tables did not compile",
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
   loadQuery(text: string): {
      getPreparedQuery(): Promise<unknown>;
      getSQL(): Promise<string>;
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
      return query.getSQL();
   };
}

/**
 * Attach to each database rollup in `plans` the primary key checks of the
 * query sources that read it through a join read as a join_many
 * (`readsAsJoinMany`), each compiled once by its `compile` (the author's
 * model that names the source). To each rollup, database or in a storage
 * destination, also attach the check of its base's own primary key when a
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
      // A `#@ preaggregate` (v1) plan is never read through a join.
      if (plan.variant !== true) continue;
      const checks: ParentKeyCheck[] = [];
      const seen = new Set<string>();
      // A query source's key is checked over its rows where the rollup is
      // database; in a destination, over its stored table there
      // (`storedKeyChecksOf`).
      for (const { need, compile } of plan.storage === undefined ? needs : []) {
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
         checks.push({
            join,
            sourceID,
            keyColumn,
            connectionName: source.connectionName,
            sql: text,
         });
      }
      if (checks.length > 0) plan.grainJoinKeyChecks = checks;
      else delete plan.grainJoinKeyChecks;
   }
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
         const sql = await materializer.loadQuery(text).getSQL();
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
